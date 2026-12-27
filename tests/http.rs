use axum::{
    Json, Router,
    body::{Body, to_bytes},
    http::{Request, StatusCode},
    response::IntoResponse,
    routing::{get, post},
};
use futures_util::{StreamExt as _, stream};
use serde_json::{Value, json};
use std::{
    convert::Infallible,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};
use subq_proxy::server::{Gateway, router};
use tower::ServiceExt;

const KEY: &str = "local-gateway-test-key-0123456789";

fn decision() -> Value {
    json!({"state":"Rust build failed","questions":{"category":{"type":"choice","instructions":"Classify the build","criteria":{"compiler_error":"Build failed","success":"Build succeeded"}}}})
}

#[tokio::test]
async fn snap_and_mcp_use_json_and_keep_structured_answers() {
    let f = fixture(String::new(), StatusCode::OK).await;
    let response = send(f.app.clone(), "/v1/systemone", decision(), Some(KEY)).await;
    assert_eq!(response.status(), StatusCode::OK);
    let value: Value = serde_json::from_str(&text(response).await).unwrap();
    assert_eq!(value["answers"]["category"]["choice"], "compiler_error");
    assert_eq!(f.seen.lock().unwrap()[0].1["model"], "subq-snap-1.3");
    for (method, params) in [
        (
            "initialize",
            json!({"protocolVersion":"2025-06-18","clientInfo":{"name":"fixture","version":"1"},"capabilities":{}}),
        ),
        ("tools/list", json!({})),
        (
            "tools/call",
            json!({"name":"subq_decide","arguments":decision()}),
        ),
    ] {
        let response = send(
            f.app.clone(),
            "/mcp",
            json!({"jsonrpc":"2.0","id":7,"method":method,"params":params}),
            Some(KEY),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let value: Value = serde_json::from_str(&text(response).await).unwrap();
        assert_eq!(value["id"], 7);
        assert!(value["error"].is_null(), "{value}");
        match method {
            "initialize" => assert_eq!(value["result"]["protocolVersion"], "2025-06-18"),
            "tools/list" => assert_eq!(value["result"]["tools"][0]["name"], "subq_decide"),
            _ => {
                assert_eq!(value["result"]["isError"], false);
                assert_eq!(
                    value["result"]["structuredContent"]["answers"]["category"]["choice"],
                    "compiler_error"
                );
            }
        }
    }
    let response = send(
        f.app.clone(),
        "/mcp",
        json!({"jsonrpc":"2.0","method":"notifications/initialized"}),
        Some(KEY),
    )
    .await;
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    assert!(text(response).await.is_empty());
    assert_eq!(f.seen.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn snap_accepts_current_and_legacy_clients_but_never_savant() {
    let f = fixture(String::new(), StatusCode::OK).await;
    for model in ["subq-snap-1.3", "subq-snap-latest", "subq-snap-preview"] {
        let mut request = decision();
        request["model"] = json!(model);
        let response = send(f.app.clone(), "/v1/systemone", request, Some(KEY)).await;
        assert_eq!(response.status(), StatusCode::OK, "{model}");
        let expected = if model == "subq-snap-preview" {
            "subq-snap-1.3"
        } else {
            model
        };
        assert_eq!(f.seen.lock().unwrap().last().unwrap().1["model"], expected);
    }
    let mut request = decision();
    request["model"] = json!("subq-savant-1.5");
    let response = send(f.app.clone(), "/v1/systemone", request, Some(KEY)).await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert_eq!(f.seen.lock().unwrap().len(), 3);
}

#[tokio::test]
async fn savant_selection_survives_both_adapters_and_denied_access() {
    for model in [
        "subq-savant-1.5",
        "subq-savant-1.4",
        "subq-savant",
        "subq-savant-latest",
        "subq-snap-1.3",
        "unrecognized",
    ] {
        let f = fixture(String::new(), StatusCode::FORBIDDEN).await;
        for (path, request) in [
            (
                "/v1/chat/completions",
                json!({"model":model,"messages":[{"role":"user","content":"Read"}]}),
            ),
            ("/v1/responses", json!({"model":model,"input":"Read"})),
        ] {
            let response = send(f.app.clone(), path, request, Some(KEY)).await;
            let expected = if model == "subq-savant-1.5" {
                StatusCode::FORBIDDEN
            } else {
                StatusCode::BAD_REQUEST
            };
            assert_eq!(response.status(), expected, "{path} {model}");
        }
        let seen = f.seen.lock().unwrap();
        assert_eq!(seen.len(), if model == "subq-savant-1.5" { 2 } else { 0 });
        assert!(seen.iter().all(|(_, body)| body["model"] == model));
    }
}

#[tokio::test]
async fn mcp_protocol_errors_origin_and_upstream_failures() {
    let f = fixture(String::new(), StatusCode::PAYMENT_REQUIRED).await;
    for method in ["GET", "POST"] {
        let request = Request::builder()
            .method(method)
            .uri("/mcp")
            .header("origin", "https://evil.invalid")
            .header("authorization", format!("Bearer {KEY}"))
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            f.app.clone().oneshot(request).await.unwrap().status(),
            StatusCode::FORBIDDEN
        );
    }
    let response = send(
        f.app.clone(),
        "/mcp",
        json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"unknown"}}),
        Some(KEY),
    )
    .await;
    let value: Value = serde_json::from_str(&text(response).await).unwrap();
    assert_eq!(value["error"]["code"], -32602);
    assert!(f.seen.lock().unwrap().is_empty());
    let response=send(f.app.clone(),"/mcp",json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"subq_decide","arguments":decision()}}),Some(KEY)).await;
    let value: Value = serde_json::from_str(&text(response).await).unwrap();
    assert_eq!(value["result"]["isError"], true);
    assert!(
        value["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("402")
    );
}

#[tokio::test]
async fn invalid_decisions_do_not_reach_upstream() {
    let f = fixture(String::new(), StatusCode::OK).await;
    for request in [
        json!({}),
        json!({"state":"x","questions":{}}),
        json!({"state":"x","questions":{"q":{"type":"choice","instructions":"Choose","criteria":{"single":null}}}}),
        json!({"state":"x","questions":{"q":{"type":"score","instructions":"Score","criteria":["single"]}}}),
    ] {
        assert_eq!(
            send(f.app.clone(), "/v1/systemone", request, Some(KEY))
                .await
                .status(),
            StatusCode::BAD_REQUEST
        );
    }
    assert!(f.seen.lock().unwrap().is_empty());
}
type Captures = Arc<Mutex<Vec<(String, Value)>>>;

struct Fixture {
    app: Router,
    seen: Captures,
    task: tokio::task::JoinHandle<()>,
}
impl Drop for Fixture {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn fixture(wire: String, status: StatusCode) -> Fixture {
    let seen: Captures = Arc::default();
    let record = seen.clone();
    let decisions_record = seen.clone();
    let upstream = Router::new()
        .route(
            "/v1/chat/completions",
            post(
                move |headers: axum::http::HeaderMap, Json(request): Json<Value>| {
                    let record = record.clone();
                    let wire = wire.clone();
                    async move {
                        record.lock().unwrap().push((
                            headers["authorization"].to_str().unwrap().to_owned(),
                            request,
                        ));
                        // Split every byte: exercises UTF-8, CRLF, JSON and tool fragments
                        // independently of HTTP transport packet boundaries.
                        let body = Body::from_stream(stream::iter(
                            wire.into_bytes()
                                .into_iter()
                                .map(|b| Ok::<_, Infallible>(vec![b])),
                        ));
                        axum::http::Response::builder()
                            .status(status)
                            .header("content-type", "text/event-stream")
                            .header("retry-after", "0")
                            .header("location", "http://127.0.0.1:1/stolen")
                            .body(body)
                            .unwrap()
                    }
                },
            ),
        )
        .route(
            "/v1/models",
            get(|| async {
                Json(json!({"object":"list","data":[{"id":"subq-savant-1.4"},{"id":"subq-savant-1.5","object":"model"},{"id":"subq-snap-1.3"},{"id":"subq-savant-latest"},{"id":"subq-savant-1.5"}]}))
            }),
        );
    let upstream = upstream.route("/v1/systemone",post(move |headers: axum::http::HeaderMap, Json(request): Json<Value>| {
        let record = decisions_record.clone();
        async move {
            assert_eq!(headers["accept"],"application/json");
            record.lock().unwrap().push((headers["authorization"].to_str().unwrap().to_owned(),request));
            (status,Json(json!({"model":"subq-snap-1.3","answers":{"category":{"type":"choice","choice":"compiler_error","confidence":0.99,"probabilities":{"compiler_error":0.995,"success":0.005}}},"usage":{"input_tokens":100,"output_tokens":0}})))
        }
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}/v1", listener.local_addr().unwrap());
    let task = tokio::spawn(async move {
        axum::serve(listener, upstream).await.unwrap();
    });
    let gateway = Gateway::new(&base, Some("upstream-secret".into()), Some(KEY.into())).unwrap();
    Fixture {
        app: router(gateway),
        seen,
        task,
    }
}

fn wire(chunks: Vec<Value>, done: bool) -> String {
    let mut wire = ": keepalive\r\n\r\n".to_owned();
    for chunk in chunks {
        wire.push_str(&format!("data: {chunk}\r\n\r\n"));
    }
    if done {
        wire.push_str("data: [DONE]\r\n\r\n");
    }
    wire
}
fn chunk(delta: Value, finish: Value) -> Value {
    json!({"id":"chatcmpl-test","model":"subq-savant-1.5","created":10,"choices":[{"index":0,"delta":delta,"finish_reason":finish}]})
}
fn tool_wire() -> String {
    wire(
        vec![
            chunk(
                json!({"content":"Voilà","tool_calls":[{"index":0,"id":"call_test","type":"function","function":{"name":"read","arguments":"{\"f\":"}}]}),
                Value::Null,
            ),
            chunk(
                json!({"tool_calls":[{"index":0,"function":{"arguments":"\"file\"}"}}]}),
                json!("tool_calls"),
            ),
            json!({"choices":[],"usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15}}),
        ],
        true,
    )
}

async fn send(app: Router, path: &str, body: Value, key: Option<&str>) -> axum::response::Response {
    let mut request = Request::builder()
        .method("POST")
        .uri(path)
        .header("content-type", "application/json");
    if let Some(key) = key {
        request = request.header("authorization", format!("Bearer {key}"));
    }
    app.oneshot(request.body(Body::from(body.to_string())).unwrap())
        .await
        .unwrap()
}
async fn text(response: axum::response::Response) -> String {
    String::from_utf8(
        to_bytes(response.into_body(), 1024 * 1024)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap()
}
fn events(wire: &str) -> Vec<Value> {
    wire.lines()
        .filter_map(|l| l.strip_prefix("data: "))
        .filter(|s| *s != "[DONE]")
        .map(|s| serde_json::from_str(s).unwrap())
        .collect()
}

#[tokio::test]
async fn auth_fails_before_inference_and_replaces_client_key() {
    let f = fixture(tool_wire(), StatusCode::OK).await;
    let req = json!({"model":"subq-savant-1.5","messages":[{"role":"user","content":"Read"}]});
    for key in [None, Some("wrong")] {
        let response = send(f.app.clone(), "/v1/chat/completions", req.clone(), key).await;
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    }
    assert!(f.seen.lock().unwrap().is_empty());
    let response = send(f.app.clone(), "/v1/chat/completions", req, Some(KEY)).await;
    assert_eq!(response.status(), StatusCode::OK);
    let body: Value = serde_json::from_str(&text(response).await).unwrap();
    assert_eq!(body["choices"][0]["message"]["content"], "Voilà");
    assert_eq!(
        body["choices"][0]["message"]["tool_calls"][0]["function"]["arguments"],
        "{\"f\":\"file\"}"
    );
    let seen = f.seen.lock().unwrap();
    assert_eq!(seen[0].0, "Bearer upstream-secret");
    assert_eq!(seen[0].1["stream"], true);
    assert_eq!(seen[0].1["store"], false);
    assert_eq!(body["usage"]["total_tokens"], 15);
}

#[tokio::test]
async fn responses_sse_has_ordered_lifecycle_and_replayable_tool_calls() {
    let f = fixture(tool_wire(), StatusCode::OK).await;
    let request = json!({"model":"subq-savant-1.5","input":"Read","stream":true,"tools":[{"type":"function","name":"read","parameters":{"type":"object"}}]});
    let response = send(f.app.clone(), "/v1/responses", request, Some(KEY)).await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = text(response).await;
    let events = events(&body);
    for (i, e) in events.iter().enumerate() {
        assert_eq!(e["sequence_number"], i);
    }
    assert_eq!(events[0]["type"], "response.created");
    let complete = events.last().unwrap();
    assert_eq!(complete["type"], "response.completed");
    let mut history = complete["response"]["output"].as_array().unwrap().clone();
    assert_eq!(history[1]["call_id"], "call_test");
    history.push(
        json!({"type":"function_call_output","call_id":"call_test","output":"file contents"}),
    );
    let response = send(
        f.app.clone(),
        "/v1/responses",
        json!({"model":"subq-savant-1.5","input":history}),
        Some(KEY),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let _ = text(response).await;
    assert_eq!(
        f.seen.lock().unwrap()[1].1["messages"][2]["content"],
        "file contents"
    );
}

#[tokio::test]
async fn broken_streams_never_report_success() {
    for done in [false, true] {
        let f = fixture(
            wire(vec![chunk(json!({"content":"partial"}), Value::Null)], done),
            StatusCode::OK,
        )
        .await;
        let response = send(
            f.app.clone(),
            "/v1/responses",
            json!({"model":"subq-savant-1.5","input":"Hi","stream":true}),
            Some(KEY),
        )
        .await;
        let body = text(response).await;
        let events = events(&body);
        let failed = events.last().unwrap();
        assert_eq!(failed["type"], "response.failed");
        assert_eq!(failed["response"]["error"]["code"], "upstream_error");
        assert_eq!(
            failed["response"]["error"]["message"],
            if done {
                "Missing or invalid upstream finish/tool payload"
            } else {
                "Upstream stream ended without [DONE]"
            }
        );
        assert!(!body.contains("response.completed"));
        let response = send(
            f.app.clone(),
            "/v1/chat/completions",
            json!({"model":"subq-savant-1.5","messages":[{"role":"user","content":"hi"}]}),
            Some(KEY),
        )
        .await;
        assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    }
}

#[tokio::test]
async fn stalled_upstream_stream_is_a_gateway_timeout() {
    let upstream = Router::new().route(
        "/",
        get(|| async {
            let body = Body::from_stream(async_stream::stream! {
                yield Ok::<_, Infallible>("data: {\"choices\":[]}\n\n");
                std::future::pending::<()>().await;
            });
            (
                [(axum::http::header::CONTENT_TYPE, "text/event-stream")],
                body,
            )
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move { axum::serve(listener, upstream).await.unwrap() });
    let response = reqwest::Client::builder()
        .read_timeout(std::time::Duration::from_millis(250))
        .build()
        .unwrap()
        .get(url)
        .send()
        .await
        .unwrap();
    let chunks = subq_proxy::stream::chunks(response);
    futures_util::pin_mut!(chunks);
    assert_eq!(chunks.next().await.unwrap().unwrap(), json!({"choices":[]}));
    let error = tokio::time::timeout(std::time::Duration::from_secs(3), chunks.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    task.abort();
    assert_eq!(error.status, StatusCode::GATEWAY_TIMEOUT);
    assert_eq!(error.message, "Timed out reading the SubQ stream");
}

#[tokio::test]
async fn upstream_errors_keep_status_and_retry_without_echoing_secrets() {
    for status in [
        StatusCode::TOO_MANY_REQUESTS,
        StatusCode::PAYMENT_REQUIRED,
        StatusCode::UNAUTHORIZED,
        StatusCode::TEMPORARY_REDIRECT,
    ] {
        let f = fixture("upstream-secret prompt-content".into(), status).await;
        let response = send(
            f.app.clone(),
            "/v1/responses",
            json!({"model":"subq-savant-1.5","input":"Hi"}),
            Some(KEY),
        )
        .await;
        assert_eq!(
            response.status(),
            if status.is_redirection() {
                StatusCode::BAD_GATEWAY
            } else {
                status
            }
        );
        assert_eq!(response.headers()["retry-after"], "0");
        let body = text(response).await;
        assert!(!body.contains("upstream-secret"));
        assert!(!body.contains("prompt-content"));
    }
}

#[tokio::test]
async fn upstream_error_code_is_forwarded_without_its_message() {
    let upstream = Router::new().route(
        "/v1/chat/completions",
        post(|| async {
            (
                StatusCode::BAD_REQUEST,
                Json(json!({"error":{"code":"context_length_exceeded","param":"messages","message":"upstream-secret prompt-content"}})),
            )
                .into_response()
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}/v1", listener.local_addr().unwrap());
    let task = tokio::spawn(async move {
        axum::serve(listener, upstream).await.unwrap();
    });
    let gateway = Gateway::new(&base, Some("upstream-secret".into()), Some(KEY.into())).unwrap();
    let response = send(
        router(gateway),
        "/v1/responses",
        json!({"model":"subq-savant-1.5","input":"Hi"}),
        Some(KEY),
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let body = text(response).await;
    assert!(body.contains("context_length_exceeded"), "{body}");
    assert!(!body.contains("upstream-secret"));
    assert!(!body.contains("prompt-content"));
    task.abort();
}

#[tokio::test]
async fn retries_rate_limit_before_streaming() {
    let attempts = Arc::new(AtomicUsize::new(0));
    let upstream_attempts = attempts.clone();
    let upstream = Router::new().route(
        "/v1/chat/completions",
        post(move || {
            let attempt = upstream_attempts.fetch_add(1, Ordering::SeqCst);
            async move {
                if attempt == 0 {
                    (
                        StatusCode::TOO_MANY_REQUESTS,
                        [("retry-after", "0")],
                        "rate limited",
                    )
                        .into_response()
                } else {
                    (
                        [("content-type", "text/event-stream")],
                        wire(vec![chunk(json!({"content":"ok"}), json!("stop"))], true),
                    )
                        .into_response()
                }
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}/v1", listener.local_addr().unwrap());
    let task = tokio::spawn(async move {
        axum::serve(listener, upstream).await.unwrap();
    });
    let gateway = Gateway::new(&base, Some("upstream-secret".into()), Some(KEY.into())).unwrap();
    let response = send(
        router(gateway),
        "/v1/responses",
        json!({"model":"subq-savant-1.5","input":"Hi"}),
        Some(KEY),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let _ = text(response).await;
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    task.abort();
}

#[tokio::test]
async fn retries_transient_upstream_failure_before_streaming() {
    let attempts = Arc::new(AtomicUsize::new(0));
    let upstream_attempts = attempts.clone();
    let upstream = Router::new().route(
        "/v1/chat/completions",
        post(move || {
            let attempt = upstream_attempts.fetch_add(1, Ordering::SeqCst);
            async move {
                if attempt == 0 {
                    (StatusCode::BAD_GATEWAY, "backend unavailable").into_response()
                } else {
                    (
                        [("content-type", "text/event-stream")],
                        wire(vec![chunk(json!({"content":"ok"}), json!("stop"))], true),
                    )
                        .into_response()
                }
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}/v1", listener.local_addr().unwrap());
    let task = tokio::spawn(async move {
        axum::serve(listener, upstream).await.unwrap();
    });
    let gateway = Gateway::new(&base, Some("upstream-secret".into()), Some(KEY.into())).unwrap();
    let response = send(
        router(gateway),
        "/v1/responses",
        json!({"model":"subq-savant-1.5","input":"Hi"}),
        Some(KEY),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let _ = text(response).await;
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    task.abort();
}

#[tokio::test]
async fn gives_up_after_bounded_rate_limit_retries() {
    let attempts = Arc::new(AtomicUsize::new(0));
    let upstream_attempts = attempts.clone();
    let upstream = Router::new().route(
        "/v1/chat/completions",
        post(move || {
            upstream_attempts.fetch_add(1, Ordering::SeqCst);
            async {
                (
                    StatusCode::TOO_MANY_REQUESTS,
                    [("retry-after", "0")],
                    "rate limited",
                )
                    .into_response()
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}/v1", listener.local_addr().unwrap());
    let task = tokio::spawn(async move {
        axum::serve(listener, upstream).await.unwrap();
    });
    let gateway = Gateway::new(&base, Some("upstream-secret".into()), Some(KEY.into())).unwrap();
    let response = send(
        router(gateway),
        "/v1/responses",
        json!({"model":"subq-savant-1.5","input":"Hi"}),
        Some(KEY),
    )
    .await;
    assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(attempts.load(Ordering::SeqCst), 6);
    task.abort();
}

#[tokio::test]
async fn retries_rate_limit_across_a_full_minute_window() {
    let attempts = Arc::new(AtomicUsize::new(0));
    let upstream_attempts = attempts.clone();
    let upstream = Router::new().route(
        "/v1/chat/completions",
        post(move || {
            let attempt = upstream_attempts.fetch_add(1, Ordering::SeqCst);
            async move {
                if attempt < 4 {
                    (
                        StatusCode::TOO_MANY_REQUESTS,
                        [("retry-after", "0")],
                        "rate limited",
                    )
                        .into_response()
                } else {
                    (
                        [("content-type", "text/event-stream")],
                        wire(vec![chunk(json!({"content":"ok"}), json!("stop"))], true),
                    )
                        .into_response()
                }
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}/v1", listener.local_addr().unwrap());
    let task = tokio::spawn(async move {
        axum::serve(listener, upstream).await.unwrap();
    });
    let gateway = Gateway::new(&base, Some("upstream-secret".into()), Some(KEY.into())).unwrap();
    let response = send(
        router(gateway),
        "/v1/responses",
        json!({"model":"subq-savant-1.5","input":"Hi"}),
        Some(KEY),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let _ = text(response).await;
    assert_eq!(attempts.load(Ordering::SeqCst), 5);
    task.abort();
}

#[tokio::test]
async fn rate_limit_cooldown_is_shared_between_requests() {
    let attempts = Arc::new(AtomicUsize::new(0));
    let upstream_attempts = attempts.clone();
    let upstream = Router::new().route(
        "/v1/chat/completions",
        post(move || {
            let attempt = upstream_attempts.fetch_add(1, Ordering::SeqCst);
            async move {
                if attempt == 0 {
                    (
                        StatusCode::TOO_MANY_REQUESTS,
                        [("retry-after", "1")],
                        "rate limited",
                    )
                        .into_response()
                } else {
                    (
                        [("content-type", "text/event-stream")],
                        wire(vec![chunk(json!({"content":"ok"}), json!("stop"))], true),
                    )
                        .into_response()
                }
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}/v1", listener.local_addr().unwrap());
    let task = tokio::spawn(async move {
        axum::serve(listener, upstream).await.unwrap();
    });
    let gateway = Gateway::new(&base, Some("upstream-secret".into()), Some(KEY.into())).unwrap();
    let app = router(gateway);
    let first = tokio::spawn(send(
        app.clone(),
        "/v1/chat/completions",
        json!({"model":"subq-savant-1.5","messages":[{"role":"user","content":"one"}]}),
        Some(KEY),
    ));
    while attempts.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    let second = tokio::spawn(send(
        app,
        "/v1/chat/completions",
        json!({"model":"subq-savant-1.5","messages":[{"role":"user","content":"two"}]}),
        Some(KEY),
    ));
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
    assert_eq!(first.await.unwrap().status(), StatusCode::OK);
    assert_eq!(second.await.unwrap().status(), StatusCode::OK);
    task.abort();
}

#[tokio::test]
async fn limits_concurrent_savant_generations() {
    let active = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    let release = Arc::new(tokio::sync::Semaphore::new(0));
    let upstream_active = active.clone();
    let upstream_peak = peak.clone();
    let upstream_release = release.clone();
    let upstream = Router::new().route(
        "/v1/chat/completions",
        post(move || {
            let active = upstream_active.clone();
            let peak = upstream_peak.clone();
            let release = upstream_release.clone();
            async move {
                let current = active.fetch_add(1, Ordering::SeqCst) + 1;
                peak.fetch_max(current, Ordering::SeqCst);
                let _permit = release.acquire().await.unwrap();
                active.fetch_sub(1, Ordering::SeqCst);
                (
                    [("content-type", "text/event-stream")],
                    wire(vec![chunk(json!({"content":"ok"}), json!("stop"))], true),
                )
                    .into_response()
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}/v1", listener.local_addr().unwrap());
    let task = tokio::spawn(async move {
        axum::serve(listener, upstream).await.unwrap();
    });
    let gateway = Gateway::new(&base, Some("upstream-secret".into()), Some(KEY.into())).unwrap();
    let app = router(gateway);
    let mut requests = Vec::new();
    for content in ["one", "two", "three"] {
        requests.push(tokio::spawn(send(
            app.clone(),
            "/v1/chat/completions",
            json!({"model":"subq-savant-1.5","messages":[{"role":"user","content":content}]}),
            Some(KEY),
        )));
    }
    while active.load(Ordering::SeqCst) < 2 {
        tokio::task::yield_now().await;
    }
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert_eq!(active.load(Ordering::SeqCst), 2);
    release.add_permits(3);
    for request in requests {
        assert_eq!(request.await.unwrap().status(), StatusCode::OK);
    }
    assert_eq!(peak.load(Ordering::SeqCst), 2);
    task.abort();
}

#[tokio::test]
async fn generation_permit_is_held_until_stream_finishes() {
    let started = Arc::new(AtomicUsize::new(0));
    let release = Arc::new(tokio::sync::Semaphore::new(0));
    let upstream_started = started.clone();
    let upstream_release = release.clone();
    let upstream = Router::new().route(
        "/v1/chat/completions",
        post(move || {
            let started = upstream_started.clone();
            let release = upstream_release.clone();
            async move {
                started.fetch_add(1, Ordering::SeqCst);
                let body = Body::from_stream(async_stream::stream! {
                    let first = chunk(json!({"content":"ok"}), Value::Null);
                    yield Ok::<_, Infallible>(format!("data: {first}\n\n"));
                    let _permit = release.acquire().await.unwrap();
                    let last = chunk(json!({}), json!("stop"));
                    yield Ok(format!("data: {last}\n\ndata: [DONE]\n\n"));
                });
                ([("content-type", "text/event-stream")], body).into_response()
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}/v1", listener.local_addr().unwrap());
    let task = tokio::spawn(async move {
        axum::serve(listener, upstream).await.unwrap();
    });
    let gateway = Gateway::new(&base, Some("upstream-secret".into()), Some(KEY.into())).unwrap();
    let app = router(gateway);
    let request = |content: &'static str| {
        let app = app.clone();
        tokio::spawn(async move {
            let response = send(
                app,
                "/v1/responses",
                json!({"model":"subq-savant-1.5","input":content,"stream":true}),
                Some(KEY),
            )
            .await;
            assert_eq!(response.status(), StatusCode::OK);
            let _ = text(response).await;
        })
    };
    let first = request("one");
    let second = request("two");
    while started.load(Ordering::SeqCst) < 2 {
        tokio::task::yield_now().await;
    }
    let third = request("three");
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert_eq!(started.load(Ordering::SeqCst), 2);
    release.add_permits(2);
    first.await.unwrap();
    second.await.unwrap();
    while started.load(Ordering::SeqCst) < 3 {
        tokio::task::yield_now().await;
    }
    release.add_permits(1);
    third.await.unwrap();
    task.abort();
}

#[tokio::test]
async fn cooldown_is_scoped_to_the_rate_limited_endpoint() {
    let chat_attempts = Arc::new(AtomicUsize::new(0));
    let decision_attempts = Arc::new(AtomicUsize::new(0));
    let upstream_chat = chat_attempts.clone();
    let upstream_decision = decision_attempts.clone();
    let upstream = Router::new()
        .route(
            "/v1/systemone",
            post(move || {
                upstream_decision.fetch_add(1, Ordering::SeqCst);
                async {
                    (
                        StatusCode::TOO_MANY_REQUESTS,
                        [("retry-after", "5")],
                        "rate limited",
                    )
                        .into_response()
                }
            }),
        )
        .route(
            "/v1/chat/completions",
            post(move || {
                upstream_chat.fetch_add(1, Ordering::SeqCst);
                async {
                    (
                        [("content-type", "text/event-stream")],
                        wire(vec![chunk(json!({"content":"ok"}), json!("stop"))], true),
                    )
                        .into_response()
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}/v1", listener.local_addr().unwrap());
    let task = tokio::spawn(async move {
        axum::serve(listener, upstream).await.unwrap();
    });
    let gateway = Gateway::new(&base, Some("upstream-secret".into()), Some(KEY.into())).unwrap();
    let app = router(gateway);
    let decision = tokio::spawn(send(app.clone(), "/v1/systemone", decision(), Some(KEY)));
    while decision_attempts.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    let chat = tokio::spawn(send(
        app,
        "/v1/chat/completions",
        json!({"model":"subq-savant-1.5","messages":[{"role":"user","content":"hi"}]}),
        Some(KEY),
    ));
    let reached = tokio::time::timeout(std::time::Duration::from_millis(500), async {
        while chat_attempts.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await;
    decision.abort();
    assert!(reached.is_ok());
    assert_eq!(chat.await.unwrap().status(), StatusCode::OK);
    task.abort();
}

#[tokio::test]
async fn compaction_request_without_tools_is_translated() {
    let f = fixture(String::new(), StatusCode::OK).await;
    let f_app = f.app.clone();
    let response = send(
        f_app,
        "/v1/responses",
        json!({
            "model": "subq-savant-1.5",
            "input": [
                {"role": "user", "content": [{"type": "input_text", "text": "before"}]},
                {"role": "assistant", "content": [{"type": "output_text", "text": "ok"}]},
                {"role": "user", "content": [{"type": "input_text", "text": "You are performing a CONTEXT CHECKPOINT COMPACTION. Create a handoff summary for another LLM that will resume the task."}]}
            ],
            "reasoning": {"effort": "max"},
            "stream": true
        }),
        Some(KEY),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let _ = text(response).await;
    drop(f);
}

#[tokio::test]
async fn custom_tool_output_and_incomplete_status() {
    let custom = json!({"tool_calls":[{"index":0,"id":"patch-1","function":{"name":"apply_patch","arguments":"{\"input\":\"*** Begin Patch\\n*** End Patch\"}"}}]});
    let f = fixture(
        wire(vec![chunk(custom, json!("tool_calls"))], true),
        StatusCode::OK,
    )
    .await;
    let response = send(f.app.clone(),"/v1/responses",json!({"model":"subq-savant-1.5","input":"Patch","tools":[{"type":"custom","name":"apply_patch"}]}),Some(KEY)).await;
    let result: Value = serde_json::from_str(&text(response).await).unwrap();
    assert_eq!(result["output"][0]["type"], "custom_tool_call");
    assert_eq!(
        result["output"][0]["input"],
        "*** Begin Patch\n*** End Patch"
    );
    let f = fixture(
        wire(
            vec![chunk(json!({"content":"truncated"}), json!("length"))],
            true,
        ),
        StatusCode::OK,
    )
    .await;
    let response = send(
        f.app.clone(),
        "/v1/responses",
        json!({"model":"subq-savant-1.5","input":"Hi","stream":true}),
        Some(KEY),
    )
    .await;
    let events = events(&text(response).await);
    assert_eq!(events.last().unwrap()["type"], "response.incomplete");
    assert_eq!(
        events.last().unwrap()["response"]["incomplete_details"]["reason"],
        "max_output_tokens"
    );
}

#[tokio::test]
async fn health_models_and_malformed_input() {
    let f = fixture(tool_wire(), StatusCode::OK).await;
    let response = f
        .app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/healthz")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let response = f
        .app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/models")
                .header("authorization", format!("Bearer {KEY}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let models: Value = serde_json::from_str(&text(response).await).unwrap();
    assert_eq!(
        models,
        json!({"object":"list","data":[{"id":"subq-savant-1.5","object":"model"}]})
    );
    for request in [
        json!([]),
        json!({"model":"subq-savant-1.5","input":"hi","stream":"true"}),
        json!({"model":"subq-savant-1.5","input":"hi","previous_response_id":"unknown"}),
    ] {
        assert_eq!(
            send(f.app.clone(), "/v1/responses", request, Some(KEY))
                .await
                .status(),
            StatusCode::BAD_REQUEST
        );
    }
    assert!(f.seen.lock().unwrap().is_empty());
}
