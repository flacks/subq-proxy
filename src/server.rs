use crate::{
    Error, protocol,
    stream::{self, Completion, Responses},
};
use axum::{
    Json, Router,
    body::Body,
    extract::{DefaultBodyLimit, State, rejection::JsonRejection},
    http::{HeaderMap, StatusCode, header},
    middleware::{self, Next},
    response::{
        IntoResponse, Response, Sse,
        sse::{Event, KeepAlive},
    },
    routing::{get, post},
};
use futures_util::StreamExt;
use serde_json::{Value, json};
use std::{
    convert::Infallible,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use subtle::ConstantTimeEq;
use tokio::sync::Semaphore;

#[derive(Clone)]
pub struct Gateway {
    client: reqwest::Client,
    base: String,
    upstream_key: Option<String>,
    proxy_key: Option<String>,
    slots: Arc<Semaphore>,
    generations: Arc<Semaphore>,
    cooldowns: Arc<Mutex<std::collections::HashMap<String, Instant>>>,
}

impl Gateway {
    pub fn new(
        base: &str,
        upstream_key: Option<String>,
        proxy_key: Option<String>,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let url = reqwest::Url::parse(base)?;
        let local = matches!(url.host_str(), Some("127.0.0.1" | "[::1]" | "localhost"));
        if (url.scheme() != "https" && !(url.scheme() == "http" && local))
            || !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Err("Upstream must use HTTPS (HTTP allowed only on loopback), without credentials, query or fragment".into());
        }
        if upstream_key.is_some() != proxy_key.is_some()
            || upstream_key.as_ref().is_some_and(|k| k.trim().is_empty())
            || proxy_key.as_ref().is_some_and(|k| k.len() < 24)
        {
            return Err(
                "Provide both upstream and proxy keys; proxy key must be at least 24 characters"
                    .into(),
            );
        }
        Ok(Self {
            client: reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .connect_timeout(Duration::from_secs(15))
                .read_timeout(Duration::from_secs(300))
                .timeout(Duration::from_secs(3600))
                .build()?,
            base: base.trim_end_matches('/').into(),
            upstream_key,
            proxy_key,
            slots: Arc::new(Semaphore::new(16)),
            generations: Arc::new(Semaphore::new(2)),
            cooldowns: Arc::default(),
        })
    }
    fn credential(&self, headers: &HeaderMap) -> Result<String, Error> {
        let bearer = headers
            .get(header::AUTHORIZATION)
            .and_then(|h| h.to_str().ok())
            .and_then(|s| s.split_once(' '))
            .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("bearer"))
            .map(|(_, key)| key)
            .filter(|key| !key.trim().is_empty());
        let Some(key) = bearer else {
            return Err(Error {
                status: StatusCode::UNAUTHORIZED,
                message: "Bearer API key required".into(),
                code: None,
            });
        };
        if let Some(expected) = &self.proxy_key
            && !bool::from(expected.as_bytes().ct_eq(key.as_bytes()))
        {
            return Err(Error {
                status: StatusCode::UNAUTHORIZED,
                message: "Invalid gateway API key".into(),
                code: None,
            });
        }
        Ok(self.upstream_key.as_deref().unwrap_or(key).to_owned())
    }
    async fn wait_for_cooldown(&self, path: &str) {
        loop {
            let until = self.cooldowns.lock().unwrap().get(path).copied();
            match until {
                Some(until) if until > Instant::now() => {
                    tokio::time::sleep(until - Instant::now()).await;
                }
                _ => return,
            }
        }
    }
    fn start_cooldown(&self, path: &str, delay: Duration) {
        let until = Instant::now() + delay;
        let mut cooldowns = self.cooldowns.lock().unwrap();
        if cooldowns.get(path).is_none_or(|current| *current < until) {
            cooldowns.insert(path.to_owned(), until);
        }
    }
    async fn generation(&self) -> tokio::sync::OwnedSemaphorePermit {
        self.generations.clone().acquire_owned().await.unwrap()
    }
    async fn send(
        &self,
        headers: &HeaderMap,
        path: &str,
        body: Option<&Value>,
    ) -> Result<reqwest::Response, Box<Response>> {
        let key = self
            .credential(headers)
            .map_err(|e| Box::new(e.into_response()))?;
        let mut attempt = 0;
        let response = loop {
            self.wait_for_cooldown(path).await;
            let mut builder = if body.is_some() {
                self.client.post(format!("{}{path}", self.base))
            } else {
                self.client.get(format!("{}{path}", self.base))
            };
            builder = builder.bearer_auth(&key);
            if let Some(body) = body {
                builder = builder.json(body).header(
                    header::ACCEPT,
                    if path == "/chat/completions" {
                        "text/event-stream"
                    } else {
                        "application/json"
                    },
                );
            }
            let started = Instant::now();
            let response = builder.send().await.map_err(|e| {
                let error = if e.is_timeout() {
                    Error::upstream_timeout("Timed out waiting for SubQ response headers")
                } else {
                    Error::upstream("Could not reach SubQ")
                };
                eprintln!(
                    "subq-proxy upstream {path} failed before headers after {} ms ({}): {}",
                    started.elapsed().as_millis(),
                    error.status.as_u16(),
                    error.message
                );
                error.into_response()
            })?;
            if response.status() == StatusCode::TOO_MANY_REQUESTS
                || response.status().is_server_error()
            {
                let delay = response
                    .headers()
                    .get(header::RETRY_AFTER)
                    .and_then(|value| value.to_str().ok())
                    .and_then(|value| value.parse::<u64>().ok())
                    .map(Duration::from_secs)
                    .unwrap_or_else(|| Duration::from_secs(2_u64.pow(attempt)))
                    .min(Duration::from_secs(30));
                if response.status() == StatusCode::TOO_MANY_REQUESTS {
                    self.start_cooldown(path, delay);
                }
                if attempt < 5 {
                    attempt += 1;
                    continue;
                }
            }
            break response;
        };
        if !response.status().is_success() {
            let status = if response.status().is_redirection() {
                StatusCode::BAD_GATEWAY
            } else {
                response.status()
            };
            // Never copy upstream error text: providers can echo credentials or
            // entire prompts in errors. Preserve status and retry guidance.
            let upstream_status = response.status();
            let guidance = [
                header::RETRY_AFTER,
                header::HeaderName::from_static("x-request-id"),
            ]
            .into_iter()
            .filter_map(|key| {
                response
                    .headers()
                    .get(&key)
                    .map(|value| (key, value.clone()))
            })
            .collect::<Vec<_>>();
            let code = upstream_json(response).await.ok().and_then(|body| {
                body["error"]["code"]
                    .as_str()
                    .or_else(|| body["detail"]["error_type"].as_str())
                    .map(str::to_owned)
            });
            let mut error = Error {
                status,
                message: format!("SubQ returned HTTP {}", upstream_status.as_u16()),
                code,
            }
            .into_response();
            for (key, value) in guidance {
                error.headers_mut().insert(key, value);
            }
            return Err(Box::new(error));
        }
        if path == "/chat/completions"
            && !response
                .headers()
                .get(header::CONTENT_TYPE)
                .and_then(|h| h.to_str().ok())
                .is_some_and(|s| s.starts_with("text/event-stream"))
        {
            return Err(Box::new(
                Error::upstream("SubQ did not return an SSE stream").into_response(),
            ));
        }
        Ok(response)
    }
}

pub fn router(gateway: Gateway) -> Router {
    Router::new()
        .route("/v1/models", get(models))
        .route(
            "/v1/systemone",
            post(decisions).layer(DefaultBodyLimit::max(13 * 1024 * 1024)),
        )
        .route(
            "/mcp",
            post(mcp).get(|| async { StatusCode::METHOD_NOT_ALLOWED }),
        )
        .route("/v1/chat/completions", post(chat))
        .route("/v1/responses", post(responses))
        .fallback(|| async {
            Error {
                status: StatusCode::NOT_FOUND,
                message: "Unsupported API endpoint".into(),
                code: None,
            }
        })
        .layer(DefaultBodyLimit::max(64 * 1024 * 1024))
        .route_layer(middleware::from_fn_with_state(
            gateway.clone(),
            authenticated,
        ))
        .route("/healthz", get(|| async { Json(json!({"status":"ok"})) }))
        .with_state(gateway)
}

async fn authenticated(
    State(gateway): State<Gateway>,
    request: axum::extract::Request,
    next: Next,
) -> Response {
    // Agent HTTP clients do not send Origin. No browser origins are authorized.
    if request.uri().path() == "/mcp" && request.headers().contains_key(header::ORIGIN) {
        return StatusCode::FORBIDDEN.into_response();
    }
    if let Err(error) = gateway.credential(request.headers()) {
        return error.into_response();
    }
    let generation = if matches!(
        request.uri().path(),
        "/v1/chat/completions" | "/v1/responses"
    ) {
        Some(gateway.generation().await)
    } else {
        None
    };
    let Ok(permit) = gateway.slots.clone().try_acquire_owned() else {
        return Error {
            status: StatusCode::SERVICE_UNAVAILABLE,
            message: "Gateway is at capacity; retry later".into(),
            code: None,
        }
        .into_response();
    };
    let response = next.run(request).await;
    let (parts, body) = response.into_parts();
    let stream = async_stream::stream! {
        let _permit = permit;
        let _generation = generation;
        let mut data = body.into_data_stream();
        while let Some(chunk) = data.next().await { yield chunk; }
    };
    Response::from_parts(parts, Body::from_stream(stream))
}

fn payload(body: Result<Json<Value>, JsonRejection>) -> Result<Value, Error> {
    let value = body
        .map_err(|e| Error {
            status: e.status(),
            message: "Expected a JSON request within the 64 MiB limit".into(),
            code: None,
        })?
        .0;
    if !value.is_object() {
        return Err(Error::bad("Expected a JSON object"));
    }
    if !value["stream"].is_null() && !value["stream"].is_boolean() {
        return Err(Error::bad("stream must be a boolean"));
    }
    Ok(value)
}
fn event(value: Value, named: bool) -> Result<Event, Infallible> {
    let mut event = Event::default();
    if named {
        event = event.event(value["type"].as_str().unwrap_or("error"));
    }
    Ok(event.data(value.to_string()))
}
fn sse<S>(stream: S, heartbeat: Event) -> Response
where
    S: futures_util::Stream<Item = Result<Event, Infallible>> + Send + 'static,
{
    let mut response = Sse::new(stream)
        .keep_alive(KeepAlive::new().event(heartbeat))
        .into_response();
    response
        .headers_mut()
        .insert("x-accel-buffering", "no".parse().unwrap());
    response
}

async fn models(State(gateway): State<Gateway>, headers: HeaderMap) -> Response {
    let response = match gateway.send(&headers, "/models", None).await {
        Ok(r) => r,
        Err(e) => return *e,
    };
    match upstream_json(response)
        .await
        .and_then(|v| crate::policy::catalog(&v))
    {
        Ok(v) => Json(v).into_response(),
        Err(e) => e.into_response(),
    }
}

async fn upstream_json(mut response: reqwest::Response) -> Result<Value, Error> {
    let mut body = Vec::new();
    loop {
        match response.chunk().await {
            Ok(Some(chunk)) if body.len() + chunk.len() <= 4 * 1024 * 1024 => {
                body.extend_from_slice(&chunk)
            }
            Ok(None) => break,
            _ => {
                return Err(Error::upstream(
                    "Invalid or oversized upstream JSON response",
                ));
            }
        }
    }
    serde_json::from_slice(&body).map_err(|_| Error::upstream("Invalid upstream JSON"))
}

async fn decisions(
    State(gateway): State<Gateway>,
    headers: HeaderMap,
    body: Result<Json<Value>, JsonRejection>,
) -> Response {
    let request = match payload(body).and_then(|mut r| {
        crate::decisions::validate(&mut r)?;
        Ok(r)
    }) {
        Ok(r) => r,
        Err(e) => return e.into_response(),
    };
    send_decision(&gateway, &headers, &request).await
}

async fn send_decision(gateway: &Gateway, headers: &HeaderMap, request: &Value) -> Response {
    match gateway.send(headers, "/systemone", Some(request)).await {
        Ok(response) => upstream_json(response).await.map(Json).into_response(),
        Err(e) => *e,
    }
}

fn rpc_error(id: Value, code: i64, message: &str) -> Response {
    Json(json!({"jsonrpc":"2.0","id":id,"error":{"code":code,"message":message}})).into_response()
}

async fn mcp(
    State(gateway): State<Gateway>,
    headers: HeaderMap,
    body: Result<Json<Value>, JsonRejection>,
) -> Response {
    let versions = ["2025-03-26", "2025-06-18", "2025-11-25"];
    if let Some(version) = headers.get("mcp-protocol-version")
        && !versions.contains(&version.to_str().unwrap_or(""))
    {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let request = match payload(body) {
        Ok(r) => r,
        Err(_) => return rpc_error(Value::Null, -32700, "Invalid JSON-RPC request"),
    };
    let id = request.get("id").cloned().unwrap_or(Value::Null);
    let method = request["method"].as_str().unwrap_or("");
    if request["jsonrpc"] != "2.0"
        || method.is_empty()
        || (!id.is_null() && !id.is_string() && !id.is_number())
    {
        return rpc_error(Value::Null, -32600, "Invalid JSON-RPC request");
    }
    if !request.as_object().unwrap().contains_key("id") {
        return if method.starts_with("notifications/") {
            StatusCode::ACCEPTED
        } else {
            StatusCode::BAD_REQUEST
        }
        .into_response();
    }
    let result = match method {
        "initialize" => {
            let requested = request["params"]["protocolVersion"].as_str().unwrap_or("");
            json!({"protocolVersion":if versions.contains(&requested) {requested} else {"2025-11-25"},"capabilities":{"tools":{"listChanged":false}},"serverInfo":{"name":"subq-proxy","version":env!("CARGO_PKG_VERSION")},"instructions":"SubQ Snap provides structured decisions, not free-form text. Use subq_decide for classification, routing, yes/no probabilities and scores."})
        }
        "ping" => json!({}),
        "tools/list" => json!({"tools":[crate::decisions::tool()]}),
        "tools/call" => {
            if request["params"]["name"] != "subq_decide" {
                return rpc_error(id, -32602, "Unknown tool");
            }
            let mut arguments = request["params"]["arguments"].clone();
            if let Err(e) = crate::decisions::validate(&mut arguments) {
                return rpc_error(id, -32602, &e.message);
            }
            let response = send_decision(&gateway, &headers, &arguments).await;
            let failed = !response.status().is_success();
            let bytes = match axum::body::to_bytes(response.into_body(), 4 * 1024 * 1024).await {
                Ok(bytes) => bytes,
                Err(_) => return rpc_error(id, -32603, "Could not read SubQ response"),
            };
            let value: Value = match serde_json::from_slice(&bytes) {
                Ok(v) => v,
                Err(_) => return rpc_error(id, -32603, "Invalid SubQ response"),
            };
            let mut result =
                json!({"content":[{"type":"text","text":value.to_string()}],"isError":failed});
            if !failed {
                result["structuredContent"] = value;
            }
            result
        }
        _ => return rpc_error(id, -32601, "Method not found"),
    };
    Json(json!({"jsonrpc":"2.0","id":id,"result":result})).into_response()
}

async fn chat(
    State(gateway): State<Gateway>,
    headers: HeaderMap,
    body: Result<Json<Value>, JsonRejection>,
) -> Response {
    let mut request = match payload(body) {
        Ok(r) => r,
        Err(e) => return e.into_response(),
    };
    let streaming = request["stream"] == true;
    let include_usage = request["stream_options"]["include_usage"] == true;
    if let Err(e) = protocol::normalize_chat(&mut request) {
        return e.into_response();
    }
    let upstream = match gateway
        .send(&headers, "/chat/completions", Some(&request))
        .await
    {
        Ok(r) => r,
        Err(e) => return *e,
    };
    let source = stream::chunks(upstream);
    if streaming {
        let events = async_stream::stream! {
            futures_util::pin_mut!(source);
            let mut completion = Completion::default();
            while let Some(chunk) = source.next().await {
                let chunk = match chunk { Ok(chunk)=>chunk, Err(error)=> { yield event(error.json(), false); return; } };
                if let Err(error) = completion.push(&chunk) { yield event(error.json(), false); return; }
                if include_usage || chunk["choices"].as_array().is_some_and(|c| !c.is_empty()) { yield event(chunk,false); }
            }
            if let Err(error) = completion.validate() { yield event(error.json(),false); return; }
            yield Ok(Event::default().data("[DONE]"));
        };
        return sse(events, Event::DEFAULT_KEEP_ALIVE);
    }
    futures_util::pin_mut!(source);
    let mut completion = Completion::default();
    while let Some(chunk) = source.next().await {
        match chunk.and_then(|chunk| completion.push(&chunk)) {
            Ok(()) => (),
            Err(error) => return error.into_response(),
        }
    }
    match completion.chat() {
        Ok(value) => Json(value).into_response(),
        Err(error) => error.into_response(),
    }
}

async fn responses(
    State(gateway): State<Gateway>,
    headers: HeaderMap,
    body: Result<Json<Value>, JsonRejection>,
) -> Response {
    let request = match payload(body) {
        Ok(r) => r,
        Err(e) => return e.into_response(),
    };
    let streaming = request["stream"] == true;
    let (chat, custom) = match protocol::responses_to_chat(&request) {
        Ok(r) => r,
        Err(e) => return e.into_response(),
    };
    let upstream = match gateway
        .send(&headers, "/chat/completions", Some(&chat))
        .await
    {
        Ok(r) => r,
        Err(e) => return *e,
    };
    let source = stream::chunks(upstream);
    let mut responses = Responses::new(request, custom);
    if streaming {
        let events = async_stream::stream! {
            for start in responses.start() { yield event(start,true); }
            futures_util::pin_mut!(source);
            while let Some(chunk) = source.next().await {
                match chunk.and_then(|chunk| responses.push(&chunk)) {
                    Ok(events)=>for e in events { yield event(e,true); },
                    Err(error)=> { yield event(responses.failed(&error),true); return; }
                }
            }
            match responses.finish() {
                Ok((_,events))=>for e in events { yield event(e,true); },
                Err(error)=>yield event(responses.failed(&error),true),
            }
        };
        // Codex measures idleness between parsed SSE data events.
        let heartbeat = Event::default().event("ping").data(r#"{"type":"ping"}"#);
        return sse(events, heartbeat);
    }
    futures_util::pin_mut!(source);
    while let Some(chunk) = source.next().await {
        if let Err(error) = chunk.and_then(|chunk| responses.push(&chunk)) {
            return error.into_response();
        }
    }
    match responses.finish() {
        Ok((value, _)) => Json(value).into_response(),
        Err(error) => error.into_response(),
    }
}
