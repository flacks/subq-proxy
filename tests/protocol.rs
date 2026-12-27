use serde_json::{Value, json};
use subq_proxy::{protocol::responses_to_chat, stream::Completion};

#[test]
fn namespaced_tools_keep_identity_in_both_directions() {
    let request = json!({"model":"subq-savant-1.5","input":"Read",
        "tools":[{"type":"namespace","name":"files","tools":[{"type":"function","name":"read","parameters":{"type":"object"}}]},
                 {"type":"namespace","name":"database","tools":[{"type":"function","name":"read","parameters":{"type":"object"}}]}]});
    let (chat, map) = responses_to_chat(&request).unwrap();
    let first = chat["tools"][0]["function"]["name"].clone();
    assert_ne!(first, chat["tools"][1]["function"]["name"]);
    let mut output = subq_proxy::stream::Responses::new(request.clone(), map);
    output.push(&json!({"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"c","function":{"name":first,"arguments":"{}"}}]},"finish_reason":"tool_calls"}]})).unwrap();
    let (response, _) = output.finish().unwrap();
    assert_eq!(response["output"][0]["name"], "read");
    assert_eq!(response["output"][0]["namespace"], "files");
    let mut replay = request;
    replay["input"] = response["output"].clone();
    let (chat, _) = responses_to_chat(&replay).unwrap();
    assert_eq!(
        chat["messages"][0]["tool_calls"][0]["function"]["name"],
        first
    );
}

#[test]
fn codex_history_preserves_instructions_parallel_calls_and_results() {
    let input = json!({"model":"subq-savant-1.5", "instructions":"Be precise.", "store":false,
        "reasoning":{"effort":"high","summary":"auto"},
        "input":[
            {"role":"developer","content":[{"type":"input_text","text":"Use tools."}]},
            {"role":"user","content":[{"type":"input_text","text":"Read both."}]},
            {"type":"function_call","call_id":"call_a","name":"read","arguments":"{\"file\":\"a\"}"},
            {"type":"function_call","call_id":"call_b","name":"read","arguments":"{\"file\":\"b\"}"},
            {"type":"function_call_output","call_id":"call_a","output":"AAA"},
            {"type":"function_call_output","call_id":"call_b","output":"BBB"}
        ], "tools":[{"type":"function","name":"read","parameters":{"type":"object"}}]});
    let (chat, _) = responses_to_chat(&input).unwrap();
    assert_eq!(
        chat["messages"][0],
        json!({"role":"system","content":"Be precise."})
    );
    assert_eq!(chat["messages"][1]["role"], "system");
    assert_eq!(
        chat["messages"][3]["tool_calls"].as_array().unwrap().len(),
        2
    );
    assert_eq!(chat["messages"][4]["tool_call_id"], "call_a");
    assert_eq!(chat["messages"][5]["content"], "BBB");
    assert_eq!(chat["tools"][0]["function"]["name"], "read");
    assert_eq!(chat["reasoning_effort"], "high");
    assert_eq!(chat["store"], false);
}

#[test]
fn custom_tools_round_trip_as_single_string_argument() {
    let (chat, custom) = responses_to_chat(&json!({"model":"subq-savant-1.5",
        "input":[{"type":"custom_tool_call","call_id":"c","name":"apply_patch","input":"*** Begin Patch"},
                 {"type":"custom_tool_call_output","call_id":"c","output":"ok"}],
        "tools":[{"type":"custom","name":"apply_patch","description":"Patch files", "format":{"type":"grammar","definition":"start: /.+/","syntax":"lark"}}]
    })).unwrap();
    assert!(custom.contains("apply_patch"));
    let args: Value = serde_json::from_str(
        chat["messages"][0]["tool_calls"][0]["function"]["arguments"]
            .as_str()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(args["input"], "*** Begin Patch");
    assert_eq!(
        chat["tools"][0]["function"]["parameters"]["required"],
        json!(["input"])
    );
}

#[test]
fn rejects_stateful_and_unsupported_inputs_instead_of_losing_context() {
    for extra in [
        json!({"previous_response_id":"resp_x"}),
        json!({"conversation":"conv_x"}),
        json!({"background":true}),
        json!({"store":true}),
        json!({"input":[{"role":"user","content":[{"type":"input_image","image_url":"https://example.org/i"}]}]}),
        json!({"tools":[{"type":"web_search"}]}),
    ] {
        let mut request = json!({"model":"subq-savant-1.5","input":"hi"});
        request
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        assert!(responses_to_chat(&request).is_err(), "accepted {request}");
    }
}

#[test]
fn accumulates_fragmented_parallel_tools_and_usage() {
    let mut completion = Completion::default();
    for chunk in [
        json!({"id":"chatcmpl-x","model":"subq-savant-1.5","created":123,"choices":[{"index":0,"delta":{"role":"assistant","tool_calls":[{"index":0,"id":"a","type":"function","function":{"name":"read","arguments":"{\"f\":"}},{"index":1,"id":"b","type":"function","function":{"name":"read","arguments":"{"}}]},"finish_reason":null}]}),
        json!({"choices":[{"index":0,"delta":{"tool_calls":[{"index":1,"function":{"arguments":"\"f\":2}"}},{"index":0,"function":{"arguments":"1}"}}]},"finish_reason":"tool_calls"}]}),
        json!({"choices":[],"usage":{"prompt_tokens":12,"completion_tokens":6,"total_tokens":18}}),
    ] {
        completion.push(&chunk).unwrap();
    }
    let response = completion.chat().unwrap();
    assert_eq!(
        response["choices"][0]["message"]["tool_calls"][0]["function"]["arguments"],
        "{\"f\":1}"
    );
    assert_eq!(
        response["choices"][0]["message"]["tool_calls"][1]["id"],
        "b"
    );
    assert_eq!(response["usage"]["total_tokens"], 18);
}

#[test]
fn missing_finish_or_tool_payload_is_an_error() {
    let mut c = Completion::default();
    c.push(&json!({"choices":[{"index":0,"delta":{"content":"partial"},"finish_reason":null}]}))
        .unwrap();
    assert!(c.chat().is_err());
    c.push(&json!({"choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}))
        .unwrap();
    assert!(c.chat().is_err());
}

#[test]
fn chat_fields_preserve_explicit_storage_and_force_upstream_streaming() {
    let original = json!({"model":"subq-savant-1.5","messages":[{"role":"developer","content":"hi"}],
        "n":1,"max_completion_tokens":12,"store":true,"stream":false});
    let mut request = original.clone();
    subq_proxy::protocol::normalize_chat(&mut request).unwrap();
    assert_eq!(
        request,
        json!({"model":"subq-savant-1.5","messages":[{"role":"system","content":"hi"}],
        "max_tokens":12,"store":true,"stream":true,"stream_options":{"include_usage":true}})
    );
    for (field, invalid) in [
        ("n", json!(2)),
        ("stream", json!(0)),
        ("store", json!("yes")),
        ("max_tokens", json!(3)),
    ] {
        let mut request = original.clone();
        request[field] = invalid;
        assert!(subq_proxy::protocol::normalize_chat(&mut request).is_err());
    }
}

#[test]
fn responses_preserve_nested_format_across_ffi_buffer_resize() {
    let schema = json!({"name":"report","strict":true,
          "schema":{"type":"object","properties":{"summary":{"type":"string","description":"é😀".repeat(700)}}}});
    let mut format = schema.clone();
    format["type"] = json!("json_schema");
    let req = json!({"model":"subq-savant-1.5","input":"hi","text":{"format":format},
        "max_output_tokens":123,"temperature":0.75, "metadata":{"id":"abc"}});
    let (chat, _) = responses_to_chat(&req).unwrap();
    assert_eq!(
        chat["response_format"],
        json!({"type":"json_schema","json_schema":schema})
    );
    assert_eq!(chat["max_tokens"], 123);
    assert_eq!(chat["stream_options"]["include_usage"], true);
    assert_eq!(chat["metadata"], req["metadata"]);
    assert_eq!(chat["temperature"], req["temperature"]);
    let mut rejected = req;
    rejected["text"]["format"]["type"] = json!("unsupported");
    assert!(responses_to_chat(&rejected).is_err());
}

#[test]
fn independent_requests_on_multiple_host_threads() {
    let jobs: Vec<_> = (0..4)
        .map(|job| {
            std::thread::spawn(move || {
                for i in 0..32 {
                    let metadata = json!({"job":job,"index":i});
                    let (chat, _) = responses_to_chat(&json!({
                        "model":"subq-savant-1.5","input":"text","metadata":metadata
                    }))
                    .unwrap();
                    assert_eq!(chat["metadata"], metadata);
                }
            })
        })
        .collect();
    for job in jobs {
        job.join().unwrap();
    }
}
