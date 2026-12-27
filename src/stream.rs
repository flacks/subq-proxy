use crate::{Error, protocol::ToolMap};
use axum::http::StatusCode;
use futures_util::{Stream, StreamExt};
use serde_json::{Value, json};
use std::{collections::BTreeMap, time::Instant};
use uuid::Uuid;

const MAX_OUTPUT: usize = 32 * 1024 * 1024;
const MAX_EVENT: usize = 4 * 1024 * 1024;

/// Decode SSE by bytes, retaining split UTF-8 and CRLF until a complete line.
/// Bound both an individual event and the entire response, including comments.
pub fn chunks(response: reqwest::Response) -> impl Stream<Item = Result<Value, Error>> + Send {
    async_stream::try_stream! {
        let mut bytes = response.bytes_stream();
        let mut line = Vec::new();
        let mut data = String::new();
        let mut total = 0;
        while let Some(chunk) = bytes.next().await {
            let chunk = chunk.map_err(|error| {
                if error.is_timeout() {
                    Error::upstream_timeout("Timed out reading the SubQ stream")
                } else {
                    Error::upstream("Upstream stream interrupted")
                }
            })?;
            total += chunk.len();
            if total > MAX_OUTPUT { Err(Error::upstream("Upstream response exceeds size limit"))?; }
            for byte in chunk {
                if byte != b'\n' {
                    line.push(byte);
                    if line.len() + data.len() > MAX_EVENT { Err(Error::upstream("Upstream SSE event exceeds size limit"))?; }
                    continue;
                }
                if line.last() == Some(&b'\r') { line.pop(); }
                let text = std::str::from_utf8(&line).map_err(|_| Error::upstream("Invalid upstream UTF-8"))?;
                if text.is_empty() && !data.is_empty() {
                    let payload = data.trim_end_matches('\n');
                    if payload == "[DONE]" { return; }
                    let value: Value = serde_json::from_str(payload).map_err(|_| Error::upstream("Invalid upstream SSE JSON"))?;
                    if !value["error"].is_null() { Err(Error::upstream("SubQ returned an error during generation"))?; }
                    yield value;
                    data.clear();
                } else if let Some(value) = text.strip_prefix("data:") {
                    data.push_str(value.strip_prefix(' ').unwrap_or(value)); data.push('\n');
                }
                line.clear();
            }
        }
        Err(Error::upstream("Upstream stream ended without [DONE]"))?;
    }
}

#[derive(Default, Debug)]
struct Tool {
    id: String,
    name: String,
    arguments: String,
}

#[derive(Default, Debug)]
pub struct Completion {
    id: String,
    pub model: String,
    created: u64,
    pub text: String,
    tools: BTreeMap<u64, Tool>,
    pub finish: Option<String>,
    usage: Value,
}

fn append(target: &mut String, value: &Value) {
    if let Some(s) = value.as_str() {
        target.push_str(s);
    }
}

impl Completion {
    pub fn push(&mut self, chunk: &Value) -> Result<(), Error> {
        if let Some(id) = chunk["id"].as_str() {
            self.id = id.to_owned();
        }
        if let Some(model) = chunk["model"].as_str() {
            self.model = model.to_owned();
        }
        if let Some(created) = chunk["created"].as_u64() {
            self.created = created;
        }
        if chunk["usage"].is_object() {
            self.usage = chunk["usage"].clone();
        }
        let choices = chunk["choices"]
            .as_array()
            .ok_or_else(|| Error::upstream("Upstream chunk missing choices"))?;
        for choice in choices {
            if choice["index"] != 0 {
                return Err(Error::upstream("Unexpected upstream choice index"));
            }
            let delta = &choice["delta"];
            if self.finish.is_some()
                && (delta["content"].as_str().is_some_and(|s| !s.is_empty())
                    || delta["tool_calls"].is_array())
            {
                return Err(Error::upstream("Upstream content after finish"));
            }
            append(&mut self.text, &delta["content"]);
            if !delta["refusal"].is_null() {
                return Err(Error::upstream(
                    "Upstream returned an unsupported refusal payload",
                ));
            }
            if let Some(calls) = delta["tool_calls"].as_array() {
                for call in calls {
                    let index = call["index"]
                        .as_u64()
                        .filter(|i| *i < 1024)
                        .ok_or_else(|| Error::upstream("Invalid tool index"))?;
                    let tool = self.tools.entry(index).or_default();
                    append(&mut tool.id, &call["id"]);
                    append(&mut tool.name, &call["function"]["name"]);
                    append(&mut tool.arguments, &call["function"]["arguments"]);
                }
            }
            if let Some(finish) = choice["finish_reason"].as_str() {
                self.finish = Some(finish.to_owned());
            }
        }
        Ok(())
    }

    pub fn validate(&self) -> Result<(), Error> {
        match self.finish.as_deref() {
            Some("stop" | "length" | "content_filter") => (),
            Some("tool_calls") if !self.tools.is_empty() => (),
            _ => {
                return Err(Error::upstream(
                    "Missing or invalid upstream finish/tool payload",
                ));
            }
        }
        for tool in self.tools.values() {
            if tool.id.is_empty() || tool.name.is_empty() {
                return Err(Error::upstream("Incomplete upstream tool call"));
            }
            // Truncated arguments must never be presented as executable tools.
            if serde_json::from_str::<Value>(&tool.arguments).is_err() {
                return Err(Error::upstream(
                    "Invalid or truncated upstream tool arguments",
                ));
            }
        }
        Ok(())
    }

    pub fn chat(&self) -> Result<Value, Error> {
        self.validate()?;
        let mut message = json!({"role":"assistant","content":if self.text.is_empty() {Value::Null} else {json!(self.text)}});
        if !self.tools.is_empty() {
            message["tool_calls"] = json!(self.tools.values().map(|t| json!({"id":t.id,"type":"function","function":{"name":t.name,"arguments":t.arguments}})).collect::<Vec<_>>());
        }
        Ok(
            json!({"id":self.id,"object":"chat.completion","created":self.created,"model":self.model,"choices":[{"index":0,"message":message,"finish_reason":self.finish}],"usage":self.usage}),
        )
    }

    fn output(&self, custom: &ToolMap, message_id: &str) -> Result<Vec<Value>, Error> {
        self.validate()?;
        let mut output = vec![];
        if !self.text.is_empty() {
            output.push(json!({"id":message_id,"type":"message","status":"completed","role":"assistant","content":[{"type":"output_text","text":self.text,"annotations":[],"logprobs":[]}]}));
        }
        for tool in self.tools.values() {
            let mut item = json!({"id":format!("fc_{}",Uuid::new_v4().simple()),"type":"function_call","status":"completed","call_id":tool.id,"name":tool.name,"arguments":tool.arguments});
            if custom.contains(&tool.name) {
                let args: Value = serde_json::from_str(&tool.arguments)
                    .map_err(|_| Error::upstream("Invalid custom tool arguments"))?;
                let input = args["input"].as_str().ok_or_else(|| {
                    Error::upstream("Custom tool arguments must contain input text")
                })?;
                item["type"] = json!("custom_tool_call");
                item["input"] = json!(input);
                item.as_object_mut().unwrap().remove("arguments");
            }
            custom.restore(&mut item, &tool.name);
            output.push(item);
        }
        Ok(output)
    }
}

/// Response IDs live only for the duration of this request. Full output items
/// are returned in completed events so clients can replay history statelessly.
pub struct Responses {
    id: String,
    message_id: String,
    started_at: Instant,
    sequence: u64,
    text_started: bool,
    request: Value,
    custom: ToolMap,
    pub completion: Completion,
}

impl Responses {
    pub fn new(request: Value, custom: ToolMap) -> Self {
        Self {
            id: format!("resp_{}", Uuid::new_v4().simple()),
            message_id: format!("msg_{}", Uuid::new_v4().simple()),
            started_at: Instant::now(),
            sequence: 0,
            text_started: false,
            request,
            custom,
            completion: Completion {
                created: std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs(),
                ..Completion::default()
            },
        }
    }
    fn event(&mut self, kind: &str, mut value: Value) -> Value {
        value["type"] = json!(kind);
        value["sequence_number"] = json!(self.sequence);
        self.sequence += 1;
        value
    }
    fn response(&self, status: &str, output: Vec<Value>) -> Value {
        let usage = &self.completion.usage;
        json!({"id":self.id,"object":"response","created_at":self.completion.created,"status":status,"model":self.request["model"],"output":output,"store":false,"error":null,
            "incomplete_details":if status == "incomplete" {json!({"reason":if self.completion.finish.as_deref()==Some("length") {"max_output_tokens"} else {"content_filter"}})} else {Value::Null},
            "usage":if usage.is_null() {Value::Null} else {json!({"input_tokens":usage["prompt_tokens"],"output_tokens":usage["completion_tokens"],"total_tokens":usage["total_tokens"],"input_tokens_details":{"cached_tokens":usage["prompt_tokens_details"]["cached_tokens"].as_u64().unwrap_or(0)},"output_tokens_details":{"reasoning_tokens":usage["completion_tokens_details"]["reasoning_tokens"].as_u64().unwrap_or(0)}})},
            "parallel_tool_calls":self.request["parallel_tool_calls"].as_bool().unwrap_or(true),"tools":self.request["tools"].as_array().cloned().unwrap_or_default(),"tool_choice":self.request.get("tool_choice").cloned().unwrap_or(json!("auto")),"metadata":self.request.get("metadata").cloned().unwrap_or(json!({}))})
    }
    pub fn start(&mut self) -> Vec<Value> {
        vec![
            self.event(
                "response.created",
                json!({"response":self.response("in_progress", vec![])}),
            ),
            self.event(
                "response.in_progress",
                json!({"response":self.response("in_progress",vec![])}),
            ),
        ]
    }
    pub fn push(&mut self, chunk: &Value) -> Result<Vec<Value>, Error> {
        self.completion.push(chunk)?;
        let mut events = vec![];
        if let Some(text) = chunk["choices"][0]["delta"]["content"]
            .as_str()
            .filter(|s| !s.is_empty())
        {
            if !self.text_started {
                events.push(self.event("response.output_item.added", json!({"output_index":0,"item":{"id":self.message_id,"type":"message","role":"assistant","status":"in_progress","content":[]}})));
                events.push(self.event("response.content_part.added", json!({"item_id":self.message_id,"output_index":0,"content_index":0,"part":{"type":"output_text","text":"","annotations":[],"logprobs":[]}})));
                self.text_started = true;
            }
            events.push(self.event("response.output_text.delta", json!({"item_id":self.message_id,"output_index":0,"content_index":0,"delta":text,"logprobs":[]})));
        }
        Ok(events)
    }
    pub fn finish(&mut self) -> Result<(Value, Vec<Value>), Error> {
        let output = self.completion.output(&self.custom, &self.message_id)?;
        let mut events = vec![];
        for (index, item) in output.iter().enumerate() {
            if item["type"] == "message" {
                events.push(self.event("response.output_text.done", json!({"item_id":item["id"],"output_index":index,"content_index":0,"text":self.completion.text,"logprobs":[]})));
                events.push(self.event("response.content_part.done", json!({"item_id":item["id"],"output_index":index,"content_index":0,"part":item["content"][0]})));
            } else {
                let is_custom = item["type"] == "custom_tool_call";
                let field = if is_custom { "input" } else { "arguments" };
                let kind = if is_custom {
                    "response.custom_tool_call_input"
                } else {
                    "response.function_call_arguments"
                };
                let mut added = item.clone();
                added["status"] = json!("in_progress");
                added[field] = json!("");
                events.push(self.event(
                    "response.output_item.added",
                    json!({"output_index":index,"item":added}),
                ));
                events.push(self.event(
                    &format!("{kind}.delta"),
                    json!({"item_id":item["id"],"output_index":index,"delta":item[field]}),
                ));
                let mut done = json!({"item_id":item["id"],"output_index":index});
                done[field] = item[field].clone();
                events.push(self.event(&format!("{kind}.done"), done));
            }
            events.push(self.event(
                "response.output_item.done",
                json!({"output_index":index,"item":item}),
            ));
        }
        let status = if matches!(
            self.completion.finish.as_deref(),
            Some("length" | "content_filter")
        ) {
            "incomplete"
        } else {
            "completed"
        };
        let response = self.response(status, output);
        events.push(self.event(&format!("response.{status}"), json!({"response":response})));
        Ok((response, events))
    }
    pub fn failed(&mut self, error: &Error) -> Value {
        let code = if error.status == StatusCode::GATEWAY_TIMEOUT {
            "upstream_timeout"
        } else {
            "upstream_error"
        };
        eprintln!(
            "subq-proxy Responses stream {} failed after {} ms ({}): {}",
            self.id,
            self.started_at.elapsed().as_millis(),
            error.status.as_u16(),
            error.message
        );
        let mut response = self.response("failed", vec![]);
        response["error"] = json!({"type":"api_error","code":code,"message":error.message});
        self.event("response.failed", json!({"response":response}))
    }
}
