use crate::Error;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Default)]
pub struct ToolMap {
    custom: BTreeSet<String>,
    names: BTreeMap<String, (String, Option<String>)>,
}
impl ToolMap {
    pub fn contains(&self, name: &str) -> bool {
        self.custom.contains(name)
    }
    pub fn restore(&self, item: &mut Value, wire_name: &str) {
        if let Some((name, namespace)) = self.names.get(wire_name) {
            item["name"] = json!(name);
            if let Some(namespace) = namespace {
                item["namespace"] = json!(namespace);
            }
        }
    }
}

fn tool_name(name: &str, namespace: Option<&str>) -> String {
    match namespace {
        Some(ns) => format!("ns{}_{}_{}", ns.len(), ns, name),
        None => name.to_owned(),
    }
}

fn flatten_tools(
    tools: &[Value],
    namespace: Option<&str>,
    map: &mut ToolMap,
    output: &mut Vec<Value>,
) -> Result<(), Error> {
    for tool in tools {
        let name = required_str(tool, "name").map_err(|_| {
            Error::bad("Only named function/custom tools are supported; disable built-in tools")
        })?;
        if tool["type"] == "namespace" && namespace.is_none() {
            flatten_tools(
                tool["tools"]
                    .as_array()
                    .ok_or_else(|| Error::bad("Namespace tools must be an array"))?,
                Some(name),
                map,
                output,
            )?;
            continue;
        }
        let wire_name = tool_name(name, namespace);
        if map
            .names
            .insert(
                wire_name.clone(),
                (name.to_owned(), namespace.map(str::to_owned)),
            )
            .is_some()
        {
            return Err(Error::bad("Duplicate or colliding tool names"));
        }
        let mut function = match tool["type"].as_str() {
            Some("function") => {
                let mut function = json!({"name":name,"parameters":tool["parameters"]});
                for field in ["description", "strict"] {
                    if !tool[field].is_null() {
                        function[field] = tool[field].clone();
                    }
                }
                function
            }
            Some("custom") => {
                map.custom.insert(wire_name.clone());
                let mut description = tool["description"].as_str().unwrap_or("").to_owned();
                description.push_str("\nReturn the exact tool input as the input string. Preserve whitespace and newlines.");
                if let Some(grammar) = tool["format"]["definition"].as_str() {
                    description.push_str("\nTool input grammar:\n");
                    description.push_str(grammar);
                }
                json!({"name":name,"description":description,"parameters":{"type":"object","properties":{"input":{"type":"string"}},"required":["input"],"additionalProperties":false}})
            }
            _ => {
                return Err(Error::bad(
                    "Only function/custom tools and their namespaces are supported; disable built-in tools",
                ));
            }
        };
        function["name"] = json!(wire_name);
        output.push(json!({"type":"function","function":function}));
    }
    Ok(())
}

fn text_content(value: &Value) -> Result<String, Error> {
    if let Some(s) = value.as_str() {
        return Ok(s.to_owned());
    }
    let parts = value
        .as_array()
        .ok_or_else(|| Error::bad("Expected text or text content parts"))?;
    let mut text = String::new();
    for part in parts {
        match part["type"].as_str() {
            Some("input_text" | "output_text" | "text") => text.push_str(
                part["text"]
                    .as_str()
                    .ok_or_else(|| Error::bad("Expected text content"))?,
            ),
            _ => return Err(Error::bad("Only text content is supported by this gateway")),
        }
    }
    Ok(text)
}

pub fn required_str<'a>(value: &'a Value, key: &str) -> Result<&'a str, Error> {
    value[key]
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| Error::bad(format!("Expected nonempty {key}")))
}

/// Stateless Responses input is replayed as Chat Completions history. No IDs are
/// resolved locally and no conversation content is retained between requests.
pub fn responses_to_chat(request: &Value) -> Result<(Value, ToolMap), Error> {
    let mut chat = crate::policy::generation(request, true)?;
    let mut messages = vec![];
    if !request["instructions"].is_null() {
        messages.push(json!({"role":"system", "content":text_content(&request["instructions"])?}));
    }
    if let Some(text) = request["input"].as_str() {
        messages.push(json!({"role":"user", "content":text}));
    } else {
        let items = request["input"]
            .as_array()
            .ok_or_else(|| Error::bad("input must be a string or array"))?;
        for item in items {
            match item["type"].as_str().unwrap_or("message") {
                "message" => {
                    let role = required_str(item, "role")?;
                    if !["developer", "system", "user", "assistant"].contains(&role) {
                        return Err(Error::bad("Unsupported input message role"));
                    }
                    messages.push(json!({"role":if role == "developer" {"system"} else {role}, "content":text_content(&item["content"])?}));
                }
                "function_call" | "custom_tool_call" => {
                    let arguments = if item["type"] == "custom_tool_call" {
                        json!({"input":required_str(item, "input")?}).to_string()
                    } else {
                        required_str(item, "arguments")?.to_owned()
                    };
                    let call = json!({"id":required_str(item,"call_id")?, "type":"function", "function":{"name":tool_name(required_str(item,"name")?,item["namespace"].as_str()), "arguments":arguments}});
                    if let Some(calls) = messages
                        .last_mut()
                        .and_then(|m| m.get_mut("tool_calls"))
                        .and_then(Value::as_array_mut)
                    {
                        calls.push(call);
                    } else {
                        messages
                            .push(json!({"role":"assistant","content":null,"tool_calls":[call]}));
                    }
                }
                "function_call_output" | "custom_tool_call_output" => {
                    messages.push(json!({"role":"tool","tool_call_id":required_str(item,"call_id")?,"content":text_content(&item["output"])?}));
                }
                // This gateway emits no reasoning items. Encrypted reasoning from
                // a different provider cannot be meaningfully replayed to SubQ.
                _ => return Err(Error::bad("Unsupported Responses input item type")),
            }
        }
    }
    if messages.is_empty() {
        return Err(Error::bad("input must contain at least one message"));
    }
    chat["messages"] = Value::Array(messages);
    let mut custom = ToolMap::default();
    if !request["tools"].is_null() {
        let mut tools = vec![];
        flatten_tools(
            request["tools"]
                .as_array()
                .ok_or_else(|| Error::bad("tools must be an array"))?,
            None,
            &mut custom,
            &mut tools,
        )?;
        chat["tools"] = json!(tools);
    }
    if !request["tool_choice"].is_null() {
        let choice = &request["tool_choice"];
        chat["tool_choice"] = if choice.is_string() {
            choice.clone()
        } else if [Some("function"), Some("custom")].contains(&choice["type"].as_str()) {
            json!({"type":"function","function":{"name":tool_name(required_str(choice,"name")?,choice["namespace"].as_str())}})
        } else {
            return Err(Error::bad("Unsupported tool_choice"));
        };
    }
    Ok((chat, custom))
}

pub fn normalize_chat(request: &mut Value) -> Result<(), Error> {
    let fields = crate::policy::generation(request, false)?;
    let messages = request["messages"]
        .as_array_mut()
        .filter(|m| !m.is_empty())
        .ok_or_else(|| Error::bad("messages must be a nonempty array"))?;
    for message in messages {
        if message["role"] == "developer" {
            message["role"] = json!("system");
        }
        if !message["content"].is_null() {
            message["content"] = json!(text_content(&message["content"])?);
        }
        message
            .as_object_mut()
            .ok_or_else(|| Error::bad("Invalid message"))?
            .remove("reasoning_content");
    }
    let object = request.as_object_mut().unwrap();
    object.remove("max_completion_tokens");
    object.remove("n");
    object.extend(fields.as_object().unwrap().clone());
    Ok(())
}
