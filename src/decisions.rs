use crate::Error;
use serde_json::{Value, json};

pub fn validate(request: &mut Value) -> Result<(), Error> {
    if !request.is_object() {
        return Err(Error::bad("Expected a decision object"));
    }
    let fields = crate::policy::decision(request)?;
    request["model"] = fields["model"].clone();
    Ok(())
}

pub fn tool() -> Value {
    json!({"name":"subq_decide","description":"Ask SubQ Snap for fast structured decisions about text, JSON state, or images. Returns yes/no probabilities (noul), a choice with option probabilities, or a weighted score. This is not a text-generation model. Questions require instructions and type-specific criteria. State and images are sent to SubQ's external API.",
        "inputSchema":{"type":"object","properties":{
            "state":{"description":"Text, object or array to evaluate.","anyOf":[{"type":"string"},{"type":"object","additionalProperties":true},{"type":"array","items":{}}]},
            "questions":{"type":"object","minProperties":1,"additionalProperties":{"type":"object","properties":{"type":{"type":"string","enum":["noul","choice","score"]},"instructions":{"type":"string"},"criteria":{"description":"noul: optional object with true/false descriptions; choice: object of 2–255 named options; score: array of 2–10 ordered level descriptions.","anyOf":[{"type":"object","additionalProperties":true},{"type":"array","items":{}}]}},"required":["type","instructions"],"additionalProperties":false}},
            "images":{"type":"array","maxItems":4,"items":{"type":"object","properties":{"mediaType":{"type":"string","enum":["image/png","image/jpeg","image/webp"]},"base64":{"type":"string"}},"required":["mediaType","base64"],"additionalProperties":false}}
        },"required":["state","questions"],"additionalProperties":false},
        "annotations":{"readOnlyHint":true,"destructiveHint":false,"idempotentHint":false,"openWorldHint":true}})
}
