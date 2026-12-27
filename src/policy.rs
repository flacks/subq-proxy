//! Typed boundary to policy/routing.blood. Large transcripts, tool schemas,
//! images and all credentials stay on the transport side of this boundary.
use crate::Error;
use serde_json::{Value, json};

unsafe extern "C" {
    fn subq_apply(kind: u32, input: *const u8, len: usize, output: *mut u8, cap: usize) -> u64;
    fn blood_last_trap_code() -> i32;
}

#[repr(u32)]
#[derive(Clone, Copy)]
enum Operation {
    Chat = 1,
    Responses = 2,
    Decision = 3,
    Catalog = 4,
}

fn apply(op: Operation, input: &Value) -> Result<Value, Error> {
    let failed = || Error::upstream("Gateway policy could not process the request");
    let bytes = serde_json::to_vec(input).map_err(|_| failed())?;
    const LIMIT: usize = 4 * 1024 * 1024;
    if bytes.len() > LIMIT {
        return Err(Error::bad("Request options exceed 4 MiB"));
    }
    let mut output = vec![0u8; 1024];
    loop {
        // SAFETY: these vectors are disjoint and live for this synchronous
        // call. Blood borrows the slices only until it returns. The ABI in
        // OUT_DIR/policy.h reports traps on the calling thread.
        let (size, trap) = unsafe {
            let size = subq_apply(
                op as u32,
                bytes.as_ptr(),
                bytes.len(),
                output.as_mut_ptr(),
                output.len(),
            );
            (size, blood_last_trap_code())
        };
        if trap != 0 || size == 0 || size > (LIMIT + 1024) as u64 {
            return Err(failed());
        }
        let size = size as usize;
        if size > output.len() {
            if output.len() != 1024 {
                return Err(failed());
            }
            output.resize(size, 0);
            continue;
        }
        return match serde_json::from_slice(&output[..size]) {
            Ok(value @ Value::Object(_)) => Ok(value),
            Ok(Value::String(reason)) => Err(Error::bad(reason)),
            _ => Err(failed()),
        };
    }
}

pub(super) fn generation(request: &Value, responses: bool) -> Result<Value, Error> {
    let mut metadata = json!({});
    let keys: &[&str] = if responses {
        &[
            "previous_response_id",
            "conversation",
            "background",
            "max_output_tokens",
            "metadata",
            "temperature",
            "top_p",
            "parallel_tool_calls",
        ]
    } else {
        &["n", "max_tokens", "max_completion_tokens"]
    };
    for key in ["model", "stream", "store"].iter().chain(keys) {
        if !request[key].is_null() {
            metadata[key] = request[key].clone();
        }
    }
    if responses {
        metadata["reasoning"] = json!({"effort": request["reasoning"]["effort"]});
        metadata["text"] = json!({"format": request["text"]["format"]});
    }
    apply(
        if responses {
            Operation::Responses
        } else {
            Operation::Chat
        },
        &metadata,
    )
}

pub(super) fn decision(request: &Value) -> Result<Value, Error> {
    let shape = match &request["state"] {
        Value::Object(_) => json!({}),
        Value::Array(_) => json!([]),
        Value::String(_) => json!(""),
        _ => Value::Null,
    };
    let fields = json!({"model":request["model"], "state":shape, "questions":request["questions"]});
    apply(Operation::Decision, &fields)
}

pub(super) fn catalog(upstream: &Value) -> Result<Value, Error> {
    apply(Operation::Catalog, upstream).map_err(|_| Error::upstream("Invalid upstream model list"))
}
