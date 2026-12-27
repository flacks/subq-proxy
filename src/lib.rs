pub mod decisions;
mod policy;
pub mod protocol;
pub mod server;
pub mod stream;

use axum::{
    Json,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde_json::{Value, json};

#[derive(Debug)]
pub struct Error {
    pub status: StatusCode,
    pub message: String,
    pub code: Option<String>,
}
impl Error {
    pub fn bad(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            message: message.into(),
            code: None,
        }
    }
    pub fn upstream(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::BAD_GATEWAY,
            message: message.into(),
            code: None,
        }
    }
    pub fn upstream_timeout(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::GATEWAY_TIMEOUT,
            message: message.into(),
            code: None,
        }
    }
    pub fn json(&self) -> Value {
        json!({"error":{"message":self.message,"type":if self.status.is_client_error() {"invalid_request_error"} else {"api_error"},"code":self.code.as_deref().map(Value::from).unwrap_or_else(|| Value::from(self.status.as_u16()))}})
    }
}
impl IntoResponse for Error {
    fn into_response(self) -> Response {
        (self.status, Json(self.json())).into_response()
    }
}
