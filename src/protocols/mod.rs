// Protocol definitions and validation for various LLM APIs
// This module provides a structured approach to handling different API protocols

pub mod spec;
pub mod validation;
pub mod worker_spec;

pub(crate) fn is_anthropic_path(path: &str) -> bool {
    matches!(path, "/v1/messages" | "/v1/messages/count_tokens") || path.starts_with("/anthropic/")
}

/// Format errors owned by the router; upstream response bodies remain untouched.
pub(crate) fn error_response(
    path: &str,
    status: axum::http::StatusCode,
    message: impl Into<String>,
) -> axum::response::Response {
    use axum::{http::StatusCode, response::IntoResponse, Json};
    use serde_json::json;

    let anthropic = is_anthropic_path(path);
    let error_type = match status {
        StatusCode::UNAUTHORIZED => "authentication_error",
        StatusCode::FORBIDDEN => "permission_error",
        StatusCode::NOT_FOUND => "not_found_error",
        StatusCode::PAYLOAD_TOO_LARGE => "request_too_large",
        StatusCode::TOO_MANY_REQUESTS => "rate_limit_error",
        _ if status.is_client_error() => "invalid_request_error",
        _ if anthropic => "api_error",
        _ => "server_error",
    };
    let mut body = json!({"error": {"type": error_type, "message": message.into()}});
    if anthropic {
        body["type"] = json!("error");
    }
    (status, Json(body)).into_response()
}
