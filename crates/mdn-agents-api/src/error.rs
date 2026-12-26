use axum::{
    Json,
    http::{HeaderName, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
};
use serde_json::{Value, json};
use tracing::error;

#[derive(Debug)]
pub(crate) struct AppError {
    pub(crate) status: StatusCode,
    pub(crate) message: String,
    pub(crate) execution_outcome_known: bool,
    pub(crate) execution_retry_safe: bool,
    pub(crate) error_code: Option<String>,
    pub(crate) retry_after_ms: Option<u64>,
    pub(crate) structured_details: Option<Value>,
}

impl AppError {
    pub(crate) fn from_status(status: StatusCode, message: impl Into<String>) -> Self {
        Self {
            status,
            message: message.into(),
            execution_outcome_known: false,
            execution_retry_safe: false,
            error_code: None,
            retry_after_ms: None,
            structured_details: None,
        }
    }

    pub(crate) fn unauthorized(message: impl Into<String>) -> Self {
        Self::from_status(StatusCode::UNAUTHORIZED, message)
    }

    pub(crate) fn not_found(message: impl Into<String>) -> Self {
        Self::from_status(StatusCode::NOT_FOUND, message)
    }

    pub(crate) fn bad_request(message: impl Into<String>) -> Self {
        Self::from_status(StatusCode::BAD_REQUEST, message)
    }

    pub(crate) fn conflict(message: impl Into<String>) -> Self {
        Self::from_status(StatusCode::CONFLICT, message)
    }

    pub(crate) fn precondition_failed(message: impl Into<String>) -> Self {
        Self::from_status(StatusCode::PRECONDITION_FAILED, message)
    }

    pub(crate) fn too_many_requests(message: impl Into<String>) -> Self {
        Self::from_status(StatusCode::TOO_MANY_REQUESTS, message)
    }

    pub(crate) fn service_unavailable(message: impl Into<String>) -> Self {
        Self::from_status(StatusCode::SERVICE_UNAVAILABLE, message)
    }

    pub(crate) fn forbidden(message: impl Into<String>) -> Self {
        Self::from_status(StatusCode::FORBIDDEN, message)
    }

    pub(crate) fn bad_gateway(message: impl Into<String>) -> Self {
        Self::from_status(StatusCode::BAD_GATEWAY, message)
    }

    pub(crate) fn internal(message: impl Into<String>) -> Self {
        let detail: String = message.into();
        tracing::error!(detail, "internal server error");
        Self::from_status(StatusCode::INTERNAL_SERVER_ERROR, "internal server error")
    }

    pub(crate) fn with_known_execution_outcome(mut self) -> Self {
        self.execution_outcome_known = true;
        self.execution_retry_safe = false;
        self
    }

    pub(crate) fn with_retryable_pre_execution_outcome(
        mut self,
        retry_after_ms: Option<u64>,
    ) -> Self {
        self.execution_outcome_known = true;
        self.execution_retry_safe = true;
        if let Some(ms) = retry_after_ms {
            self.retry_after_ms = Some(ms.max(1));
        }
        self
    }

    pub(crate) fn without_execution_retry_safe(mut self) -> Self {
        self.execution_retry_safe = false;
        self
    }

    pub(crate) fn with_error_code(mut self, code: impl Into<String>) -> Self {
        self.error_code = Some(code.into());
        self
    }

    pub(crate) fn with_retry_after_ms(mut self, retry_after_ms: Option<u64>) -> Self {
        if let Some(ms) = retry_after_ms {
            self.retry_after_ms = Some(ms.max(1));
        }
        self
    }

    pub(crate) fn with_structured_details(mut self, details: Value) -> Self {
        self.structured_details = Some(details);
        self
    }

    pub(crate) fn to_tool_error_payload(&self) -> Value {
        let mut payload = json!({
            "error": self.message.clone(),
            "execution_outcome_known": self.execution_outcome_known,
        });
        if let Some(code) = self.error_code.as_deref() {
            payload["code"] = json!(code);
        }
        if let Some(retry_after_ms) = self.retry_after_ms {
            payload["retry_after_ms"] = json!(retry_after_ms);
        }
        if self.execution_retry_safe {
            payload["retryable"] = json!(true);
        } else if let Some(retryable) = self
            .structured_details
            .as_ref()
            .and_then(|d| d.get("retryable"))
            .and_then(Value::as_bool)
        {
            payload["retryable"] = json!(retryable);
        }
        if let Some(details) = self.structured_details.as_ref() {
            payload["details"] = details.clone();
        }
        payload
    }
}

impl IntoResponse for AppError {
    fn into_response(self) -> Response {
        let mut body = json!({ "error": self.message });
        if let Some(code) = self.error_code.as_deref() {
            body["code"] = json!(code);
        }
        if let Some(retry_after_ms) = self.retry_after_ms {
            body["retry_after_ms"] = json!(retry_after_ms);
        }
        if self.execution_retry_safe {
            body["retryable"] = json!(true);
        } else if let Some(retryable) = self
            .structured_details
            .as_ref()
            .and_then(|d| d.get("retryable"))
            .and_then(Value::as_bool)
        {
            body["retryable"] = json!(retryable);
        }
        if let Some(details) = self.structured_details {
            body["details"] = details;
        }
        let mut response = (self.status, Json(body)).into_response();
        if let Some(retry_after_ms) = self.retry_after_ms {
            let retry_after_secs = retry_after_ms.div_ceil(1_000).max(1);
            if let Ok(val) = HeaderValue::from_str(&retry_after_secs.to_string()) {
                response
                    .headers_mut()
                    .insert(HeaderName::from_static("retry-after"), val);
            }
        }
        response
    }
}

impl From<anyhow::Error> for AppError {
    fn from(error: anyhow::Error) -> Self {
        error!(%error, "internal error");
        Self::from_status(StatusCode::INTERNAL_SERVER_ERROR, error.to_string())
    }
}

impl From<std::io::Error> for AppError {
    fn from(error: std::io::Error) -> Self {
        Self::from(anyhow::Error::from(error))
    }
}

impl From<serde_json::Error> for AppError {
    fn from(error: serde_json::Error) -> Self {
        Self::bad_request(error.to_string())
    }
}

impl From<sqlx::Error> for AppError {
    fn from(error: sqlx::Error) -> Self {
        error!(%error, "database error");
        Self::from_status(StatusCode::INTERNAL_SERVER_ERROR, error.to_string())
    }
}

impl From<reqwest::Error> for AppError {
    fn from(error: reqwest::Error) -> Self {
        error!(%error, "provider transport error");
        Self::bad_gateway("provider transport error")
    }
}

impl From<tokio::time::error::Elapsed> for AppError {
    fn from(_: tokio::time::error::Elapsed) -> Self {
        Self::bad_request("operation timed out")
    }
}

impl From<StatusCode> for AppError {
    fn from(status: StatusCode) -> Self {
        Self::from_status(status, status.to_string())
    }
}

impl From<anyhow::Error> for Box<AppError> {
    fn from(error: anyhow::Error) -> Self {
        Box::new(AppError::from(error))
    }
}
