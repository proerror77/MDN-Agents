use std::time::Duration;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use crate::AppError;

#[derive(Debug, Clone, PartialEq, Eq)]
#[allow(dead_code)]
pub(crate) struct EvalJudgeConfig {
    pub(crate) endpoint: String,
    pub(crate) timeout_seconds: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[allow(dead_code)]
pub(crate) struct EvalJudgeRequest {
    pub(crate) case_id: Uuid,
    pub(crate) input: Value,
    #[serde(default)]
    pub(crate) expected: Option<Value>,
    pub(crate) grading_policy: Value,
    pub(crate) agent_id: Uuid,
    pub(crate) agent_version_id: Uuid,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[allow(dead_code)]
pub(crate) struct EvalJudgeResponse {
    pub(crate) passed: bool,
    #[serde(default)]
    pub(crate) score: Option<f64>,
    pub(crate) message: String,
    #[serde(default)]
    pub(crate) details: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) usage: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) provider_request_id: Option<String>,
}

#[allow(dead_code)]
impl EvalJudgeConfig {
    pub(crate) fn from_env() -> Result<Self, AppError> {
        Self::from_lookup(|key| std::env::var(key).ok())
    }

    fn from_lookup<F>(lookup: F) -> Result<Self, AppError>
    where
        F: Fn(&str) -> Option<String>,
    {
        let endpoint = lookup("MDN_AGENTS_EVAL_JUDGE_URL")
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
            .ok_or_else(|| AppError::bad_request("MDN_AGENTS_EVAL_JUDGE_URL is required"))?;
        let timeout_seconds = lookup("MDN_AGENTS_EVAL_JUDGE_TIMEOUT_SECONDS")
            .and_then(|value| value.trim().parse::<u64>().ok())
            .filter(|value| *value > 0)
            .unwrap_or(30)
            .min(600);

        Ok(Self {
            endpoint,
            timeout_seconds,
        })
    }

    fn normalized_endpoint(&self) -> String {
        self.endpoint.trim_end_matches('/').to_string()
    }
}

#[async_trait]
#[allow(dead_code)]
pub(crate) trait EvalJudgeClient: Send + Sync {
    async fn grade(
        &self,
        config: &EvalJudgeConfig,
        request: EvalJudgeRequest,
    ) -> Result<EvalJudgeResponse, AppError>;
}

#[allow(dead_code)]
pub(crate) struct ReservedEvalJudgeClient;

#[async_trait]
impl EvalJudgeClient for ReservedEvalJudgeClient {
    async fn grade(
        &self,
        _config: &EvalJudgeConfig,
        _request: EvalJudgeRequest,
    ) -> Result<EvalJudgeResponse, AppError> {
        Err(AppError::bad_request(
            "eval judge is reserved but not configured",
        ))
    }
}

#[allow(dead_code)]
pub(crate) struct HttpEvalJudgeClient;

#[allow(dead_code)]
impl HttpEvalJudgeClient {
    pub(crate) fn new() -> Result<Self, AppError> {
        Ok(Self)
    }

    fn grade_url(config: &EvalJudgeConfig) -> String {
        format!("{}/grade", config.normalized_endpoint())
    }
}

#[async_trait]
impl EvalJudgeClient for HttpEvalJudgeClient {
    async fn grade(
        &self,
        config: &EvalJudgeConfig,
        request: EvalJudgeRequest,
    ) -> Result<EvalJudgeResponse, AppError> {
        let grade_url = Self::grade_url(config);
        let (_, client) = crate::mcp_gateway::build_pinned_http_client_for_allowlist_env(
            &grade_url,
            "eval_judge.endpoint",
            "MDN_AGENTS_EVAL_ALLOWED_HOSTS",
            config.timeout_seconds.min(600),
        )
        .await?;
        let mut response = tokio::time::timeout(
            Duration::from_secs(config.timeout_seconds.min(600)),
            client.post(&grade_url).json(&request).send(),
        )
        .await??;
        let status = response.status();
        let header_request_id = response
            .headers()
            .get("x-request-id")
            .or_else(|| response.headers().get("request-id"))
            .and_then(|value| value.to_str().ok())
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_string);
        if !status.is_success() {
            return Err(AppError::bad_request(format!(
                "eval judge failed with status {status}"
            )));
        }
        const MAX_EVAL_JUDGE_RESPONSE_BYTES: usize = 4 * 1024 * 1024;
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await? {
            if bytes.len().saturating_add(chunk.len()) > MAX_EVAL_JUDGE_RESPONSE_BYTES {
                return Err(AppError::bad_request(
                    "eval judge response body exceeded 4 MiB limit",
                ));
            }
            bytes.extend_from_slice(&chunk);
        }
        let mut parsed = serde_json::from_slice::<EvalJudgeResponse>(&bytes)?;
        if parsed
            .provider_request_id
            .as_deref()
            .map(str::trim)
            .is_none_or(str::is_empty)
        {
            parsed.provider_request_id = header_request_id.or_else(|| {
                parsed
                    .details
                    .get("provider_request_id")
                    .or_else(|| parsed.details.get("request_id"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|value| !value.is_empty())
                    .map(str::to_string)
            });
        }
        Ok(parsed)
    }
}
