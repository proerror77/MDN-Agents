use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use crate::AppError;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct Session {
    pub(crate) id: Uuid,
    pub(crate) agent_id: Uuid,
    pub(crate) agent_version_id: Option<Uuid>,
    pub(crate) environment_id: Option<Uuid>,
    pub(crate) title: String,
    pub(crate) status: SessionStatus,
    #[serde(default)]
    pub(crate) origin: SessionOriginKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) origin_ref: Option<String>,
    /// The person who created the session directly. Workflow, Evolve and older sessions have none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) created_by: Option<String>,
    /// Only the root stores the person. Visibility still follows created_by.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) acts_for: Option<String>,
    /// Step and handoff sessions point directly to their root.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) acts_for_session_id: Option<Uuid>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) mode: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) mcp_server_id: Option<Uuid>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) target_ontology: Option<String>,
    pub(crate) created_at: DateTime<Utc>,
    pub(crate) updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum SessionOriginKind {
    Api,
    Workflow,
    Handoff,
    #[default]
    Unknown,
}

impl SessionOriginKind {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Api => "api",
            Self::Workflow => "workflow",
            Self::Handoff => "handoff",
            Self::Unknown => "unknown",
        }
    }

    pub(crate) fn parse(raw: &str) -> Result<Self, AppError> {
        match raw {
            "api" => Ok(Self::Api),
            "workflow" => Ok(Self::Workflow),
            "handoff" => Ok(Self::Handoff),
            "unknown" => Ok(Self::Unknown),
            _ => Err(AppError::bad_request(
                "origin must be one of: api, workflow, handoff, unknown",
            )),
        }
    }
}

#[derive(Debug, Default)]
pub(crate) struct SessionOrigin {
    kind: SessionOriginKind,
    reference: Option<String>,
    pub(crate) created_by: Option<String>,
    pub(crate) acts_for: Option<String>,
    pub(crate) acts_for_session_id: Option<Uuid>,
}

impl SessionOrigin {
    pub(crate) fn api() -> Self {
        Self {
            kind: SessionOriginKind::Api,
            ..Self::default()
        }
    }

    /// A session from `POST /api/sessions`. `created_by` is the person whom the request names.
    pub(crate) fn direct(created_by: Option<String>) -> Self {
        Self {
            acts_for: created_by.clone(),
            created_by,
            ..Self::api()
        }
    }

    pub(crate) fn workflow(definition_id: Uuid, acts_for: Option<String>) -> Self {
        Self {
            kind: SessionOriginKind::Workflow,
            acts_for,
            reference: Some(definition_id.to_string()),
            ..Self::default()
        }
    }

    pub(crate) fn workflow_step(definition_id: Uuid, root: Option<Uuid>) -> Self {
        Self {
            acts_for_session_id: root,
            ..Self::workflow(definition_id, None)
        }
    }

    pub(crate) fn handoff(source_session_id: Uuid) -> Self {
        Self {
            kind: SessionOriginKind::Handoff,
            reference: Some(source_session_id.to_string()),
            ..Self::default()
        }
    }

    pub(crate) fn into_parts(self) -> (SessionOriginKind, Option<String>) {
        (self.kind, self.reference)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum SessionStatus {
    Idle,
    Running,
    RequiresAction,
    Rescheduling,
    Terminated,
    Failed,
}

impl SessionStatus {
    pub(crate) fn is_terminal(&self) -> bool {
        matches!(self, Self::Terminated | Self::Failed)
    }

    pub(crate) fn as_str(&self) -> &'static str {
        match self {
            Self::Idle => "idle",
            Self::Running => "running",
            Self::RequiresAction => "requires_action",
            Self::Rescheduling => "rescheduling",
            Self::Terminated => "terminated",
            Self::Failed => "failed",
        }
    }
}

impl TryFrom<&str> for SessionStatus {
    type Error = AppError;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        match value {
            "idle" | "created" => Ok(Self::Idle),
            "running" => Ok(Self::Running),
            "requires_action" | "waiting_approval" => Ok(Self::RequiresAction),
            "rescheduling" => Ok(Self::Rescheduling),
            "terminated" | "completed" => Ok(Self::Terminated),
            "failed" => Ok(Self::Failed),
            _ => Err(AppError::internal(format!(
                "unsupported session status: {value}"
            ))),
        }
    }
}

#[derive(Debug, Deserialize)]
pub(crate) struct CreateSession {
    pub(crate) agent_id: Uuid,
    #[serde(default)]
    pub(crate) environment_id: Option<Uuid>,
    #[serde(default = "crate::default_session_title")]
    pub(crate) title: String,
    pub(crate) message: Option<String>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct CreateSessionRequest {
    #[serde(flatten)]
    pub(crate) session: CreateSession,
    #[serde(default)]
    pub(crate) mode: Option<String>,
    #[serde(default)]
    pub(crate) mcp_server_id: Option<Uuid>,
    #[serde(default, alias = "ontology")]
    pub(crate) target_ontology: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub(crate) struct SessionListFilter {
    pub(crate) agent_version_id: Option<Uuid>,
    pub(crate) origin: Option<String>,
    pub(crate) origin_ref: Option<String>,
    pub(crate) created_by: Option<String>,
    pub(crate) limit: Option<i64>,
    #[serde(default)]
    pub(crate) agent_id: Option<Uuid>,
    #[serde(default)]
    pub(crate) mcp_server_id: Option<Uuid>,
    #[serde(default)]
    pub(crate) target_ontology: Option<String>,
    #[serde(default)]
    pub(crate) ontology: Option<String>,
    #[serde(default)]
    pub(crate) mode: Option<String>,
    #[serde(default)]
    pub(crate) status: Option<String>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct AddMessage {
    pub(crate) message: String,
    #[serde(default)]
    pub(crate) mode: Option<String>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct SendSessionEvents {
    #[serde(default)]
    pub(crate) events: Vec<IncomingSessionEvent>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct StreamEventsQuery {
    pub(crate) after_seq: Option<i64>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct IncomingSessionEvent {
    #[serde(rename = "type")]
    pub(crate) event_type: String,
    #[serde(default = "crate::empty_json_object")]
    pub(crate) payload: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct SessionEvent {
    pub(crate) id: Uuid,
    pub(crate) session_id: Uuid,
    pub(crate) seq: i64,
    pub(crate) parent_event_id: Option<Uuid>,
    pub(crate) actor_type: String,
    pub(crate) actor_id: Option<Uuid>,
    pub(crate) event_type: String,
    pub(crate) payload: Value,
    pub(crate) created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum SessionLoopJobStatus {
    Queued,
    Running,
    Completed,
    Failed,
}

impl SessionLoopJobStatus {
    pub(crate) fn as_str(&self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Running => "running",
            Self::Completed => "completed",
            Self::Failed => "failed",
        }
    }
}

impl TryFrom<&str> for SessionLoopJobStatus {
    type Error = AppError;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        match value {
            "queued" => Ok(Self::Queued),
            "running" => Ok(Self::Running),
            "completed" => Ok(Self::Completed),
            "failed" => Ok(Self::Failed),
            _ => Err(AppError::internal(format!(
                "unsupported session loop job status: {value}"
            ))),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct SessionLoopJob {
    pub(crate) id: Uuid,
    pub(crate) session_id: Uuid,
    pub(crate) environment_id: Option<Uuid>,
    pub(crate) status: SessionLoopJobStatus,
    pub(crate) trigger_event_id: Option<Uuid>,
    pub(crate) pending_event_seq_start: Option<i64>,
    pub(crate) pending_event_seq_end: Option<i64>,
    pub(crate) processed_event_seq: Option<i64>,
    pub(crate) reason: String,
    pub(crate) enqueued_at: DateTime<Utc>,
    pub(crate) started_at: Option<DateTime<Utc>>,
    pub(crate) completed_at: Option<DateTime<Utc>>,
    pub(crate) worker_id: Option<String>,
    pub(crate) lease_expires_at: Option<DateTime<Utc>>,
    pub(crate) attempt_count: i32,
    pub(crate) max_attempts: i32,
    pub(crate) last_error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct SessionThread {
    pub(crate) id: Uuid,
    pub(crate) session_id: Uuid,
    pub(crate) parent_thread_id: Option<Uuid>,
    pub(crate) thread_kind: String,
    pub(crate) agent_id: Uuid,
    pub(crate) agent_version_id: Option<Uuid>,
    pub(crate) environment_id: Option<Uuid>,
    pub(crate) source_handoff_id: Option<Uuid>,
    pub(crate) specialist_session_id: Option<Uuid>,
    pub(crate) status: String,
    pub(crate) title: String,
    pub(crate) context: Value,
    pub(crate) created_at: DateTime<Utc>,
    pub(crate) updated_at: DateTime<Utc>,
}
