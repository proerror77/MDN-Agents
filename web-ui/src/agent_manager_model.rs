use serde::Deserialize;
use serde_json::{Value, json};

use crate::api::{ApiState, Approval, LoadStatus, WorkerJob, WorkflowRun, percent_encode};
use crate::is_active_status;
use crate::state::UiLang;

pub(crate) const SESSIONS_ROUTE: &str = "/api/sessions";
pub(crate) const AGENT_VERSIONS_ROUTE: &str = "/api/agents/{id}/versions";
pub(crate) const SESSION_EVENTS_ROUTE: &str = "/api/sessions/{id}/events";
pub(crate) const SESSION_MESSAGES_ROUTE: &str = "/api/sessions/{id}/messages";
pub(crate) const SESSION_RUN_ROUTE: &str = "/api/sessions/{id}/run";
pub(crate) const SESSION_INTERACTION_ROUTE: &str = "/api/sessions/{id}/interaction";
pub(crate) const SESSION_CONTEXT_PACKET_ROUTE: &str = "/api/sessions/{id}/context-packet";
pub(crate) const SESSION_CONTEXT_PACKETS_ROUTE: &str = "/api/sessions/{id}/context-packets";
pub(crate) const SESSION_TOOL_CALLS_ROUTE: &str = "/api/sessions/{id}/tool-calls";
pub(crate) const SESSION_AUDIT_LOGS_ROUTE: &str = "/api/sessions/{id}/audit-logs";
pub(crate) const SESSION_THREADS_ROUTE: &str = "/api/sessions/{id}/threads";
pub(crate) const EXECUTION_JOB_CANCEL_ROUTE: &str = "/api/execution-jobs/{id}/cancel";
pub(crate) const WORKFLOW_RUN_CANCEL_ROUTE: &str = "/api/workflow-runs/{id}/cancel";

#[derive(Clone, Default, Debug, PartialEq, Eq)]
pub(crate) struct SessionFilters {
    pub(crate) agent_id: String,
    pub(crate) agent_version_id: String,
    pub(crate) origin: String,
    pub(crate) status: String,
}

pub(crate) fn session_list_path(filters: &SessionFilters) -> String {
    let mut path = format!("{SESSIONS_ROUTE}?limit=200");
    for (key, value) in [
        ("agent_id", &filters.agent_id),
        ("agent_version_id", &filters.agent_version_id),
        ("origin", &filters.origin),
        ("status", &filters.status),
    ] {
        let trimmed = value.trim();
        if !trimmed.is_empty() {
            path.push_str(&format!("&{key}={}", percent_encode(trimmed)));
        }
    }
    path
}

pub(crate) fn session_interaction_path(session_id: &str, at_seq: Option<i64>) -> String {
    let base = SESSION_INTERACTION_ROUTE.replace("{id}", session_id);
    match at_seq {
        Some(seq) => format!("{base}?at_seq={seq}"),
        None => base,
    }
}

#[derive(Clone, Debug, PartialEq, Deserialize)]
pub(crate) struct SessionEventInfo {
    pub(crate) seq: i64,
    #[serde(rename = "type", alias = "event_type")]
    pub(crate) event_type: String,
    #[serde(default)]
    pub(crate) actor_type: String,
    #[serde(default)]
    pub(crate) created_at: String,
    #[serde(default)]
    pub(crate) payload: Value,
}

pub(crate) fn events_up_to(
    events: &[SessionEventInfo],
    at_seq: Option<i64>,
) -> impl Iterator<Item = &SessionEventInfo> {
    events
        .iter()
        .filter(move |event| at_seq.is_none_or(|cutoff| event.seq <= cutoff))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub(crate) enum EvidenceTab {
    #[default]
    Timeline,
    Context,
    ToolCalls,
    Audit,
    Threads,
}

impl EvidenceTab {
    pub(crate) const ALL: [Self; 5] = [
        Self::Timeline,
        Self::Context,
        Self::ToolCalls,
        Self::Audit,
        Self::Threads,
    ];

    pub(crate) fn label(self, lang: UiLang) -> &'static str {
        match self {
            Self::Timeline => lang.text("Timeline", "时间线"),
            Self::Context => lang.text("Context Packets", "上下文包"),
            Self::ToolCalls => lang.text("Tool Calls", "工具调用"),
            Self::Audit => lang.text("Audit Logs", "审计日志"),
            Self::Threads => lang.text("Threads", "线程"),
        }
    }

    // These endpoints return current rows. They cannot establish a state at an event seq.
    pub(crate) fn current_rows_path(self, id: &str, at_seq: Option<i64>) -> Option<String> {
        if at_seq.is_some() {
            return None;
        }
        match self {
            Self::Timeline => None,
            Self::Context => Some(SESSION_CONTEXT_PACKETS_ROUTE.replace("{id}", id)),
            Self::ToolCalls => Some(SESSION_TOOL_CALLS_ROUTE.replace("{id}", id)),
            Self::Audit => Some(SESSION_AUDIT_LOGS_ROUTE.replace("{id}", id)),
            Self::Threads => Some(SESSION_THREADS_ROUTE.replace("{id}", id)),
        }
    }
}

pub(crate) fn origin_label(origin: &str, lang: UiLang) -> &'static str {
    match origin {
        "api" => "API",
        "workflow" => lang.text("Workflow", "工作流"),
        "handoff" => lang.text("Handoff", "交接"),
        _ => lang.text("Unknown", "未知"),
    }
}

pub(crate) fn build_session_message_body(message: &str) -> Result<Value, String> {
    let trimmed = message.trim();
    if trimmed.is_empty() {
        return Err("Message text is required.".to_string());
    }
    Ok(json!({ "message": trimmed }))
}

pub(crate) fn end_session_action(
    status: &str,
    at_seq: Option<i64>,
    reason: &str,
    runs: &[&WorkflowRun],
    workflow_runs: &ApiState<Vec<WorkflowRun>>,
) -> Option<Value> {
    if !workflow_runs.loaded
        || workflow_runs.status == LoadStatus::Error
        || !runs.is_empty()
        || at_seq.is_some()
        || matches!(status, "terminated" | "failed")
    {
        return None;
    }
    let mut payload = json!({});
    if !reason.trim().is_empty() {
        payload["reason"] = json!(reason.trim());
    }
    Some(session_event_body("user.interrupt", payload))
}

fn session_event_body(event_type: &str, payload: Value) -> Value {
    json!({"events": [{"type": event_type, "payload": payload}]})
}

pub(crate) fn build_session_event_body(
    event_type: &str,
    payload_raw: &str,
) -> Result<Value, String> {
    let event_type = event_type.trim();
    if event_type.is_empty() {
        return Err("Event type is required.".to_string());
    }
    let payload: Value = if payload_raw.trim().is_empty() {
        json!({})
    } else {
        serde_json::from_str(payload_raw)
            .map_err(|error| format!("Invalid event payload JSON: {error}"))?
    };
    if !payload.is_object() {
        return Err("Event payload must be a JSON object.".to_string());
    }
    Ok(session_event_body(event_type, payload))
}

pub(crate) fn session_pending_approvals<'a>(
    approvals: &'a [Approval],
    session_id: &str,
) -> Vec<&'a Approval> {
    approvals
        .iter()
        .filter(|approval| {
            approval.session_id.as_deref() == Some(session_id)
                && matches!(approval.status.as_str(), "pending" | "requires_action")
        })
        .collect()
}

pub(crate) fn cancelable_execution_jobs<'a>(
    jobs: &'a [WorkerJob],
    session_id: &str,
) -> Vec<&'a WorkerJob> {
    jobs.iter()
        .filter(|job| {
            job.session_id.as_deref() == Some(session_id) && is_active_status(&job.status)
        })
        .collect()
}

pub(crate) fn cancelable_workflow_runs<'a>(
    runs: &'a [WorkflowRun],
    session_id: &str,
) -> Vec<&'a WorkflowRun> {
    runs.iter()
        .filter(|run| {
            run.primary_session_id == session_id
                && (run.status == "initializing" || is_active_status(&run.status))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn agent_manager_replay_uses_sequence_even_when_clocks_tie_or_reorder() {
        let events =
            [(1, "late"), (2, "late"), (3, "early")].map(|(seq, timestamp)| SessionEventInfo {
                seq,
                event_type: "test".into(),
                actor_type: "agent".into(),
                created_at: timestamp.into(),
                payload: json!({}),
            });
        let seqs = |cutoff| {
            events_up_to(&events, cutoff)
                .map(|event| event.seq)
                .collect::<Vec<_>>()
        };
        assert_eq!(seqs(Some(1)), [1]);
        assert_eq!(seqs(Some(100)), [1, 2, 3]);
        assert!(seqs(Some(0)).is_empty());
        assert_eq!(seqs(None), [1, 2, 3]);
    }

    #[test]
    fn agent_manager_historical_views_never_fetch_current_rows() {
        for tab in EvidenceTab::ALL {
            assert!(tab.current_rows_path("session-1", Some(0)).is_none());
            assert!(tab.current_rows_path("session-1", Some(42)).is_none());
        }
        assert_eq!(
            EvidenceTab::Context
                .current_rows_path("session-1", None)
                .as_deref(),
            Some("/api/sessions/session-1/context-packets")
        );
        assert_eq!(
            EvidenceTab::ToolCalls
                .current_rows_path("session-1", None)
                .as_deref(),
            Some("/api/sessions/session-1/tool-calls")
        );
        assert_eq!(
            EvidenceTab::Audit
                .current_rows_path("session-1", None)
                .as_deref(),
            Some("/api/sessions/session-1/audit-logs")
        );
        assert_eq!(
            EvidenceTab::Threads
                .current_rows_path("session-1", None)
                .as_deref(),
            Some("/api/sessions/session-1/threads")
        );
        assert!(
            EvidenceTab::Timeline
                .current_rows_path("session-1", None)
                .is_none()
        );
    }

    #[test]
    fn session_list_and_interaction_paths_encode_filters_and_at_seq() {
        let filters = SessionFilters {
            agent_id: "agent 1".into(),
            agent_version_id: "ver/2".into(),
            origin: "workflow".into(),
            status: "requires_action".into(),
        };
        assert_eq!(
            session_list_path(&filters),
            "/api/sessions?limit=200&agent_id=agent%201&agent_version_id=ver%2F2&origin=workflow&status=requires_action"
        );
        assert_eq!(
            session_list_path(&SessionFilters::default()),
            "/api/sessions?limit=200"
        );
        assert_eq!(
            session_interaction_path("sess-7", None),
            "/api/sessions/sess-7/interaction"
        );
        assert_eq!(
            session_interaction_path("sess-7", Some(12)),
            "/api/sessions/sess-7/interaction?at_seq=12"
        );
    }

    #[test]
    fn an_initializing_workflow_offers_cancellation_instead_of_end() {
        let runs = [WorkflowRun {
            id: "starting".into(),
            primary_session_id: "session".into(),
            status: "initializing".into(),
            ..Default::default()
        }];
        let active = cancelable_workflow_runs(&runs, "session");
        assert_eq!(active.len(), 1);
        assert!(end_session_action("idle", None, "", &active, &ready_workflows()).is_none());
    }

    fn ready_workflows() -> ApiState<Vec<WorkflowRun>> {
        ApiState {
            loaded: true,
            status: LoadStatus::Ready,
            ..Default::default()
        }
    }

    #[test]
    fn end_needs_a_successful_workflow_poll() {
        let can_end = |poll: &ApiState<Vec<WorkflowRun>>| {
            end_session_action("idle", None, "", &[], poll).is_some()
        };
        let mut poll = ApiState::default();
        assert!(!can_end(&poll));
        poll.status = LoadStatus::Loading;
        assert!(!can_end(&poll));
        poll = ready_workflows();
        assert!(can_end(&poll));
        poll.status = LoadStatus::Loading;
        assert!(
            can_end(&poll),
            "a background poll must keep the form mounted"
        );
        poll.status = LoadStatus::Error;
        assert!(!can_end(&poll));
    }

    #[test]
    fn end_session_action_only_interrupts_a_live_nonterminal_session() {
        for status in ["failed", "terminated"] {
            assert_eq!(
                end_session_action(status, None, "", &[], &ready_workflows()),
                None
            );
        }
        for status in ["idle", "running", "requires_action", "rescheduling"] {
            assert_eq!(
                end_session_action(status, Some(7), "", &[], &ready_workflows()),
                None
            );
            assert_eq!(
                end_session_action(status, None, "   ", &[], &ready_workflows()),
                Some(json!({"events":[{"type":"user.interrupt","payload":{}}]}))
            );
        }
        assert_eq!(
            end_session_action("requires_action", None, "  done  ", &[], &ready_workflows()),
            Some(json!({"events":[{"type":"user.interrupt","payload":{"reason":"done"}}]}))
        );
    }

    #[test]
    fn operator_message_event_and_cancel_helpers_validate_and_scope() {
        assert!(build_session_message_body("   ").is_err());
        assert_eq!(
            build_session_message_body("  check order 42 ").unwrap(),
            json!({ "message": "check order 42" })
        );
        assert!(build_session_event_body("", "{}").is_err());
        assert!(build_session_event_body("user.message", "[1,2]").is_err());
        assert_eq!(
            build_session_event_body("user.message", r#"{"content":"hi"}"#).unwrap(),
            json!({"events": [{"type": "user.message", "payload": {"content": "hi"}}]})
        );

        let approvals = vec![
            Approval {
                id: "a-1".into(),
                session_id: Some("s-1".into()),
                status: "pending".into(),
                ..Default::default()
            },
            Approval {
                id: "a-2".into(),
                session_id: Some("s-1".into()),
                status: "approved".into(),
                ..Default::default()
            },
            Approval {
                id: "a-3".into(),
                session_id: Some("s-2".into()),
                status: "pending".into(),
                ..Default::default()
            },
        ];
        assert_eq!(session_pending_approvals(&approvals, "s-1").len(), 1);

        let jobs = vec![
            WorkerJob {
                id: "j-1".into(),
                session_id: Some("s-1".into()),
                status: "running".into(),
                ..Default::default()
            },
            WorkerJob {
                id: "j-2".into(),
                session_id: Some("s-1".into()),
                status: "completed".into(),
                ..Default::default()
            },
        ];
        assert_eq!(cancelable_execution_jobs(&jobs, "s-1").len(), 1);

        let runs = vec![
            WorkflowRun {
                id: "r-1".into(),
                primary_session_id: "s-1".into(),
                status: "waiting_approval".into(),
                ..Default::default()
            },
            WorkflowRun {
                id: "r-2".into(),
                primary_session_id: "s-1".into(),
                status: "completed".into(),
                ..Default::default()
            },
        ];
        let active = cancelable_workflow_runs(&runs, "s-1");
        assert_eq!(active.len(), 1);
        assert!(
            end_session_action("requires_action", None, "", &active, &ready_workflows()).is_none()
        );
        let ordinary = cancelable_workflow_runs(&runs, "s-2");
        assert!(
            end_session_action("requires_action", None, "", &ordinary, &ready_workflows())
                .is_some()
        );
        assert!(
            end_session_action(
                "idle",
                None,
                "",
                &cancelable_workflow_runs(&runs[1..], "s-1"),
                &ready_workflows(),
            )
            .is_some()
        );
    }
}
