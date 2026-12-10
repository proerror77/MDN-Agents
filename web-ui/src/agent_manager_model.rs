use serde::Deserialize;
use serde_json::Value;

use crate::state::UiLang;

#[derive(Clone, Default, PartialEq)]
pub(crate) struct SessionFilters {
    pub(crate) agent_id: String,
    pub(crate) agent_version_id: String,
    pub(crate) origin: String,
    pub(crate) status: String,
}

pub(crate) fn session_list_path(filters: &SessionFilters) -> String {
    let mut path = "/api/sessions?limit=200".to_owned();
    for (key, value) in [
        ("agent_id", &filters.agent_id),
        ("agent_version_id", &filters.agent_version_id),
        ("origin", &filters.origin),
        ("status", &filters.status),
    ] {
        if !value.is_empty() {
            path.push_str(&format!("&{key}={}", js_sys::encode_uri_component(value)));
        }
    }
    path
}

#[derive(Clone, Debug, PartialEq, Deserialize)]
pub(crate) struct SessionEventInfo {
    pub(crate) seq: i64,
    #[serde(rename = "type", alias = "event_type")]
    pub(crate) event_type: String,
    pub(crate) created_at: String,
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

#[derive(Clone, Copy, PartialEq, Eq, Default)]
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
            Self::Context => lang.text("Context", "上下文"),
            Self::ToolCalls => lang.text("Tool calls", "工具调用"),
            Self::Audit => lang.text("Audit", "审计"),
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
            Self::Context => Some(format!("/api/sessions/{id}/context-packets")),
            Self::ToolCalls => Some(format!("/api/sessions/{id}/tool-calls")),
            Self::Audit => Some(format!("/api/sessions/{id}/audit-logs")),
            Self::Threads => Some(format!("/api/sessions/{id}/threads")),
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
    }

    #[test]
    fn agent_manager_historical_views_never_fetch_current_rows() {
        for tab in EvidenceTab::ALL {
            assert!(tab.current_rows_path("session", Some(0)).is_none());
        }
        assert_eq!(
            EvidenceTab::ToolCalls
                .current_rows_path("session", None)
                .as_deref(),
            Some("/api/sessions/session/tool-calls")
        );
    }
}
