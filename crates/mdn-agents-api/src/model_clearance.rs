//! Classification of Foundry data and the clearance of the model that reads it.
//!
//! Foundry labels an MCP result with the classification of all data that the call read, and it
//! says which classification a model may see. Everything in a session can reach the model of its
//! agent. So MDN-Agents compares the two before a result enters the session. See
//! `docs/model-clearance.md`.

use std::collections::{HashMap, hash_map::Entry};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::{
    AgentVersion, AppError, AppState, McpServerRecord, ProviderRecord, SessionEvent,
    eval_foundry_trial::check_foundry_model_clearance,
    mcp_gateway::{McpCallRequest, McpCallResponse},
    oag_policy::{
        OagViolation, execution_lane_for_agent, is_foundry_pinned_mcp_server, record_violation,
    },
    policy::{ExecutionLane, OagMode},
};

/// The key of the label in `_meta` of an MCP result.
pub(crate) const CLASSIFICATION_META_KEY: &str = "mdn.foundry/classification";

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub(crate) enum Sensitivity {
    Public,
    Internal,
    Confidential,
    Restricted,
}

/// How sensitive data is, or what a model may see.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Classification {
    sensitivity: Sensitivity,
    compartments: Vec<String>,
}

impl Classification {
    /// A valid label of the contract `mdn-classification-v1`. `None`: the classification is unknown.
    pub(crate) fn from_label(label: &Value) -> Option<Self> {
        let label = Self::from_grant(label)?;
        label
            .compartments
            .is_sorted_by(|a, b| a < b)
            .then_some(label)
    }

    /// Case authors can use the old short form. Response metadata must use from_label.
    pub(crate) fn from_eval_input(value: &Value) -> Option<Self> {
        let mut object = match value {
            Value::String(name) => json!({"sensitivity":name}),
            Value::Object(_) => value.clone(),
            _ => return None,
        };
        let sensitivity = object["sensitivity"].as_str()?.trim().to_ascii_uppercase();
        object["sensitivity"] = json!(sensitivity);
        object
            .as_object_mut()?
            .entry("compartments")
            .or_insert_with(|| json!([]));
        let mut label = Self::from_grant(&object)?;
        label.compartments.sort_unstable();
        label.compartments.dedup();
        Some(label)
    }

    /// A combined label covers everything read from either source.
    pub(crate) fn join(mut self, other: Self) -> Option<Self> {
        self.sensitivity = self.sensitivity.max(other.sensitivity);
        self.compartments.extend(other.compartments);
        self.compartments.sort_unstable();
        self.compartments.dedup();
        (self.compartments.len() <= 100).then_some(self)
    }

    /// Grants allow unordered compartments. Both formats require a JSON object and a
    /// string sensitivity, even though serde also accepts arrays and tagged enums.
    fn from_grant(value: &Value) -> Option<Self> {
        value.as_object()?.get("sensitivity")?.as_str()?;
        let label = Self::deserialize(value).ok()?;
        let valid_name = |name: &String| {
            (1..=80).contains(&name.len())
                && name
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || b"_.:-".contains(&byte))
        };
        let valid = label.compartments.len() <= 100 && label.compartments.iter().all(valid_name);
        valid.then_some(label)
    }

    /// A clearance covers data up to its sensitivity and only in its compartments.
    pub(crate) fn covers(&self, data: &Self) -> bool {
        data.sensitivity <= self.sensitivity
            && data
                .compartments
                .iter()
                .all(|name| self.compartments.contains(name))
    }
}

/// An error that an MCP tool reports can contain the data that the tool read.
impl AppError {
    pub(crate) fn with_classification(mut self, label: Option<Classification>) -> Self {
        if let Some(label) = label {
            let details = self.structured_details.get_or_insert_with(|| json!({}));
            details["classification"] = json!(label);
        }
        self
    }

    fn classification(&self) -> Option<Classification> {
        Classification::from_label(self.structured_details.as_ref()?.get("classification")?)
    }

    /// Replaces the text of the server. Status, code and retry information stay.
    fn with_withheld_text(mut self, message: String) -> Self {
        let label = self.classification();
        let retryable = self
            .structured_details
            .take()
            .and_then(|details| details.get("retryable")?.as_bool());
        self.message = message;
        self.structured_details = Some(json!({ "classification": label, "retryable": retryable }));
        self
    }
}

const CLEARANCE_MISSING: &str = "oag_model_clearance_missing";
const LABEL_MISSING: &str = "oag_result_label_missing";
const ABOVE_CLEARANCE: &str = "oag_result_above_model_clearance";

/// Decides if the result of one MCP call may enter the session. `None`: the check is off.
pub(crate) struct ModelClearance(Option<Check>);

struct Check {
    mode: OagMode,
    session_id: Uuid,
    tool_call_id: Uuid,
    lane: ExecutionLane,
    server: String,
    tool: String,
    /// Provider and model, as Foundry knows them.
    model: String,
    /// Foundry labels its results. Other servers do not.
    is_foundry: bool,
    /// The error says why there is no clearance.
    clearance: Result<Classification, String>,
}

impl ModelClearance {
    /// Asks Foundry what the model of the session may see. In strict mode a missing clearance is an
    /// error, so the call does not run.
    pub(crate) async fn for_call(
        state: &AppState,
        session_id: Uuid,
        tool_call_id: Uuid,
        server: &McpServerRecord,
        tool: &str,
    ) -> Result<Self, AppError> {
        let policy = state.policy_for_session(session_id).await?;
        let mode = policy.effective_oag_policy().model_clearance;
        if mode == OagMode::Off {
            return Ok(Self(None));
        }
        let version = state.agent_version_for_session(session_id).await?;
        let agent = state.get_agent(version.agent_id).await?;
        let provider = state.provider_by_name(&version.provider).await?;
        let (provider_name, model) = match &provider {
            Some(provider) => (
                provider.clearance_provider(),
                model_name(provider, &version),
            ),
            None => (version.provider.as_str(), version.model.as_str()),
        };
        let is_foundry = is_foundry_pinned_mcp_server(server);
        let clearance = if !is_foundry {
            Err(AppError::forbidden(format!(
                "MCP server {} has no pinned ontology, so Foundry cannot confirm a model clearance",
                server.name
            )))
        } else if provider.is_none() {
            Err(AppError::forbidden(format!(
                "provider {provider_name} is not registered, so its model has no clearance"
            ))
            .with_known_execution_outcome())
        } else {
            foundry_clearance(state, server.id, provider_name, model).await
        };
        let check = Check {
            mode,
            session_id,
            tool_call_id,
            lane: execution_lane_for_agent(&agent, Some(&version))?,
            server: server.name.clone(),
            tool: tool.to_string(),
            model: format!("{provider_name}/{model}"),
            is_foundry,
            clearance: match &clearance {
                Ok(clearance) => Ok(clearance.clone()),
                Err(error) => Err(error.message.clone()),
            },
        };
        match clearance {
            Err(error) if is_foundry && mode == OagMode::Strict => {
                check
                    .record(state, CLEARANCE_MISSING, &error.message, None)
                    .await;
                Err(error)
            }
            _ => Ok(Self(Some(check))),
        }
    }

    async fn withheld_reason(
        &self,
        state: &AppState,
        label: Option<&Classification>,
    ) -> Option<String> {
        let check = self.0.as_ref()?;
        let (code, reason) = check.objection(label)?;
        check.record(state, code, &reason, label).await;
        (check.mode == OagMode::Strict).then_some(reason)
    }

    /// An error can arrive during initialization, before a tool request is sent.
    pub(crate) async fn admit_error(&self, state: &AppState, error: AppError) -> AppError {
        match self
            .withheld_reason(state, error.classification().as_ref())
            .await
        {
            Some(reason) => error.with_withheld_text(format!(
                "MCP call failed, and the text of the error is withheld: {reason}"
            )),
            None => error,
        }
    }

    pub(crate) async fn admit(
        self,
        state: &AppState,
        response: Result<McpCallResponse, AppError>,
    ) -> Result<McpCallResponse, AppError> {
        let mut response = match response {
            Ok(response) => response,
            Err(error) => return Err(self.admit_error(state, error).await),
        };
        if let Some(reason) = self
            .withheld_reason(state, response.classification.as_ref())
            .await
        {
            response.result = Value::Null;
            response.withheld = Some(withheld_result_notice(&reason));
        }
        Ok(response)
    }
}

impl Check {
    fn objection(&self, label: Option<&Classification>) -> Option<(&'static str, String)> {
        match (&self.clearance, label) {
            (_, None) if !self.is_foundry => None,
            (Err(reason), _) => Some((CLEARANCE_MISSING, reason.clone())),
            (Ok(_), None) => Some((
                LABEL_MISSING,
                format!(
                    "it has no valid classification label, so model {} may not see it",
                    self.model
                ),
            )),
            (Ok(clearance), Some(label)) => (!clearance.covers(label)).then(|| {
                (
                    ABOVE_CLEARANCE,
                    format!(
                        "its classification is above the clearance of model {}",
                        self.model
                    ),
                )
            }),
        }
    }

    async fn record(
        &self,
        state: &AppState,
        code: &'static str,
        reason: &str,
        label: Option<&Classification>,
    ) {
        let violation = OagViolation {
            code,
            reason: reason.to_string(),
            lane: self.lane,
            details: json!({
                "mcp_server": self.server,
                "mcp_tool": self.tool,
                "model": self.model,
                "clearance": self.clearance.as_ref().ok(),
                "classification": label,
            }),
        };
        record_violation(
            state,
            self.mode,
            Some(self.session_id),
            "system",
            "tool_call",
            Some(self.tool_call_id),
            "mcp_call",
            &violation,
        )
        .await;
    }
}

fn withheld_result_notice(reason: &str) -> String {
    format!("The call ran, but its result is withheld: {reason}")
}

/// Recheck copies of durable events before they enter a model request. A session may have
/// changed policy or lost clearance since the call. Never reuse an answer on the next turn.
/// A resume passes the full history and its cursor. A turn passes a bounded window.
pub(crate) async fn recheck_stored_results(
    state: &AppState,
    session_id: Uuid,
    mode: OagMode,
    events: &mut [SessionEvent],
    resume_after: Option<i64>,
) {
    if mode != OagMode::Strict {
        return;
    }

    // A tool.error may precede the cursor or be outside the harness window.
    // Read history at most once. An unavailable history cannot prove a binding.
    let full_history;
    let history = if resume_after.is_some() {
        Some(&*events)
    } else if events
        .iter()
        .any(|e| e.event_type == "execution.failed" && e.payload["tool"] == "mcp.call")
    {
        full_history = state.list_events(session_id).await.ok();
        full_history.as_deref()
    } else {
        None
    };
    let mut clearances = HashMap::new();
    let mut withheld = Vec::new();
    for (index, event) in events.iter().enumerate() {
        if resume_after.is_some_and(|seq| event.seq <= seq)
            || !matches!(
                event.event_type.as_str(),
                "tool.result" | "execution.failed"
            )
            || event.payload["tool"] != "mcp.call"
        {
            continue;
        }

        let failed = event.event_type == "execution.failed";
        let content = &event.payload["content"];
        if !failed && content["result"].is_null() && content["withheld"].is_string() {
            continue;
        }
        if let Some(reason) =
            stored_result_objection(state, session_id, event, history, &mut clearances)
                .await
                .unwrap_or(Some("the original MCP server or tool is unavailable"))
        {
            withheld.push((index, reason));
        }
    }
    for (index, reason) in withheld {
        let event = &mut events[index];
        if event.event_type == "execution.failed" {
            let notice =
                format!("MCP call failed, and the text of the error is withheld: {reason}");
            // A worker can copy the error into several fields. Preserve only job identity
            // and state for execution_failure_event_matches_job and the resume adapter.
            if let Some(payload) = event.payload.as_object_mut() {
                payload.retain(|key, _| {
                    matches!(
                        key.as_str(),
                        "execution_job_id"
                            | "tool_call_id"
                            | "approval_id"
                            | "tool"
                            | "status"
                            | "attempt_count"
                            | "claim_generation"
                    )
                });
                payload.insert("last_error".into(), json!(notice));
            }
        } else {
            // Preserve the receipt so a model knows an approved action already ran.
            let content = &event.payload["content"];
            let label = Classification::from_label(&content["classification"]);
            let mut receipt = json!({
                "classification": label, "result": null, "withheld": withheld_result_notice(reason),
            });
            for field in [
                "status",
                "approval",
                "transport",
                "pinned_ontology",
                "pinned_organization_id",
            ] {
                if let Some(value) = content.get(field) {
                    receipt[field] = value.clone();
                }
            }
            event.payload["content"] = receipt;
        }
    }
}

async fn stored_result_objection(
    state: &AppState,
    session_id: Uuid,
    event: &SessionEvent,
    history: Option<&[SessionEvent]>,
    clearances: &mut HashMap<Uuid, Result<Classification, AppError>>,
) -> Result<Option<&'static str>, AppError> {
    let call_id = event.payload["tool_call_id"]
        .as_str()
        .and_then(|id| Uuid::parse_str(id).ok())
        .or(event.actor_id)
        .ok_or_else(|| AppError::not_found("missing stored MCP call"))?;
    let call = state.get_tool_call(call_id).await?;
    if call.session_id != session_id || call.tool_name != "mcp.call" {
        return Err(AppError::forbidden(
            "stored MCP call does not match its session",
        ));
    }
    let failed = event.event_type == "execution.failed";
    if !failed && call.status == "denied" {
        // Rejection and expiry are local decisions. No tool ran.
        return Ok(None);
    }
    let job;
    let record = if failed {
        // The shared tool row may still describe a previous attempt.
        let job_id = event
            .actor_id
            .ok_or_else(|| AppError::not_found("missing execution job"))?;
        job = state.execution_queue.get(job_id).await?;
        if !crate::execution_failure_event_matches_job(event, &job) {
            return Ok(Some(
                "the failure does not match the last execution attempt",
            ));
        }
        let Some(history) = history else {
            return Ok(Some("the original tool history is unavailable"));
        };
        match crate::execution::durable_tool_outcome_for_attempt(history, &job) {
            Some(outcome) if outcome.event_type == "tool.error" => {
                &outcome.payload["content"]["details"]
            }
            Some(_) => return Ok(Some("the stored outcome does not match the failure")),
            // Before dispatch there is no tool.error. Each backend records the
            // binding alongside the terminal error, on the job or the event.
            None if state.execution_queue.backend_kind() == "postgres" => {
                &job.finalization_details["mcp_binding"]
            }
            None => &event.payload["mcp_binding"],
        }
    } else {
        &event.payload["content"]
    };
    let request: McpCallRequest = serde_json::from_value(call.args)?;
    let server = state
        .mcp_server_for_session_tool(session_id, &request.server, &request.tool)
        .await?;
    // Static gateway successes do not use a streamable transport or a Foundry binding.
    if !failed
        && record.get("transport").is_none()
        && record.get("pinned_ontology").is_none()
        && record.get("pinned_organization_id").is_none()
        && record["classification"].is_null()
        && server
            .as_ref()
            .is_none_or(|s| !crate::mcp_gateway::is_streamable_http_transport(&s.transport))
    {
        return Ok(None);
    }
    // A missing field means unknown provenance. An explicit null records no pin.
    let config = server.as_ref().map(|s| &s.config).unwrap_or(&Value::Null);
    if ["pinned_ontology", "pinned_organization_id"]
        .iter()
        .any(|key| record.get(*key) != Some(&config[*key]))
    {
        return Ok(Some(
            "the original Foundry binding changed or was not recorded",
        ));
    }
    let Some(server) = server.filter(is_foundry_pinned_mcp_server) else {
        return Ok(
            (!record["classification"].is_null() || !record["pinned_ontology"].is_null())
                .then_some("the original MCP server or tool is unavailable"),
        );
    };
    let Some(label) = Classification::from_label(&record["classification"]) else {
        return Ok(Some("the stored result has no valid classification label"));
    };
    let clearance = match clearances.entry(server.id) {
        Entry::Occupied(entry) => entry.into_mut(),
        Entry::Vacant(entry) => entry.insert(current_clearance(state, session_id, server.id).await),
    };
    Ok(match clearance {
        Ok(grant) if grant.covers(&label) => None,
        Ok(_) => Some("the classification exceeds the current model clearance"),
        Err(error) if error.status == axum::http::StatusCode::FORBIDDEN => {
            Some("the current model has no confirmed clearance")
        }
        Err(_) => Some("the model clearance check failed"),
    })
}

async fn current_clearance(
    state: &AppState,
    session_id: Uuid,
    server_id: Uuid,
) -> Result<Classification, AppError> {
    let version = state.agent_version_for_session(session_id).await?;
    let provider = state
        .provider_by_name(&version.provider)
        .await?
        .ok_or_else(|| AppError::forbidden("unregistered provider"))?;
    foundry_clearance(
        state,
        server_id,
        provider.clearance_provider(),
        model_name(&provider, &version),
    )
    .await
}

fn model_name<'a>(provider: &'a ProviderRecord, version: &'a AgentVersion) -> &'a str {
    match version.model.trim() {
        "" => provider.default_model.as_deref().unwrap_or_default(),
        model => model,
    }
}

/// `clearedModels` lists each model that may see the ontology, with its clearance.
async fn foundry_clearance(
    state: &AppState,
    server_id: Uuid,
    provider: &str,
    model: &str,
) -> Result<Classification, AppError> {
    let decision = check_foundry_model_clearance(state, server_id, provider, model, None, None)
        .await
        .map_err(|error| {
            // The clearance check is itself a Foundry call. Its error has no trusted clearance.
            let error = error.with_withheld_text("Foundry model clearance check failed".into());
            if error.status == axum::http::StatusCode::FORBIDDEN {
                error.with_known_execution_outcome()
            } else {
                // Even a completed check with an error precedes the business call.
                error.with_retryable_pre_execution_outcome(None)
            }
        })?;
    // Agents runs the model itself. Foundry's driver support is independent of clearance.
    decision.raw_response["clearedModels"]
        .as_array()
        .filter(|_| decision.cleared)
        .into_iter()
        .flatten()
        .find(|entry| entry["provider"] == provider && entry["model"] == model)
        .and_then(|entry| Classification::from_grant(&entry["clearance"]))
        .ok_or_else(|| {
            AppError::forbidden(format!(
                "Foundry has no clearance for model {provider}/{model}"
            ))
            .with_known_execution_outcome()
        })
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use sha2::{Digest, Sha256};

    use super::*;

    /// A copy of the file in MDN-Foundry. Foundry owns the contract.
    const CONTRACT: &str =
        include_str!("../../../contracts/classification/mdn-classification-v1.json");
    const CONTRACT_SHA256: &str =
        "39e734b2e65c64ff95886dcc1230dab5f5c27bf8d66f6fb37a0ed40adad274bf";

    #[test]
    fn labels_and_clearances_follow_the_shared_contract() {
        assert_eq!(hex::encode(Sha256::digest(CONTRACT)), CONTRACT_SHA256);
        let contract: Value = serde_json::from_str(CONTRACT).expect("contract");
        assert_eq!(contract["contract"], "mdn-classification-v1");
        assert_eq!(contract["mcpMetaKey"], CLASSIFICATION_META_KEY);

        let valid = |label: &Value| Classification::from_label(label).expect("valid label");
        for case in contract["cases"].as_array().expect("cases") {
            let name = &case["name"];
            let observed: Vec<_> = case["observations"]
                .as_array()
                .expect("observations")
                .iter()
                .map(valid)
                .collect();
            let cap = case
                .get("cap")
                .map(|cap| Classification::from_grant(cap).expect("valid grant"));
            if case["expected"].is_null() {
                // Foundry leaves the label out if the data is above the cap of the client.
                if let Some(cap) = cap {
                    assert!(!observed.iter().all(|data| cap.covers(data)), "{name}");
                }
                continue;
            }
            let label = valid(&case["expected"]);
            assert_eq!(json!(label), case["expected"], "{name}");
            assert!(observed.iter().all(|data| label.covers(data)), "{name}");
            if let Some(cap) = cap {
                assert!(cap.covers(&label), "{name}");
            }
        }
        for case in contract["invalid"].as_array().expect("invalid labels") {
            assert_eq!(
                Classification::from_label(&case["value"]),
                None,
                "{}",
                case["name"]
            );
        }
        // serde also reads a struct from an array.
        assert_eq!(Classification::from_label(&json!(["INTERNAL", []])), None);
    }

    #[test]
    fn a_label_has_at_most_100_compartments_of_80_characters() {
        let compartments =
            |count: usize| -> Vec<_> { (0..count).map(|n| format!("c{n:03}")).collect() };
        for (compartments, valid) in [
            (compartments(100), true),
            (compartments(101), false),
            (vec!["a".repeat(80)], true),
            (vec!["a".repeat(81)], false),
            (vec![String::new()], false),
        ] {
            let label = json!({ "sensitivity": "INTERNAL", "compartments": compartments });
            assert_eq!(
                Classification::from_grant(&label).is_some(),
                valid,
                "{label}"
            );
            assert_eq!(
                Classification::from_label(&label).is_some(),
                valid,
                "{label}"
            );
        }
    }
}
