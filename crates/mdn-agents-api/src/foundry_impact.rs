use std::collections::{BTreeMap, BTreeSet, HashMap};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{
    AppError, AppState, AuthorizationRequest, CreateEvalRun, EvalDataset, EvalRun,
    EvaluationEvidence, McpServerRecord, Permission, Principal, WorkflowDefinition,
    agents_eval_dataset_rid, agents_workflow_definition_rid, enforce_resource_scope,
    eval_foundry_trial::compute_eval_dataset_snapshot_digest,
    foundry_bridge::{
        FOUNDRY_TOOL_ANALYZE_CHANGE_IMPACT, validate_foundry_bounded_text,
        validate_foundry_ontology_name, validate_foundry_policy_name,
        validate_governed_foundry_server,
    },
    mcp_gateway::{
        StreamableHttpMcpServerConfig, StreamableHttpMcpTraceContext,
        call_streamable_http_mcp_tool, is_streamable_http_transport,
    },
    new_audit_log, resolve_mcp_runtime_secrets,
    secrets::SecretValue,
    validate_eval_run_release_gate,
};

const MAX_RESOURCE_REF_LEN: usize = 256;
const MAX_CHANGED_PROPERTIES: usize = 100;
const MAX_SOURCE_FIELDS: usize = 100;
const MAX_CHANGED_ENTITIES: usize = 100;
const MAX_EVAL_TARGETS: usize = 100;
const MAX_RELEASE_OR_DIGEST_LEN: usize = 128;
const MAX_IMPACT_TRIGGERED_EVAL_DATASETS: usize = 10;
const DEFAULT_IMPACT_EVAL_MIN_SCORE: f64 = 0.8;

const ALLOWED_TARGET_KINDS: &[&str] = &["workflow_definition", "eval_dataset"];
const ALLOWED_LINK_TYPE_CHANGE_KINDS: &[&str] = &[
    "removed",
    "endpoint_changed",
    "cardinality_changed",
    "direction_changed",
    "property_changed",
    "modified",
];
const ALLOWED_RESOURCE_KINDS: &[&str] = &[
    "object_type",
    "link_type",
    "property",
    "derived_property",
    "interface",
    "object_set",
    "query",
    "function",
    "action",
    "data_source",
    "pipeline",
    "compute_endpoint",
    "process",
    "agent_profile",
    "decision_policy",
    "automation_rule",
];

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct FoundryOntologyDependency {
    pub(crate) id: Uuid,
    pub(crate) tenant_id: Uuid,
    pub(crate) team_id: Uuid,
    pub(crate) mcp_server_id: Uuid,
    pub(crate) ontology_name: String,
    pub(crate) target_kind: String,
    pub(crate) target_id: Uuid,
    pub(crate) resource_kind: String,
    pub(crate) resource_ref: String,
    pub(crate) required_for_gate: bool,
    pub(crate) policy_name: Option<String>,
    pub(crate) created_by: String,
    pub(crate) created_at: DateTime<Utc>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct CreateFoundryOntologyDependencyRequest {
    pub(crate) mcp_server_id: Uuid,
    #[serde(default)]
    pub(crate) ontology_name: Option<String>,
    pub(crate) target_kind: String,
    pub(crate) target_id: Uuid,
    pub(crate) resource_kind: String,
    pub(crate) resource_ref: String,
    #[serde(default = "default_true")]
    pub(crate) required_for_gate: bool,
    #[serde(default)]
    pub(crate) policy_name: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
pub(crate) struct FoundryDependencyFilter {
    #[serde(default)]
    pub(crate) mcp_server_id: Option<Uuid>,
    #[serde(default)]
    pub(crate) ontology_name: Option<String>,
    #[serde(default)]
    pub(crate) target_kind: Option<String>,
    #[serde(default)]
    pub(crate) target_id: Option<Uuid>,
    #[serde(default)]
    pub(crate) resource_kind: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct FoundryChangedPropertyInput {
    pub(crate) object_type: String,
    pub(crate) property: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
pub(crate) enum FoundryChangedLinkTypeInput {
    Name(String),
    Detailed {
        #[serde(alias = "linkType")]
        link_type: String,
        #[serde(default, alias = "changeKind")]
        change_kind: Option<String>,
    },
}

pub(crate) fn normalize_changed_link_type_input(
    input: &FoundryChangedLinkTypeInput,
) -> Result<Value, AppError> {
    match input {
        FoundryChangedLinkTypeInput::Name(raw) => {
            let clean = validate_foundry_bounded_text(raw, "changed_link_types", 120)?;
            Ok(json!(clean))
        }
        FoundryChangedLinkTypeInput::Detailed {
            link_type,
            change_kind,
        } => {
            let clean =
                validate_foundry_bounded_text(link_type, "changed_link_types.link_type", 120)?;
            let mut obj = Map::new();
            obj.insert("linkType".to_string(), json!(clean));
            if let Some(kind) = change_kind.as_deref() {
                let trimmed = kind.trim();
                if !ALLOWED_LINK_TYPE_CHANGE_KINDS.contains(&trimmed) {
                    return Err(AppError::bad_request(format!(
                        "changed_link_types.change_kind must be one of: {}",
                        ALLOWED_LINK_TYPE_CHANGE_KINDS.join(", ")
                    )));
                }
                obj.insert("changeKind".to_string(), json!(trimmed));
            }
            Ok(Value::Object(obj))
        }
    }
}

#[derive(Debug, Clone, Default, Deserialize)]
pub(crate) struct FoundryImpactEvalTarget {
    pub(crate) agent_id: Uuid,
    #[serde(default)]
    pub(crate) agent_version_id: Option<Uuid>,
    #[serde(default)]
    pub(crate) runtime_adapter: Option<String>,
    #[serde(default)]
    pub(crate) runtime_profile_id: Option<Uuid>,
    #[serde(default)]
    pub(crate) label: Option<String>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct FoundryChangeImpactAnalysisRequest {
    pub(crate) mcp_server_id: Uuid,
    #[serde(default)]
    pub(crate) ontology_name: Option<String>,
    #[serde(default)]
    pub(crate) ontology_release: Option<String>,
    #[serde(default)]
    pub(crate) changed_properties: Vec<FoundryChangedPropertyInput>,
    #[serde(default)]
    pub(crate) source_fields: Vec<String>,
    #[serde(default)]
    pub(crate) pipeline_id: Option<Uuid>,
    #[serde(default, alias = "changedLinkTypes")]
    pub(crate) changed_link_types: Vec<FoundryChangedLinkTypeInput>,
    #[serde(default)]
    pub(crate) changed_interfaces: Vec<String>,
    #[serde(default)]
    pub(crate) changed_functions: Vec<String>,
    #[serde(default)]
    pub(crate) changed_actions: Vec<String>,
    #[serde(default)]
    pub(crate) changed_compute_endpoints: Vec<String>,
    #[serde(default)]
    pub(crate) bundle_digest: Option<String>,
    #[serde(default, alias = "policyDigest")]
    pub(crate) policy_digest: Option<String>,
    #[serde(default, alias = "evaluationSuiteDigest")]
    pub(crate) evaluation_suite_digest: Option<String>,
    #[serde(default)]
    pub(crate) trigger_evals: bool,
    #[serde(default)]
    pub(crate) require_matched_targets: Option<bool>,
    #[serde(default)]
    pub(crate) min_score: Option<f64>,
    #[serde(default)]
    pub(crate) default_agent_id: Option<Uuid>,
    #[serde(default)]
    pub(crate) eval_targets: HashMap<Uuid, FoundryImpactEvalTarget>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct FoundryPropertyRef {
    pub(crate) object_type: String,
    pub(crate) property: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct FoundryAutomationRuleRef {
    pub(crate) id: String,
    pub(crate) name: String,
    pub(crate) enabled: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct FoundryObjectSetRef {
    pub(crate) id: String,
    pub(crate) name: String,
    pub(crate) mode: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct FoundryQueryRef {
    pub(crate) id: String,
    pub(crate) kind: String,
    pub(crate) name: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub(crate) struct FoundryImpactBlastRadius {
    pub(crate) affected_properties: Vec<FoundryPropertyRef>,
    pub(crate) affected_object_types: Vec<String>,
    #[serde(default)]
    pub(crate) affected_link_types: Vec<String>,
    #[serde(default)]
    pub(crate) affected_object_sets: Vec<FoundryObjectSetRef>,
    #[serde(default)]
    pub(crate) affected_queries: Vec<FoundryQueryRef>,
    pub(crate) affected_data_sources: Vec<String>,
    pub(crate) affected_derived_properties: Vec<FoundryPropertyRef>,
    pub(crate) affected_interfaces: Vec<String>,
    pub(crate) affected_functions: Vec<String>,
    pub(crate) affected_actions: Vec<String>,
    pub(crate) affected_agent_profiles: Vec<String>,
    pub(crate) affected_processes: Vec<String>,
    pub(crate) affected_decision_policies: Vec<String>,
    pub(crate) affected_automation_rules: Vec<FoundryAutomationRuleRef>,
    #[serde(default)]
    pub(crate) affected_pipeline_ids: Vec<String>,
    #[serde(default)]
    pub(crate) affected_compute_endpoint_ids: Vec<String>,
    #[serde(default)]
    pub(crate) affected_rids: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct ImpactedWorkflowEntry {
    pub(crate) workflow_definition_id: Uuid,
    pub(crate) workflow_rid: String,
    pub(crate) name: String,
    pub(crate) release_state: String,
    pub(crate) default_agent_id: Uuid,
    pub(crate) eval_gate_refs: Vec<String>,
    pub(crate) matched_resources: Vec<String>,
    pub(crate) dependency_ids: Vec<Uuid>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct RequiredEvalDatasetEntry {
    pub(crate) dataset_id: Uuid,
    pub(crate) dataset_rid: String,
    pub(crate) name: String,
    pub(crate) required_for_gate: bool,
    pub(crate) policy_names: Vec<String>,
    pub(crate) match_reasons: Vec<String>,
    pub(crate) via_workflow_ids: Vec<Uuid>,
    pub(crate) dependency_ids: Vec<Uuid>,
    pub(crate) latest_eval_run_id: Option<Uuid>,
    pub(crate) latest_eval_status: Option<String>,
    pub(crate) latest_eval_score: Option<f64>,
    pub(crate) evidence_status: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) evidence_mismatch_reasons: Vec<String>,
    pub(crate) matched_eval_run_id: Option<Uuid>,
    pub(crate) matched_eval_status: Option<String>,
    pub(crate) matched_eval_score: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) evaluation_evidence: Option<EvaluationEvidence>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct TriggeredImpactEvalRun {
    pub(crate) dataset_id: Uuid,
    pub(crate) dataset_name: String,
    pub(crate) eval_run_id: Option<Uuid>,
    pub(crate) agent_id: Option<Uuid>,
    pub(crate) status: String,
    pub(crate) score: Option<f64>,
    pub(crate) passed: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) evaluation_evidence: Option<EvaluationEvidence>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct ImpactEvalGateSummary {
    pub(crate) min_score: f64,
    pub(crate) impacted_workflow_count: usize,
    pub(crate) required_dataset_count: usize,
    pub(crate) advisory_dataset_count: usize,
    pub(crate) triggered_count: usize,
    pub(crate) passed_count: usize,
    pub(crate) failed_count: usize,
    pub(crate) stale_count: usize,
    pub(crate) missing_count: usize,
    pub(crate) all_required_evals_passed: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct FoundryCrossRepoImpactReport {
    pub(crate) mcp_server_id: Uuid,
    pub(crate) mcp_server_name: String,
    pub(crate) tool_name: String,
    pub(crate) ontology_name: String,
    pub(crate) pinned_ontology: Option<String>,
    pub(crate) pinned_organization_id: Option<String>,
    pub(crate) ontology_release: Option<String>,
    pub(crate) bundle_digest: Option<String>,
    pub(crate) impact_digest: String,
    pub(crate) foundry_impact: FoundryImpactBlastRadius,
    pub(crate) impacted_workflows: Vec<ImpactedWorkflowEntry>,
    pub(crate) required_eval_datasets: Vec<RequiredEvalDatasetEntry>,
    pub(crate) triggered_eval_runs: Vec<TriggeredImpactEvalRun>,
    pub(crate) gate_summary: ImpactEvalGateSummary,
    pub(crate) analyzed_at: DateTime<Utc>,
}

pub(crate) fn validate_dependency_target_kind(raw: &str) -> Result<String, AppError> {
    let trimmed = raw.trim();
    if ALLOWED_TARGET_KINDS.contains(&trimmed) {
        Ok(trimmed.to_string())
    } else {
        Err(AppError::bad_request(format!(
            "target_kind must be one of: {}",
            ALLOWED_TARGET_KINDS.join(", ")
        )))
    }
}

pub(crate) fn validate_dependency_resource_kind(raw: &str) -> Result<String, AppError> {
    let trimmed = raw.trim();
    if ALLOWED_RESOURCE_KINDS.contains(&trimmed) {
        Ok(trimmed.to_string())
    } else {
        Err(AppError::bad_request(format!(
            "resource_kind must be one of: {}",
            ALLOWED_RESOURCE_KINDS.join(", ")
        )))
    }
}

fn validate_dependency_resource_ref(resource_kind: &str, raw: &str) -> Result<String, AppError> {
    let ref_str = validate_foundry_bounded_text(raw, "resource_ref", MAX_RESOURCE_REF_LEN)?;
    if ref_str.chars().any(char::is_whitespace) {
        return Err(AppError::bad_request(
            "resource_ref cannot contain whitespace",
        ));
    }
    if resource_kind == "property" || resource_kind == "derived_property" {
        let mut parts = ref_str.split('.');
        let object_type = parts.next().unwrap_or_default();
        let prop_name = parts.next().unwrap_or_default();
        if object_type.is_empty() || prop_name.is_empty() || parts.next().is_some() {
            return Err(AppError::bad_request(
                "property resource_ref must use '<ObjectType>.<property>' format",
            ));
        }
    }
    Ok(ref_str)
}

fn resolve_server_ontology_name(
    server_cfg: &StreamableHttpMcpServerConfig,
    requested: Option<&str>,
) -> Result<String, AppError> {
    let validated_requested = requested
        .map(|value| validate_foundry_ontology_name(value, "ontology_name"))
        .transpose()?;
    match (&server_cfg.pinned_ontology, validated_requested) {
        (Some(pinned), Some(req)) if pinned != &req => Err(AppError::bad_request(format!(
            "ontology_name '{req}' does not match MCP server pinned_ontology '{pinned}'"
        ))),
        (Some(pinned), _) => validate_foundry_ontology_name(pinned, "pinned_ontology"),
        (None, Some(req)) => Ok(req),
        (None, None) => Err(AppError::bad_request(
            "ontology_name is required when the MCP server does not configure pinned_ontology",
        )),
    }
}

pub(crate) async fn register_foundry_ontology_dependency(
    state: &AppState,
    principal: &Principal,
    server: &McpServerRecord,
    input: CreateFoundryOntologyDependencyRequest,
) -> Result<FoundryOntologyDependency, AppError> {
    if server.status != "active" {
        return Err(AppError::bad_request(format!(
            "MCP server '{}' must be active before registering Foundry dependencies",
            server.name
        )));
    }
    if !is_streamable_http_transport(&server.transport) {
        return Err(AppError::bad_request(format!(
            "MCP server '{}' uses transport '{}' but Foundry dependencies require streamable_http",
            server.name, server.transport
        )));
    }
    let server_cfg = StreamableHttpMcpServerConfig::from_config(&server.config)?;
    let ontology_name = resolve_server_ontology_name(&server_cfg, input.ontology_name.as_deref())?;
    let target_kind = validate_dependency_target_kind(&input.target_kind)?;
    let resource_kind = validate_dependency_resource_kind(&input.resource_kind)?;
    let resource_ref = validate_dependency_resource_ref(&resource_kind, &input.resource_ref)?;
    let policy_name = input
        .policy_name
        .as_deref()
        .map(validate_foundry_policy_name)
        .transpose()?;

    match target_kind.as_str() {
        "workflow_definition" => {
            let wf = state.get_workflow_definition(input.target_id).await?;
            let auth_req = AuthorizationRequest {
                tenant_id: state.current_tenant_id(),
                permission: Permission::Admin,
                resource_type: "agent".to_string(),
                resource_id: Some(wf.default_agent_id),
            };
            state.authorizer.authorize(principal, &auth_req).await?;
            enforce_resource_scope(state, principal, &auth_req).await?;
            let agent = state.get_agent(wf.default_agent_id).await?;
            if let Some(agent_team_id) = agent.team_id
                && agent_team_id != server.team_id
            {
                return Err(AppError::forbidden(
                    "workflow definition default agent team does not match MCP server team",
                ));
            }
        }
        "eval_dataset" => {
            let exists = state
                .list_eval_datasets()
                .await?
                .into_iter()
                .any(|dataset| dataset.id == input.target_id);
            if !exists {
                return Err(AppError::not_found("eval dataset not found"));
            }
        }
        _ => unreachable!("target_kind already validated"),
    }

    let dependency = FoundryOntologyDependency {
        id: Uuid::new_v4(),
        tenant_id: state.current_tenant_id(),
        team_id: server.team_id,
        mcp_server_id: server.id,
        ontology_name,
        target_kind,
        target_id: input.target_id,
        resource_kind,
        resource_ref,
        required_for_gate: input.required_for_gate,
        policy_name,
        created_by: principal.subject_id.clone(),
        created_at: Utc::now(),
    };

    let saved = state.create_foundry_ontology_dependency(dependency).await?;
    state
        .append_audit_log(new_audit_log(
            None,
            "user",
            None,
            "foundry.dependency_registered",
            "foundry_ontology_dependency",
            Some(saved.id),
            json!({
                "subject": principal.subject_id,
                "mcp_server_id": saved.mcp_server_id,
                "ontology_name": saved.ontology_name,
                "target_kind": saved.target_kind,
                "target_id": saved.target_id,
                "resource_kind": saved.resource_kind,
                "resource_ref": saved.resource_ref,
                "required_for_gate": saved.required_for_gate,
                "policy_name": saved.policy_name,
            }),
        ))
        .await?;
    Ok(saved)
}

fn parse_string_array_field(obj: &Map<String, Value>, key: &str) -> Result<Vec<String>, AppError> {
    let Some(raw) = obj.get(key) else {
        return Ok(Vec::new());
    };
    let Some(items) = raw.as_array() else {
        return Err(AppError::bad_gateway(format!(
            "MDN Foundry ontology_analyze_change_impact returned non-array '{key}'"
        )));
    };
    let mut set = BTreeSet::new();
    for item in items {
        let Some(value) = item.as_str() else {
            return Err(AppError::bad_gateway(format!(
                "MDN Foundry ontology_analyze_change_impact returned non-string entry in '{key}'"
            )));
        };
        let trimmed = value.trim();
        if !trimmed.is_empty() {
            set.insert(trimmed.to_string());
        }
    }
    Ok(set.into_iter().collect())
}

fn parse_property_array_field(
    obj: &Map<String, Value>,
    key: &str,
) -> Result<Vec<FoundryPropertyRef>, AppError> {
    let Some(raw) = obj.get(key) else {
        return Ok(Vec::new());
    };
    let Some(items) = raw.as_array() else {
        return Err(AppError::bad_gateway(format!(
            "MDN Foundry ontology_analyze_change_impact returned non-array '{key}'"
        )));
    };
    let mut set = BTreeSet::new();
    for item in items {
        let Some(entry) = item.as_object() else {
            return Err(AppError::bad_gateway(format!(
                "MDN Foundry ontology_analyze_change_impact returned non-object entry in '{key}'"
            )));
        };
        let object_type = entry
            .get("objectType")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .ok_or_else(|| {
                AppError::bad_gateway(format!(
                    "MDN Foundry ontology_analyze_change_impact '{key}' entry missing objectType"
                ))
            })?;
        let property = entry
            .get("property")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .ok_or_else(|| {
                AppError::bad_gateway(format!(
                    "MDN Foundry ontology_analyze_change_impact '{key}' entry missing property"
                ))
            })?;
        set.insert((object_type.to_string(), property.to_string()));
    }
    Ok(set
        .into_iter()
        .map(|(object_type, property)| FoundryPropertyRef {
            object_type,
            property,
        })
        .collect())
}

fn parse_automation_rules_field(
    obj: &Map<String, Value>,
) -> Result<Vec<FoundryAutomationRuleRef>, AppError> {
    let Some(raw) = obj.get("affectedAutomationRules") else {
        return Ok(Vec::new());
    };
    let Some(items) = raw.as_array() else {
        return Err(AppError::bad_gateway(
            "MDN Foundry ontology_analyze_change_impact returned non-array 'affectedAutomationRules'",
        ));
    };
    let mut parsed = Vec::with_capacity(items.len());
    for item in items {
        let Some(entry) = item.as_object() else {
            return Err(AppError::bad_gateway(
                "MDN Foundry ontology_analyze_change_impact returned non-object automation rule",
            ));
        };
        let id = entry
            .get("id")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .ok_or_else(|| AppError::bad_gateway("affectedAutomationRules entry missing id"))?;
        let name = entry
            .get("name")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .ok_or_else(|| AppError::bad_gateway("affectedAutomationRules entry missing name"))?;
        let enabled = entry
            .get("enabled")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        parsed.push(FoundryAutomationRuleRef {
            id: id.to_string(),
            name: name.to_string(),
            enabled,
        });
    }
    parsed.sort_by(|left, right| {
        left.name
            .cmp(&right.name)
            .then_with(|| left.id.cmp(&right.id))
    });
    Ok(parsed)
}

fn parse_object_sets_field(obj: &Map<String, Value>) -> Result<Vec<FoundryObjectSetRef>, AppError> {
    let Some(raw) = obj.get("affectedObjectSets") else {
        return Ok(Vec::new());
    };
    let Some(items) = raw.as_array() else {
        return Err(AppError::bad_gateway(
            "MDN Foundry ontology_analyze_change_impact returned non-array 'affectedObjectSets'",
        ));
    };
    let mut parsed = Vec::with_capacity(items.len());
    for item in items {
        let Some(entry) = item.as_object() else {
            return Err(AppError::bad_gateway(
                "MDN Foundry ontology_analyze_change_impact returned non-object affectedObjectSets entry",
            ));
        };
        let id = entry
            .get("id")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .ok_or_else(|| AppError::bad_gateway("affectedObjectSets entry missing id"))?;
        let name = entry
            .get("name")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .ok_or_else(|| AppError::bad_gateway("affectedObjectSets entry missing name"))?;
        let mode = entry
            .get("mode")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .unwrap_or("dynamic");
        parsed.push(FoundryObjectSetRef {
            id: id.to_string(),
            name: name.to_string(),
            mode: mode.to_string(),
        });
    }
    parsed.sort_by(|l, r| l.name.cmp(&r.name).then_with(|| l.id.cmp(&r.id)));
    Ok(parsed)
}

fn parse_queries_field(obj: &Map<String, Value>) -> Result<Vec<FoundryQueryRef>, AppError> {
    let Some(raw) = obj.get("affectedQueries") else {
        return Ok(Vec::new());
    };
    let Some(items) = raw.as_array() else {
        return Err(AppError::bad_gateway(
            "MDN Foundry ontology_analyze_change_impact returned non-array 'affectedQueries'",
        ));
    };
    let mut parsed = Vec::with_capacity(items.len());
    for item in items {
        let Some(entry) = item.as_object() else {
            return Err(AppError::bad_gateway(
                "MDN Foundry ontology_analyze_change_impact returned non-object affectedQueries entry",
            ));
        };
        let id = entry
            .get("id")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .ok_or_else(|| AppError::bad_gateway("affectedQueries entry missing id"))?;
        let kind = entry
            .get("kind")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .unwrap_or("ontology_sql_function");
        let name = entry
            .get("name")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .unwrap_or(id);
        parsed.push(FoundryQueryRef {
            id: id.to_string(),
            kind: kind.to_string(),
            name: name.to_string(),
        });
    }
    parsed.sort_by(|l, r| {
        l.kind
            .cmp(&r.kind)
            .then_with(|| l.name.cmp(&r.name))
            .then_with(|| l.id.cmp(&r.id))
    });
    Ok(parsed)
}

fn parse_foundry_impact_report(value: &Value) -> Result<FoundryImpactBlastRadius, AppError> {
    let Some(obj) = value.as_object() else {
        return Err(AppError::bad_gateway(
            "MDN Foundry ontology_analyze_change_impact returned a non-object response",
        ));
    };
    Ok(FoundryImpactBlastRadius {
        affected_properties: parse_property_array_field(obj, "affectedProperties")?,
        affected_object_types: parse_string_array_field(obj, "affectedObjectTypes")?,
        affected_link_types: parse_string_array_field(obj, "affectedLinkTypes")?,
        affected_object_sets: parse_object_sets_field(obj)?,
        affected_queries: parse_queries_field(obj)?,
        affected_data_sources: parse_string_array_field(obj, "affectedDataSources")?,
        affected_derived_properties: parse_property_array_field(obj, "affectedDerivedProperties")?,
        affected_interfaces: parse_string_array_field(obj, "affectedInterfaces")?,
        affected_functions: parse_string_array_field(obj, "affectedFunctions")?,
        affected_actions: parse_string_array_field(obj, "affectedActions")?,
        affected_agent_profiles: parse_string_array_field(obj, "affectedAgentProfiles")?,
        affected_processes: parse_string_array_field(obj, "affectedProcesses")?,
        affected_decision_policies: parse_string_array_field(obj, "affectedDecisionPolicies")?,
        affected_automation_rules: parse_automation_rules_field(obj)?,
        affected_pipeline_ids: parse_string_array_field(obj, "affectedPipelineIds")?,
        affected_compute_endpoint_ids: parse_string_array_field(obj, "affectedComputeEndpointIds")?,
        affected_rids: parse_string_array_field(obj, "affectedRids")?,
    })
}

fn dependency_matches_blast_radius(
    dep: &FoundryOntologyDependency,
    impact: &FoundryImpactBlastRadius,
    affected_property_keys: &BTreeSet<String>,
) -> bool {
    match dep.resource_kind.as_str() {
        "object_type" => {
            impact
                .affected_object_types
                .binary_search(&dep.resource_ref)
                .is_ok()
                || impact
                    .affected_properties
                    .iter()
                    .chain(impact.affected_derived_properties.iter())
                    .any(|prop| prop.object_type == dep.resource_ref)
        }
        "link_type" => impact
            .affected_link_types
            .binary_search(&dep.resource_ref)
            .is_ok(),
        "object_set" => impact
            .affected_object_sets
            .iter()
            .any(|set| set.id == dep.resource_ref || set.name == dep.resource_ref),
        "query" => impact
            .affected_queries
            .iter()
            .any(|q| q.id == dep.resource_ref || q.name == dep.resource_ref),
        "property" | "derived_property" => affected_property_keys.contains(&dep.resource_ref),
        "interface" => impact
            .affected_interfaces
            .binary_search(&dep.resource_ref)
            .is_ok(),
        "function" => impact
            .affected_functions
            .binary_search(&dep.resource_ref)
            .is_ok(),
        "action" => impact
            .affected_actions
            .binary_search(&dep.resource_ref)
            .is_ok(),
        "data_source" => impact
            .affected_data_sources
            .binary_search(&dep.resource_ref)
            .is_ok(),
        "pipeline" => impact
            .affected_pipeline_ids
            .binary_search(&dep.resource_ref)
            .is_ok(),
        "compute_endpoint" => impact
            .affected_compute_endpoint_ids
            .binary_search(&dep.resource_ref)
            .is_ok(),
        "process" => impact
            .affected_processes
            .binary_search(&dep.resource_ref)
            .is_ok(),
        "agent_profile" => impact
            .affected_agent_profiles
            .binary_search(&dep.resource_ref)
            .is_ok(),
        "decision_policy" => impact
            .affected_decision_policies
            .binary_search(&dep.resource_ref)
            .is_ok(),
        "automation_rule" => impact
            .affected_automation_rules
            .iter()
            .any(|rule| rule.id == dep.resource_ref || rule.name == dep.resource_ref),
        _ => false,
    }
}

#[derive(Debug, Clone, Default)]
pub(crate) struct EvalEvidenceExpectation {
    pub(crate) candidate_bundle_digest: Option<String>,
    pub(crate) ontology_release: Option<String>,
    pub(crate) policy_digest: Option<String>,
    pub(crate) evaluation_suite_digest: Option<String>,
    pub(crate) expected_agent_versions_by_dataset: HashMap<Uuid, String>,
}

#[derive(Debug, Clone)]
pub(crate) struct ResolvedFoundryDependencyImpact {
    pub(crate) foundry_impact: FoundryImpactBlastRadius,
    pub(crate) impacted_workflows: Vec<ImpactedWorkflowEntry>,
    pub(crate) required_eval_datasets: Vec<RequiredEvalDatasetEntry>,
    pub(crate) matched_runs_by_dataset: HashMap<Uuid, EvalRun>,
    pub(crate) dataset_workflow_versions: HashMap<Uuid, String>,
    pub(crate) workflows_by_id: HashMap<Uuid, WorkflowDefinition>,
    pub(crate) workflow_matched_resources: HashMap<Uuid, BTreeSet<(String, String)>>,
    pub(crate) dataset_matched_resources: HashMap<Uuid, BTreeSet<(String, String)>>,
}

fn sha256_hex_json(value: &Value) -> String {
    Sha256::digest(value.to_string().as_bytes())
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>()
}

fn compute_workflow_version_digest(wf: &WorkflowDefinition) -> String {
    sha256_hex_json(&json!({
        "id": wf.id,
        "name": wf.name,
        "entrypoint": wf.entrypoint,
        "default_agent_id": wf.default_agent_id,
        "step_graph": wf.step_graph,
        "handoff_rules": wf.handoff_rules,
        "eval_gate_refs": wf.eval_gate_refs,
        "release_state": wf.release_state,
        "updated_at": wf.updated_at.to_rfc3339(),
    }))
}

fn compute_dataset_workflows_version_digest(
    via_workflow_ids: &BTreeSet<Uuid>,
    workflows_by_id: &HashMap<Uuid, WorkflowDefinition>,
) -> Option<String> {
    if via_workflow_ids.is_empty() {
        return None;
    }
    let entries: Vec<Value> = via_workflow_ids
        .iter()
        .filter_map(|wf_id| {
            workflows_by_id.get(wf_id).map(|wf| {
                json!({
                    "workflow_id": wf.id,
                    "version": compute_workflow_version_digest(wf),
                })
            })
        })
        .collect();
    if entries.is_empty() {
        None
    } else {
        Some(sha256_hex_json(&Value::Array(entries)))
    }
}

fn extract_run_evaluation_evidence(run: &EvalRun) -> EvaluationEvidence {
    let mut ev = run
        .details
        .get("evaluation_evidence")
        .and_then(|v| serde_json::from_value::<EvaluationEvidence>(v.clone()).ok())
        .unwrap_or_default();
    if let Some(ref_obj) = run.target_ref.as_object() {
        if ev.candidate_bundle_digest.is_none() {
            ev.candidate_bundle_digest = ref_obj
                .get("candidate_bundle_digest")
                .or_else(|| ref_obj.get("candidateBundleDigest"))
                .or_else(|| ref_obj.get("bundle_digest"))
                .or_else(|| ref_obj.get("bundleDigest"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|v| !v.is_empty())
                .map(ToString::to_string);
        }
        if ev.ontology_release.is_none() {
            ev.ontology_release = ref_obj
                .get("ontology_release")
                .or_else(|| ref_obj.get("ontologyRelease"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|v| !v.is_empty())
                .map(ToString::to_string);
        }
    }
    if ev.agent_version.is_none() && !run.agent_version_id.is_nil() {
        ev.agent_version = Some(run.agent_version_id.to_string());
    }
    if ev.dataset_revision.is_none() {
        ev.dataset_revision = run
            .details
            .get("dataset_revision")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .map(ToString::to_string);
    }
    if ev.execution_result.is_none() {
        ev.execution_result = Some(run.status.clone());
    }
    ev
}

fn evaluate_run_evidence_match(
    run: &EvalRun,
    expectation: &EvalEvidenceExpectation,
    current_dataset_revision: &str,
    expected_workflow_version: Option<&str>,
    expected_agent_version: Option<&str>,
    expected_policy_digest: Option<&str>,
) -> Result<EvaluationEvidence, Vec<String>> {
    let ev = extract_run_evaluation_evidence(run);
    let mut reasons = Vec::new();

    if expectation.candidate_bundle_digest.is_none() && expectation.ontology_release.is_none() {
        reasons.push("candidate_identity_unpinned".to_string());
    }
    if let Some(ref expected_bundle) = expectation.candidate_bundle_digest {
        match ev.candidate_bundle_digest.as_deref() {
            Some(actual) if actual == expected_bundle => {}
            Some(_) => reasons.push("candidate_bundle_digest_mismatch".to_string()),
            None => reasons.push("missing_candidate_bundle_digest".to_string()),
        }
    }
    if let Some(ref expected_release) = expectation.ontology_release {
        match ev.ontology_release.as_deref() {
            Some(actual) if actual == expected_release => {}
            Some(_) => reasons.push("ontology_release_mismatch".to_string()),
            None => reasons.push("missing_ontology_release".to_string()),
        }
    }
    match ev.dataset_revision.as_deref() {
        Some(actual) if actual == current_dataset_revision => {}
        Some(_) => reasons.push("dataset_revision_mismatch".to_string()),
        None => reasons.push("missing_dataset_revision".to_string()),
    }
    if let Some(expected_wf) = expected_workflow_version {
        match ev.workflow_version.as_deref() {
            Some(actual) if actual == expected_wf => {}
            Some(_) => reasons.push("workflow_version_mismatch".to_string()),
            None => reasons.push("missing_workflow_version".to_string()),
        }
    }
    if let Some(expected_av) = expected_agent_version {
        match ev.agent_version.as_deref() {
            Some(actual) if actual == expected_av => {}
            Some(_) => reasons.push("agent_version_mismatch".to_string()),
            None => reasons.push("missing_agent_version".to_string()),
        }
    }
    if let Some(expected_policy) = expected_policy_digest {
        match ev.policy_digest.as_deref() {
            Some(actual) if actual == expected_policy => {}
            Some(_) => reasons.push("policy_digest_mismatch".to_string()),
            None => reasons.push("missing_policy_digest".to_string()),
        }
    }
    if let Some(ref expected_suite) = expectation.evaluation_suite_digest {
        match ev.evaluation_suite_digest.as_deref() {
            Some(actual) if actual == expected_suite => {}
            Some(_) => reasons.push("evaluation_suite_digest_mismatch".to_string()),
            None => reasons.push("missing_evaluation_suite_digest".to_string()),
        }
    }

    if reasons.is_empty() {
        Ok(ev)
    } else {
        Err(reasons)
    }
}

pub(crate) async fn resolve_foundry_dependency_impact(
    state: &AppState,
    mcp_server_id: Uuid,
    ontology_name: Option<&str>,
    impact_report_value: &Value,
    evidence_expectation: &EvalEvidenceExpectation,
) -> Result<ResolvedFoundryDependencyImpact, AppError> {
    let foundry_impact = parse_foundry_impact_report(impact_report_value)?;

    let mut affected_property_keys = BTreeSet::new();
    for prop in foundry_impact
        .affected_properties
        .iter()
        .chain(foundry_impact.affected_derived_properties.iter())
    {
        affected_property_keys.insert(format!("{}.{}", prop.object_type, prop.property));
    }

    let dependencies = state
        .list_foundry_ontology_dependencies(&FoundryDependencyFilter {
            mcp_server_id: Some(mcp_server_id),
            ontology_name: ontology_name.map(ToString::to_string),
            ..Default::default()
        })
        .await?;

    let workflows_by_id: HashMap<Uuid, WorkflowDefinition> = state
        .list_workflow_definitions()
        .await?
        .into_iter()
        .map(|wf| (wf.id, wf))
        .collect();

    let datasets: Vec<EvalDataset> = state.list_eval_datasets().await?;
    let datasets_by_id: HashMap<Uuid, EvalDataset> =
        datasets.iter().cloned().map(|ds| (ds.id, ds)).collect();
    let mut datasets_by_name: HashMap<String, Vec<Uuid>> = HashMap::new();
    for ds in &datasets {
        datasets_by_name
            .entry(ds.name.clone())
            .or_default()
            .push(ds.id);
    }

    #[derive(Default)]
    struct WorkflowAccumulator {
        matched_resources: BTreeSet<String>,
        matched_resource_pairs: BTreeSet<(String, String)>,
        dependency_ids: BTreeSet<Uuid>,
    }

    #[derive(Default)]
    struct DatasetAccumulator {
        required_for_gate: bool,
        policy_names: BTreeSet<String>,
        match_reasons: BTreeSet<String>,
        matched_resource_pairs: BTreeSet<(String, String)>,
        via_workflow_ids: BTreeSet<Uuid>,
        dependency_ids: BTreeSet<Uuid>,
    }

    let mut matched_workflows: BTreeMap<Uuid, WorkflowAccumulator> = BTreeMap::new();
    let mut matched_datasets: BTreeMap<Uuid, DatasetAccumulator> = BTreeMap::new();

    for dep in &dependencies {
        if !dependency_matches_blast_radius(dep, &foundry_impact, &affected_property_keys) {
            continue;
        }
        let resource_tag = format!("{}:{}", dep.resource_kind, dep.resource_ref);
        let resource_pair = (dep.resource_kind.clone(), dep.resource_ref.clone());
        match dep.target_kind.as_str() {
            "workflow_definition" if workflows_by_id.contains_key(&dep.target_id) => {
                let acc = matched_workflows.entry(dep.target_id).or_default();
                acc.matched_resources.insert(resource_tag);
                acc.matched_resource_pairs.insert(resource_pair);
                acc.dependency_ids.insert(dep.id);
            }
            "eval_dataset" if datasets_by_id.contains_key(&dep.target_id) => {
                let acc = matched_datasets.entry(dep.target_id).or_default();
                acc.required_for_gate |= dep.required_for_gate;
                if let Some(ref policy_name) = dep.policy_name {
                    acc.policy_names.insert(policy_name.clone());
                }
                acc.match_reasons
                    .insert(format!("direct_dependency:{resource_tag}"));
                acc.matched_resource_pairs.insert(resource_pair);
                acc.dependency_ids.insert(dep.id);
            }
            _ => {}
        }
    }

    // Transitive linkage 1: impacted WorkflowDefinition.eval_gate_refs -> EvalDataset (by UUID or exact name)
    for workflow_id in matched_workflows.keys().copied().collect::<Vec<_>>() {
        let Some(wf) = workflows_by_id.get(&workflow_id) else {
            continue;
        };
        let wf_resource_pairs = matched_workflows
            .get(&workflow_id)
            .map(|acc| acc.matched_resource_pairs.clone())
            .unwrap_or_default();
        for gate_ref in &wf.eval_gate_refs {
            let trimmed = gate_ref.trim();
            if trimmed.is_empty() {
                continue;
            }
            if let Ok(parsed_id) = Uuid::parse_str(trimmed)
                && datasets_by_id.contains_key(&parsed_id)
            {
                let acc = matched_datasets.entry(parsed_id).or_default();
                acc.required_for_gate = true;
                acc.via_workflow_ids.insert(workflow_id);
                acc.matched_resource_pairs
                    .extend(wf_resource_pairs.iter().cloned());
                acc.match_reasons
                    .insert(format!("workflow_eval_gate_ref:{workflow_id}:{trimmed}"));
            } else if let Some(named_ids) = datasets_by_name.get(trimmed) {
                for dataset_id in named_ids {
                    let acc = matched_datasets.entry(*dataset_id).or_default();
                    acc.required_for_gate = true;
                    acc.via_workflow_ids.insert(workflow_id);
                    acc.matched_resource_pairs
                        .extend(wf_resource_pairs.iter().cloned());
                    acc.match_reasons
                        .insert(format!("workflow_eval_gate_ref:{workflow_id}:{trimmed}"));
                }
            }
        }
    }

    // Transitive linkage 2: EvalCases captured from WorkflowRuns belonging to an impacted WorkflowDefinition
    if !matched_workflows.is_empty() {
        for ds in &datasets {
            let cases = state.list_eval_cases(ds.id).await?;
            let mut matched_wf_ids = BTreeSet::new();
            for case in &cases {
                if let Some(wf_id_str) = case
                    .input
                    .pointer("/source/workflow_definition_id")
                    .and_then(Value::as_str)
                    && let Ok(wf_id) = Uuid::parse_str(wf_id_str)
                    && matched_workflows.contains_key(&wf_id)
                {
                    matched_wf_ids.insert(wf_id);
                }
            }
            if !matched_wf_ids.is_empty() {
                let acc = matched_datasets.entry(ds.id).or_default();
                acc.required_for_gate = true;
                for wf_id in matched_wf_ids {
                    acc.via_workflow_ids.insert(wf_id);
                    if let Some(wf_acc) = matched_workflows.get(&wf_id) {
                        acc.matched_resource_pairs
                            .extend(wf_acc.matched_resource_pairs.iter().cloned());
                    }
                    acc.match_reasons
                        .insert(format!("captured_workflow_trajectory:{wf_id}"));
                }
            }
        }
    }

    let mut workflow_matched_resources = HashMap::new();
    let mut impacted_workflows: Vec<ImpactedWorkflowEntry> = matched_workflows
        .into_iter()
        .filter_map(|(wf_id, acc)| {
            let wf = workflows_by_id.get(&wf_id)?;
            workflow_matched_resources.insert(wf.id, acc.matched_resource_pairs);
            Some(ImpactedWorkflowEntry {
                workflow_definition_id: wf.id,
                workflow_rid: agents_workflow_definition_rid(wf.id),
                name: wf.name.clone(),
                release_state: wf.release_state.clone(),
                default_agent_id: wf.default_agent_id,
                eval_gate_refs: wf.eval_gate_refs.clone(),
                matched_resources: acc.matched_resources.into_iter().collect(),
                dependency_ids: acc.dependency_ids.into_iter().collect(),
            })
        })
        .collect();
    impacted_workflows.sort_by(|left, right| {
        left.name.cmp(&right.name).then_with(|| {
            left.workflow_definition_id
                .cmp(&right.workflow_definition_id)
        })
    });

    let mut dataset_matched_resources = HashMap::new();
    let mut matched_runs_by_dataset = HashMap::new();
    let mut dataset_workflow_versions = HashMap::new();
    let mut required_eval_datasets: Vec<RequiredEvalDatasetEntry> = Vec::new();
    for (dataset_id, acc) in matched_datasets {
        let Some(ds) = datasets_by_id.get(&dataset_id) else {
            continue;
        };
        dataset_matched_resources.insert(ds.id, acc.matched_resource_pairs);
        let cases = state.list_eval_cases(dataset_id).await?;
        let current_dataset_revision = compute_eval_dataset_snapshot_digest(&cases);
        let expected_workflow_version =
            compute_dataset_workflows_version_digest(&acc.via_workflow_ids, &workflows_by_id);
        if let Some(ref wf_ver) = expected_workflow_version {
            dataset_workflow_versions.insert(ds.id, wf_ver.clone());
        }
        let expected_agent_version = evidence_expectation
            .expected_agent_versions_by_dataset
            .get(&dataset_id)
            .map(String::as_str);
        let policy_names: Vec<String> = acc.policy_names.into_iter().collect();
        let expected_policy_digest = evidence_expectation
            .policy_digest
            .as_deref()
            .map(ToString::to_string)
            .or_else(|| (!policy_names.is_empty()).then(|| sha256_hex_json(&json!(policy_names))));

        let mut runs = state.list_eval_runs(Some(dataset_id)).await?;
        runs.sort_by(|left, right| {
            right
                .created_at
                .cmp(&left.created_at)
                .then_with(|| right.id.cmp(&left.id))
        });
        let latest_run = runs.first();

        let mut matched_run: Option<(&EvalRun, EvaluationEvidence)> = None;
        let mut latest_mismatch_reasons: Vec<String> = Vec::new();
        for (idx, run) in runs.iter().enumerate() {
            match evaluate_run_evidence_match(
                run,
                evidence_expectation,
                &current_dataset_revision,
                expected_workflow_version.as_deref(),
                expected_agent_version,
                expected_policy_digest.as_deref(),
            ) {
                Ok(ev) => {
                    matched_run = Some((run, ev));
                    break;
                }
                Err(reasons) => {
                    if idx == 0 {
                        latest_mismatch_reasons = reasons;
                    }
                }
            }
        }

        let (
            evidence_status,
            evidence_mismatch_reasons,
            matched_eval_run_id,
            matched_eval_status,
            matched_eval_score,
            evaluation_evidence,
        ) = if let Some((run, ev)) = matched_run {
            matched_runs_by_dataset.insert(ds.id, run.clone());
            (
                "matched".to_string(),
                Vec::new(),
                Some(run.id),
                Some(run.status.clone()),
                run.score,
                Some(ev),
            )
        } else if let Some(run) = latest_run {
            (
                "stale".to_string(),
                latest_mismatch_reasons,
                None,
                None,
                None,
                Some(extract_run_evaluation_evidence(run)),
            )
        } else {
            ("missing".to_string(), Vec::new(), None, None, None, None)
        };

        required_eval_datasets.push(RequiredEvalDatasetEntry {
            dataset_id: ds.id,
            dataset_rid: agents_eval_dataset_rid(ds.id),
            name: ds.name.clone(),
            required_for_gate: acc.required_for_gate,
            policy_names,
            match_reasons: acc.match_reasons.into_iter().collect(),
            via_workflow_ids: acc.via_workflow_ids.into_iter().collect(),
            dependency_ids: acc.dependency_ids.into_iter().collect(),
            latest_eval_run_id: latest_run.map(|run| run.id),
            latest_eval_status: latest_run.map(|run| run.status.clone()),
            latest_eval_score: latest_run.and_then(|run| run.score),
            evidence_status,
            evidence_mismatch_reasons,
            matched_eval_run_id,
            matched_eval_status,
            matched_eval_score,
            evaluation_evidence,
        });
    }
    required_eval_datasets.sort_by(|left, right| {
        right
            .required_for_gate
            .cmp(&left.required_for_gate)
            .then_with(|| left.name.cmp(&right.name))
            .then_with(|| left.dataset_id.cmp(&right.dataset_id))
    });

    Ok(ResolvedFoundryDependencyImpact {
        foundry_impact,
        impacted_workflows,
        required_eval_datasets,
        matched_runs_by_dataset,
        dataset_workflow_versions,
        workflows_by_id,
        workflow_matched_resources,
        dataset_matched_resources,
    })
}

pub(crate) async fn analyze_foundry_change_impact(
    state: &AppState,
    principal: &Principal,
    server: &McpServerRecord,
    input: FoundryChangeImpactAnalysisRequest,
) -> Result<FoundryCrossRepoImpactReport, AppError> {
    if input.changed_properties.is_empty()
        && input.source_fields.is_empty()
        && input.pipeline_id.is_none()
        && input.changed_link_types.is_empty()
        && input.changed_interfaces.is_empty()
        && input.changed_functions.is_empty()
        && input.changed_actions.is_empty()
        && input.changed_compute_endpoints.is_empty()
    {
        return Err(AppError::bad_request(
            "impact analysis requires at least one change seed (changed_properties, source_fields, pipeline_id, changed_link_types, changed_interfaces, changed_functions, changed_actions, or changed_compute_endpoints)",
        ));
    }
    if input.changed_properties.len() > MAX_CHANGED_PROPERTIES {
        return Err(AppError::bad_request(format!(
            "changed_properties exceeds max length of {MAX_CHANGED_PROPERTIES}"
        )));
    }
    if input.source_fields.len() > MAX_SOURCE_FIELDS {
        return Err(AppError::bad_request(format!(
            "source_fields exceeds max length of {MAX_SOURCE_FIELDS}"
        )));
    }
    if input.changed_link_types.len() > MAX_CHANGED_ENTITIES
        || input.changed_interfaces.len() > MAX_CHANGED_ENTITIES
        || input.changed_functions.len() > MAX_CHANGED_ENTITIES
        || input.changed_actions.len() > MAX_CHANGED_ENTITIES
        || input.changed_compute_endpoints.len() > MAX_CHANGED_ENTITIES
    {
        return Err(AppError::bad_request(format!(
            "changed entity lists exceed max length of {MAX_CHANGED_ENTITIES}"
        )));
    }
    if input.eval_targets.len() > MAX_EVAL_TARGETS {
        return Err(AppError::bad_request(format!(
            "eval_targets exceeds max length of {MAX_EVAL_TARGETS}"
        )));
    }
    let min_score = input.min_score.unwrap_or(DEFAULT_IMPACT_EVAL_MIN_SCORE);
    if !min_score.is_finite() || !(0.0..=1.0).contains(&min_score) {
        return Err(AppError::bad_request(
            "min_score must be a finite number between 0.0 and 1.0",
        ));
    }

    let ontology_release = input
        .ontology_release
        .as_deref()
        .map(|value| {
            validate_foundry_bounded_text(value, "ontology_release", MAX_RELEASE_OR_DIGEST_LEN)
        })
        .transpose()?;
    let bundle_digest = input
        .bundle_digest
        .as_deref()
        .map(|value| {
            validate_foundry_bounded_text(value, "bundle_digest", MAX_RELEASE_OR_DIGEST_LEN)
        })
        .transpose()?;
    let policy_digest = input
        .policy_digest
        .as_deref()
        .map(|value| {
            validate_foundry_bounded_text(value, "policy_digest", MAX_RELEASE_OR_DIGEST_LEN)
        })
        .transpose()?;
    let evaluation_suite_digest = input
        .evaluation_suite_digest
        .as_deref()
        .map(|value| {
            validate_foundry_bounded_text(
                value,
                "evaluation_suite_digest",
                MAX_RELEASE_OR_DIGEST_LEN,
            )
        })
        .transpose()?;

    let mut changed_properties_json = Vec::with_capacity(input.changed_properties.len());
    for prop in &input.changed_properties {
        let object_type = validate_foundry_bounded_text(&prop.object_type, "object_type", 120)?;
        let property = validate_foundry_bounded_text(&prop.property, "property", 120)?;
        changed_properties_json.push(json!({
            "objectType": object_type,
            "property": property,
        }));
    }

    let mut source_fields_clean = Vec::with_capacity(input.source_fields.len());
    for field in &input.source_fields {
        source_fields_clean.push(validate_foundry_bounded_text(field, "source_fields", 256)?);
    }
    let changed_link_types_json: Vec<Value> = input
        .changed_link_types
        .iter()
        .map(normalize_changed_link_type_input)
        .collect::<Result<_, _>>()?;
    let changed_interfaces_clean: Vec<String> = input
        .changed_interfaces
        .iter()
        .map(|v| validate_foundry_bounded_text(v, "changed_interfaces", 120))
        .collect::<Result<_, _>>()?;
    let changed_functions_clean: Vec<String> = input
        .changed_functions
        .iter()
        .map(|v| validate_foundry_bounded_text(v, "changed_functions", 120))
        .collect::<Result<_, _>>()?;
    let changed_actions_clean: Vec<String> = input
        .changed_actions
        .iter()
        .map(|v| validate_foundry_bounded_text(v, "changed_actions", 120))
        .collect::<Result<_, _>>()?;
    let changed_compute_endpoints_clean: Vec<String> = input
        .changed_compute_endpoints
        .iter()
        .map(|v| {
            let trimmed = validate_foundry_bounded_text(v, "changed_compute_endpoints", 120)?;
            Uuid::parse_str(&trimmed)
                .map(|id| id.to_string())
                .map_err(|_| {
                    AppError::bad_request(format!(
                        "changed_compute_endpoints entry '{trimmed}' must be a valid UUID"
                    ))
                })
        })
        .collect::<Result<_, _>>()?;

    let server_cfg = validate_governed_foundry_server(server, FOUNDRY_TOOL_ANALYZE_CHANGE_IMPACT)?;
    let ontology_name = resolve_server_ontology_name(&server_cfg, input.ontology_name.as_deref())?;
    let pinned_ontology = server_cfg.pinned_ontology.clone();
    let pinned_organization_id = server_cfg.pinned_organization_id.clone();

    // Pre-RPC validation of explicitly requested eval agents to avoid leaking outbound RPCs on invalid/cross-team targets
    if let Some(default_agent_id) = input.default_agent_id {
        let _ = state.get_agent(default_agent_id).await?;
    }
    for target in input.eval_targets.values() {
        let _ = state.get_agent(target.agent_id).await?;
    }

    let secrets = resolve_mcp_runtime_secrets(state, server).await?;
    let bearer_token = secrets
        .bearer_token
        .as_ref()
        .map(SecretValue::expose_for_provider_use);

    let mut payload = Map::new();
    payload.insert(
        "changedProperties".to_string(),
        Value::Array(changed_properties_json),
    );
    payload.insert("sourceFields".to_string(), json!(source_fields_clean));
    if let Some(pipeline_id) = input.pipeline_id {
        payload.insert("pipelineId".to_string(), json!(pipeline_id.to_string()));
    }
    if !changed_link_types_json.is_empty() {
        payload.insert(
            "changedLinkTypes".to_string(),
            Value::Array(changed_link_types_json),
        );
    }
    if !changed_interfaces_clean.is_empty() {
        payload.insert(
            "changedInterfaces".to_string(),
            json!(changed_interfaces_clean),
        );
    }
    if !changed_functions_clean.is_empty() {
        payload.insert(
            "changedFunctions".to_string(),
            json!(changed_functions_clean),
        );
    }
    if !changed_actions_clean.is_empty() {
        payload.insert("changedActions".to_string(), json!(changed_actions_clean));
    }
    if !changed_compute_endpoints_clean.is_empty() {
        payload.insert(
            "changedComputeEndpoints".to_string(),
            json!(changed_compute_endpoints_clean),
        );
    }
    if let Some(ref release) = ontology_release {
        payload.insert("ontologyRelease".to_string(), json!(release));
    }
    if pinned_ontology.is_none() {
        payload.insert("_ontology".to_string(), json!(ontology_name));
    }

    let trace = StreamableHttpMcpTraceContext {
        tenant_id: Some(state.current_tenant_id()),
        session_id: None,
        tool_call_id: None,
    };
    let response = call_streamable_http_mcp_tool(
        server_cfg,
        FOUNDRY_TOOL_ANALYZE_CHANGE_IMPACT,
        &Value::Object(payload),
        &crate::mcp_identity::McpIdentity::Service(bearer_token),
        &trace,
    )
    .await?;
    let mut expected_agent_versions_by_dataset = HashMap::new();
    for (dataset_id, target) in &input.eval_targets {
        if let Some(av_id) = target.agent_version_id {
            expected_agent_versions_by_dataset.insert(*dataset_id, av_id.to_string());
        }
    }
    let evidence_expectation = EvalEvidenceExpectation {
        candidate_bundle_digest: bundle_digest.clone(),
        ontology_release: ontology_release.clone(),
        policy_digest: policy_digest.clone(),
        evaluation_suite_digest: evaluation_suite_digest.clone(),
        expected_agent_versions_by_dataset,
    };
    let resolved = resolve_foundry_dependency_impact(
        state,
        server.id,
        Some(&ontology_name),
        &response.result,
        &evidence_expectation,
    )
    .await?;
    let foundry_impact = resolved.foundry_impact;
    let impacted_workflows = resolved.impacted_workflows;
    let mut required_eval_datasets = resolved.required_eval_datasets;
    let matched_runs_by_dataset = resolved.matched_runs_by_dataset;
    let dataset_workflow_versions = resolved.dataset_workflow_versions;
    let workflows_by_id = resolved.workflows_by_id;

    let mut triggered_eval_runs = Vec::new();
    let mut triggered_evidence_results: HashMap<Uuid, Result<EvaluationEvidence, Vec<String>>> =
        HashMap::new();
    let required_entries: Vec<&RequiredEvalDatasetEntry> = required_eval_datasets
        .iter()
        .filter(|entry| entry.required_for_gate)
        .collect();
    let advisory_dataset_count = required_eval_datasets.len() - required_entries.len();

    if input.trigger_evals {
        if required_entries.len() > MAX_IMPACT_TRIGGERED_EVAL_DATASETS {
            return Err(AppError::bad_request(format!(
                "impact analysis matched {} required eval datasets, exceeding trigger limit of {MAX_IMPACT_TRIGGERED_EVAL_DATASETS}",
                required_entries.len()
            )));
        }

        for entry in &required_entries {
            let bound_policy_digest = policy_digest.clone().or_else(|| {
                (!entry.policy_names.is_empty())
                    .then(|| sha256_hex_json(&json!(entry.policy_names)))
            });
            let bound_evidence = EvaluationEvidence {
                candidate_bundle_digest: bundle_digest.clone(),
                ontology_release: ontology_release.clone(),
                agent_version: None,
                workflow_version: dataset_workflow_versions.get(&entry.dataset_id).cloned(),
                dataset_revision: None,
                evaluation_suite_digest: evaluation_suite_digest.clone(),
                policy_digest: bound_policy_digest.clone(),
                execution_result: None,
            };
            let resolved_run_input =
                if let Some(override_target) = input.eval_targets.get(&entry.dataset_id) {
                    Some(CreateEvalRun {
                        agent_id: override_target.agent_id,
                        agent_version_id: override_target.agent_version_id,
                        runtime_adapter: override_target.runtime_adapter.clone(),
                        runtime_profile_id: override_target.runtime_profile_id,
                        label: override_target
                            .label
                            .clone()
                            .or_else(|| Some(format!("foundry-impact:{ontology_name}"))),
                        evaluation_evidence: Some(bound_evidence),
                        ..Default::default()
                    })
                } else if let Some(default_agent_id) = input.default_agent_id {
                    Some(CreateEvalRun {
                        agent_id: default_agent_id,
                        agent_version_id: None,
                        runtime_adapter: None,
                        runtime_profile_id: None,
                        label: Some(format!("foundry-impact:{ontology_name}")),
                        evaluation_evidence: Some(bound_evidence),
                        ..Default::default()
                    })
                } else {
                    entry
                        .via_workflow_ids
                        .iter()
                        .find_map(|wf_id| workflows_by_id.get(wf_id))
                        .map(|wf| CreateEvalRun {
                            agent_id: wf.default_agent_id,
                            agent_version_id: None,
                            runtime_adapter: wf.runtime_adapter.clone(),
                            runtime_profile_id: None,
                            label: Some(format!("foundry-impact:{ontology_name}:{}", wf.name)),
                            evaluation_evidence: Some(bound_evidence),
                            ..Default::default()
                        })
                };

            let Some(run_input) = resolved_run_input else {
                triggered_eval_runs.push(TriggeredImpactEvalRun {
                    dataset_id: entry.dataset_id,
                    dataset_name: entry.name.clone(),
                    eval_run_id: None,
                    agent_id: None,
                    status: "skipped_missing_agent".to_string(),
                    score: None,
                    passed: false,
                    reason: Some(
                        "no agent_id resolved (provide default_agent_id or eval_targets override)"
                            .to_string(),
                    ),
                    evaluation_evidence: None,
                });
                continue;
            };

            let target_agent_id = run_input.agent_id;
            let auth_req = AuthorizationRequest {
                tenant_id: state.current_tenant_id(),
                permission: Permission::Admin,
                resource_type: "agent".to_string(),
                resource_id: Some(target_agent_id),
            };
            state.authorizer.authorize(principal, &auth_req).await?;
            enforce_resource_scope(state, principal, &auth_req).await?;
            let agent = state.get_agent(target_agent_id).await?;
            if let Some(agent_team_id) = agent.team_id
                && agent_team_id != server.team_id
            {
                triggered_eval_runs.push(TriggeredImpactEvalRun {
                    dataset_id: entry.dataset_id,
                    dataset_name: entry.name.clone(),
                    eval_run_id: None,
                    agent_id: Some(target_agent_id),
                    status: "rejected_team_mismatch".to_string(),
                    score: None,
                    passed: false,
                    reason: Some(
                        "resolved eval agent team does not match MCP server team".to_string(),
                    ),
                    evaluation_evidence: None,
                });
                continue;
            }

            let eval_run = state.create_eval_run(entry.dataset_id, run_input).await?;
            let cases = state.list_eval_cases(entry.dataset_id).await?;
            let current_dataset_revision = compute_eval_dataset_snapshot_digest(&cases);
            let expected_agent_version = evidence_expectation
                .expected_agent_versions_by_dataset
                .get(&entry.dataset_id)
                .map(String::as_str);
            let evidence_match = evaluate_run_evidence_match(
                &eval_run,
                &evidence_expectation,
                &current_dataset_revision,
                dataset_workflow_versions
                    .get(&entry.dataset_id)
                    .map(String::as_str),
                expected_agent_version,
                bound_policy_digest.as_deref(),
            );
            let score = eval_run.score;
            let drift_ok = eval_run
                .details
                .pointer("/drift/status")
                .and_then(Value::as_str)
                != Some("regressed");
            let release_gate = validate_eval_run_release_gate(&eval_run, min_score);
            let evidence_ok = evidence_match.is_ok();
            let passed = release_gate.is_ok() && drift_ok && evidence_ok;
            let reason = if passed {
                None
            } else if let Err(ref mismatch_reasons) = evidence_match {
                Some(format!(
                    "evaluation evidence mismatch: {}",
                    mismatch_reasons.join(", ")
                ))
            } else {
                let gate_detail = release_gate
                    .err()
                    .unwrap_or_else(|| "drift regressed".to_string());
                Some(format!(
                    "eval run gate failed ({gate_detail}); drift_ok={drift_ok}"
                ))
            };
            let run_evidence = match &evidence_match {
                Ok(ev) => Some(ev.clone()),
                Err(_) => Some(extract_run_evaluation_evidence(&eval_run)),
            };
            triggered_evidence_results.insert(entry.dataset_id, evidence_match);
            triggered_eval_runs.push(TriggeredImpactEvalRun {
                dataset_id: entry.dataset_id,
                dataset_name: entry.name.clone(),
                eval_run_id: Some(eval_run.id),
                agent_id: Some(eval_run.agent_id),
                status: eval_run.status,
                score,
                passed,
                reason,
                evaluation_evidence: run_evidence,
            });
        }
    }

    // Refresh latest_eval_run_* and matched_eval_run_* fields if eval runs were triggered
    if !triggered_eval_runs.is_empty() {
        let triggered_by_dataset: HashMap<Uuid, &TriggeredImpactEvalRun> = triggered_eval_runs
            .iter()
            .map(|run| (run.dataset_id, run))
            .collect();
        for entry in &mut required_eval_datasets {
            if let Some(triggered) = triggered_by_dataset.get(&entry.dataset_id)
                && let Some(run_id) = triggered.eval_run_id
            {
                entry.latest_eval_run_id = Some(run_id);
                entry.latest_eval_status = Some(triggered.status.clone());
                entry.latest_eval_score = triggered.score;
                entry.evaluation_evidence = triggered.evaluation_evidence.clone();
                match triggered_evidence_results.get(&entry.dataset_id) {
                    Some(Ok(_)) => {
                        entry.matched_eval_run_id = Some(run_id);
                        entry.matched_eval_status = Some(triggered.status.clone());
                        entry.matched_eval_score = triggered.score;
                        entry.evidence_status = "matched".to_string();
                        entry.evidence_mismatch_reasons.clear();
                    }
                    Some(Err(reasons)) => {
                        entry.matched_eval_run_id = None;
                        entry.matched_eval_status = None;
                        entry.matched_eval_score = None;
                        entry.evidence_status = "stale".to_string();
                        entry.evidence_mismatch_reasons = reasons.clone();
                    }
                    None => {}
                }
            }
        }
    }

    let required_dataset_count = required_eval_datasets
        .iter()
        .filter(|entry| entry.required_for_gate)
        .count();
    if input.require_matched_targets.unwrap_or(false) && required_dataset_count == 0 {
        return Err(AppError::conflict(
            "impact analysis matched zero required eval datasets while require_matched_targets=true",
        ));
    }
    let (passed_count, failed_count, stale_count, missing_count) = if input.trigger_evals {
        let mut passed = 0usize;
        let mut failed = 0usize;
        let mut stale = 0usize;
        let mut missing = 0usize;
        for run in &triggered_eval_runs {
            if run.eval_run_id.is_none() {
                missing += 1;
            } else if matches!(
                triggered_evidence_results.get(&run.dataset_id),
                Some(Err(_))
            ) {
                stale += 1;
            } else if run.passed {
                passed += 1;
            } else {
                failed += 1;
            }
        }
        (passed, failed, stale, missing)
    } else {
        let mut passed = 0usize;
        let mut failed = 0usize;
        let mut stale = 0usize;
        let mut missing = 0usize;
        for entry in required_eval_datasets
            .iter()
            .filter(|entry| entry.required_for_gate)
        {
            match entry.evidence_status.as_str() {
                "matched" => {
                    if let Some(run) = matched_runs_by_dataset.get(&entry.dataset_id) {
                        let drift_ok = run.details.pointer("/drift/status").and_then(Value::as_str)
                            != Some("regressed");
                        if validate_eval_run_release_gate(run, min_score).is_ok() && drift_ok {
                            passed += 1;
                        } else {
                            failed += 1;
                        }
                    } else {
                        failed += 1;
                    }
                }
                "stale" => stale += 1,
                _ => missing += 1,
            }
        }
        (passed, failed, stale, missing)
    };
    let all_required_evals_passed = required_dataset_count > 0
        && failed_count == 0
        && stale_count == 0
        && missing_count == 0
        && passed_count == required_dataset_count;

    let gate_summary = ImpactEvalGateSummary {
        min_score,
        impacted_workflow_count: impacted_workflows.len(),
        required_dataset_count,
        advisory_dataset_count,
        triggered_count: triggered_eval_runs.len(),
        passed_count,
        failed_count,
        stale_count,
        missing_count,
        all_required_evals_passed,
    };

    let remote_impact_digest = response
        .result
        .get("impactDigest")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .map(str::to_string);
    let impact_digest = if let Some(remote_digest) = remote_impact_digest {
        remote_digest
    } else {
        let digest_input = json!({
            "mcp_server_id": server.id,
            "ontology_name": ontology_name,
            "ontology_release": ontology_release,
            "bundle_digest": bundle_digest,
            "foundry_impact": foundry_impact,
            "impacted_workflow_ids": impacted_workflows.iter().map(|w| w.workflow_definition_id).collect::<Vec<_>>(),
            "required_eval_dataset_ids": required_eval_datasets.iter().map(|d| (d.dataset_id, d.required_for_gate)).collect::<Vec<_>>(),
        });
        Sha256::digest(digest_input.to_string().as_bytes())
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>()
    };

    let analyzed_at = Utc::now();
    state
        .append_audit_log(new_audit_log(
            None,
            "user",
            None,
            "foundry.impact_analyzed",
            "mcp_server",
            Some(server.id),
            json!({
                "subject": principal.subject_id,
                "mcp_server_id": server.id,
                "mcp_server_name": server.name,
                "ontology_name": ontology_name,
                "ontology_release": ontology_release,
                "bundle_digest": bundle_digest,
                "impact_digest": impact_digest,
                "trigger_evals": input.trigger_evals,
                "impacted_workflow_count": gate_summary.impacted_workflow_count,
                "required_dataset_count": gate_summary.required_dataset_count,
                "triggered_count": gate_summary.triggered_count,
                "all_required_evals_passed": gate_summary.all_required_evals_passed,
            }),
        ))
        .await?;

    Ok(FoundryCrossRepoImpactReport {
        mcp_server_id: server.id,
        mcp_server_name: server.name.clone(),
        tool_name: FOUNDRY_TOOL_ANALYZE_CHANGE_IMPACT.to_string(),
        ontology_name,
        pinned_ontology,
        pinned_organization_id,
        ontology_release,
        bundle_digest,
        impact_digest,
        foundry_impact,
        impacted_workflows,
        required_eval_datasets,
        triggered_eval_runs,
        gate_summary,
        analyzed_at,
    })
}

#[cfg(test)]
mod governance_contract_tests {
    use super::*;

    fn validate_contract_impact_fixture(payload: &Value) -> Result<(), AppError> {
        let obj = payload
            .as_object()
            .ok_or_else(|| AppError::bad_request("payload must be object"))?;
        if let Some(endpoints) = obj.get("changedComputeEndpoints").and_then(Value::as_array) {
            if endpoints.len() > MAX_CHANGED_ENTITIES {
                return Err(AppError::bad_request("changedComputeEndpoints exceeds max"));
            }
            for item in endpoints {
                let raw = item
                    .as_str()
                    .ok_or_else(|| AppError::bad_request("endpoint must be string"))?;
                Uuid::parse_str(raw)
                    .map_err(|_| AppError::bad_request("endpoint must be valid UUID"))?;
            }
        }
        if let Some(links) = obj.get("changedLinkTypes").and_then(Value::as_array) {
            if links.len() > MAX_CHANGED_ENTITIES {
                return Err(AppError::bad_request("changedLinkTypes exceeds max"));
            }
            for item in links {
                let parsed: FoundryChangedLinkTypeInput = serde_json::from_value(item.clone())
                    .map_err(|e| AppError::bad_request(e.to_string()))?;
                let _ = normalize_changed_link_type_input(&parsed)?;
            }
        }
        Ok(())
    }

    #[test]
    fn conforms_to_shared_mdn_governance_contracts_v1_fixtures() {
        let raw =
            include_str!("../../../contracts/ontology-governance/mdn-governance-contracts-v1.json");
        let contract: Value = serde_json::from_str(raw).expect("valid contract JSON");
        assert_eq!(contract["contract"], json!("mdn-governance-contracts-v1"));
        assert_eq!(
            contract["limits"]["maxChangedComputeEndpoints"].as_u64(),
            Some(MAX_CHANGED_ENTITIES as u64)
        );
        for case in contract["fixtures"]["analyzeChangeImpact"]["valid"]
            .as_array()
            .expect("valid cases")
        {
            let name = case["name"].as_str().unwrap_or("unnamed");
            validate_contract_impact_fixture(&case["payload"])
                .unwrap_or_else(|e| panic!("valid fixture '{name}' rejected: {e:?}"));
        }
        for case in contract["fixtures"]["analyzeChangeImpact"]["invalid"]
            .as_array()
            .expect("invalid cases")
        {
            let name = case["name"].as_str().unwrap_or("unnamed");
            assert!(
                validate_contract_impact_fixture(&case["payload"]).is_err(),
                "invalid fixture '{name}' should be rejected"
            );
        }
    }

    #[test]
    fn link_type_object_set_and_query_dependencies_match_blast_radius() {
        let report = parse_foundry_impact_report(&json!({
            "affectedObjectTypes": ["Contract"],
            "affectedLinkTypes": ["ContractHasDeliverable"],
            "affectedObjectSets": [{ "id": "00000000-0000-4000-8000-000000000123", "name": "ContractDeliverables", "mode": "dynamic" }],
            "affectedQueries": [{ "id": "QueryContractDeliverables", "kind": "ontology_sql_function", "name": "QueryContractDeliverables" }]
        }))
        .expect("parse impact report");
        let empty_props = BTreeSet::new();
        let make_dep = |kind: &str, rref: &str| FoundryOntologyDependency {
            id: Uuid::new_v4(),
            tenant_id: Uuid::new_v4(),
            team_id: Uuid::new_v4(),
            mcp_server_id: Uuid::new_v4(),
            ontology_name: "ForgeDeliveryOps".to_string(),
            target_kind: "workflow_definition".to_string(),
            target_id: Uuid::new_v4(),
            resource_kind: kind.to_string(),
            resource_ref: rref.to_string(),
            required_for_gate: true,
            policy_name: None,
            created_by: "tester".to_string(),
            created_at: Utc::now(),
        };
        assert!(dependency_matches_blast_radius(
            &make_dep("link_type", "ContractHasDeliverable"),
            &report,
            &empty_props
        ));
        assert!(!dependency_matches_blast_radius(
            &make_dep("link_type", "CustomerHasContract"),
            &report,
            &empty_props
        ));
        assert!(dependency_matches_blast_radius(
            &make_dep("object_set", "00000000-0000-4000-8000-000000000123"),
            &report,
            &empty_props
        ));
        assert!(dependency_matches_blast_radius(
            &make_dep("query", "QueryContractDeliverables"),
            &report,
            &empty_props
        ));
    }
}
