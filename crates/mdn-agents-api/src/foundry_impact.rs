use std::collections::{BTreeMap, BTreeSet, HashMap};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{
    AppError, AppState, AuthorizationRequest, CreateEvalRun, EvalDataset, McpServerRecord,
    Permission, Principal, WorkflowDefinition, agents_eval_dataset_rid,
    agents_workflow_definition_rid, enforce_resource_scope,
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
const ALLOWED_RESOURCE_KINDS: &[&str] = &[
    "object_type",
    "property",
    "derived_property",
    "interface",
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

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub(crate) struct FoundryImpactBlastRadius {
    pub(crate) affected_properties: Vec<FoundryPropertyRef>,
    pub(crate) affected_object_types: Vec<String>,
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

fn parse_foundry_impact_report(value: &Value) -> Result<FoundryImpactBlastRadius, AppError> {
    let Some(obj) = value.as_object() else {
        return Err(AppError::bad_gateway(
            "MDN Foundry ontology_analyze_change_impact returned a non-object response",
        ));
    };
    Ok(FoundryImpactBlastRadius {
        affected_properties: parse_property_array_field(obj, "affectedProperties")?,
        affected_object_types: parse_string_array_field(obj, "affectedObjectTypes")?,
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

#[derive(Debug, Clone)]
pub(crate) struct ResolvedFoundryDependencyImpact {
    pub(crate) foundry_impact: FoundryImpactBlastRadius,
    pub(crate) impacted_workflows: Vec<ImpactedWorkflowEntry>,
    pub(crate) required_eval_datasets: Vec<RequiredEvalDatasetEntry>,
    pub(crate) workflows_by_id: HashMap<Uuid, WorkflowDefinition>,
    pub(crate) workflow_matched_resources: HashMap<Uuid, BTreeSet<(String, String)>>,
    pub(crate) dataset_matched_resources: HashMap<Uuid, BTreeSet<(String, String)>>,
}

pub(crate) async fn resolve_foundry_dependency_impact(
    state: &AppState,
    mcp_server_id: Uuid,
    ontology_name: Option<&str>,
    impact_report_value: &Value,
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
    let mut required_eval_datasets: Vec<RequiredEvalDatasetEntry> = Vec::new();
    for (dataset_id, acc) in matched_datasets {
        let Some(ds) = datasets_by_id.get(&dataset_id) else {
            continue;
        };
        dataset_matched_resources.insert(ds.id, acc.matched_resource_pairs);
        let latest_run = state
            .list_eval_runs(Some(dataset_id))
            .await?
            .into_iter()
            .max_by_key(|run| (run.created_at, run.id));
        required_eval_datasets.push(RequiredEvalDatasetEntry {
            dataset_id: ds.id,
            dataset_rid: agents_eval_dataset_rid(ds.id),
            name: ds.name.clone(),
            required_for_gate: acc.required_for_gate,
            policy_names: acc.policy_names.into_iter().collect(),
            match_reasons: acc.match_reasons.into_iter().collect(),
            via_workflow_ids: acc.via_workflow_ids.into_iter().collect(),
            dependency_ids: acc.dependency_ids.into_iter().collect(),
            latest_eval_run_id: latest_run.as_ref().map(|run| run.id),
            latest_eval_status: latest_run.as_ref().map(|run| run.status.clone()),
            latest_eval_score: latest_run.as_ref().and_then(|run| run.score),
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
        && input.changed_interfaces.is_empty()
        && input.changed_functions.is_empty()
        && input.changed_actions.is_empty()
        && input.changed_compute_endpoints.is_empty()
    {
        return Err(AppError::bad_request(
            "impact analysis requires at least one change seed (changed_properties, source_fields, pipeline_id, changed_interfaces, changed_functions, changed_actions, or changed_compute_endpoints)",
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
    if input.changed_interfaces.len() > MAX_CHANGED_ENTITIES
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
        .map(|v| validate_foundry_bounded_text(v, "changed_compute_endpoints", 120))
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
        bearer_token,
        &trace,
    )
    .await?;
    let resolved =
        resolve_foundry_dependency_impact(state, server.id, Some(&ontology_name), &response.result)
            .await?;
    let foundry_impact = resolved.foundry_impact;
    let impacted_workflows = resolved.impacted_workflows;
    let mut required_eval_datasets = resolved.required_eval_datasets;
    let workflows_by_id = resolved.workflows_by_id;

    let mut triggered_eval_runs = Vec::new();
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
                        ..Default::default()
                    })
                } else if let Some(default_agent_id) = input.default_agent_id {
                    Some(CreateEvalRun {
                        agent_id: default_agent_id,
                        agent_version_id: None,
                        runtime_adapter: None,
                        runtime_profile_id: None,
                        label: Some(format!("foundry-impact:{ontology_name}")),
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
                });
                continue;
            }

            let eval_run = state.create_eval_run(entry.dataset_id, run_input).await?;
            let score = eval_run.score;
            let case_count_ok = eval_run
                .details
                .get("case_count")
                .and_then(Value::as_u64)
                .is_none_or(|c| c > 0);
            let drift_ok = eval_run
                .details
                .pointer("/drift/status")
                .and_then(Value::as_str)
                != Some("regressed");
            let passed = eval_run.status == "completed"
                && case_count_ok
                && drift_ok
                && score.is_some_and(|value| value.is_finite() && value >= min_score);
            let reason = if passed {
                None
            } else {
                Some(format!(
                    "eval run status='{}' score={:?} case_count_ok={case_count_ok} drift_ok={drift_ok} did not meet min_score={min_score:.2}",
                    eval_run.status, score
                ))
            };
            triggered_eval_runs.push(TriggeredImpactEvalRun {
                dataset_id: entry.dataset_id,
                dataset_name: entry.name.clone(),
                eval_run_id: Some(eval_run.id),
                agent_id: Some(eval_run.agent_id),
                status: eval_run.status,
                score,
                passed,
                reason,
            });
        }
    }

    // Refresh latest_eval_run_* fields if eval runs were triggered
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
    let (passed_count, failed_count, missing_count) = if input.trigger_evals {
        let passed = triggered_eval_runs.iter().filter(|run| run.passed).count();
        let missing = triggered_eval_runs
            .iter()
            .filter(|run| run.eval_run_id.is_none())
            .count();
        let failed = triggered_eval_runs.len() - passed - missing;
        (passed, failed, missing)
    } else {
        let mut passed = 0usize;
        let mut failed = 0usize;
        let mut missing = 0usize;
        for entry in required_eval_datasets
            .iter()
            .filter(|entry| entry.required_for_gate)
        {
            match (entry.latest_eval_status.as_deref(), entry.latest_eval_score) {
                (Some("completed"), Some(score)) if score.is_finite() && score >= min_score => {
                    passed += 1;
                }
                (Some(_), _) => failed += 1,
                (None, _) => missing += 1,
            }
        }
        (passed, failed, missing)
    };
    let all_required_evals_passed = required_dataset_count > 0
        && failed_count == 0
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
