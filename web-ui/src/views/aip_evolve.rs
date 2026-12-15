use gloo_timers::callback::Interval;
use serde_json::{Map, Value, json};
use wasm_bindgen_futures::spawn_local;
use web_sys::{HtmlInputElement, HtmlSelectElement, HtmlTextAreaElement};
use yew::prelude::*;

use super::aip_evals::{EVAL_JUMP_BASELINE_RUN_KEY, EVAL_JUMP_CANDIDATE_RUN_KEY};
use crate::api::{
    EvalDatasetInfo, EvolveComputeReleaseInfo, EvolveFleetAgentGraphInfo, EvolveFleetGraphEdgeInfo,
    EvolveFleetNodeInfo, EvolveFleetRunDetailInfo, EvolveFleetRunInfo, EvolveJobDetailInfo,
    EvolveJobInfo, EvolvePreviewBriefInfo, FdeApplyReceiptInfo, FdeChangeProposalReceiptInfo,
    api_get, api_post, build_fde_approve_body, build_fde_reject_body, format_fde_action_error,
    parse_tool_allowlist_csv,
};
use crate::components::{JsonPreview, KeyMetrics, Panel, StatusLogo};
use crate::state::{ConsoleData, UiLang, View, storage_set};
use crate::{compact_json, label_or, short_id, status_tone};

const EVOLVE_RUNS_ROUTE: &str = "/api/evolve/runs";
const EVOLVE_RUNS_PREVIEW_BRIEF_ROUTE: &str = "/api/evolve/runs/preview-brief";
const EVOLVE_RUN_DETAIL_ROUTE: &str = "/api/evolve/runs/{id}";
const EVOLVE_RUN_EXECUTE_ROUTE: &str = "/api/evolve/runs/{id}/execute";
const EVOLVE_RUN_GRAPH_ROUTE: &str = "/api/evolve/runs/{id}/graph";
const EVOLVE_RUN_RESUME_ROUTE: &str = "/api/evolve/runs/{id}/resume";
const EVOLVE_RUN_CANCEL_ROUTE: &str = "/api/evolve/runs/{id}/cancel";

const FDE_PROPOSAL_DETAIL_ROUTE: &str = "/api/fde/proposals/{id}";
const FDE_PROPOSAL_APPROVE_ROUTE: &str = "/api/fde/proposals/{id}/approve";
const FDE_PROPOSAL_REJECT_ROUTE: &str = "/api/fde/proposals/{id}/reject";
const FDE_PROPOSAL_APPLY_RECEIPT_ROUTE: &str = "/api/fde/proposals/{id}/apply-receipt";
const FDE_PROPOSAL_VERIFY_APPLY_ROUTE: &str = "/api/fde/proposals/{id}/verify-apply";

const EVOLVE_JOBS_ROUTE: &str = "/api/evolve/jobs";
const EVOLVE_JOB_DETAIL_ROUTE: &str = "/api/evolve/jobs/{id}";
const EVOLVE_JOB_RUN_ROUTE: &str = "/api/evolve/jobs/{id}/run";
const EVOLVE_JOB_CANCEL_ROUTE: &str = "/api/evolve/jobs/{id}/cancel";
const EVOLVE_JOB_OBSERVE_LIVE_ROUTE: &str = "/api/evolve/jobs/{id}/observe-live";
const EVOLVE_JOB_INGEST_ML_ROUTE: &str = "/api/evolve/jobs/{id}/ingest-ml-feedback";
const EVOLVE_JOB_REQUEST_COMPUTE_RELEASE_ROUTE: &str =
    "/api/evolve/jobs/{id}/request-compute-release";
const EVOLVE_COMPUTE_RELEASE_DETAIL_ROUTE: &str = "/api/evolve/compute-releases/{id}";
const EVOLVE_COMPUTE_RELEASE_APPROVE_ROUTE: &str = "/api/evolve/compute-releases/{id}/approve";
const EVOLVE_COMPUTE_RELEASE_REJECT_ROUTE: &str = "/api/evolve/compute-releases/{id}/reject";
const EVOLVE_COMPUTE_RELEASE_ROLLBACK_ROUTE: &str = "/api/evolve/compute-releases/{id}/rollback";
const EVAL_DATASETS_ROUTE: &str = "/api/eval/datasets";

pub(crate) const SPECIALIST_ROLES: [&str; 6] = [
    "analysis",
    "test_creation",
    "model_swapping",
    "prompt_engineering",
    "evaluation",
    "proposal_writing",
];

#[derive(Clone, Copy, PartialEq, Eq)]
enum EvolveSurface {
    FleetRuns,
    NativeJobs,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum FleetWizardStep {
    New,
    Review,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct FleetRunDraft {
    pub(crate) title: String,
    pub(crate) mcp_server_id: String,
    pub(crate) workflow_id: String,
    pub(crate) base_revision: String,
    pub(crate) target_ontology: String,
    pub(crate) goal_kind: String,
    pub(crate) goal_text: String,
    pub(crate) target_model_provider: String,
    pub(crate) target_model_name: String,
    pub(crate) validation_kind: String,
    pub(crate) dataset_id: String,
    pub(crate) object_set: String,
    pub(crate) representative_count: String,
    pub(crate) allowed_models_csv: String,
    pub(crate) allow_system_prompt: bool,
    pub(crate) allow_goal: bool,
    pub(crate) max_iterations: String,
    pub(crate) max_cases: String,
    pub(crate) max_spend_usd: String,
    pub(crate) brief: String,
}

impl Default for FleetRunDraft {
    fn default() -> Self {
        Self {
            title: String::new(),
            mcp_server_id: String::new(),
            workflow_id: String::new(),
            base_revision: "1".to_string(),
            target_ontology: String::new(),
            goal_kind: "reduce_cost".to_string(),
            goal_text:
                "Reduce cost and latency while keeping validation pass rate and safety >= baseline."
                    .to_string(),
            target_model_provider: "deepseek".to_string(),
            target_model_name: "deepseek-flash".to_string(),
            validation_kind: "representative_cases".to_string(),
            dataset_id: String::new(),
            object_set: String::new(),
            representative_count: "10".to_string(),
            allowed_models_csv: "deepseek:deepseek-flash, deepseek:deepseek-chat".to_string(),
            allow_system_prompt: true,
            allow_goal: true,
            max_iterations: "5".to_string(),
            max_cases: "10".to_string(),
            max_spend_usd: "5.00".to_string(),
            brief: String::new(),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct GraphNodePosition {
    pub(crate) id: String,
    pub(crate) role: String,
    pub(crate) title: String,
    pub(crate) status: String,
    pub(crate) goal: String,
    pub(crate) summary: String,
    pub(crate) iteration: i32,
    pub(crate) specialist_session_id: Option<String>,
    pub(crate) x_pct: f64,
    pub(crate) y_pct: f64,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct GraphEdgePosition {
    pub(crate) from_id: String,
    pub(crate) to_id: String,
    pub(crate) from_role: String,
    pub(crate) to_role: String,
    pub(crate) x1: f64,
    pub(crate) y1: f64,
    pub(crate) x2: f64,
    pub(crate) y2: f64,
    pub(crate) kind: String,
    pub(crate) label: String,
    pub(crate) is_backend_edge: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct AgentGraphLayout {
    pub(crate) active_iteration: Option<i32>,
    pub(crate) available_iterations: Vec<i32>,
    pub(crate) orchestrator: GraphNodePosition,
    pub(crate) specialists: Vec<GraphNodePosition>,
    pub(crate) edges: Vec<GraphEdgePosition>,
    pub(crate) backend_edge_count: usize,
}

pub(crate) fn available_graph_iterations(nodes: &[EvolveFleetNodeInfo]) -> Vec<i32> {
    let mut iters: Vec<i32> = nodes
        .iter()
        .map(|n| n.iteration)
        .filter(|i| *i > 0)
        .collect();
    iters.sort_unstable();
    iters.dedup();
    iters
}

pub(crate) fn select_graph_iteration(
    nodes: &[EvolveFleetNodeInfo],
    selected: Option<i32>,
    current_iteration: i32,
) -> Option<i32> {
    let available = available_graph_iterations(nodes);
    if let Some(sel) = selected
        && available.contains(&sel)
    {
        return Some(sel);
    }
    if let Some(&latest) = available.last() {
        return Some(latest);
    }
    (current_iteration > 0).then_some(current_iteration)
}

pub(crate) fn specialist_role_label(role: &str, lang: UiLang) -> &'static str {
    match role {
        "orchestrator" => lang.text("Orchestrator", "编排器"),
        "analysis" => lang.text("Analysis", "分析专家"),
        "test_creation" => lang.text("Test Creation", "用例构建"),
        "model_swapping" => lang.text("Model Swapping", "模型替换"),
        "prompt_engineering" => lang.text("Prompt Engineering", "提示词工程"),
        "evaluation" => lang.text("Evaluation", "评测专家"),
        "proposal_writing" => lang.text("Proposal Writing", "提案撰写"),
        _ => lang.text("Specialist", "专家节点"),
    }
}

pub(crate) fn compute_agent_graph_layout(
    nodes: &[EvolveFleetNodeInfo],
    backend_edges: &[EvolveFleetGraphEdgeInfo],
    selected_iteration: Option<i32>,
    current_iteration: i32,
    lang: UiLang,
) -> AgentGraphLayout {
    let available_iterations = available_graph_iterations(nodes);
    let active_iteration = select_graph_iteration(nodes, selected_iteration, current_iteration);
    let scoped_nodes: Vec<&EvolveFleetNodeInfo> = match active_iteration {
        Some(target_it) => nodes
            .iter()
            .filter(|n| n.iteration == target_it || n.iteration == 0)
            .collect(),
        None => nodes.iter().collect(),
    };
    let find_node = |role: &str| {
        // Prefer exact match in active_iteration, picking the latest record for that role.
        active_iteration
            .and_then(|it| {
                scoped_nodes
                    .iter()
                    .rev()
                    .copied()
                    .find(|n| n.role == role && n.iteration == it)
            })
            .or_else(|| scoped_nodes.iter().rev().copied().find(|n| n.role == role))
    };
    let orch_src = find_node("orchestrator");
    let orchestrator = GraphNodePosition {
        id: orch_src.map(|n| n.id.clone()).unwrap_or_default(),
        role: "orchestrator".to_string(),
        title: orch_src
            .map(|n| label_or(&n.title, specialist_role_label("orchestrator", lang)).to_string())
            .unwrap_or_else(|| specialist_role_label("orchestrator", lang).to_string()),
        status: orch_src
            .map(|n| label_or(&n.status, "pending").to_string())
            .unwrap_or_else(|| "pending".to_string()),
        goal: orch_src.map(|n| n.goal.clone()).unwrap_or_default(),
        summary: orch_src.and_then(|n| n.summary.clone()).unwrap_or_default(),
        iteration: orch_src
            .map(|n| n.iteration)
            .unwrap_or_else(|| active_iteration.unwrap_or(0)),
        specialist_session_id: orch_src.and_then(|n| n.specialist_session_id.clone()),
        x_pct: 50.0,
        y_pct: 16.0,
    };

    let coords = [
        (13.0, 52.0),
        (37.5, 52.0),
        (62.5, 52.0),
        (87.0, 52.0),
        (30.0, 82.0),
        (70.0, 82.0),
    ];

    let mut specialists = Vec::with_capacity(SPECIALIST_ROLES.len());
    for (idx, role) in SPECIALIST_ROLES.iter().enumerate() {
        let (x, y) = coords[idx];
        let src = find_node(role);
        specialists.push(GraphNodePosition {
            id: src.map(|n| n.id.clone()).unwrap_or_default(),
            role: (*role).to_string(),
            title: src
                .map(|n| label_or(&n.title, specialist_role_label(role, lang)).to_string())
                .unwrap_or_else(|| specialist_role_label(role, lang).to_string()),
            status: src
                .map(|n| label_or(&n.status, "pending").to_string())
                .unwrap_or_else(|| "pending".to_string()),
            goal: src.map(|n| n.goal.clone()).unwrap_or_default(),
            summary: src.and_then(|n| n.summary.clone()).unwrap_or_default(),
            iteration: src
                .map(|n| n.iteration)
                .unwrap_or_else(|| active_iteration.unwrap_or(0)),
            specialist_session_id: src.and_then(|n| n.specialist_session_id.clone()),
            x_pct: x,
            y_pct: y,
        });
    }

    let lookup_pos = |id_or_role: &str| -> Option<(&str, f64, f64)> {
        let key = id_or_role.trim();
        if key.is_empty() {
            return None;
        }
        if (!orchestrator.id.is_empty() && orchestrator.id == key) || orchestrator.role == key {
            return Some((
                orchestrator.role.as_str(),
                orchestrator.x_pct,
                orchestrator.y_pct,
            ));
        }
        for sp in &specialists {
            if (!sp.id.is_empty() && sp.id == key) || sp.role == key {
                return Some((sp.role.as_str(), sp.x_pct, sp.y_pct));
            }
        }
        None
    };

    let mut edges = Vec::new();
    for edge in backend_edges {
        if let (Some((from_role, x1, y1)), Some((to_role, x2, y2))) =
            (lookup_pos(&edge.from), lookup_pos(&edge.to))
        {
            edges.push(GraphEdgePosition {
                from_id: edge.from.clone(),
                to_id: edge.to.clone(),
                from_role: from_role.to_string(),
                to_role: to_role.to_string(),
                x1,
                y1,
                x2,
                y2,
                kind: label_or(&edge.kind, "handoff").to_string(),
                label: edge.label.clone(),
                is_backend_edge: true,
            });
        }
    }
    let backend_edge_count = edges.len();
    if edges.is_empty() && backend_edges.is_empty() && nodes.is_empty() {
        for sp in &specialists {
            edges.push(GraphEdgePosition {
                from_id: orchestrator.id.clone(),
                to_id: sp.id.clone(),
                from_role: "orchestrator".to_string(),
                to_role: sp.role.clone(),
                x1: orchestrator.x_pct,
                y1: orchestrator.y_pct,
                x2: sp.x_pct,
                y2: sp.y_pct,
                kind: "planned".to_string(),
                label: String::new(),
                is_backend_edge: false,
            });
        }
    }

    AgentGraphLayout {
        active_iteration,
        available_iterations,
        orchestrator,
        specialists,
        edges,
        backend_edge_count,
    }
}

pub(crate) fn can_cancel_fleet_run(
    run_id: &str,
    run_status: Option<&str>,
    executing: bool,
    cancelling: bool,
) -> bool {
    if run_id.trim().is_empty() || cancelling {
        return false;
    }
    if executing {
        return true;
    }
    !matches!(run_status, Some("applied" | "cancelled"))
}

pub(crate) fn format_fleet_confidence(val: &Value) -> String {
    if let Some(s) = val.as_str().map(str::trim).filter(|s| !s.is_empty()) {
        return s.to_string();
    }
    if let Some(obj) = val.as_object() {
        let level = obj
            .get("level")
            .or_else(|| obj.get("rating"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let note = obj
            .get("rationale")
            .or_else(|| obj.get("summary"))
            .or_else(|| obj.get("reason"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        return match (level, note) {
            (Some(l), Some(n)) => format!("{l} — {n}"),
            (Some(l), None) => l.to_string(),
            (None, Some(n)) => n.to_string(),
            (None, None) => "—".to_string(),
        };
    }
    "—".to_string()
}

pub(crate) fn format_signed_pct(val: Option<f64>) -> String {
    match val {
        Some(v) if v.is_finite() => format!("{v:+.1}%"),
        _ => "—".to_string(),
    }
}

pub(crate) fn parse_allowed_models_csv(raw: &str) -> Result<Vec<Value>, String> {
    let entries = parse_tool_allowlist_csv(raw);
    if entries.is_empty() {
        return Err("At least one allowed model (provider:model) is required.".to_string());
    }
    let mut models = Vec::with_capacity(entries.len());
    for entry in entries {
        if let Some((provider, name)) = entry.split_once(':') {
            let p = provider.trim();
            let n = name.trim();
            if p.is_empty() || n.is_empty() {
                return Err(format!(
                    "Invalid model entry '{entry}'; use provider:model."
                ));
            }
            models.push(json!({ "provider": p, "name": n }));
        } else {
            models.push(json!({ "provider": "deepseek", "name": entry }));
        }
    }
    Ok(models)
}

pub(crate) fn build_evolve_fleet_run_body(draft: &FleetRunDraft) -> Result<Value, String> {
    if draft.mcp_server_id.trim().is_empty() {
        return Err("Foundry MCP server ID is required.".to_string());
    }
    if draft.workflow_id.trim().is_empty() {
        return Err("Target workflow ID is required.".to_string());
    }
    if draft.base_revision.trim().is_empty() {
        return Err("Target base revision is required.".to_string());
    }
    let goal_kind = match draft.goal_kind.trim() {
        "migrate_model" | "reduce_cost" | "reduce_latency" | "improve_eval_score" | "custom" => {
            draft.goal_kind.trim()
        }
        other => return Err(format!("Unsupported goal kind '{other}'.")),
    };
    let allowed_models = parse_allowed_models_csv(&draft.allowed_models_csv)?;
    let mut allowed_prompt_fields = Vec::new();
    if draft.allow_system_prompt {
        allowed_prompt_fields.push("systemPrompt");
    }
    if draft.allow_goal {
        allowed_prompt_fields.push("goal");
    }
    let max_iterations = draft
        .max_iterations
        .trim()
        .parse::<i32>()
        .map_err(|_| "max_iterations must be a positive integer.".to_string())?;
    if !(1..=20).contains(&max_iterations) {
        return Err("max_iterations must be between 1 and 20.".to_string());
    }
    let max_cases = draft
        .max_cases
        .trim()
        .parse::<usize>()
        .map_err(|_| "max_cases must be a positive integer.".to_string())?;
    if !(1..=50).contains(&max_cases) {
        return Err("max_cases must be between 1 and 50.".to_string());
    }
    let max_spend_usd = draft
        .max_spend_usd
        .trim()
        .parse::<f64>()
        .map_err(|_| "max_spend_usd must be numeric.".to_string())?;
    if !max_spend_usd.is_finite() || max_spend_usd <= 0.0 {
        return Err("max_spend_usd must be positive.".to_string());
    }

    let mut target = json!({
        "mcp_server_id": draft.mcp_server_id.trim(),
        "workflow_id": draft.workflow_id.trim(),
        "base_revision": draft.base_revision.trim(),
    });
    if !draft.target_ontology.trim().is_empty() {
        target["target_ontology"] = json!(draft.target_ontology.trim());
    }

    let mut goal = json!({
        "kind": goal_kind,
        "text": draft.goal_text.trim(),
    });
    if goal_kind == "migrate_model" && !draft.target_model_name.trim().is_empty() {
        goal["target_model"] = json!({
            "provider": label_or(&draft.target_model_provider, "deepseek"),
            "name": draft.target_model_name.trim(),
        });
    }

    let validation = match draft.validation_kind.trim() {
        "suite" => {
            if draft.dataset_id.trim().is_empty() {
                return Err("Select an Eval Dataset when validation strategy is suite.".to_string());
            }
            json!({ "kind": "suite", "dataset_id": draft.dataset_id.trim() })
        }
        "representative_cases" => {
            let count = draft
                .representative_count
                .trim()
                .parse::<usize>()
                .unwrap_or(10)
                .clamp(1, 50);
            let mut val = json!({ "kind": "representative_cases", "count": count });
            if !draft.object_set.trim().is_empty() {
                val["object_set"] = json!(draft.object_set.trim());
            }
            val
        }
        other => return Err(format!("Unsupported validation kind '{other}'.")),
    };

    let mut body = Map::new();
    if !draft.title.trim().is_empty() {
        body.insert("title".to_string(), json!(draft.title.trim()));
    }
    body.insert("target".to_string(), target);
    body.insert("goal".to_string(), goal);
    body.insert("validation".to_string(), validation);
    body.insert(
        "limits".to_string(),
        json!({
            "allowed_models": allowed_models,
            "allowed_prompt_fields": allowed_prompt_fields,
            "max_iterations": max_iterations,
            "max_cases": max_cases,
            "max_spend_usd": max_spend_usd,
        }),
    );
    if !draft.brief.trim().is_empty() {
        body.insert("brief".to_string(), json!(draft.brief.trim()));
    }
    Ok(Value::Object(body))
}

pub(crate) fn resolve_fleet_node_role<'a>(
    node_id: Option<&str>,
    explicit_role: &'a str,
    fallback: &'a str,
    nodes: &'a [EvolveFleetNodeInfo],
) -> &'a str {
    if let Some(nid) = node_id.map(str::trim).filter(|s| !s.is_empty())
        && let Some(node) = nodes.iter().find(|n| n.id == nid)
        && !node.role.trim().is_empty()
    {
        return node.role.as_str();
    }
    if !explicit_role.trim().is_empty() {
        return explicit_role;
    }
    if !fallback.trim().is_empty() {
        return fallback;
    }
    "fleet"
}

pub(crate) fn build_fde_apply_receipt_body(
    prop: &FdeChangeProposalReceiptInfo,
    outcome: &str,
    published_revision: &str,
    failure_reason: &str,
    notes: &str,
) -> Result<Value, String> {
    let outcome = match outcome.trim() {
        "applied" => "applied",
        "execution_failed" => "execution_failed",
        other => {
            return Err(format!(
                "Explicit receipt outcome must be 'applied' or 'execution_failed' (got '{other}')."
            ));
        }
    };
    let expected_digest = prop
        .artifact_digest
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    if prop.artifact.is_some() && expected_digest.is_none() {
        return Err(
            "Proposal artifact_digest is missing; cannot record apply receipt without expected_artifact_digest."
                .to_string(),
        );
    }
    let wf_id = prop.artifact.as_ref().and_then(|a| a.workflow_id.clone());
    let base_rev = prop.artifact.as_ref().and_then(|a| a.base_revision.clone());
    let cand_rev = prop
        .artifact
        .as_ref()
        .and_then(|a| a.candidate_revision.clone());
    let mut body = Map::new();
    body.insert("outcome".to_string(), json!(outcome));
    if let Some(digest) = expected_digest {
        body.insert("expected_artifact_digest".to_string(), json!(digest));
    }
    if let Some(wf) = wf_id {
        body.insert("workflow_id".to_string(), json!(wf));
    }
    if let Some(base) = &base_rev {
        body.insert("base_revision".to_string(), base.clone());
    }
    if let Some(cand) = cand_rev {
        body.insert("candidate_revision".to_string(), cand);
    }
    if outcome == "applied" {
        let pub_rev = published_revision.trim();
        if pub_rev.is_empty() {
            return Err(
                "Enter the actual published_revision returned by Foundry Gateway before recording an 'applied' receipt."
                    .to_string(),
            );
        }
        if base_rev
            .as_ref()
            .and_then(|v| {
                v.as_str()
                    .map(ToString::to_string)
                    .or_else(|| v.as_i64().map(|n| n.to_string()))
            })
            .is_some_and(|b| b.trim() == pub_rev)
        {
            return Err(
                "published_revision must differ from base_revision when recording an 'applied' receipt."
                    .to_string(),
            );
        }
        body.insert("published_revision".to_string(), json!(pub_rev));
        body.insert("verify_immediately".to_string(), json!(true));
    } else {
        let reason = failure_reason.trim();
        if reason.is_empty() {
            return Err(
                "Enter failure_reason (for example 'stale_base') when recording an 'execution_failed' receipt."
                    .to_string(),
            );
        }
        body.insert("failure_reason".to_string(), json!(reason));
    }
    let trimmed_notes = notes.trim();
    if !trimmed_notes.is_empty() {
        body.insert("result".to_string(), json!({ "notes": trimmed_notes }));
    }
    Ok(Value::Object(body))
}

pub(crate) fn build_fde_verify_apply_body(prop: &FdeChangeProposalReceiptInfo) -> Value {
    let mut body = Map::new();
    if let Some(digest) = prop
        .artifact_digest
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        body.insert("expected_artifact_digest".to_string(), json!(digest));
    }
    Value::Object(body)
}

pub(crate) fn build_evolve_resume_body(
    instructions: &str,
    rebase_base_revision: &str,
    auto_execute: bool,
) -> Result<Value, String> {
    let trimmed = instructions.trim();
    if trimmed.is_empty() {
        return Err("Resume instructions are required.".to_string());
    }
    let mut body = json!({
        "instructions": trimmed,
        "auto_execute": auto_execute,
    });
    if !rebase_base_revision.trim().is_empty() {
        body["rebase_base_revision"] = json!(rebase_base_revision.trim());
    }
    Ok(body)
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn build_native_evolve_job_body(
    target_kind: &str,
    agent_id: &str,
    eval_suite_id: &str,
    holdout_suite_id: &str,
    objective: &str,
    max_rounds_raw: &str,
    trials_raw: &str,
    foundry_mcp_server_id: &str,
    training_compute_endpoint_id: &str,
    inference_compute_endpoint_id: &str,
    holdout_dataset_config_raw: &str,
    allowed_mutation_fields_csv: &str,
    parameter_bounds_raw: &str,
) -> Result<Value, String> {
    let target_kind = match target_kind.trim() {
        "" | "agent_behavior" => "agent_behavior",
        "compute_ml" => "compute_ml",
        "compute_optimizer" => "compute_optimizer",
        other => return Err(format!("Unsupported target_kind '{other}'.")),
    };
    let objective = match objective.trim() {
        "minimize_cost" | "minimize_latency" | "maximize_quality" | "balanced" => objective.trim(),
        other => return Err(format!("Unsupported objective '{other}'.")),
    };
    let max_rounds = max_rounds_raw
        .trim()
        .parse::<i32>()
        .unwrap_or(3)
        .clamp(1, 20);
    let trials = trials_raw.trim().parse::<i32>().unwrap_or(1).clamp(1, 10);
    let mut body = Map::new();
    body.insert("target_kind".to_string(), json!(target_kind));
    body.insert("objective".to_string(), json!(objective));
    body.insert("max_rounds".to_string(), json!(max_rounds));
    body.insert("trials_per_candidate".to_string(), json!(trials));

    if target_kind == "agent_behavior" {
        if agent_id.trim().is_empty() || eval_suite_id.trim().is_empty() {
            return Err(
                "agent_id and eval_suite_id are required for agent_behavior jobs.".to_string(),
            );
        }
        body.insert("agent_id".to_string(), json!(agent_id.trim()));
        body.insert("eval_suite_id".to_string(), json!(eval_suite_id.trim()));
        if !holdout_suite_id.trim().is_empty() {
            body.insert(
                "holdout_eval_suite_id".to_string(),
                json!(holdout_suite_id.trim()),
            );
        }
        if !foundry_mcp_server_id.trim().is_empty() {
            body.insert(
                "foundry_mcp_server_id".to_string(),
                json!(foundry_mcp_server_id.trim()),
            );
        }
    } else {
        if foundry_mcp_server_id.trim().is_empty()
            || training_compute_endpoint_id.trim().is_empty()
            || inference_compute_endpoint_id.trim().is_empty()
        {
            return Err(
                "foundry_mcp_server_id, training_compute_endpoint_id, and inference_compute_endpoint_id are required for compute_ml / compute_optimizer jobs."
                    .to_string(),
            );
        }
        let holdout_cfg: Value = serde_json::from_str(holdout_dataset_config_raw.trim())
            .map_err(|error| format!("Invalid holdout_dataset_config JSON: {error}"))?;
        let Some(holdout_obj) = holdout_cfg.as_object() else {
            return Err("holdout_dataset_config must be a JSON object.".to_string());
        };
        if holdout_obj
            .get("holdout_snapshot_digest")
            .and_then(Value::as_str)
            .map(str::trim)
            .is_none_or(str::is_empty)
        {
            return Err(
                "holdout_dataset_config.holdout_snapshot_digest is required for compute jobs."
                    .to_string(),
            );
        }
        if holdout_obj
            .get("primary_metric")
            .and_then(Value::as_str)
            .map(str::trim)
            .is_none_or(str::is_empty)
        {
            return Err(
                "holdout_dataset_config.primary_metric is required for compute jobs.".to_string(),
            );
        }
        let allowed_fields: Vec<String> = allowed_mutation_fields_csv
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string)
            .collect();
        if allowed_fields.is_empty() {
            return Err(
                "allowed_mutation_fields (comma-separated) is required for compute_ml / compute_optimizer jobs."
                    .to_string(),
            );
        }
        let bounds_val: Value = serde_json::from_str(parameter_bounds_raw.trim())
            .map_err(|error| format!("Invalid parameter_bounds JSON: {error}"))?;
        let Some(bounds_obj) = bounds_val.as_object() else {
            return Err("parameter_bounds must be a JSON object.".to_string());
        };
        for field in &allowed_fields {
            if !bounds_obj.contains_key(field) {
                return Err(format!(
                    "parameter_bounds must define numeric/enum bounds for allowed_mutation_field '{field}'."
                ));
            }
        }
        body.insert(
            "foundry_mcp_server_id".to_string(),
            json!(foundry_mcp_server_id.trim()),
        );
        body.insert(
            "training_compute_endpoint_id".to_string(),
            json!(training_compute_endpoint_id.trim()),
        );
        body.insert(
            "inference_compute_endpoint_id".to_string(),
            json!(inference_compute_endpoint_id.trim()),
        );
        body.insert("holdout_dataset_config".to_string(), holdout_cfg);
        body.insert("allowed_mutation_fields".to_string(), json!(allowed_fields));
        body.insert("parameter_bounds".to_string(), bounds_val);
    }
    Ok(Value::Object(body))
}

pub(crate) fn build_observe_live_body(
    sample_count_raw: &str,
    quality_raw: &str,
    safety_raw: &str,
    latency_raw: &str,
    cost_raw: &str,
    notes: &str,
) -> Result<Value, String> {
    let sample_count = sample_count_raw
        .trim()
        .parse::<i64>()
        .map_err(|_| "sample_count must be a positive integer.".to_string())?;
    if sample_count <= 0 {
        return Err("sample_count must be > 0.".to_string());
    }
    let quality = quality_raw
        .trim()
        .parse::<f64>()
        .map_err(|_| "observed_quality_score must be in [0, 1].".to_string())?;
    let safety = safety_raw
        .trim()
        .parse::<f64>()
        .map_err(|_| "observed_safety_compliance_rate must be in [0, 1].".to_string())?;
    let latency = latency_raw
        .trim()
        .parse::<f64>()
        .map_err(|_| "observed_avg_latency_ms must be >= 0.".to_string())?;
    let cost = cost_raw
        .trim()
        .parse::<f64>()
        .map_err(|_| "observed_avg_cost_usd must be >= 0.".to_string())?;
    if !(0.0..=1.0).contains(&quality) || !(0.0..=1.0).contains(&safety) {
        return Err("Quality and safety rates must be between 0.0 and 1.0.".to_string());
    }
    let mut body = json!({
        "sample_count": sample_count,
        "observed_quality_score": quality,
        "observed_safety_compliance_rate": safety,
        "observed_avg_latency_ms": latency.max(0.0),
        "observed_avg_cost_usd": cost.max(0.0),
    });
    if !notes.trim().is_empty() {
        body["notes"] = json!(notes.trim());
    }
    Ok(body)
}

#[derive(Properties, Clone, PartialEq)]
pub(crate) struct AipEvolveProps {
    pub(crate) data: ConsoleData,
    pub(crate) lang: UiLang,
    pub(crate) on_status: Callback<String>,
    pub(crate) on_view: Callback<View>,
}

#[component]
pub(crate) fn AipEvolveView(props: &AipEvolveProps) -> Html {
    let lang = props.lang;
    let data = &props.data;
    let surface = use_state(|| EvolveSurface::FleetRuns);
    let wizard_open = use_state(|| false);
    let wizard_step = use_state(|| FleetWizardStep::New);
    let refresh = use_state(|| 0_u32);

    // Surface A: Evolve Fleet state
    let fleet_runs = use_state(Vec::<EvolveFleetRunInfo>::new);
    let selected_fleet_id = use_state(String::new);
    let loaded_fleet_id = use_state(String::new);
    let fleet_detail = use_state(|| None::<EvolveFleetRunDetailInfo>);
    let fleet_graph = use_state(|| None::<EvolveFleetAgentGraphInfo>);
    let linked_proposal = use_state(|| None::<FdeChangeProposalReceiptInfo>);
    let selected_role_filter = use_state(String::new);
    let selected_graph_iteration = use_state(|| None::<i32>);
    let fleet_draft = use_state(FleetRunDraft::default);
    let fleet_executing = use_state(|| false);
    let fleet_cancelling = use_state(|| false);
    let fleet_mutating = use_state(|| false);
    let fleet_notice = use_state(String::new);
    let resume_instructions = use_state(String::new);
    let resume_rebase_rev = use_state(String::new);
    let review_comment = use_state(String::new);
    let receipt_outcome = use_state(|| "applied".to_string());
    let receipt_published_rev = use_state(String::new);
    let receipt_failure_reason = use_state(String::new);
    let read_error = use_state(String::new);
    let eval_datasets = use_state(Vec::<EvalDatasetInfo>::new);

    // Surface B: Native Evolve Jobs & Compute Releases state
    let native_jobs = use_state(Vec::<EvolveJobInfo>::new);
    let selected_job_id = use_state(String::new);
    let job_detail = use_state(|| None::<EvolveJobDetailInfo>);
    let compute_release = use_state(|| None::<EvolveComputeReleaseInfo>);
    let native_busy = use_state(|| false);
    let native_notice = use_state(String::new);

    // Create native job form
    let nj_target_kind = use_state(|| "agent_behavior".to_string());
    let nj_agent_id = use_state(String::new);
    let nj_suite_id = use_state(String::new);
    let nj_holdout_id = use_state(String::new);
    let nj_objective = use_state(|| "balanced".to_string());
    let nj_max_rounds = use_state(|| "3".to_string());
    let nj_trials = use_state(|| "1".to_string());
    let nj_mcp_id = use_state(String::new);
    let nj_train_ep_id = use_state(String::new);
    let nj_infer_ep_id = use_state(String::new);
    let nj_holdout_cfg = use_state(|| {
        "{\n  \"holdout_snapshot_digest\": \"\",\n  \"primary_metric\": \"f1\"\n}".to_string()
    });
    let nj_allowed_fields = use_state(|| "learning_rate".to_string());
    let nj_param_bounds = use_state(|| {
        "{\n  \"learning_rate\": {\"kind\": \"float\", \"min\": 0.0001, \"max\": 0.1}\n}"
            .to_string()
    });

    // Observe-live form
    let obs_samples = use_state(|| "50".to_string());
    let obs_quality = use_state(|| "0.94".to_string());
    let obs_safety = use_state(|| "1.0".to_string());
    let obs_latency = use_state(|| "420".to_string());
    let obs_cost = use_state(|| "0.008".to_string());
    let obs_notes = use_state(String::new);
    let release_decision_reason = use_state(String::new);

    // Load collections
    {
        let fleet_runs = fleet_runs.clone();
        let native_jobs = native_jobs.clone();
        let eval_datasets = eval_datasets.clone();
        let read_error = read_error.clone();
        use_effect_with(*refresh, move |_| {
            let active = std::rc::Rc::new(std::cell::Cell::new(true));
            let active_task = active.clone();
            spawn_local(async move {
                let mut errs = Vec::new();
                match api_get::<Vec<EvolveFleetRunInfo>>(EVOLVE_RUNS_ROUTE).await {
                    Ok(list) if active_task.get() => fleet_runs.set(list),
                    Err(error) if active_task.get() => errs.push(format!("Evolve runs: {error}")),
                    _ => {}
                }
                match api_get::<Vec<EvolveJobInfo>>(EVOLVE_JOBS_ROUTE).await {
                    Ok(list) if active_task.get() => native_jobs.set(list),
                    Err(error) if active_task.get() => errs.push(format!("Evolve jobs: {error}")),
                    _ => {}
                }
                match api_get::<Vec<EvalDatasetInfo>>(EVAL_DATASETS_ROUTE).await {
                    Ok(list) if active_task.get() => eval_datasets.set(list),
                    Err(error) if active_task.get() => errs.push(format!("Eval datasets: {error}")),
                    _ => {}
                }
                if active_task.get() {
                    read_error.set(errs.join(" | "));
                }
            });
            move || active.set(false)
        });
    }

    let effective_fleet_id =
        if !selected_fleet_id.is_empty() && fleet_runs.iter().any(|r| r.id == *selected_fleet_id) {
            (*selected_fleet_id).clone()
        } else {
            fleet_runs.first().map(|r| r.id.clone()).unwrap_or_default()
        };

    // Clear out-of-band proposal review/receipt inputs and graph iteration selection whenever selected Fleet Run changes.
    {
        let fid = effective_fleet_id.clone();
        let review_comment = review_comment.clone();
        let receipt_outcome = receipt_outcome.clone();
        let receipt_published_rev = receipt_published_rev.clone();
        let receipt_failure_reason = receipt_failure_reason.clone();
        let selected_graph_iteration = selected_graph_iteration.clone();
        let selected_role_filter = selected_role_filter.clone();
        use_effect_with(fid, move |_| {
            review_comment.set(String::new());
            receipt_outcome.set("applied".to_string());
            receipt_published_rev.set(String::new());
            receipt_failure_reason.set(String::new());
            selected_graph_iteration.set(None);
            selected_role_filter.set(String::new());
            || ()
        });
    }

    // Load Fleet Run detail + Agent Graph + linked FDE proposal (preserving existing state across same-run refreshes)
    {
        let fid = effective_fleet_id.clone();
        let loaded_fleet_id = loaded_fleet_id.clone();
        let fleet_detail = fleet_detail.clone();
        let fleet_graph = fleet_graph.clone();
        let linked_proposal = linked_proposal.clone();
        let read_error = read_error.clone();
        use_effect_with((fid, *refresh), move |(fid, _)| {
            let active = std::rc::Rc::new(std::cell::Cell::new(true));
            if *loaded_fleet_id != *fid {
                fleet_detail.set(None);
                fleet_graph.set(None);
                linked_proposal.set(None);
                loaded_fleet_id.set(fid.clone());
            }
            if !fid.is_empty() {
                let detail_path = EVOLVE_RUN_DETAIL_ROUTE.replace("{id}", fid);
                let graph_path = EVOLVE_RUN_GRAPH_ROUTE.replace("{id}", fid);
                let active_task = active.clone();
                spawn_local(async move {
                    match api_get::<EvolveFleetRunDetailInfo>(&detail_path).await {
                        Ok(detail) if active_task.get() => {
                            let prop_id = detail
                                .proposal
                                .as_ref()
                                .map(|p| p.effective_id().to_string())
                                .or_else(|| detail.run.proposal_id.clone());
                            if let Some(prop) = detail.proposal.clone() {
                                linked_proposal.set(Some(prop));
                            } else if let Some(pid) = prop_id.filter(|s| !s.is_empty()) {
                                let prop_path = FDE_PROPOSAL_DETAIL_ROUTE.replace("{id}", &pid);
                                match api_get::<FdeChangeProposalReceiptInfo>(&prop_path).await {
                                    Ok(prop) if active_task.get() => {
                                        linked_proposal.set(Some(prop))
                                    }
                                    Err(error) if active_task.get() => {
                                        linked_proposal.set(None);
                                        read_error
                                            .set(format!("Proposal readback failed: {error}"));
                                    }
                                    _ => {}
                                }
                            } else {
                                linked_proposal.set(None);
                            }
                            if active_task.get() {
                                fleet_detail.set(Some(detail));
                            }
                        }
                        Err(error) if active_task.get() => {
                            read_error.set(format!("Fleet run detail failed: {error}"));
                        }
                        _ => {}
                    }
                    match api_get::<EvolveFleetAgentGraphInfo>(&graph_path).await {
                        Ok(graph) if active_task.get() => fleet_graph.set(Some(graph)),
                        Err(error) if active_task.get() => {
                            read_error.set(format!("Agent graph readback failed: {error}"));
                        }
                        _ => {}
                    }
                });
            }
            move || active.set(false)
        });
    }

    // Live polling readback while Execute is in-flight or selected run status is 'running'
    {
        let should_poll = !effective_fleet_id.is_empty()
            && (*fleet_executing
                || fleet_detail
                    .as_ref()
                    .is_some_and(|d| d.run.status == "running")
                || fleet_runs
                    .iter()
                    .any(|r| r.id == effective_fleet_id && r.status == "running"));
        let refresh = refresh.clone();
        use_effect_with(should_poll, move |poll| {
            let interval = if *poll {
                Some(Interval::new(2_500, move || {
                    refresh.set(refresh.wrapping_add(1));
                }))
            } else {
                None
            };
            move || drop(interval)
        });
    }

    let effective_job_id =
        if !selected_job_id.is_empty() && native_jobs.iter().any(|j| j.id == *selected_job_id) {
            (*selected_job_id).clone()
        } else {
            native_jobs
                .first()
                .map(|j| j.id.clone())
                .unwrap_or_default()
        };

    // Load Native Evolve Job detail + Compute Release
    {
        let jid = effective_job_id.clone();
        let job_detail = job_detail.clone();
        let compute_release = compute_release.clone();
        let read_error = read_error.clone();
        use_effect_with((jid, *refresh), move |(jid, _)| {
            let active = std::rc::Rc::new(std::cell::Cell::new(true));
            job_detail.set(None);
            compute_release.set(None);
            if !jid.is_empty() {
                let path = EVOLVE_JOB_DETAIL_ROUTE.replace("{id}", jid);
                let active_task = active.clone();
                spawn_local(async move {
                    match api_get::<EvolveJobDetailInfo>(&path).await {
                        Ok(detail) if active_task.get() => {
                            let cr_id = detail.job.compute_release_id.clone();
                            if let Some(cr) = detail.compute_release.clone() {
                                compute_release.set(Some(cr));
                            } else if let Some(cid) = cr_id {
                                let cr_path =
                                    EVOLVE_COMPUTE_RELEASE_DETAIL_ROUTE.replace("{id}", &cid);
                                match api_get::<EvolveComputeReleaseInfo>(&cr_path).await {
                                    Ok(cr) if active_task.get() => compute_release.set(Some(cr)),
                                    Err(error) if active_task.get() => {
                                        compute_release.set(None);
                                        read_error.set(format!(
                                            "Compute release readback failed: {error}"
                                        ));
                                    }
                                    _ => {}
                                }
                            } else {
                                compute_release.set(None);
                            }
                            if active_task.get() {
                                job_detail.set(Some(detail));
                            }
                        }
                        Err(error) if active_task.get() => {
                            job_detail.set(None);
                            compute_release.set(None);
                            read_error.set(format!("Native job detail failed: {error}"));
                        }
                        _ => {}
                    }
                });
            }
            move || active.set(false)
        });
    }

    let on_preview_brief = {
        let fleet_draft = fleet_draft.clone();
        let fleet_mutating = fleet_mutating.clone();
        let fleet_notice = fleet_notice.clone();
        let wizard_step = wizard_step.clone();
        Callback::from(move |_| {
            if *fleet_mutating {
                return;
            }
            let body = match build_evolve_fleet_run_body(&fleet_draft) {
                Ok(b) => b,
                Err(error) => {
                    fleet_notice.set(error);
                    return;
                }
            };
            fleet_mutating.set(true);
            fleet_notice.set(
                lang.text(
                    "Generating editable orchestrator brief…",
                    "正在生成可编辑编排 Brief…",
                )
                .to_string(),
            );
            let fleet_draft = fleet_draft.clone();
            let fleet_mutating = fleet_mutating.clone();
            let fleet_notice = fleet_notice.clone();
            let wizard_step = wizard_step.clone();
            spawn_local(async move {
                match api_post::<EvolvePreviewBriefInfo, _>(EVOLVE_RUNS_PREVIEW_BRIEF_ROUTE, &body)
                    .await
                {
                    Ok(preview) => {
                        let mut next = (*fleet_draft).clone();
                        if next.title.trim().is_empty() {
                            next.title = preview.suggested_title;
                        }
                        next.brief = preview.brief;
                        fleet_draft.set(next);
                        wizard_step.set(FleetWizardStep::Review);
                        fleet_notice.set(format!(
                            "Brief prepared (objective: {}, {} specialists).",
                            preview.engine_objective,
                            preview.specialists.len()
                        ));
                    }
                    Err(error) => fleet_notice.set(format!("Preview brief failed: {error}")),
                }
                fleet_mutating.set(false);
            });
        })
    };

    let on_create_and_evolve = {
        let fleet_draft = fleet_draft.clone();
        let fleet_executing = fleet_executing.clone();
        let fleet_notice = fleet_notice.clone();
        let selected_fleet_id = selected_fleet_id.clone();
        let wizard_open = wizard_open.clone();
        let refresh = refresh.clone();
        let on_status = props.on_status.clone();
        Callback::from(move |_| {
            if *fleet_executing {
                return;
            }
            let body = match build_evolve_fleet_run_body(&fleet_draft) {
                Ok(b) => b,
                Err(error) => {
                    fleet_notice.set(error);
                    return;
                }
            };
            fleet_executing.set(true);
            fleet_notice.set(
                lang.text(
                    "Creating Evolve Fleet run…",
                    "正在创建 Evolve 代理集群运行…",
                )
                .to_string(),
            );
            let fleet_executing = fleet_executing.clone();
            let fleet_notice = fleet_notice.clone();
            let selected_fleet_id = selected_fleet_id.clone();
            let wizard_open = wizard_open.clone();
            let refresh = refresh.clone();
            let on_status = on_status.clone();
            spawn_local(async move {
                match api_post::<EvolveFleetRunInfo, _>(EVOLVE_RUNS_ROUTE, &body).await {
                    Ok(created) => {
                        let run_id = created.id.clone();
                        selected_fleet_id.set(run_id.clone());
                        wizard_open.set(false);
                        refresh.set(refresh.wrapping_add(1));
                        let exec_path = EVOLVE_RUN_EXECUTE_ROUTE.replace("{id}", &run_id);
                        match api_post::<EvolveFleetRunDetailInfo, _>(&exec_path, &json!({})).await
                        {
                            Ok(detail) => {
                                let msg = format!(
                                    "Evolve run {} executed ({}, it {}/{}).",
                                    short_id(&detail.run.id),
                                    detail.run.status,
                                    detail.run.current_iteration,
                                    detail.run.effective_max_iterations()
                                );
                                fleet_notice.set(msg.clone());
                                on_status.emit(msg);
                            }
                            Err(exec_err) => {
                                let msg = format!(
                                    "Run {} created; execute reported: {exec_err}",
                                    short_id(&run_id)
                                );
                                fleet_notice.set(msg.clone());
                                on_status.emit(msg);
                            }
                        }
                        refresh.set(refresh.wrapping_add(1));
                    }
                    Err(error) => fleet_notice.set(format!("Create Evolve run failed: {error}")),
                }
                fleet_executing.set(false);
            });
        })
    };

    let on_execute_fleet = {
        let fid = effective_fleet_id.clone();
        let fleet_executing = fleet_executing.clone();
        let fleet_notice = fleet_notice.clone();
        let refresh = refresh.clone();
        let on_status = props.on_status.clone();
        Callback::from(move |_| {
            if *fleet_executing || fid.is_empty() {
                return;
            }
            fleet_executing.set(true);
            fleet_notice.set(
                lang.text(
                    "Executing Orchestrator + 6 Specialist Fleet… (Cancel remains enabled while running)",
                    "正在驱动编排器与 6 专家集群…（运行期间可随时取消）",
                )
                .to_string(),
            );
            let path = EVOLVE_RUN_EXECUTE_ROUTE.replace("{id}", &fid);
            let fleet_executing = fleet_executing.clone();
            let fleet_notice = fleet_notice.clone();
            let refresh = refresh.clone();
            let on_status = on_status.clone();
            spawn_local(async move {
                match api_post::<EvolveFleetRunDetailInfo, _>(&path, &json!({})).await {
                    Ok(detail) => {
                        let msg = format!(
                            "Fleet run {} -> {} (it {}/{}).",
                            short_id(&detail.run.id),
                            detail.run.status,
                            detail.run.current_iteration,
                            detail.run.effective_max_iterations()
                        );
                        fleet_notice.set(msg.clone());
                        on_status.emit(msg);
                        refresh.set(refresh.wrapping_add(1));
                    }
                    Err(error) => {
                        fleet_notice.set(format!("Execute failed: {error}"));
                        refresh.set(refresh.wrapping_add(1));
                    }
                }
                fleet_executing.set(false);
            });
        })
    };

    let on_cancel_fleet = {
        let fid = effective_fleet_id.clone();
        let fleet_cancelling = fleet_cancelling.clone();
        let fleet_notice = fleet_notice.clone();
        let refresh = refresh.clone();
        let on_status = props.on_status.clone();
        Callback::from(move |_| {
            // Independent of fleet_executing so operators can always cancel an in-flight execute call.
            if *fleet_cancelling || fid.is_empty() {
                return;
            }
            fleet_cancelling.set(true);
            fleet_notice.set(
                lang.text(
                    "Requesting cooperative cancellation of Evolve Fleet run…",
                    "正在请求取消 Evolve 集群运行…",
                )
                .to_string(),
            );
            let path = EVOLVE_RUN_CANCEL_ROUTE.replace("{id}", &fid);
            let fleet_cancelling = fleet_cancelling.clone();
            let fleet_notice = fleet_notice.clone();
            let refresh = refresh.clone();
            let on_status = on_status.clone();
            spawn_local(async move {
                match api_post::<EvolveFleetRunInfo, _>(
                    &path,
                    &json!({ "reason": "cancelled from console" }),
                )
                .await
                {
                    Ok(r) => {
                        let msg =
                            format!("Fleet run {} cancelled ({}).", short_id(&r.id), r.status);
                        fleet_notice.set(msg.clone());
                        on_status.emit(msg);
                        refresh.set(refresh.wrapping_add(1));
                    }
                    Err(error) => fleet_notice.set(format!("Cancel failed: {error}")),
                }
                fleet_cancelling.set(false);
            });
        })
    };

    let on_resume_fleet = {
        let fid = effective_fleet_id.clone();
        let resume_instructions = resume_instructions.clone();
        let resume_rebase_rev = resume_rebase_rev.clone();
        let fleet_executing = fleet_executing.clone();
        let fleet_notice = fleet_notice.clone();
        let refresh = refresh.clone();
        let on_status = props.on_status.clone();
        Callback::from(move |event: SubmitEvent| {
            event.prevent_default();
            if *fleet_executing || fid.is_empty() {
                return;
            }
            let body =
                match build_evolve_resume_body(&resume_instructions, &resume_rebase_rev, true) {
                    Ok(b) => b,
                    Err(error) => {
                        fleet_notice.set(error);
                        return;
                    }
                };
            fleet_executing.set(true);
            let path = EVOLVE_RUN_RESUME_ROUTE.replace("{id}", &fid);
            let resume_instructions = resume_instructions.clone();
            let fleet_executing = fleet_executing.clone();
            let fleet_notice = fleet_notice.clone();
            let refresh = refresh.clone();
            let on_status = on_status.clone();
            spawn_local(async move {
                match api_post::<EvolveFleetRunDetailInfo, _>(&path, &body).await {
                    Ok(detail) => {
                        let msg = format!(
                            "Resumed {} -> {} (it {}/{}).",
                            short_id(&detail.run.id),
                            detail.run.status,
                            detail.run.current_iteration,
                            detail.run.effective_max_iterations()
                        );
                        fleet_notice.set(msg.clone());
                        on_status.emit(msg);
                        resume_instructions.set(String::new());
                        refresh.set(refresh.wrapping_add(1));
                    }
                    Err(error) => fleet_notice.set(format!("Resume failed: {error}")),
                }
                fleet_executing.set(false);
            });
        })
    };

    let make_proposal_action = |action: &'static str| {
        let linked_proposal = linked_proposal.clone();
        let review_comment = review_comment.clone();
        let receipt_outcome = receipt_outcome.clone();
        let receipt_published_rev = receipt_published_rev.clone();
        let receipt_failure_reason = receipt_failure_reason.clone();
        let fleet_mutating = fleet_mutating.clone();
        let fleet_notice = fleet_notice.clone();
        let refresh = refresh.clone();
        let on_status = props.on_status.clone();
        Callback::from(move |_| {
            let Some(prop) = linked_proposal.as_ref() else {
                return;
            };
            let pid = prop.effective_id().to_string();
            if *fleet_mutating || pid.is_empty() {
                return;
            }
            let (path, body) = match action {
                "approve" => (
                    FDE_PROPOSAL_APPROVE_ROUTE.replace("{id}", &pid),
                    build_fde_approve_body(&review_comment),
                ),
                "reject" => match build_fde_reject_body(&review_comment) {
                    Ok(b) => (FDE_PROPOSAL_REJECT_ROUTE.replace("{id}", &pid), b),
                    Err(error) => {
                        fleet_notice.set(error);
                        return;
                    }
                },
                "apply-receipt" => match build_fde_apply_receipt_body(
                    prop,
                    &receipt_outcome,
                    &receipt_published_rev,
                    &receipt_failure_reason,
                    &review_comment,
                ) {
                    Ok(body) => (FDE_PROPOSAL_APPLY_RECEIPT_ROUTE.replace("{id}", &pid), body),
                    Err(error) => {
                        fleet_notice.set(error);
                        return;
                    }
                },
                "verify-apply" => (
                    FDE_PROPOSAL_VERIFY_APPLY_ROUTE.replace("{id}", &pid),
                    build_fde_verify_apply_body(prop),
                ),
                _ => return,
            };
            fleet_mutating.set(true);
            let fleet_mutating = fleet_mutating.clone();
            let fleet_notice = fleet_notice.clone();
            let refresh = refresh.clone();
            let on_status = on_status.clone();
            let review_comment_clear = review_comment.clone();
            let receipt_pub_clear = receipt_published_rev.clone();
            let receipt_fail_clear = receipt_failure_reason.clone();
            spawn_local(async move {
                match api_post::<FdeChangeProposalReceiptInfo, _>(&path, &body).await {
                    Ok(updated) => {
                        let receipt_status = updated
                            .execution_receipt
                            .as_ref()
                            .map(|r| {
                                format!(" (verification={})", r.effective_verification_status())
                            })
                            .unwrap_or_default();
                        let msg = format!(
                            "Proposal {} -> {}{receipt_status}.",
                            short_id(updated.effective_id()),
                            updated.status
                        );
                        review_comment_clear.set(String::new());
                        receipt_pub_clear.set(String::new());
                        receipt_fail_clear.set(String::new());
                        fleet_notice.set(msg.clone());
                        on_status.emit(msg);
                        refresh.set(refresh.wrapping_add(1));
                    }
                    Err(error) => {
                        let formatted = format_fde_action_error(&error, lang == UiLang::Zh);
                        fleet_notice.set(formatted.clone());
                        on_status.emit(formatted);
                    }
                }
                fleet_mutating.set(false);
            });
        })
    };

    // Native Evolve Job handlers
    let on_create_native_job = {
        let nj_target_kind = nj_target_kind.clone();
        let nj_agent_id = nj_agent_id.clone();
        let nj_suite_id = nj_suite_id.clone();
        let nj_holdout_id = nj_holdout_id.clone();
        let nj_objective = nj_objective.clone();
        let nj_max_rounds = nj_max_rounds.clone();
        let nj_trials = nj_trials.clone();
        let nj_mcp_id = nj_mcp_id.clone();
        let nj_train_ep_id = nj_train_ep_id.clone();
        let nj_infer_ep_id = nj_infer_ep_id.clone();
        let nj_holdout_cfg = nj_holdout_cfg.clone();
        let nj_allowed_fields = nj_allowed_fields.clone();
        let nj_param_bounds = nj_param_bounds.clone();
        let native_busy = native_busy.clone();
        let native_notice = native_notice.clone();
        let selected_job_id = selected_job_id.clone();
        let refresh = refresh.clone();
        let on_status = props.on_status.clone();
        Callback::from(move |event: SubmitEvent| {
            event.prevent_default();
            if *native_busy {
                return;
            }
            let body = match build_native_evolve_job_body(
                &nj_target_kind,
                &nj_agent_id,
                &nj_suite_id,
                &nj_holdout_id,
                &nj_objective,
                &nj_max_rounds,
                &nj_trials,
                &nj_mcp_id,
                &nj_train_ep_id,
                &nj_infer_ep_id,
                &nj_holdout_cfg,
                &nj_allowed_fields,
                &nj_param_bounds,
            ) {
                Ok(b) => b,
                Err(error) => {
                    native_notice.set(error);
                    return;
                }
            };
            native_busy.set(true);
            let native_busy = native_busy.clone();
            let native_notice = native_notice.clone();
            let selected_job_id = selected_job_id.clone();
            let refresh = refresh.clone();
            let on_status = on_status.clone();
            spawn_local(async move {
                match api_post::<EvolveJobInfo, _>(EVOLVE_JOBS_ROUTE, &body).await {
                    Ok(job) => {
                        let msg = format!(
                            "Native Evolve job {} created ({}).",
                            short_id(&job.id),
                            job.status
                        );
                        native_notice.set(msg.clone());
                        on_status.emit(msg);
                        selected_job_id.set(job.id);
                        refresh.set(refresh.wrapping_add(1));
                    }
                    Err(error) => native_notice.set(format!("Create job failed: {error}")),
                }
                native_busy.set(false);
            });
        })
    };

    let make_native_job_post = |route: &'static str, body: Value, verb: &'static str| {
        let jid = effective_job_id.clone();
        let native_busy = native_busy.clone();
        let native_notice = native_notice.clone();
        let refresh = refresh.clone();
        let on_status = props.on_status.clone();
        Callback::from(move |_| {
            if *native_busy || jid.is_empty() {
                return;
            }
            native_busy.set(true);
            let path = route.replace("{id}", &jid);
            let body = body.clone();
            let native_busy = native_busy.clone();
            let native_notice = native_notice.clone();
            let refresh = refresh.clone();
            let on_status = on_status.clone();
            spawn_local(async move {
                match api_post::<Value, _>(&path, &body).await {
                    Ok(resp) => {
                        let st = resp["status"]
                            .as_str()
                            .or_else(|| resp["recommendation"].as_str())
                            .unwrap_or("ok");
                        let msg = format!("{verb}: {st}");
                        native_notice.set(msg.clone());
                        on_status.emit(msg);
                        refresh.set(refresh.wrapping_add(1));
                    }
                    Err(error) => native_notice.set(format!("{verb} failed: {error}")),
                }
                native_busy.set(false);
            });
        })
    };

    let on_observe_live = {
        let jid = effective_job_id.clone();
        let obs_samples = obs_samples.clone();
        let obs_quality = obs_quality.clone();
        let obs_safety = obs_safety.clone();
        let obs_latency = obs_latency.clone();
        let obs_cost = obs_cost.clone();
        let obs_notes = obs_notes.clone();
        let native_busy = native_busy.clone();
        let native_notice = native_notice.clone();
        let refresh = refresh.clone();
        let on_status = props.on_status.clone();
        Callback::from(move |event: SubmitEvent| {
            event.prevent_default();
            if *native_busy || jid.is_empty() {
                return;
            }
            let body = match build_observe_live_body(
                &obs_samples,
                &obs_quality,
                &obs_safety,
                &obs_latency,
                &obs_cost,
                &obs_notes,
            ) {
                Ok(b) => b,
                Err(error) => {
                    native_notice.set(error);
                    return;
                }
            };
            native_busy.set(true);
            let path = EVOLVE_JOB_OBSERVE_LIVE_ROUTE.replace("{id}", &jid);
            let native_busy = native_busy.clone();
            let native_notice = native_notice.clone();
            let refresh = refresh.clone();
            let on_status = on_status.clone();
            spawn_local(async move {
                match api_post::<Value, _>(&path, &body).await {
                    Ok(resp) => {
                        let msg = format!(
                            "Observe-live recorded: {}",
                            compact_json(&resp).chars().take(120).collect::<String>()
                        );
                        native_notice.set(msg.clone());
                        on_status.emit(msg);
                        refresh.set(refresh.wrapping_add(1));
                    }
                    Err(error) => native_notice.set(format!("Observe-live failed: {error}")),
                }
                native_busy.set(false);
            });
        })
    };

    let make_compute_release_action = |route: &'static str, verb: &'static str| {
        let compute_release = compute_release.clone();
        let release_decision_reason = release_decision_reason.clone();
        let native_busy = native_busy.clone();
        let native_notice = native_notice.clone();
        let refresh = refresh.clone();
        let on_status = props.on_status.clone();
        Callback::from(move |_| {
            let Some(cr) = compute_release.as_ref() else {
                return;
            };
            if *native_busy {
                return;
            }
            native_busy.set(true);
            let path = route.replace("{id}", &cr.id);
            let body = if release_decision_reason.trim().is_empty() {
                json!({})
            } else {
                json!({ "reason": release_decision_reason.trim() })
            };
            let native_busy = native_busy.clone();
            let native_notice = native_notice.clone();
            let refresh = refresh.clone();
            let on_status = on_status.clone();
            spawn_local(async move {
                match api_post::<EvolveComputeReleaseInfo, _>(&path, &body).await {
                    Ok(updated) => {
                        let msg = format!(
                            "{verb} compute release {} -> {}.",
                            short_id(&updated.id),
                            updated.status
                        );
                        native_notice.set(msg.clone());
                        on_status.emit(msg);
                        refresh.set(refresh.wrapping_add(1));
                    }
                    Err(error) => native_notice.set(format!("{verb} failed: {error}")),
                }
                native_busy.set(false);
            });
        })
    };

    let graph_nodes = fleet_graph
        .as_ref()
        .map(|g| g.nodes.as_slice())
        .or_else(|| fleet_detail.as_ref().map(|d| d.nodes.as_slice()))
        .unwrap_or(&[]);
    let graph_backend_edges = fleet_graph
        .as_ref()
        .map(|g| g.edges.as_slice())
        .unwrap_or(&[]);
    let current_run_iteration = fleet_graph
        .as_ref()
        .map(|g| g.current_iteration)
        .or_else(|| fleet_detail.as_ref().map(|d| d.run.current_iteration))
        .unwrap_or(0);
    let graph_layout = compute_agent_graph_layout(
        graph_nodes,
        graph_backend_edges,
        *selected_graph_iteration,
        current_run_iteration,
        lang,
    );
    let selected_run_status = fleet_detail.as_ref().map(|d| d.run.status.as_str());
    let cancel_enabled = can_cancel_fleet_run(
        &effective_fleet_id,
        selected_run_status,
        *fleet_executing,
        *fleet_cancelling,
    );

    let insights = fleet_graph
        .as_ref()
        .map(|g| g.insights.as_slice())
        .or_else(|| fleet_detail.as_ref().map(|d| d.insights.as_slice()))
        .unwrap_or(&[]);
    let artifacts = fleet_graph
        .as_ref()
        .map(|g| g.artifacts.as_slice())
        .or_else(|| fleet_detail.as_ref().map(|d| d.artifacts.as_slice()))
        .unwrap_or(&[]);

    let open_eval_runs = {
        let on_view = props.on_view.clone();
        move |baseline_id: Option<String>, candidate_id: Option<String>| {
            let on_view = on_view.clone();
            Callback::from(move |_: MouseEvent| {
                storage_set(
                    EVAL_JUMP_BASELINE_RUN_KEY,
                    baseline_id.as_deref().unwrap_or(""),
                );
                storage_set(
                    EVAL_JUMP_CANDIDATE_RUN_KEY,
                    candidate_id.as_deref().unwrap_or(""),
                );
                on_view.emit(View::AipEvals);
            })
        }
    };

    html! {
        <div class="page-stack aip-evolve-shell">
            <section class="page-purpose">
                <p class="eyebrow">{ lang.text("AIP Evolve Console / AIP 演进控制台", "AIP 演进控制台 / AIP Evolve Console") }</p>
                <h2>{ lang.text(
                    "Coordinate Palantir-aligned AI FDE Evolve Agent Fleets and Native Multi-Round Agent & ML Compute Optimization.",
                    "统一管理 Palantir 风格 AI FDE 多专家演进集群与原生多轮智能体 / ML 计算优化任务。"
                ) }</h2>
                <KeyMetrics values={vec![
                    (lang.text("Fleet runs", "演进集群运行").to_string(), fleet_runs.len().to_string()),
                    (lang.text("Native jobs", "原生演进任务").to_string(), native_jobs.len().to_string()),
                    (lang.text("Specialists / fleet", "每集群专家数").to_string(), "6".to_string()),
                    (lang.text("Eval suites", "评测套件").to_string(), eval_datasets.len().to_string()),
                ]} />
            </section>

            if !read_error.is_empty() {
                <p role="alert" class="stack-alert">{ (*read_error).clone() }</p>
            }

            <div class="stack-toolbar-bar">
                <div class="stack-segmented" role="tablist">
                    <button
                        type="button"
                        class={classes!("secondary", (*surface == EvolveSurface::FleetRuns).then_some("selected"))}
                        aria-pressed={(*surface == EvolveSurface::FleetRuns).to_string()}
                        onclick={{
                            let surface = surface.clone();
                            Callback::from(move |_| surface.set(EvolveSurface::FleetRuns))
                        }}
                    >
                        { lang.text("AI FDE Evolve Fleet (/api/evolve/runs)", "AI FDE 演进集群（/api/evolve/runs）") }
                    </button>
                    <button
                        type="button"
                        class={classes!("secondary", (*surface == EvolveSurface::NativeJobs).then_some("selected"))}
                        aria-pressed={(*surface == EvolveSurface::NativeJobs).to_string()}
                        onclick={{
                            let surface = surface.clone();
                            Callback::from(move |_| surface.set(EvolveSurface::NativeJobs))
                        }}
                    >
                        { lang.text("Native Jobs & ML Compute Releases (/api/evolve/jobs)", "原生演进任务与 ML 计算发布") }
                    </button>
                </div>

                <div class="stack-actions-row">
                    if *surface == EvolveSurface::FleetRuns {
                        <button
                            type="button"
                            onclick={{
                                let wizard_open = wizard_open.clone();
                                let wizard_step = wizard_step.clone();
                                Callback::from(move |_| {
                                    wizard_step.set(FleetWizardStep::New);
                                    wizard_open.set(!*wizard_open);
                                })
                            }}
                        >
                            { if *wizard_open { lang.text("Close Wizard", "关闭向导") } else { lang.text("+ New Evolve Run", "+ 新建演进运行") } }
                        </button>
                    }
                    <button
                        type="button"
                        class="secondary"
                        onclick={{
                            let refresh = refresh.clone();
                            Callback::from(move |_| refresh.set(refresh.wrapping_add(1)))
                        }}
                    >
                        { lang.text("Refresh", "刷新") }
                    </button>
                </div>
            </div>

            if *surface == EvolveSurface::FleetRuns {
                <div class="page-stack">
                    if *wizard_open {
                        <Panel title={lang.text("Launch AI FDE Evolve Run: New → Review → Evolve", "发起 AI FDE 演进运行：新建 → 审阅 → 演进")}>
                            <div class="stack-segmented">
                                <button
                                    type="button"
                                    class={classes!("secondary", (*wizard_step == FleetWizardStep::New).then_some("selected"))}
                                    onclick={{
                                        let wizard_step = wizard_step.clone();
                                        Callback::from(move |_| wizard_step.set(FleetWizardStep::New))
                                    }}
                                >
                                    { lang.text("Step 1 · Target & Goal", "步骤 1 · 目标与优化方向") }
                                </button>
                                <button
                                    type="button"
                                    class={classes!("secondary", (*wizard_step == FleetWizardStep::Review).then_some("selected"))}
                                    onclick={{
                                        let wizard_step = wizard_step.clone();
                                        Callback::from(move |_| wizard_step.set(FleetWizardStep::Review))
                                    }}
                                >
                                    { lang.text("Step 2 · Validation, Limits & Brief", "步骤 2 · 验证策略、预算与 Brief") }
                                </button>
                            </div>

                            if *wizard_step == FleetWizardStep::New {
                                <div class="stack-form-grid">
                                    <label>
                                        <span>{ lang.text("Run Title (optional)", "运行标题（可选）") }</span>
                                        <input
                                            value={fleet_draft.title.clone()}
                                            placeholder="e.g. Outreach flash cost cut"
                                            oninput={{
                                                let fleet_draft = fleet_draft.clone();
                                                Callback::from(move |e: InputEvent| {
                                                    let mut next = (*fleet_draft).clone();
                                                    next.title = e.target_unchecked_into::<HtmlInputElement>().value();
                                                    fleet_draft.set(next);
                                                })
                                            }}
                                        />
                                    </label>
                                    <label>
                                        <span>{ lang.text("Foundry MCP Server ID", "Foundry MCP 服务器 ID") }</span>
                                        <input
                                            value={fleet_draft.mcp_server_id.clone()}
                                            placeholder="UUID"
                                            oninput={{
                                                let fleet_draft = fleet_draft.clone();
                                                Callback::from(move |e: InputEvent| {
                                                    let mut next = (*fleet_draft).clone();
                                                    next.mcp_server_id = e.target_unchecked_into::<HtmlInputElement>().value();
                                                    fleet_draft.set(next);
                                                })
                                            }}
                                        />
                                    </label>
                                    <label>
                                        <span>{ lang.text("Target Workflow ID", "目标工作流 ID") }</span>
                                        <input
                                            value={fleet_draft.workflow_id.clone()}
                                            placeholder="OutreachFollowUpProposalWorkflow / UUID"
                                            oninput={{
                                                let fleet_draft = fleet_draft.clone();
                                                Callback::from(move |e: InputEvent| {
                                                    let mut next = (*fleet_draft).clone();
                                                    next.workflow_id = e.target_unchecked_into::<HtmlInputElement>().value();
                                                    fleet_draft.set(next);
                                                })
                                            }}
                                        />
                                    </label>
                                    <label>
                                        <span>{ lang.text("Published Base Revision", "已发布基线版本") }</span>
                                        <input
                                            value={fleet_draft.base_revision.clone()}
                                            oninput={{
                                                let fleet_draft = fleet_draft.clone();
                                                Callback::from(move |e: InputEvent| {
                                                    let mut next = (*fleet_draft).clone();
                                                    next.base_revision = e.target_unchecked_into::<HtmlInputElement>().value();
                                                    fleet_draft.set(next);
                                                })
                                            }}
                                        />
                                    </label>
                                    <label>
                                        <span>{ lang.text("Goal Kind", "优化目标类型") }</span>
                                        <select
                                            value={fleet_draft.goal_kind.clone()}
                                            onchange={{
                                                let fleet_draft = fleet_draft.clone();
                                                Callback::from(move |e: Event| {
                                                    let mut next = (*fleet_draft).clone();
                                                    next.goal_kind = e.target_unchecked_into::<HtmlSelectElement>().value();
                                                    fleet_draft.set(next);
                                                })
                                            }}
                                        >
                                            <option value="migrate_model" selected={fleet_draft.goal_kind == "migrate_model"}>{ "migrate_model" }</option>
                                            <option value="reduce_cost" selected={fleet_draft.goal_kind == "reduce_cost"}>{ "reduce_cost" }</option>
                                            <option value="reduce_latency" selected={fleet_draft.goal_kind == "reduce_latency"}>{ "reduce_latency" }</option>
                                            <option value="improve_eval_score" selected={fleet_draft.goal_kind == "improve_eval_score"}>{ "improve_eval_score" }</option>
                                            <option value="custom" selected={fleet_draft.goal_kind == "custom"}>{ "custom" }</option>
                                        </select>
                                    </label>
                                    if fleet_draft.goal_kind == "migrate_model" {
                                        <label>
                                            <span>{ lang.text("Target Model Provider", "目标模型提供商") }</span>
                                            <input
                                                value={fleet_draft.target_model_provider.clone()}
                                                placeholder="deepseek"
                                                oninput={{
                                                    let fleet_draft = fleet_draft.clone();
                                                    Callback::from(move |e: InputEvent| {
                                                        let mut next = (*fleet_draft).clone();
                                                        next.target_model_provider = e.target_unchecked_into::<HtmlInputElement>().value();
                                                        fleet_draft.set(next);
                                                    })
                                                }}
                                            />
                                        </label>
                                        <label>
                                            <span>{ lang.text("Target Model Name", "目标模型名称") }</span>
                                            <input
                                                value={fleet_draft.target_model_name.clone()}
                                                placeholder="deepseek-flash"
                                                oninput={{
                                                    let fleet_draft = fleet_draft.clone();
                                                    Callback::from(move |e: InputEvent| {
                                                        let mut next = (*fleet_draft).clone();
                                                        next.target_model_name = e.target_unchecked_into::<HtmlInputElement>().value();
                                                        fleet_draft.set(next);
                                                    })
                                                }}
                                            />
                                        </label>
                                    }
                                    <label>
                                        <span>{ lang.text("Target Ontology (optional)", "目标本体（可选）") }</span>
                                        <input
                                            value={fleet_draft.target_ontology.clone()}
                                            oninput={{
                                                let fleet_draft = fleet_draft.clone();
                                                Callback::from(move |e: InputEvent| {
                                                    let mut next = (*fleet_draft).clone();
                                                    next.target_ontology = e.target_unchecked_into::<HtmlInputElement>().value();
                                                    fleet_draft.set(next);
                                                })
                                            }}
                                        />
                                    </label>
                                    <label class="stack-span-full">
                                        <span>{ lang.text("Goal Description", "目标说明") }</span>
                                        <textarea
                                            rows="3"
                                            value={fleet_draft.goal_text.clone()}
                                            oninput={{
                                                let fleet_draft = fleet_draft.clone();
                                                Callback::from(move |e: InputEvent| {
                                                    let mut next = (*fleet_draft).clone();
                                                    next.goal_text = e.target_unchecked_into::<HtmlTextAreaElement>().value();
                                                    fleet_draft.set(next);
                                                })
                                            }}
                                        />
                                    </label>
                                    <div class="stack-actions-row stack-span-full">
                                        <button type="button" disabled={*fleet_mutating} onclick={on_preview_brief}>
                                            { lang.text("Generate Brief & Review →", "生成 Brief 并进入审阅 →") }
                                        </button>
                                    </div>
                                </div>
                            } else {
                                <div class="stack-form-grid">
                                    <label>
                                        <span>{ lang.text("Validation Strategy", "验证策略") }</span>
                                        <select
                                            value={fleet_draft.validation_kind.clone()}
                                            onchange={{
                                                let fleet_draft = fleet_draft.clone();
                                                Callback::from(move |e: Event| {
                                                    let mut next = (*fleet_draft).clone();
                                                    next.validation_kind = e.target_unchecked_into::<HtmlSelectElement>().value();
                                                    fleet_draft.set(next);
                                                })
                                            }}
                                        >
                                            <option value="representative_cases" selected={fleet_draft.validation_kind == "representative_cases"}>{ "representative_cases (fixture recipes)" }</option>
                                            <option value="suite" selected={fleet_draft.validation_kind == "suite"}>{ "suite (AIP Eval Dataset)" }</option>
                                        </select>
                                    </label>
                                    if fleet_draft.validation_kind == "suite" {
                                        <label>
                                            <span>{ lang.text("Eval Dataset", "评测数据集") }</span>
                                            <select
                                                value={fleet_draft.dataset_id.clone()}
                                                onchange={{
                                                    let fleet_draft = fleet_draft.clone();
                                                    Callback::from(move |e: Event| {
                                                        let mut next = (*fleet_draft).clone();
                                                        next.dataset_id = e.target_unchecked_into::<HtmlSelectElement>().value();
                                                        fleet_draft.set(next);
                                                    })
                                                }}
                                            >
                                                <option value="">{ lang.text("Select dataset…", "选择数据集…") }</option>
                                                { for eval_datasets.iter().map(|ds| html! {
                                                    <option value={ds.id.clone()} selected={fleet_draft.dataset_id == ds.id}>{ &ds.name }</option>
                                                }) }
                                            </select>
                                        </label>
                                    } else {
                                        <label>
                                            <span>{ lang.text("Representative Count", "代表性用例数") }</span>
                                            <input
                                                value={fleet_draft.representative_count.clone()}
                                                oninput={{
                                                    let fleet_draft = fleet_draft.clone();
                                                    Callback::from(move |e: InputEvent| {
                                                        let mut next = (*fleet_draft).clone();
                                                        next.representative_count = e.target_unchecked_into::<HtmlInputElement>().value();
                                                        fleet_draft.set(next);
                                                    })
                                                }}
                                            />
                                        </label>
                                    }
                                    <label class="stack-span-full">
                                        <span>{ lang.text("Allowed Cleared Models (provider:model CSV)", "允许的已批准模型（provider:model，逗号分隔）") }</span>
                                        <input
                                            value={fleet_draft.allowed_models_csv.clone()}
                                            oninput={{
                                                let fleet_draft = fleet_draft.clone();
                                                Callback::from(move |e: InputEvent| {
                                                    let mut next = (*fleet_draft).clone();
                                                    next.allowed_models_csv = e.target_unchecked_into::<HtmlInputElement>().value();
                                                    fleet_draft.set(next);
                                                })
                                            }}
                                        />
                                    </label>
                                    <label>
                                        <span>{ lang.text("Max Iterations", "最大迭代轮次") }</span>
                                        <input
                                            value={fleet_draft.max_iterations.clone()}
                                            oninput={{
                                                let fleet_draft = fleet_draft.clone();
                                                Callback::from(move |e: InputEvent| {
                                                    let mut next = (*fleet_draft).clone();
                                                    next.max_iterations = e.target_unchecked_into::<HtmlInputElement>().value();
                                                    fleet_draft.set(next);
                                                })
                                            }}
                                        />
                                    </label>
                                    <label>
                                        <span>{ lang.text("Max Cases / Max Spend USD", "最大用例数 / 费用预算上限") }</span>
                                        <div class="stack-two-col">
                                            <input
                                                value={fleet_draft.max_cases.clone()}
                                                oninput={{
                                                    let fleet_draft = fleet_draft.clone();
                                                    Callback::from(move |e: InputEvent| {
                                                        let mut next = (*fleet_draft).clone();
                                                        next.max_cases = e.target_unchecked_into::<HtmlInputElement>().value();
                                                        fleet_draft.set(next);
                                                    })
                                                }}
                                            />
                                            <input
                                                value={fleet_draft.max_spend_usd.clone()}
                                                oninput={{
                                                    let fleet_draft = fleet_draft.clone();
                                                    Callback::from(move |e: InputEvent| {
                                                        let mut next = (*fleet_draft).clone();
                                                        next.max_spend_usd = e.target_unchecked_into::<HtmlInputElement>().value();
                                                        fleet_draft.set(next);
                                                    })
                                                }}
                                            />
                                        </div>
                                    </label>
                                    <div class="stack-actions-row stack-span-full">
                                        <label class="stack-checkbox-inline">
                                            <input
                                                type="checkbox"
                                                checked={fleet_draft.allow_system_prompt}
                                                onchange={{
                                                    let fleet_draft = fleet_draft.clone();
                                                    Callback::from(move |_| {
                                                        let mut next = (*fleet_draft).clone();
                                                        next.allow_system_prompt = !next.allow_system_prompt;
                                                        fleet_draft.set(next);
                                                    })
                                                }}
                                            />
                                            <span>{ "systemPrompt" }</span>
                                        </label>
                                        <label class="stack-checkbox-inline">
                                            <input
                                                type="checkbox"
                                                checked={fleet_draft.allow_goal}
                                                onchange={{
                                                    let fleet_draft = fleet_draft.clone();
                                                    Callback::from(move |_| {
                                                        let mut next = (*fleet_draft).clone();
                                                        next.allow_goal = !next.allow_goal;
                                                        fleet_draft.set(next);
                                                    })
                                                }}
                                            />
                                            <span>{ "goal" }</span>
                                        </label>
                                    </div>
                                    <label class="stack-span-full">
                                        <span>{ lang.text("Editable Orchestrator Brief", "可编辑编排 Brief") }</span>
                                        <textarea
                                            rows="5"
                                            value={fleet_draft.brief.clone()}
                                            oninput={{
                                                let fleet_draft = fleet_draft.clone();
                                                Callback::from(move |e: InputEvent| {
                                                    let mut next = (*fleet_draft).clone();
                                                    next.brief = e.target_unchecked_into::<HtmlTextAreaElement>().value();
                                                    fleet_draft.set(next);
                                                })
                                            }}
                                        />
                                    </label>
                                    <div class="stack-actions-row stack-span-full">
                                        <button type="button" disabled={*fleet_executing} onclick={on_create_and_evolve}>
                                            { if *fleet_executing { lang.text("Evolving…", "演进执行中…") } else { lang.text("Evolve (Create & Execute Fleet)", "开始演进（创建并执行集群）") } }
                                        </button>
                                        <button type="button" class="secondary" disabled={*fleet_mutating} onclick={on_preview_brief}>
                                            { lang.text("Regenerate Brief", "重新生成 Brief") }
                                        </button>
                                    </div>
                                </div>
                            }
                            if !fleet_notice.is_empty() {
                                <p class="stack-inline-note" role="status">{ (*fleet_notice).clone() }</p>
                            }
                        </Panel>
                    }

                    <div class="evolve-split-layout">
                        <aside class="panel">
                            <header><h2>{ lang.text("Evolve Fleet Runs", "演进集群运行列表") }</h2></header>
                            if fleet_runs.is_empty() {
                                <p class="empty">{ lang.text("No Evolve Fleet runs yet. Click '+ New Evolve Run' to launch one.", "尚无演进集群运行，点击“+ 新建演进运行”开始。") }</p>
                            } else {
                                <ul class="agent-manager-sessions">
                                    { for fleet_runs.iter().map(|run| {
                                        let rid = run.id.clone();
                                        let active = rid == effective_fleet_id;
                                        let selected_fleet_id = selected_fleet_id.clone();
                                        let wf = run.target["workflow_id"].as_str().unwrap_or("workflow");
                                        let goal_k = run.goal["kind"].as_str().unwrap_or("custom");
                                        html! {
                                            <li key={run.id.clone()}>
                                                <button
                                                    type="button"
                                                    class={classes!("secondary", "agent-manager-session-card", status_tone(&run.status))}
                                                    aria-pressed={active.to_string()}
                                                    onclick={move |_| selected_fleet_id.set(rid.clone())}
                                                >
                                                    <div class="session-card-top">
                                                        <StatusLogo status={run.status.clone()} />
                                                        <strong>{ label_or(&run.title, wf) }</strong>
                                                    </div>
                                                    <small>{ format!("{wf} · {goal_k} · it {}/{}", run.current_iteration, run.effective_max_iterations()) }</small>
                                                    <small class="mono-meta">{ format!("{} · ${:.3}/${:.2}", run.status, run.total_spend_usd, run.effective_max_spend_usd()) }</small>
                                                </button>
                                            </li>
                                        }
                                    }) }
                                </ul>
                            }
                        </aside>

                        <div class="stack-vertical-gap">
                            // AGENT GRAPH VISUALIZATION
                            <Panel title={lang.text("Agent Graph · Orchestrator → 6 Specialist Fleet", "Agent Graph · 编排器 → 6 专家集群拓扑")}>
                                if let Some(detail) = fleet_detail.as_ref() {
                                    <div class="stack-panel-head">
                                        <div>
                                            <strong>{ label_or(&detail.run.title, &short_id(&detail.run.id)) }</strong>
                                            <span class={classes!("stack-pill", status_tone(&detail.run.status))}>{ &detail.run.status }</span>
                                        </div>
                                        <div class="stack-actions-row">
                                            <button type="button" disabled={*fleet_executing} onclick={on_execute_fleet}>
                                                { if *fleet_executing { lang.text("Executing…", "执行中…") } else { lang.text("Execute / Step Fleet", "驱动执行集群") } }
                                            </button>
                                            <button type="button" class="action-danger" disabled={!cancel_enabled} onclick={on_cancel_fleet}>
                                                { if *fleet_cancelling { lang.text("Cancelling…", "取消中…") } else { lang.text("Cancel Run", "取消运行") } }
                                            </button>
                                        </div>
                                    </div>
                                    if !graph_layout.available_iterations.is_empty() {
                                        <div class="stack-actions-row graph-iteration-bar" role="group" aria-label={lang.text("Graph Iteration", "图谱迭代轮次")}>
                                            <span class="mono-meta">{ lang.text("Iteration view:", "查看轮次：") }</span>
                                            <button
                                                type="button"
                                                class={classes!("secondary", "stack-mini-btn", selected_graph_iteration.is_none().then_some("selected"))}
                                                aria-pressed={selected_graph_iteration.is_none().to_string()}
                                                onclick={{
                                                    let selected_graph_iteration = selected_graph_iteration.clone();
                                                    Callback::from(move |_| selected_graph_iteration.set(None))
                                                }}
                                            >
                                                { format!("{} (it {})", lang.text("Latest", "最新"), graph_layout.available_iterations.last().copied().unwrap_or(1)) }
                                            </button>
                                            { for graph_layout.available_iterations.iter().copied().map(|it| {
                                                let active = *selected_graph_iteration == Some(it);
                                                let selected_graph_iteration = selected_graph_iteration.clone();
                                                html! {
                                                    <button
                                                        key={it}
                                                        type="button"
                                                        class={classes!("secondary", "stack-mini-btn", active.then_some("selected"))}
                                                        aria-pressed={active.to_string()}
                                                        onclick={move |_| selected_graph_iteration.set(Some(it))}
                                                    >
                                                        { format!("it {it}") }
                                                    </button>
                                                }
                                            }) }
                                        </div>
                                    }
                                    <KeyMetrics values={vec![
                                        (
                                            lang.text("Iteration", "迭代轮次").to_string(),
                                            format!(
                                                "{}/{}",
                                                detail.run.current_iteration,
                                                fleet_graph
                                                    .as_ref()
                                                    .map(|g| g.max_iterations)
                                                    .filter(|v| *v > 0)
                                                    .unwrap_or_else(|| detail.run.effective_max_iterations())
                                            ),
                                        ),
                                        (
                                            lang.text("Spend USD", "已花费").to_string(),
                                            format!(
                                                "${:.3} / ${:.2}",
                                                detail.run.total_spend_usd,
                                                fleet_graph
                                                    .as_ref()
                                                    .map(|g| g.max_spend_usd)
                                                    .filter(|v| *v > 0.0)
                                                    .unwrap_or_else(|| detail.run.effective_max_spend_usd())
                                            ),
                                        ),
                                        (
                                            lang.text("Stage status", "暂存状态").to_string(),
                                            detail
                                                .run
                                                .candidate_stage_status
                                                .clone()
                                                .unwrap_or_else(|| "none".to_string()),
                                        ),
                                        (
                                            lang.text("Backend edges", "真实边数").to_string(),
                                            graph_layout.backend_edge_count.to_string(),
                                        ),
                                    ]} />
                                }

                                <div class="agent-graph-stage" aria-label={lang.text("Evolve Agent Graph", "演进智能体图谱")}>
                                    <svg class="agent-graph-edges" viewBox="0 0 100 100" preserveAspectRatio="none">
                                        { for graph_layout.edges.iter().enumerate().map(|(idx, edge)| html! {
                                            <g key={format!("edge-{idx}-{}-{}", edge.from_id, edge.to_id)}>
                                                <line
                                                    x1={format!("{:.1}", edge.x1)}
                                                    y1={format!("{:.1}", edge.y1)}
                                                    x2={format!("{:.1}", edge.x2)}
                                                    y2={format!("{:.1}", edge.y2)}
                                                    stroke={if edge.is_backend_edge { "#11785f" } else { "#b5c4bd" }}
                                                    stroke-width={if edge.is_backend_edge { "0.85" } else { "0.5" }}
                                                    stroke-dasharray={if edge.is_backend_edge { "" } else { "1.8 1.2" }}
                                                />
                                                <title>{ format!("{} -> {} [{}] {}", edge.from_role, edge.to_role, edge.kind, edge.label) }</title>
                                            </g>
                                        }) }
                                    </svg>
                                    { render_graph_node(&graph_layout.orchestrator, true, &selected_role_filter, lang) }
                                    { for graph_layout.specialists.iter().map(|node| render_graph_node(node, false, &selected_role_filter, lang)) }
                                </div>
                                if graph_layout.backend_edge_count > 0 {
                                    <div class="graph-edge-legend">
                                        { for graph_layout.edges.iter().filter(|e| e.is_backend_edge).enumerate().map(|(idx, edge)| html! {
                                            <span key={idx} class="stack-pill info">
                                                { format!("{} → {} · {}{}", edge.from_role, edge.to_role, edge.kind, if edge.label.trim().is_empty() { String::new() } else { format!(": {}", edge.label) }) }
                                            </span>
                                        }) }
                                    </div>
                                }

                                <div class="page-grid">
                                    <div class="stack-subcard">
                                        <div class="stack-panel-head">
                                            <h3>{ format!("{} ({})", lang.text("Fleet Insights", "专家洞察"), insights.len()) }</h3>
                                            if !selected_role_filter.is_empty() {
                                                <button
                                                    type="button"
                                                    class="secondary stack-mini-btn"
                                                    onclick={{
                                                        let selected_role_filter = selected_role_filter.clone();
                                                        Callback::from(move |_| selected_role_filter.set(String::new()))
                                                    }}
                                                >
                                                    { format!("× {}", *selected_role_filter) }
                                                </button>
                                            }
                                        </div>
                                        if insights.is_empty() {
                                            <p class="empty">{ lang.text("No insights recorded yet.", "尚未产生洞察记录。") }</p>
                                        } else {
                                            <ul class="agent-manager-events">
                                                { for insights.iter().filter(|i| {
                                                    let resolved = resolve_fleet_node_role(i.node_id.as_deref(), &i.node_role, &i.kind, graph_nodes);
                                                    selected_role_filter.is_empty() || resolved == *selected_role_filter
                                                }).map(|ins| {
                                                    let resolved = resolve_fleet_node_role(ins.node_id.as_deref(), &ins.node_role, &ins.kind, graph_nodes);
                                                    html! {
                                                        <li key={format!("{}-{}", ins.id, ins.title)}>
                                                            <strong>{ format!("[{resolved}] {}", ins.title) }</strong>
                                                            if !ins.severity.is_empty() {
                                                                { " " }
                                                                <span class={classes!("stack-pill", status_tone(&ins.severity))}>{ &ins.severity }</span>
                                                            }
                                                            <p class="mono-meta">{ &ins.detail }</p>
                                                        </li>
                                                    }
                                                }) }
                                            </ul>
                                        }
                                    </div>
                                    <div class="stack-subcard">
                                        <h3>{ format!("{} ({})", lang.text("Fleet Artifacts", "专家产物"), artifacts.len()) }</h3>
                                        if artifacts.is_empty() {
                                            <p class="empty">{ lang.text("No artifacts emitted yet.", "尚未产出产物。") }</p>
                                        } else {
                                            <ul class="agent-manager-events">
                                                { for artifacts.iter().filter(|a| {
                                                    let resolved = resolve_fleet_node_role(a.node_id.as_deref(), &a.node_role, &a.kind, graph_nodes);
                                                    selected_role_filter.is_empty() || resolved == *selected_role_filter
                                                }).map(|art| {
                                                    let resolved = resolve_fleet_node_role(art.node_id.as_deref(), &art.node_role, &art.kind, graph_nodes);
                                                    html! {
                                                        <li key={format!("{}-{}", art.id, art.title)}>
                                                            <details>
                                                                <summary>
                                                                    <span class="stack-pill info">{ resolved }</span>
                                                                    <strong>{ &art.title }</strong>
                                                                    <span class="mono-meta">{ &art.kind }</span>
                                                                </summary>
                                                                <JsonPreview value={art.payload.clone()} />
                                                            </details>
                                                        </li>
                                                    }
                                                }) }
                                            </ul>
                                        }
                                    </div>
                                </div>
                            </Panel>

                            // PROPOSAL REVIEW & RESUME PANEL
                            <Panel title={lang.text("Proposal Review, Diff, Four-Eyes Governance & Resume", "提案审阅、差异对比、双人复核与继续演进")}>
                                if !fleet_notice.is_empty() {
                                    <p class="stack-inline-note" role="status">{ (*fleet_notice).clone() }</p>
                                }
                                if let Some(prop) = linked_proposal.as_ref() {
                                    <div class="stack-vertical-gap">
                                        <div class="stack-panel-head">
                                            <div>
                                                <h3>{ label_or(&prop.title, &short_id(prop.effective_id())) }</h3>
                                                <p class="mono-meta">
                                                    { format!("status={} · created_by={} · digest={}", prop.status, label_or(&prop.created_by, "—"), prop.artifact_digest.as_deref().map(short_id).unwrap_or_else(|| "—".to_string())) }
                                                </p>
                                            </div>
                                            <span class={classes!("stack-pill", status_tone(&prop.status))}>{ &prop.status }</span>
                                        </div>

                                        if let Some(art) = &prop.artifact {
                                            <div class="stack-subcard">
                                                <h4>{ lang.text("Candidate Workflow Revision Diff vs Base", "候选工作流版本与基线差异") }</h4>
                                                <p class="mono-meta">
                                                    { format!(
                                                        "kind={} · workflow={} · base={} -> candidate={}",
                                                        art.kind,
                                                        art.workflow_id.as_deref().unwrap_or("—"),
                                                        art.base_revision.as_ref().map(compact_json).unwrap_or_else(|| "—".to_string()),
                                                        art.candidate_revision.as_ref().map(compact_json).unwrap_or_else(|| "draft".to_string())
                                                    ) }
                                                </p>
                                                if let Some(cfg) = &art.candidate_step_config {
                                                    <JsonPreview value={cfg.clone()} />
                                                }
                                            </div>
                                        }

                                        if let Some(diff) = &prop.diff_summary {
                                            <details open=true class="stack-collapsible">
                                                <summary>{ lang.text("Diff Summary & Evidence", "变更摘要与验证证据") }</summary>
                                                <JsonPreview value={json!({ "summary": diff.summary, "added": diff.added, "modified": diff.modified, "removed": diff.removed })} />
                                            </details>
                                        }

                                        {{
                                            let fleet_evidence = prop
                                                .evolve_fleet_evidence()
                                                .or_else(|| fleet_detail.as_ref().and_then(|d| d.run.parse_evidence_summary()));
                                            if let Some(ev) = fleet_evidence {
                                                let stage_status = ev
                                                    .candidate_stage_status
                                                    .clone()
                                                    .or_else(|| fleet_detail.as_ref().and_then(|d| d.run.candidate_stage_status.clone()))
                                                    .unwrap_or_else(|| "draft_candidate".to_string());
                                                let base_eval_id = ev
                                                    .baseline_eval_run_id
                                                    .clone()
                                                    .or_else(|| fleet_detail.as_ref().and_then(|d| d.run.baseline_eval_run_id.clone()));
                                                let cand_eval_id = ev
                                                    .candidate_eval_run_id
                                                    .clone()
                                                    .or_else(|| fleet_detail.as_ref().and_then(|d| d.run.candidate_eval_run_id.clone()));
                                                let receipt_id = ev
                                                    .foundry_receipt_id
                                                    .clone()
                                                    .or_else(|| fleet_detail.as_ref().and_then(|d| d.run.foundry_receipt_id.clone()))
                                                    .or_else(|| ev.trial_receipt_ids.first().cloned());
                                                let receipt_digest = ev
                                                    .foundry_receipt_digest
                                                    .clone()
                                                    .or_else(|| fleet_detail.as_ref().and_then(|d| d.run.foundry_receipt_digest.clone()))
                                                    .or_else(|| ev.trial_receipt_digests.first().cloned());
                                                let pass_rate_label = match (&ev.baseline_metrics, &ev.candidate_metrics) {
                                                    (Some(b), Some(c)) => format!("{:.1}% → {:.1}%", b.validation_pass_rate * 100.0, c.validation_pass_rate * 100.0),
                                                    (None, Some(c)) => format!("{:.1}%", c.validation_pass_rate * 100.0),
                                                    (Some(b), None) => format!("{:.1}%", b.validation_pass_rate * 100.0),
                                                    (None, None) => "—".to_string(),
                                                };
                                                let quality_delta_label = ev
                                                    .deltas
                                                    .as_ref()
                                                    .and_then(|d| d.quality_delta)
                                                    .or_else(|| ev.candidate_metrics.as_ref().map(|c| c.quality_delta))
                                                    .map(|v| format!("{:+.1}pp", v * 100.0))
                                                    .unwrap_or_else(|| "—".to_string());
                                                let cost_delta_label = format_signed_pct(
                                                    ev.deltas
                                                        .as_ref()
                                                        .and_then(|d| d.cost_delta_pct)
                                                        .or_else(|| ev.candidate_metrics.as_ref().and_then(|c| c.cost_delta_pct)),
                                                );
                                                let latency_delta_label = format_signed_pct(
                                                    ev.deltas
                                                        .as_ref()
                                                        .and_then(|d| d.latency_delta_pct)
                                                        .or_else(|| ev.candidate_metrics.as_ref().and_then(|c| c.latency_delta_pct)),
                                                );
                                                html! {
                                                    <details open=true class="stack-collapsible">
                                                        <summary>{ lang.text("Evolve Fleet Evidence, Eval Runs, Confidence & Limitations", "演进集群证据、评测运行链接、置信度与局限说明") }</summary>
                                                        <div class="stack-vertical-gap">
                                                            <KeyMetrics values={vec![
                                                                (lang.text("Overall passed", "整体通过").to_string(), if ev.overall_passed { "PASS" } else { "CHECK" }.to_string()),
                                                                (lang.text("Candidate stage", "暂存状态").to_string(), stage_status.clone()),
                                                                (lang.text("Pass rate", "验证通过率").to_string(), pass_rate_label),
                                                                (lang.text("Quality Δ", "质量变化").to_string(), quality_delta_label),
                                                                (lang.text("Cost Δ", "成本变化").to_string(), cost_delta_label),
                                                                (lang.text("Latency Δ", "延迟变化").to_string(), latency_delta_label),
                                                            ]} />

                                                            <p class="mono-meta">
                                                                { format!(
                                                                    "confidence={} · blocked_cases={} · foundry_receipt={} · receipt_digest={} · receipt_verified={} · dataset_snapshot={}",
                                                                    format_fleet_confidence(&ev.confidence),
                                                                    ev.blocked_cases_count,
                                                                    receipt_id.as_deref().map(short_id).unwrap_or_else(|| "—".to_string()),
                                                                    receipt_digest.as_deref().map(short_id).unwrap_or_else(|| "—".to_string()),
                                                                    ev.foundry_receipt_verified.map(|b| if b { "true" } else { "false" }).unwrap_or("—"),
                                                                    ev.dataset_snapshot_digest.as_deref().map(short_id).unwrap_or_else(|| "—".to_string())
                                                                ) }
                                                            </p>

                                                            if base_eval_id.is_some() || cand_eval_id.is_some() {
                                                                <div class="stack-actions-row">
                                                                    if let Some(ref bid) = base_eval_id {
                                                                        <button
                                                                            type="button"
                                                                            class="secondary stack-mini-btn"
                                                                            onclick={open_eval_runs(Some(bid.clone()), cand_eval_id.clone())}
                                                                        >
                                                                            { format!("{} ({})", lang.text("Open Baseline EvalRun", "打开基线 EvalRun"), short_id(bid)) }
                                                                        </button>
                                                                    }
                                                                    if let Some(ref cid) = cand_eval_id {
                                                                        <button
                                                                            type="button"
                                                                            class="secondary stack-mini-btn"
                                                                            onclick={open_eval_runs(base_eval_id.clone(), Some(cid.clone()))}
                                                                        >
                                                                            { format!("{} ({})", lang.text("Open Candidate EvalRun", "打开候选 EvalRun"), short_id(cid)) }
                                                                        </button>
                                                                    }
                                                                </div>
                                                            }

                                                            if !ev.blocking_reasons.is_empty() || stage_status == "staging_failed" {
                                                                <div class="stack-alert" role="alert">
                                                                    <strong>{ lang.text("Blocking / Staging Issues:", "阻断 / 暂存异常：") }</strong>
                                                                    <ul class="stack-failure-list">
                                                                        { for ev.blocking_reasons.iter().map(|r| html! { <li>{ r }</li> }) }
                                                                    </ul>
                                                                </div>
                                                            }

                                                            if !ev.limitations.is_empty() {
                                                                <div class="stack-subcard">
                                                                    <strong>{ lang.text("Limitations & Caveats", "局限与风险提示") }</strong>
                                                                    <ul class="stack-failure-list">
                                                                        { for ev.limitations.iter().map(|l| html! { <li>{ l }</li> }) }
                                                                    </ul>
                                                                </div>
                                                            }

                                                            if !ev.per_variant.is_empty() {
                                                                <div class="stack-table-wrap">
                                                                    <table class="stack-table">
                                                                        <thead>
                                                                            <tr>
                                                                                <th>{ lang.text("Variant", "变体") }</th>
                                                                                <th>{ lang.text("Pass Rate", "通过率") }</th>
                                                                                <th>{ lang.text("Median Quality", "质量中位") }</th>
                                                                                <th>{ lang.text("Median Cost / Latency", "中位成本 / 延迟") }</th>
                                                                                <th>{ lang.text("Constraints", "约束") }</th>
                                                                            </tr>
                                                                        </thead>
                                                                        <tbody>
                                                                            { for ev.per_variant.iter().map(|v| html! {
                                                                                <tr key={v.name.clone()}>
                                                                                    <td>
                                                                                        <strong>{ &v.name }</strong>
                                                                                        if let Some(ref d) = v.configuration_digest {
                                                                                            <div class="mono-meta">{ format!("cfg={}", short_id(d)) }</div>
                                                                                        }
                                                                                    </td>
                                                                                    <td>{ format!("{:.1}% ({}/{})", v.validation_pass_rate * 100.0, v.completed_cases, v.total_cases) }</td>
                                                                                    <td>{ format!("{:.3} ({:+.1}pp)", v.median_quality, v.quality_delta * 100.0) }</td>
                                                                                    <td>{ format!("${:.4} ({}) · {:.0}ms ({})", v.median_cost_usd, format_signed_pct(v.cost_delta_pct), v.median_latency_ms, format_signed_pct(v.latency_delta_pct)) }</td>
                                                                                    <td>
                                                                                        <span class={classes!("stack-pill", if v.constraints_passed { "good" } else { "bad" })}>
                                                                                            { if v.constraints_passed { "PASS" } else { "FAIL" } }
                                                                                        </span>
                                                                                    </td>
                                                                                </tr>
                                                                            }) }
                                                                        </tbody>
                                                                    </table>
                                                                </div>
                                                            }

                                                            if !ev.per_case.is_empty() {
                                                                <details class="stack-collapsible">
                                                                    <summary>{ format!("{} ({})", lang.text("Per-Case Trial Outputs", "逐用例试验输出"), ev.per_case.len()) }</summary>
                                                                    <JsonPreview value={Value::Array(ev.per_case.clone())} />
                                                                </details>
                                                            }
                                                        </div>
                                                    </details>
                                                }
                                            } else {
                                                Html::default()
                                            }
                                        }}

                                        if let Some(receipt) = prop.execution_receipt.as_ref() {
                                            { render_apply_receipt_provenance(receipt, prop, lang) }
                                        }

                                        <label>
                                            <span>{ lang.text("Review Comment / Rejection Reason / Apply Notes", "审批备注 / 拒绝原因 / 应用说明") }</span>
                                            <input
                                                value={(*review_comment).clone()}
                                                placeholder={lang.text("Required when rejecting; optional on approve", "拒绝时必填；批准时可选")}
                                                oninput={{
                                                    let review_comment = review_comment.clone();
                                                    Callback::from(move |e: InputEvent| review_comment.set(e.target_unchecked_into::<HtmlInputElement>().value()))
                                                }}
                                            />
                                        </label>

                                        if prop.is_self_approval_blocked() {
                                            <p role="status" class="stack-alert">
                                                { prop.viewer_approval_block_reason.clone().unwrap_or_else(|| lang.text("Four-eyes guard: the requester cannot approve their own proposal.", "双人复核约束：发起人不可批准自己创建的提案。").to_string()) }
                                            </p>
                                        }

                                        <div class="stack-actions-row">
                                            <button
                                                type="button"
                                                class="action-success"
                                                disabled={*fleet_mutating || prop.status != "awaiting_human_approval" || prop.is_self_approval_blocked()}
                                                onclick={make_proposal_action("approve")}
                                            >
                                                { lang.text("Approve (Independent Approver)", "批准（独立审批人）") }
                                            </button>
                                            <button
                                                type="button"
                                                class="action-danger"
                                                disabled={*fleet_mutating || prop.status != "awaiting_human_approval"}
                                                onclick={make_proposal_action("reject")}
                                            >
                                                { lang.text("Reject Proposal", "拒绝提案") }
                                            </button>
                                            if prop.status == "awaiting_verification"
                                                || (prop.status == "approved"
                                                    && prop
                                                        .artifact
                                                        .as_ref()
                                                        .is_some_and(|a| a.kind == "workflow_revision"))
                                            {
                                                <button
                                                    type="button"
                                                    class="secondary"
                                                    disabled={*fleet_mutating}
                                                    onclick={make_proposal_action("verify-apply")}
                                                >
                                                    { lang.text("Verify Publication Readback", "服务端回读验证发布") }
                                                </button>
                                            }
                                        </div>
                                        if prop.status == "approved" {
                                            <div class="stack-subcard stack-form-grid">
                                                <small class="mono-meta stack-span-full">
                                                    { lang.text(
                                                        "Out-of-band Foundry Gateway Receipt Recording: this form does NOT execute Foundry Gateway. After an authorized operator publishes via Foundry Gateway (manage_definition), record the receipt here — the backend verifies publishedRevision & digest via Foundry readback before promoting to applied.",
                                                        "带外 Foundry Gateway 回执登记：本表单不会自动向 Foundry 发布。请在操作者通过 Foundry Gateway（manage_definition）实际发布后登记回执，后端将通过服务端回读验证 publishedRevision 与摘要一致后才会转为 applied。"
                                                    ) }
                                                </small>
                                                <label>
                                                    <span>{ lang.text("Receipt Outcome", "执行回执结果") }</span>
                                                    <select
                                                        value={(*receipt_outcome).clone()}
                                                        onchange={{
                                                            let receipt_outcome = receipt_outcome.clone();
                                                            Callback::from(move |e: Event| receipt_outcome.set(e.target_unchecked_into::<HtmlSelectElement>().value()))
                                                        }}
                                                    >
                                                        <option value="applied" selected={*receipt_outcome == "applied"}>{ "applied" }</option>
                                                        <option value="execution_failed" selected={*receipt_outcome == "execution_failed"}>{ "execution_failed" }</option>
                                                    </select>
                                                </label>
                                                if *receipt_outcome == "applied" {
                                                    <label>
                                                        <span>{ lang.text("Published Revision (from Foundry)", "Foundry 返回的已发布版本号") }</span>
                                                        <input
                                                            value={(*receipt_published_rev).clone()}
                                                            placeholder="e.g. 5"
                                                            oninput={{
                                                                let receipt_published_rev = receipt_published_rev.clone();
                                                                Callback::from(move |e: InputEvent| receipt_published_rev.set(e.target_unchecked_into::<HtmlInputElement>().value()))
                                                            }}
                                                        />
                                                    </label>
                                                } else {
                                                    <label>
                                                        <span>{ lang.text("Failure Reason (e.g. stale_base)", "失败原因（如 stale_base）") }</span>
                                                        <input
                                                            value={(*receipt_failure_reason).clone()}
                                                            placeholder="stale_base"
                                                            oninput={{
                                                                let receipt_failure_reason = receipt_failure_reason.clone();
                                                                Callback::from(move |e: InputEvent| receipt_failure_reason.set(e.target_unchecked_into::<HtmlInputElement>().value()))
                                                            }}
                                                        />
                                                    </label>
                                                }
                                                <div class="stack-actions-row stack-span-full">
                                                    <button
                                                        type="button"
                                                        class="secondary"
                                                        disabled={*fleet_mutating || (*receipt_outcome == "applied" && receipt_published_rev.trim().is_empty()) || (*receipt_outcome == "execution_failed" && receipt_failure_reason.trim().is_empty())}
                                                        onclick={make_proposal_action("apply-receipt")}
                                                    >
                                                        { lang.text("Record Out-of-Band Apply Receipt", "登记带外发布回执") }
                                                    </button>
                                                </div>
                                            </div>
                                        }
                                    </div>
                                } else {
                                    <p class="empty">{ lang.text("No workflow_revision proposal produced yet for the selected Evolve run.", "当前演进运行尚未生成 workflow_revision 提案。") }</p>
                                }

                                // RESUME WITH INSTRUCTIONS
                                if !effective_fleet_id.is_empty() {
                                    <form class="stack-subcard stack-form-grid" onsubmit={on_resume_fleet}>
                                        <h4 class="stack-span-full">{ lang.text("Resume Run with Additional Instructions (or Rebase after stale_base)", "附加指令继续演进（或 stale_base 后基于新版本变基）") }</h4>
                                        <label class="stack-span-full">
                                            <span>{ lang.text("Instructions", "继续演进指令") }</span>
                                            <textarea
                                                rows="2"
                                                value={(*resume_instructions).clone()}
                                                placeholder={lang.text("e.g. Tighten escalation guardrail on high-value accounts and re-test.", "例如：收紧高价值客户升级护栏并重新验证。")}
                                                oninput={{
                                                    let resume_instructions = resume_instructions.clone();
                                                    Callback::from(move |e: InputEvent| resume_instructions.set(e.target_unchecked_into::<HtmlTextAreaElement>().value()))
                                                }}
                                            />
                                        </label>
                                        <label>
                                            <span>{ lang.text("Rebase onto Base Revision (optional)", "变基至新基线版本（可选）") }</span>
                                            <input
                                                value={(*resume_rebase_rev).clone()}
                                                placeholder="e.g. 5"
                                                oninput={{
                                                    let resume_rebase_rev = resume_rebase_rev.clone();
                                                    Callback::from(move |e: InputEvent| resume_rebase_rev.set(e.target_unchecked_into::<HtmlInputElement>().value()))
                                                }}
                                            />
                                        </label>
                                        <div class="stack-actions-row">
                                            <button type="submit" disabled={*fleet_executing || resume_instructions.trim().is_empty()}>
                                                { lang.text("Resume Fleet Run", "继续演进运行") }
                                            </button>
                                        </div>
                                    </form>
                                }
                            </Panel>
                        </div>
                    </div>
                </div>
            } else {
                // SURFACE B: Native Evolve Jobs & ML Compute Releases
                <div class="page-stack">
                    <Panel title={lang.text("Create Native Evolve Job (Agent Behavior / Compute ML / Optimizer)", "创建原生演进任务（智能体行为 / ML 计算 / 优化器）")}>
                        <form class="stack-form-grid" onsubmit={on_create_native_job}>
                            <label>
                                <span>{ lang.text("Target Kind", "目标类型") }</span>
                                <select
                                    value={(*nj_target_kind).clone()}
                                    onchange={{
                                        let nj_target_kind = nj_target_kind.clone();
                                        Callback::from(move |e: Event| nj_target_kind.set(e.target_unchecked_into::<HtmlSelectElement>().value()))
                                    }}
                                >
                                    <option value="agent_behavior" selected={*nj_target_kind == "agent_behavior"}>{ "agent_behavior" }</option>
                                    <option value="compute_ml" selected={*nj_target_kind == "compute_ml"}>{ "compute_ml" }</option>
                                    <option value="compute_optimizer" selected={*nj_target_kind == "compute_optimizer"}>{ "compute_optimizer" }</option>
                                </select>
                            </label>
                            <label>
                                <span>{ lang.text("Objective", "优化目标") }</span>
                                <select
                                    value={(*nj_objective).clone()}
                                    onchange={{
                                        let nj_objective = nj_objective.clone();
                                        Callback::from(move |e: Event| nj_objective.set(e.target_unchecked_into::<HtmlSelectElement>().value()))
                                    }}
                                >
                                    <option value="balanced" selected={*nj_objective == "balanced"}>{ "balanced" }</option>
                                    <option value="maximize_quality" selected={*nj_objective == "maximize_quality"}>{ "maximize_quality" }</option>
                                    <option value="minimize_cost" selected={*nj_objective == "minimize_cost"}>{ "minimize_cost" }</option>
                                    <option value="minimize_latency" selected={*nj_objective == "minimize_latency"}>{ "minimize_latency" }</option>
                                </select>
                            </label>
                            <label>
                                <span>{ lang.text("Agent", "目标智能体") }</span>
                                <select
                                    value={(*nj_agent_id).clone()}
                                    onchange={{
                                        let nj_agent_id = nj_agent_id.clone();
                                        Callback::from(move |e: Event| nj_agent_id.set(e.target_unchecked_into::<HtmlSelectElement>().value()))
                                    }}
                                >
                                    <option value="">{ lang.text("Select agent…", "选择智能体…") }</option>
                                    { for data.agents.data.iter().map(|a| html! {
                                        <option value={a.id.clone()} selected={*nj_agent_id == a.id}>{ &a.name }</option>
                                    }) }
                                </select>
                            </label>
                            <label>
                                <span>{ lang.text("Eval Suite", "评测套件") }</span>
                                <select
                                    value={(*nj_suite_id).clone()}
                                    onchange={{
                                        let nj_suite_id = nj_suite_id.clone();
                                        Callback::from(move |e: Event| nj_suite_id.set(e.target_unchecked_into::<HtmlSelectElement>().value()))
                                    }}
                                >
                                    <option value="">{ lang.text("Select eval dataset…", "选择评测数据集…") }</option>
                                    { for eval_datasets.iter().map(|ds| html! {
                                        <option value={ds.id.clone()} selected={*nj_suite_id == ds.id}>{ &ds.name }</option>
                                    }) }
                                </select>
                            </label>
                            <label>
                                <span>{ lang.text("Holdout Suite (optional)", "留出验证套件（可选）") }</span>
                                <select
                                    value={(*nj_holdout_id).clone()}
                                    onchange={{
                                        let nj_holdout_id = nj_holdout_id.clone();
                                        Callback::from(move |e: Event| nj_holdout_id.set(e.target_unchecked_into::<HtmlSelectElement>().value()))
                                    }}
                                >
                                    <option value="">{ lang.text("None", "无") }</option>
                                    { for eval_datasets.iter().map(|ds| html! {
                                        <option value={ds.id.clone()} selected={*nj_holdout_id == ds.id}>{ &ds.name }</option>
                                    }) }
                                </select>
                            </label>
                            <label>
                                <span>{ lang.text("Max Rounds / Trials", "最大轮次 / 试验数") }</span>
                                <div class="stack-two-col">
                                    <input
                                        value={(*nj_max_rounds).clone()}
                                        oninput={{
                                            let nj_max_rounds = nj_max_rounds.clone();
                                            Callback::from(move |e: InputEvent| nj_max_rounds.set(e.target_unchecked_into::<HtmlInputElement>().value()))
                                        }}
                                    />
                                    <input
                                        value={(*nj_trials).clone()}
                                        oninput={{
                                            let nj_trials = nj_trials.clone();
                                            Callback::from(move |e: InputEvent| nj_trials.set(e.target_unchecked_into::<HtmlInputElement>().value()))
                                        }}
                                    />
                                </div>
                            </label>
                            <label>
                                <span>{ lang.text("Foundry MCP Server ID (compute_ml/optimizer)", "Foundry MCP ID（ML/优化器）") }</span>
                                <input
                                    value={(*nj_mcp_id).clone()}
                                    oninput={{
                                        let nj_mcp_id = nj_mcp_id.clone();
                                        Callback::from(move |e: InputEvent| nj_mcp_id.set(e.target_unchecked_into::<HtmlInputElement>().value()))
                                    }}
                                />
                            </label>
                            if *nj_target_kind != "agent_behavior" {
                                <label>
                                    <span>{ lang.text("Training Compute Endpoint ID", "训练计算端点 ID") }</span>
                                    <input
                                        value={(*nj_train_ep_id).clone()}
                                        placeholder="training_compute_endpoint_id"
                                        oninput={{
                                            let nj_train_ep_id = nj_train_ep_id.clone();
                                            Callback::from(move |e: InputEvent| nj_train_ep_id.set(e.target_unchecked_into::<HtmlInputElement>().value()))
                                        }}
                                    />
                                </label>
                                <label>
                                    <span>{ lang.text("Inference Compute Endpoint ID", "推理计算端点 ID") }</span>
                                    <input
                                        value={(*nj_infer_ep_id).clone()}
                                        placeholder="inference_compute_endpoint_id"
                                        oninput={{
                                            let nj_infer_ep_id = nj_infer_ep_id.clone();
                                            Callback::from(move |e: InputEvent| nj_infer_ep_id.set(e.target_unchecked_into::<HtmlInputElement>().value()))
                                        }}
                                    />
                                </label>
                                <label class="stack-span-full">
                                    <span>{ lang.text("Holdout Dataset Config (JSON: holdout_snapshot_digest, primary_metric)", "留出数据集配置（JSON：holdout_snapshot_digest, primary_metric）") }</span>
                                    <textarea
                                        rows="3"
                                        value={(*nj_holdout_cfg).clone()}
                                        oninput={{
                                            let nj_holdout_cfg = nj_holdout_cfg.clone();
                                            Callback::from(move |e: InputEvent| nj_holdout_cfg.set(e.target_unchecked_into::<HtmlTextAreaElement>().value()))
                                        }}
                                    />
                                </label>
                                <label>
                                    <span>{ lang.text("Allowed Mutation Fields (CSV)", "允许变更字段（CSV）") }</span>
                                    <input
                                        value={(*nj_allowed_fields).clone()}
                                        placeholder="learning_rate, max_depth"
                                        oninput={{
                                            let nj_allowed_fields = nj_allowed_fields.clone();
                                            Callback::from(move |e: InputEvent| nj_allowed_fields.set(e.target_unchecked_into::<HtmlInputElement>().value()))
                                        }}
                                    />
                                </label>
                                <label class="stack-span-full">
                                    <span>{ lang.text("Parameter Bounds (JSON)", "参数边界配置（JSON）") }</span>
                                    <textarea
                                        rows="3"
                                        value={(*nj_param_bounds).clone()}
                                        oninput={{
                                            let nj_param_bounds = nj_param_bounds.clone();
                                            Callback::from(move |e: InputEvent| nj_param_bounds.set(e.target_unchecked_into::<HtmlTextAreaElement>().value()))
                                        }}
                                    />
                                </label>
                            }
                            <div class="stack-actions-row stack-span-full">
                                <button type="submit" disabled={*native_busy}>
                                    { lang.text("Create Native Evolve Job", "创建原生演进任务") }
                                </button>
                                if !native_notice.is_empty() {
                                    <span class="stack-inline-note" role="status">{ (*native_notice).clone() }</span>
                                }
                            </div>
                        </form>
                    </Panel>

                    <div class="evolve-split-layout">
                        <aside class="panel">
                            <header><h2>{ lang.text("Native Evolve Jobs", "原生演进任务列表") }</h2></header>
                            if native_jobs.is_empty() {
                                <p class="empty">{ lang.text("No native Evolve jobs recorded.", "尚无原生演进任务。") }</p>
                            } else {
                                <ul class="agent-manager-sessions">
                                    { for native_jobs.iter().map(|job| {
                                        let jid = job.id.clone();
                                        let active = jid == effective_job_id;
                                        let selected_job_id = selected_job_id.clone();
                                        html! {
                                            <li key={job.id.clone()}>
                                                <button
                                                    type="button"
                                                    class={classes!("secondary", "agent-manager-session-card", status_tone(&job.status))}
                                                    aria-pressed={active.to_string()}
                                                    onclick={move |_| selected_job_id.set(jid.clone())}
                                                >
                                                    <div class="session-card-top">
                                                        <StatusLogo status={job.status.clone()} />
                                                        <strong>{ format!("{} · {}", short_id(&job.id), job.objective) }</strong>
                                                    </div>
                                                    <small>{ format!("{} · round {}/{}", label_or(&job.target_kind, "agent_behavior"), job.current_round, job.max_rounds) }</small>
                                                    <small class="mono-meta">{ format!("{} · {} tokens", job.status, job.tokens_used) }</small>
                                                </button>
                                            </li>
                                        }
                                    }) }
                                </ul>
                            }
                        </aside>

                        <div class="stack-vertical-gap">
                            if let Some(detail) = job_detail.as_ref() {
                                <Panel title={lang.text("Multi-Round Optimization Trajectory & Holdout Verification", "多轮优化轨迹与留出集验证")}>
                                    <div class="stack-actions-row">
                                        <button
                                            type="button"
                                            disabled={*native_busy}
                                            onclick={make_native_job_post(EVOLVE_JOB_RUN_ROUTE, json!({}), "Run Evolve job")}
                                        >
                                            { lang.text("Run Job", "执行优化") }
                                        </button>
                                        <button
                                            type="button"
                                            class="secondary"
                                            disabled={*native_busy}
                                            onclick={make_native_job_post(EVOLVE_JOB_INGEST_ML_ROUTE, json!({ "auto_queue_retrain": false }), "Ingest ML feedback")}
                                        >
                                            { lang.text("Ingest ML Feedback", "回流 ML 预测反馈") }
                                        </button>
                                        <button
                                            type="button"
                                            class="secondary"
                                            disabled={*native_busy}
                                            onclick={make_native_job_post(EVOLVE_JOB_REQUEST_COMPUTE_RELEASE_ROUTE, json!({ "environment": "production" }), "Request compute release")}
                                        >
                                            { lang.text("Request Compute Release", "申请计算发布") }
                                        </button>
                                        <button
                                            type="button"
                                            class="action-danger"
                                            disabled={*native_busy}
                                            onclick={make_native_job_post(EVOLVE_JOB_CANCEL_ROUTE, json!({ "reason": "cancelled via console" }), "Cancel job")}
                                        >
                                            { lang.text("Cancel Job", "取消任务") }
                                        </button>
                                    </div>

                                    <KeyMetrics values={vec![
                                        (lang.text("Status", "状态").to_string(), detail.job.status.clone()),
                                        (lang.text("Rounds", "轮次").to_string(), format!("{}/{}", detail.job.current_round, detail.job.max_rounds)),
                                        (lang.text("Tokens used", "已用 Token").to_string(), format!("{}/{}", detail.job.tokens_used, detail.job.max_token_budget)),
                                        (lang.text("Holdout run", "留出验证").to_string(), detail.job.winning_holdout_eval_run_id.as_deref().map(short_id).unwrap_or_else(|| "—".to_string())),
                                        (lang.text("Winning digest", "胜出摘要").to_string(), detail.job.winning_candidate_digest.as_deref().map(short_id).unwrap_or_else(|| "—".to_string())),
                                    ]} />

                                    if detail.rounds.is_empty() {
                                        <p class="empty">{ lang.text("No optimization rounds executed yet.", "尚未执行优化轮次。") }</p>
                                    } else {
                                        <div class="stack-table-wrap">
                                            <table class="stack-table">
                                                <thead>
                                                    <tr>
                                                        <th>{ lang.text("Round", "轮次") }</th>
                                                        <th>{ lang.text("State / Constraints", "状态 / 约束") }</th>
                                                        <th>{ lang.text("Δ Objective", "目标增益") }</th>
                                                        <th>{ lang.text("Tokens / Cost", "Token / 成本") }</th>
                                                        <th>{ lang.text("Mutation & Holdout", "变异与留出指标") }</th>
                                                    </tr>
                                                </thead>
                                                <tbody>
                                                    { for detail.rounds.iter().map(|rd| html! {
                                                        <tr key={rd.id.clone()}>
                                                            <td>
                                                                <strong>{ format!("#{}", rd.round_number) }</strong>
                                                                if rd.selected_as_best {
                                                                    <span class="stack-pill good">{ lang.text("BEST", "最优") }</span>
                                                                }
                                                            </td>
                                                            <td>
                                                                <span class={classes!("stack-pill", if rd.constraints_passed { "good" } else { "bad" })}>
                                                                    { if rd.constraints_passed { "constraints_ok" } else { "violated" } }
                                                                </span>
                                                                <div class="mono-meta">{ &rd.round_state }</div>
                                                            </td>
                                                            <td>{ rd.objective_delta_vs_baseline.map(|d| format!("{d:+.4}")).unwrap_or_else(|| "—".to_string()) }</td>
                                                            <td>{ format!("{} · ${:.3}", rd.tokens_used, rd.compute_cost_usd) }</td>
                                                            <td>
                                                                <small class="mono-meta">{ &rd.selection_reason }</small>
                                                                <details class="stack-collapsible">
                                                                    <summary>{ lang.text("Metrics & Mutation JSON", "指标与变异详情") }</summary>
                                                                    <JsonPreview value={json!({ "mutation": rd.mutation_summary_json, "metrics": rd.aggregate_metrics_json, "holdout": rd.holdout_metrics_json })} />
                                                                </details>
                                                            </td>
                                                        </tr>
                                                    }) }
                                                </tbody>
                                            </table>
                                        </div>
                                    }

                                    <form class="stack-subcard stack-form-grid" onsubmit={on_observe_live}>
                                        <h4 class="stack-span-full">{ lang.text("Record Post-Deploy Live Observation (/observe-live)", "记录上线后实时观测（/observe-live）") }</h4>
                                        <label>
                                            <span>{ "sample_count" }</span>
                                            <input value={(*obs_samples).clone()} oninput={{ let h = obs_samples.clone(); Callback::from(move |e: InputEvent| h.set(e.target_unchecked_into::<HtmlInputElement>().value())) }} />
                                        </label>
                                        <label>
                                            <span>{ "quality (0..1)" }</span>
                                            <input value={(*obs_quality).clone()} oninput={{ let h = obs_quality.clone(); Callback::from(move |e: InputEvent| h.set(e.target_unchecked_into::<HtmlInputElement>().value())) }} />
                                        </label>
                                        <label>
                                            <span>{ "safety (0..1)" }</span>
                                            <input value={(*obs_safety).clone()} oninput={{ let h = obs_safety.clone(); Callback::from(move |e: InputEvent| h.set(e.target_unchecked_into::<HtmlInputElement>().value())) }} />
                                        </label>
                                        <label>
                                            <span>{ "latency_ms / cost_usd" }</span>
                                            <div class="stack-two-col">
                                                <input value={(*obs_latency).clone()} oninput={{ let h = obs_latency.clone(); Callback::from(move |e: InputEvent| h.set(e.target_unchecked_into::<HtmlInputElement>().value())) }} />
                                                <input value={(*obs_cost).clone()} oninput={{ let h = obs_cost.clone(); Callback::from(move |e: InputEvent| h.set(e.target_unchecked_into::<HtmlInputElement>().value())) }} />
                                            </div>
                                        </label>
                                        <label class="stack-span-full">
                                            <span>{ lang.text("Observation notes", "观测备注") }</span>
                                            <input value={(*obs_notes).clone()} oninput={{ let h = obs_notes.clone(); Callback::from(move |e: InputEvent| h.set(e.target_unchecked_into::<HtmlInputElement>().value())) }} />
                                        </label>
                                        <div class="stack-span-full">
                                            <button type="submit" class="secondary" disabled={*native_busy}>
                                                { lang.text("Submit Live Observation", "提交实时观测") }
                                            </button>
                                        </div>
                                    </form>
                                </Panel>

                                // ML Compute Release Governance
                                if let Some(cr) = compute_release.as_ref() {
                                    <Panel title={lang.text("ML Compute Release Four-Eyes Governance", "ML 计算发布双人复核治理")}>
                                        <div class="stack-panel-head">
                                            <div>
                                                <strong>{ format!("ComputeRelease {} ({})", short_id(&cr.id), cr.environment) }</strong>
                                                <p class="mono-meta">
                                                    { format!("model={} · bundle={} · requested_by={}", short_id(&cr.model_artifact_digest), short_id(&cr.candidate_bundle_digest), cr.requested_by) }
                                                </p>
                                            </div>
                                            <span class={classes!("stack-pill", status_tone(&cr.status))}>{ &cr.status }</span>
                                        </div>
                                        <label>
                                            <span>{ lang.text("Decision / Rollback Reason", "审批 / 回滚说明") }</span>
                                            <input
                                                value={(*release_decision_reason).clone()}
                                                oninput={{
                                                    let h = release_decision_reason.clone();
                                                    Callback::from(move |e: InputEvent| h.set(e.target_unchecked_into::<HtmlInputElement>().value()))
                                                }}
                                            />
                                        </label>
                                        <div class="stack-actions-row">
                                            <button
                                                type="button"
                                                class="action-success"
                                                disabled={*native_busy || cr.status != "pending_approval"}
                                                onclick={make_compute_release_action(EVOLVE_COMPUTE_RELEASE_APPROVE_ROUTE, "Approve")}
                                            >
                                                { lang.text("Approve Compute Release", "批准计算发布") }
                                            </button>
                                            <button
                                                type="button"
                                                class="action-danger"
                                                disabled={*native_busy || cr.status != "pending_approval"}
                                                onclick={make_compute_release_action(EVOLVE_COMPUTE_RELEASE_REJECT_ROUTE, "Reject")}
                                            >
                                                { lang.text("Reject Compute Release", "拒绝计算发布") }
                                            </button>
                                            <button
                                                type="button"
                                                class="secondary"
                                                disabled={*native_busy || cr.status != "promoted"}
                                                onclick={make_compute_release_action(EVOLVE_COMPUTE_RELEASE_ROLLBACK_ROUTE, "Rollback")}
                                            >
                                                { lang.text("Rollback Compute Release", "回滚计算发布") }
                                            </button>
                                        </div>
                                    </Panel>
                                }
                            } else {
                                <Panel title={lang.text("Native Evolve Job Detail", "原生演进任务详情")}>
                                    <p class="empty">{ lang.text("Select a native Evolve job on the left to inspect its multi-round trajectory, holdout verification, and compute release controls.", "请在左侧选择原生演进任务以查看多轮优化轨迹、留出集验证与计算发布控制。") }</p>
                                </Panel>
                            }
                        </div>
                    </div>
                </div>
            }
        </div>
    }
}

fn render_apply_receipt_provenance(
    receipt: &FdeApplyReceiptInfo,
    prop: &FdeChangeProposalReceiptInfo,
    lang: UiLang,
) -> Html {
    let wf_id = receipt
        .effective_workflow_id(
            prop.artifact
                .as_ref()
                .and_then(|a| a.workflow_id.as_deref()),
        )
        .unwrap_or("—");
    let base_rev = receipt
        .effective_base_revision(
            prop.artifact
                .as_ref()
                .and_then(|a| a.base_revision.as_ref()),
        )
        .unwrap_or_else(|| "—".to_string());
    let cand_rev = receipt
        .effective_candidate_revision(
            prop.artifact
                .as_ref()
                .and_then(|a| a.candidate_revision.as_ref()),
        )
        .unwrap_or_else(|| "—".to_string());
    let pub_rev = receipt
        .effective_published_revision()
        .unwrap_or_else(|| "—".to_string());
    let ver_status = receipt.effective_verification_status();
    let verified_label = match receipt.verified_by_readback {
        Some(true) => lang.text(
            "Verified by Foundry readback",
            "已通过 Foundry 服务端回读验证",
        ),
        Some(false) => lang.text("Not yet verified by readback", "尚未通过服务端回读验证"),
        None => lang.text("Readback status pending", "等待回读验证"),
    };
    let applied_by = receipt
        .applied_by
        .as_deref()
        .or(prop.applied_by.as_deref())
        .unwrap_or("—");
    html! {
        <div class="stack-subcard">
            <div class="stack-panel-head">
                <h4>{ lang.text("Apply Receipt & Publication Readback Provenance", "发布回执与服务端回读溯源") }</h4>
                <span class={classes!("stack-pill", status_tone(ver_status))}>{ ver_status }</span>
            </div>
            <KeyMetrics values={vec![
                (lang.text("Workflow", "工作流").to_string(), wf_id.to_string()),
                (lang.text("Base → Candidate", "基线 → 候选").to_string(), format!("{base_rev} → {cand_rev}")),
                (lang.text("Published Rev", "已发布版本").to_string(), pub_rev),
                (lang.text("Readback", "回读验证").to_string(), verified_label.to_string()),
            ]} />
            <p class="mono-meta">
                { format!(
                    "applied_by={} · applied_at={} · verified_by={} · verified_at={} · verified_published_digest={}",
                    applied_by,
                    receipt.applied_at.as_deref().or(prop.applied_at.as_deref()).unwrap_or("—"),
                    receipt.verified_by.as_deref().unwrap_or("—"),
                    receipt.verified_at.as_deref().unwrap_or("—"),
                    receipt.verified_published_digest.as_deref().map(short_id).unwrap_or_else(|| "—".to_string())
                ) }
            </p>
            if let Some(reason) = receipt.failure_reason.as_deref().filter(|s| !s.trim().is_empty()) {
                <p class="stack-alert" role="alert">
                    { format!("failure_reason={reason}{}", receipt.error.as_deref().map(|e| format!(" · {e}")).unwrap_or_default()) }
                </p>
            } else if let Some(err) = receipt.error.as_deref().filter(|s| !s.trim().is_empty()) {
                <p class="stack-alert" role="alert">{ err }</p>
            }
        </div>
    }
}

fn render_graph_node(
    node: &GraphNodePosition,
    is_orchestrator: bool,
    selected_role_filter: &UseStateHandle<String>,
    lang: UiLang,
) -> Html {
    let role = node.role.clone();
    let active = **selected_role_filter == role;
    let filter_handle = selected_role_filter.clone();
    html! {
        <button
            type="button"
            class={classes!(
                "agent-graph-node",
                is_orchestrator.then_some("orchestrator"),
                status_tone(&node.status),
                active.then_some("selected")
            )}
            style={format!("left: {:.1}%; top: {:.1}%;", node.x_pct, node.y_pct)}
            aria-pressed={active.to_string()}
            onclick={move |_| {
                if *filter_handle == role {
                    filter_handle.set(String::new());
                } else {
                    filter_handle.set(role.clone());
                }
            }}
        >
            <div class="graph-node-head">
                <StatusLogo status={node.status.clone()} />
                <strong>{ &node.title }</strong>
            </div>
            <small>{ if node.goal.is_empty() { lang.text("Awaiting dispatch", "待分派") } else { node.goal.as_str() } }</small>
            <span class="mono-meta">{ format!("{} · it {}", node.status, node.iteration) }</span>
        </button>
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn agent_graph_layout_places_orchestrator_and_all_six_specialists() {
        let nodes = vec![
            EvolveFleetNodeInfo {
                id: "node-orch-it1".into(),
                role: "orchestrator".into(),
                title: "Evolve Manager it1".into(),
                status: "completed".into(),
                goal: "Iteration 1".into(),
                iteration: 1,
                ..Default::default()
            },
            EvolveFleetNodeInfo {
                id: "node-eval-it1".into(),
                role: "evaluation".into(),
                status: "failed".into(),
                goal: "Old eval".into(),
                iteration: 1,
                ..Default::default()
            },
            EvolveFleetNodeInfo {
                id: "node-orch-it2".into(),
                role: "orchestrator".into(),
                title: "Evolve Manager it2".into(),
                status: "running".into(),
                goal: "Cut cost by 40%".into(),
                iteration: 2,
                ..Default::default()
            },
            EvolveFleetNodeInfo {
                id: "node-eval-it2".into(),
                role: "evaluation".into(),
                status: "completed".into(),
                goal: "Trial 10 cases".into(),
                iteration: 2,
                ..Default::default()
            },
        ];
        let backend_edges = vec![
            EvolveFleetGraphEdgeInfo {
                from: "node-orch-it1".into(),
                to: "node-eval-it1".into(),
                kind: "handoff".into(),
                label: "iter1 trial".into(),
            },
            EvolveFleetGraphEdgeInfo {
                from: "node-orch-it2".into(),
                to: "node-eval-it2".into(),
                kind: "handoff".into(),
                label: "iter2 trial".into(),
            },
        ];
        // Defaults to latest iteration (it 2) and maps ONLY real backend edges in that iteration
        let layout = compute_agent_graph_layout(&nodes, &backend_edges, None, 2, UiLang::En);
        assert_eq!(layout.active_iteration, Some(2));
        assert_eq!(layout.available_iterations, vec![1, 2]);
        assert_eq!(layout.orchestrator.id, "node-orch-it2");
        assert_eq!(layout.orchestrator.status, "running");
        assert_eq!(layout.specialists.len(), 6);
        assert_eq!(layout.backend_edge_count, 1);
        assert_eq!(layout.edges.len(), 1);
        assert_eq!(layout.edges[0].from_role, "orchestrator");
        assert_eq!(layout.edges[0].to_role, "evaluation");
        assert_eq!(layout.edges[0].label, "iter2 trial");
        assert!(layout.edges[0].is_backend_edge);
        let eval_node = layout
            .specialists
            .iter()
            .find(|n| n.role == "evaluation")
            .unwrap();
        assert_eq!(eval_node.status, "completed");
        assert_eq!(eval_node.iteration, 2);

        // Explicit historical iteration selector switches back to iteration 1 cleanly
        let it1_layout = compute_agent_graph_layout(&nodes, &backend_edges, Some(1), 2, UiLang::En);
        assert_eq!(it1_layout.active_iteration, Some(1));
        assert_eq!(it1_layout.orchestrator.id, "node-orch-it1");
        assert_eq!(it1_layout.edges.len(), 1);
        assert_eq!(it1_layout.edges[0].label, "iter1 trial");
        let it1_eval = it1_layout
            .specialists
            .iter()
            .find(|n| n.role == "evaluation")
            .unwrap();
        assert_eq!(it1_eval.status, "failed");
    }

    #[test]
    fn cancel_stays_enabled_during_in_flight_execute_and_typed_evidence_and_receipt_deserialize() {
        // Finding #10 / A20: Cancel must stay enabled while Execute is in-flight
        assert!(can_cancel_fleet_run("run-1", Some("running"), true, false));
        assert!(can_cancel_fleet_run("run-1", Some("created"), true, false));
        assert!(!can_cancel_fleet_run("run-1", Some("running"), true, true));
        assert!(!can_cancel_fleet_run("", Some("running"), true, false));
        assert!(!can_cancel_fleet_run(
            "run-1",
            Some("applied"),
            false,
            false
        ));

        // Finding #11.2 / A23: Typed EvolveFleetEvidenceInfo deserializes real Fleet evidence
        let prop: FdeChangeProposalReceiptInfo = serde_json::from_value(json!({
            "id": "prop-1",
            "status": "awaiting_verification",
            "artifact_digest": "sha256:art123",
            "evolve_result": {
                "overall_passed": true,
                "candidate_stage_status": "staged",
                "baseline_eval_run_id": "eval-base-1",
                "candidate_eval_run_id": "eval-cand-2",
                "dataset_snapshot_digest": "sha256:ds999",
                "foundry_receipt_id": "rcpt-42",
                "foundry_receipt_digest": "sha256:rcpt42",
                "foundry_receipt_verified": true,
                "baseline_metrics": {"name": "baseline", "is_baseline": true, "validation_pass_rate": 0.8, "median_quality": 0.82, "median_cost_usd": 0.02, "median_latency_ms": 900.0},
                "candidate_metrics": {"name": "flash-v1", "is_baseline": false, "validation_pass_rate": 0.95, "median_quality": 0.91, "median_cost_usd": 0.006, "median_latency_ms": 380.0, "constraints_passed": true, "quality_delta": 0.09, "cost_delta_pct": -70.0, "latency_delta_pct": -57.8},
                "deltas": {"objective_delta_vs_baseline": 0.42, "quality_delta": 0.09, "cost_delta_pct": -70.0, "latency_delta_pct": -57.8},
                "confidence": {"level": "high", "rationale": "10/10 cases passed"},
                "limitations": ["Fixture-only cases"]
            },
            "execution_receipt": {
                "outcome": "applied",
                "workflow_id": "OutreachWorkflow",
                "base_revision": "4",
                "candidate_revision": "5",
                "published_revision": "5",
                "verification_status": "awaiting_verification",
                "verified_by_readback": false,
                "verified_published_digest": "sha256:pub555",
                "applied_by": "ops@company.com"
            }
        }))
        .unwrap();
        let ev = prop.evolve_fleet_evidence().unwrap();
        assert!(ev.overall_passed);
        assert_eq!(ev.candidate_stage_status.as_deref(), Some("staged"));
        assert_eq!(ev.baseline_eval_run_id.as_deref(), Some("eval-base-1"));
        assert_eq!(ev.candidate_eval_run_id.as_deref(), Some("eval-cand-2"));
        assert_eq!(ev.foundry_receipt_verified, Some(true));
        assert_eq!(ev.limitations, vec!["Fixture-only cases"]);

        // Finding #11.3 / A23: Full FdeApplyReceiptInfo readback provenance + verify-apply payload
        let receipt = prop.execution_receipt.as_ref().unwrap();
        assert_eq!(
            receipt.effective_workflow_id(None),
            Some("OutreachWorkflow")
        );
        assert_eq!(receipt.effective_base_revision(None).as_deref(), Some("4"));
        assert_eq!(
            receipt.effective_candidate_revision(None).as_deref(),
            Some("5")
        );
        assert_eq!(receipt.effective_published_revision().as_deref(), Some("5"));
        assert_eq!(
            receipt.effective_verification_status(),
            "awaiting_verification"
        );
        assert_eq!(receipt.verified_by_readback, Some(false));
        assert_eq!(receipt.applied_by.as_deref(), Some("ops@company.com"));
        assert_eq!(
            build_fde_verify_apply_body(&prop),
            json!({"expected_artifact_digest": "sha256:art123"})
        );
    }

    #[test]
    fn evolve_fleet_run_and_resume_builders_validate_palantir_contract() {
        let mut draft = FleetRunDraft::default();
        assert!(build_evolve_fleet_run_body(&draft).is_err());

        draft.mcp_server_id = "11111111-2222-3333-4444-555555555555".into();
        draft.workflow_id = "OutreachFollowUpProposalWorkflow".into();
        draft.base_revision = "3".into();
        draft.goal_kind = "migrate_model".into();
        draft.target_model_provider = "deepseek".into();
        draft.target_model_name = "deepseek-flash".into();

        let body = build_evolve_fleet_run_body(&draft).unwrap();
        assert_eq!(
            body["target"]["workflow_id"],
            "OutreachFollowUpProposalWorkflow"
        );
        assert_eq!(body["target"]["base_revision"], "3");
        assert_eq!(body["goal"]["kind"], "migrate_model");
        assert_eq!(body["goal"]["target_model"]["name"], "deepseek-flash");
        assert_eq!(body["validation"]["kind"], "representative_cases");
        assert_eq!(body["limits"]["max_iterations"], 5);
        assert_eq!(
            body["limits"]["allowed_prompt_fields"],
            json!(["systemPrompt", "goal"])
        );

        assert!(build_evolve_resume_body("   ", "", true).is_err());
        let resume = build_evolve_resume_body("Try shorter prompt", "4", true).unwrap();
        assert_eq!(resume["instructions"], "Try shorter prompt");
        assert_eq!(resume["rebase_base_revision"], "4");
        assert_eq!(resume["auto_execute"], true);
    }

    #[test]
    fn native_evolve_job_and_observe_live_builders_enforce_bounds() {
        assert!(
            build_native_evolve_job_body(
                "agent_behavior",
                "",
                "",
                "",
                "balanced",
                "3",
                "1",
                "",
                "",
                "",
                "{}",
                "",
                "{}"
            )
            .is_err()
        );
        let job = build_native_evolve_job_body(
            "agent_behavior",
            "agent-1",
            "suite-1",
            "holdout-1",
            "minimize_cost",
            "4",
            "2",
            "",
            "",
            "",
            "{}",
            "",
            "{}",
        )
        .unwrap();
        assert_eq!(job["objective"], "minimize_cost");
        assert_eq!(job["max_rounds"], 4);
        assert_eq!(job["trials_per_candidate"], 2);
        assert!(
            build_native_evolve_job_body(
                "compute_ml",
                "agent-1",
                "suite-1",
                "",
                "balanced",
                "3",
                "1",
                "mcp-1",
                "",
                "",
                "{}",
                "",
                "{}"
            )
            .is_err()
        );
        // Rejects missing holdout_snapshot_digest / primary_metric or missing parameter_bounds
        assert!(
            build_native_evolve_job_body(
                "compute_ml",
                "agent-1",
                "suite-1",
                "",
                "maximize_quality",
                "3",
                "1",
                "mcp-1",
                "train-ep",
                "infer-ep",
                r#"{"dataset_rid":"rid.mdn.foundry.main.dataset.holdout"}"#,
                "learning_rate",
                r#"{"learning_rate":{"kind":"float","min":0.001,"max":0.1}}"#,
            )
            .is_err()
        );
        let ml_job = build_native_evolve_job_body(
            "compute_ml",
            "agent-1",
            "suite-1",
            "",
            "maximize_quality",
            "3",
            "1",
            "mcp-1",
            "train-ep",
            "infer-ep",
            r#"{"holdout_snapshot_digest":"sha256:abc123","primary_metric":"f1"}"#,
            "learning_rate",
            r#"{"learning_rate":{"kind":"float","min":0.0001,"max":0.1}}"#,
        )
        .unwrap();
        assert!(ml_job.get("agent_id").is_none());
        assert!(ml_job.get("eval_suite_id").is_none());
        assert_eq!(ml_job["training_compute_endpoint_id"], "train-ep");
        assert_eq!(ml_job["inference_compute_endpoint_id"], "infer-ep");
        assert_eq!(
            ml_job["holdout_dataset_config"]["holdout_snapshot_digest"],
            "sha256:abc123"
        );
        assert_eq!(ml_job["allowed_mutation_fields"], json!(["learning_rate"]));
        assert_eq!(ml_job["parameter_bounds"]["learning_rate"]["kind"], "float");

        assert!(build_observe_live_body("0", "0.9", "1.0", "100", "0.01", "").is_err());
        assert!(build_observe_live_body("10", "1.5", "1.0", "100", "0.01", "").is_err());
        let obs = build_observe_live_body("25", "0.92", "1.0", "350", "0.005", "canary").unwrap();
        assert_eq!(obs["sample_count"], 25);
        assert_eq!(obs["notes"], "canary");
    }

    #[test]
    fn evolve_fleet_wire_dtos_and_apply_receipt_match_backend_structs() {
        let graph: EvolveFleetAgentGraphInfo = serde_json::from_value(json!({
            "run_id": "run-1",
            "session_id": "sess-1",
            "status": "proposal_ready",
            "current_iteration": 2,
            "max_iterations": 5,
            "total_spend_usd": 0.42,
            "max_spend_usd": 5.0,
            "nodes": [
                {"id": "node-orch", "role": "orchestrator", "title": "Orchestrator", "status": "completed", "iteration": 2},
                {"id": "node-eval", "role": "evaluation", "title": "Evaluation", "status": "completed", "iteration": 2}
            ],
            "edges": [
                {"from_node_id": "node-orch", "to_node_id": "node-eval", "kind": "handoff", "intent": "run trials"}
            ],
            "insights": [
                {"id": "ins-1", "node_id": "node-eval", "category": "evaluation", "severity": "info", "title": "Flash passed", "detail": "10/10 cases passed", "iteration": 2}
            ],
            "artifacts": [
                {"id": "art-1", "node_id": "node-eval", "artifact_kind": "trial_receipt", "title": "Receipt #1", "payload": {"ok": true}, "iteration": 2}
            ]
        }))
        .unwrap();
        assert_eq!(graph.edges[0].from, "node-orch");
        assert_eq!(graph.edges[0].to, "node-eval");
        assert_eq!(graph.edges[0].kind, "handoff");
        assert_eq!(graph.edges[0].label, "run trials");
        assert_eq!(graph.insights[0].kind, "evaluation");
        assert_eq!(graph.insights[0].severity, "info");
        assert_eq!(
            resolve_fleet_node_role(
                graph.insights[0].node_id.as_deref(),
                &graph.insights[0].node_role,
                &graph.insights[0].kind,
                &graph.nodes
            ),
            "evaluation"
        );
        assert_eq!(graph.artifacts[0].kind, "trial_receipt");
        assert_eq!(
            resolve_fleet_node_role(
                graph.artifacts[0].node_id.as_deref(),
                &graph.artifacts[0].node_role,
                &graph.artifacts[0].kind,
                &graph.nodes
            ),
            "evaluation"
        );

        let run: EvolveFleetRunInfo = serde_json::from_value(json!({
            "id": "run-1",
            "title": "Flash migration",
            "fde_proposal_id": "prop-99",
            "status": "proposal_ready",
            "current_iteration": 3,
            "total_spend_usd": 1.15,
            "limits": {
                "max_iterations": 5,
                "max_cases": 10,
                "max_spend_usd": 7.5
            },
            "evidence_summary": {"delta_cost": -0.45}
        }))
        .unwrap();
        assert_eq!(run.proposal_id.as_deref(), Some("prop-99"));
        assert_eq!(run.effective_max_iterations(), 5);
        assert!((run.effective_max_spend_usd() - 7.5).abs() < 1e-9);
        assert_eq!(run.summary["delta_cost"], json!(-0.45));

        let mut prop = FdeChangeProposalReceiptInfo {
            id: "prop-99".into(),
            artifact: Some(crate::api::FdeProposalArtifactInfo {
                kind: "workflow_revision".into(),
                workflow_id: Some("OutreachFollowUpProposalWorkflow".into()),
                base_revision: Some(json!("4")),
                candidate_revision: Some(json!("5")),
                ..Default::default()
            }),
            artifact_digest: None,
            ..Default::default()
        };
        assert!(build_fde_apply_receipt_body(&prop, "applied", "5", "", "published").is_err());

        prop.artifact_digest = Some("sha256:abcdef0123456789".into());
        assert!(build_fde_apply_receipt_body(&prop, "applied", "", "", "published").is_err());
        assert!(build_fde_apply_receipt_body(&prop, "applied", "4", "", "same rev").is_err());
        assert!(
            build_fde_apply_receipt_body(&prop, "execution_failed", "", "", "no reason").is_err()
        );
        let receipt =
            build_fde_apply_receipt_body(&prop, "applied", "5", "", "published via gateway")
                .unwrap();
        assert_eq!(receipt["outcome"], "applied");
        assert_eq!(
            receipt["expected_artifact_digest"],
            "sha256:abcdef0123456789"
        );
        assert_eq!(receipt["workflow_id"], "OutreachFollowUpProposalWorkflow");
        assert_eq!(receipt["base_revision"], "4");
        assert_eq!(receipt["candidate_revision"], "5");
        assert_eq!(receipt["published_revision"], "5");
        assert_eq!(receipt["result"]["notes"], "published via gateway");
        assert!(receipt.get("notes").is_none());
    }
}
