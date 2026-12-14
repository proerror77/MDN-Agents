use std::collections::BTreeMap;

use serde_json::{Map, Value, json};
use wasm_bindgen_futures::spawn_local;
use web_sys::{HtmlInputElement, HtmlSelectElement, HtmlTextAreaElement};
use yew::prelude::*;

use crate::api::{
    EvalCaseInfo, EvalComparisonEntry, EvalComparisonMatrix, EvalDatasetInfo,
    EvalDatasetMetricsHistoryInfo, EvalDriftDecisionInfo, EvalGateDecisionInfo,
    EvalJudgeProfileInfo, EvalRunCaseDetailInfo, EvalRunDetailInfo, EvalRunInfo, EvalRunTracesInfo,
    EvalSuiteBootstrapInfo, GenerateEvalCasesResponseInfo, api_get, api_get_text, api_post,
    percent_encode,
};
use crate::components::{JsonPreview, KeyMetrics, Panel, StatusLogo};
use crate::state::{ConsoleData, UiLang, storage_get, storage_set};
use crate::{compact_json, label_or, short_id, status_tone};

const EVAL_DATASETS_ROUTE: &str = "/api/eval/datasets";
const EVAL_DATASET_CASES_ROUTE: &str = "/api/eval/datasets/{id}/cases";
const EVAL_DATASET_CAPTURE_WORKFLOW_ROUTE: &str = "/api/eval/datasets/{id}/cases/from-workflow-run";
const EVAL_DATASET_GENERATE_CASES_ROUTE: &str = "/api/eval/datasets/{id}/generate-cases";
const EVAL_DATASET_RUNS_ROUTE: &str = "/api/eval/datasets/{id}/runs";
const EVAL_DATASET_COMPARE_ROUTE: &str = "/api/eval/datasets/{id}/compare";
const EVAL_DATASET_METRICS_HISTORY_ROUTE: &str = "/api/eval/datasets/{id}/metrics-history";
const EVAL_SUITE_STAGE2_ROUTE: &str = "/api/eval/suites/stage2-regression";
const EVAL_SUITE_STATEFUL_ROUTE: &str = "/api/eval/suites/stateful-business-replay";
const EVAL_JUDGE_PROFILES_ROUTE: &str = "/api/eval/judge-profiles";
const EVAL_RUNS_ROUTE: &str = "/api/eval/runs";
const EVAL_RUN_DETAIL_ROUTE: &str = "/api/eval/runs/{id}";
const EVAL_RUN_TRACES_ROUTE: &str = "/api/eval/runs/{id}/traces";
const EVAL_RUN_EXPORT_ROUTE: &str = "/api/eval/runs/{id}/export";
const EVAL_RUN_GATE_ROUTE: &str = "/api/eval/runs/{id}/gate";
const EVAL_RUN_DRIFT_ROUTE: &str = "/api/eval/runs/{id}/drift";

#[derive(Clone, Copy, PartialEq, Eq)]
enum EvalsWorkbenchTab {
    Datasets,
    Launcher,
    Results,
}

pub(crate) const EVAL_JUMP_BASELINE_RUN_KEY: &str = "mdn-agents.evalJumpBaselineRunId";
pub(crate) const EVAL_JUMP_CANDIDATE_RUN_KEY: &str = "mdn-agents.evalJumpCandidateRunId";

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct EvalCandidateDraft {
    pub(crate) label: String,
    pub(crate) agent_id: String,
    pub(crate) runtime_adapter: String,
    pub(crate) provider: String,
    pub(crate) model: String,
    pub(crate) workflow_id: String,
    pub(crate) base_revision: String,
    pub(crate) candidate_revision: String,
    pub(crate) expected_body_digest: String,
    pub(crate) expected_configuration_digest: String,
    pub(crate) mcp_server_id: String,
    pub(crate) function_name: String,
    pub(crate) system_prompt: String,
    pub(crate) no_tool_reminder: String,
    pub(crate) goal: String,
}

impl Default for EvalCandidateDraft {
    fn default() -> Self {
        Self {
            label: "baseline".to_string(),
            agent_id: String::new(),
            runtime_adapter: String::new(),
            provider: String::new(),
            model: String::new(),
            workflow_id: String::new(),
            base_revision: String::new(),
            candidate_revision: String::new(),
            expected_body_digest: String::new(),
            expected_configuration_digest: String::new(),
            mcp_server_id: String::new(),
            function_name: String::new(),
            system_prompt: String::new(),
            no_tool_reminder: String::new(),
            goal: String::new(),
        }
    }
}

pub(crate) fn format_effective_model_value(val: Option<&Value>) -> Option<String> {
    let val = val.filter(|v| !v.is_null())?;
    if let Some(s) = val.as_str().map(str::trim).filter(|s| !s.is_empty()) {
        return Some(s.to_string());
    }
    if let Some(obj) = val.as_object() {
        let provider = obj
            .get("provider")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let name = obj
            .get("name")
            .or_else(|| obj.get("model"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        return match (provider, name) {
            (Some(p), Some(n)) => Some(format!("{p}/{n}")),
            (None, Some(n)) => Some(n.to_string()),
            (Some(p), None) => Some(p.to_string()),
            (None, None) => None,
        };
    }
    None
}

fn format_scalar_value(val: Option<&Value>) -> Option<String> {
    let val = val.filter(|v| !v.is_null())?;
    if let Some(s) = val.as_str().map(str::trim).filter(|s| !s.is_empty()) {
        return Some(s.to_string());
    }
    if let Some(n) = val.as_i64() {
        return Some(n.to_string());
    }
    if let Some(n) = val.as_u64() {
        return Some(n.to_string());
    }
    None
}

fn non_empty_json_str(val: Option<&Value>) -> Option<String> {
    val.and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
}

pub(crate) fn extract_case_effective_model(case: &EvalRunCaseDetailInfo) -> Option<String> {
    format_effective_model_value(case.effective_model.as_ref())
        .or_else(|| format_effective_model_value(case.details.get("effective_model")))
        .or_else(|| format_effective_model_value(case.output.get("effective_model")))
}

pub(crate) fn extract_case_configuration_digest(case: &EvalRunCaseDetailInfo) -> Option<String> {
    case.configuration_digest
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
        .or_else(|| non_empty_json_str(case.details.get("configuration_digest")))
        .or_else(|| non_empty_json_str(case.details.get("configurationDigest")))
        .or_else(|| non_empty_json_str(case.details.get("config_digest")))
        .or_else(|| non_empty_json_str(case.details.get("configDigest")))
}

pub(crate) fn extract_eval_run_info_configuration_digest(run: &EvalRunInfo) -> Option<String> {
    run.configuration_digest
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
        .or_else(|| non_empty_json_str(run.details.get("configuration_digest")))
        .or_else(|| non_empty_json_str(run.details.get("configurationDigest")))
        .or_else(|| non_empty_json_str(run.details.get("config_digest")))
        .or_else(|| non_empty_json_str(run.details.get("configDigest")))
        .or_else(|| non_empty_json_str(run.details.get("candidate_config_digest")))
        .or_else(|| {
            non_empty_json_str(
                run.details
                    .pointer("/foundry_trial/receipts/0/candidate_config_digest"),
            )
        })
        .or_else(|| {
            non_empty_json_str(
                run.details
                    .pointer("/foundry_trial/receipts/0/config_digest"),
            )
        })
        .or_else(|| {
            non_empty_json_str(
                run.details
                    .pointer("/foundry_trial/receipts/0/configuration_digest"),
            )
        })
        .or_else(|| {
            non_empty_json_str(
                run.details
                    .pointer("/foundry_trial/receipts/0/base_config_digest"),
            )
        })
        .or_else(|| non_empty_json_str(run.target_ref.get("expected_config_digest")))
        .or_else(|| non_empty_json_str(run.target_ref.get("expected_configuration_digest")))
        .or_else(|| non_empty_json_str(run.target_ref.get("config_digest")))
        .or_else(|| non_empty_json_str(run.target_ref.get("configuration_digest")))
}

pub(crate) fn extract_run_effective_model(detail: &EvalRunDetailInfo) -> Option<String> {
    format_effective_model_value(detail.run.effective_model.as_ref())
        .or_else(|| format_effective_model_value(detail.run.details.get("effective_model")))
        .or_else(|| format_effective_model_value(detail.target_ref.pointer("/llm/model")))
        .or_else(|| detail.cases.iter().find_map(extract_case_effective_model))
}

pub(crate) fn extract_run_configuration_digest(detail: &EvalRunDetailInfo) -> Option<String> {
    extract_eval_run_info_configuration_digest(&detail.run)
        .or_else(|| non_empty_json_str(detail.target_ref.get("expected_config_digest")))
        .or_else(|| non_empty_json_str(detail.target_ref.get("expected_configuration_digest")))
        .or_else(|| non_empty_json_str(detail.target_ref.get("config_digest")))
        .or_else(|| non_empty_json_str(detail.target_ref.get("configuration_digest")))
        .or_else(|| {
            detail
                .cases
                .iter()
                .find_map(extract_case_configuration_digest)
        })
}

pub(crate) fn extract_run_candidate_revision(
    explicit: Option<&Value>,
    target_ref: &Value,
    details: &Value,
) -> Option<String> {
    format_scalar_value(explicit)
        .or_else(|| format_scalar_value(target_ref.get("candidate_revision")))
        .or_else(|| format_scalar_value(target_ref.get("candidateRevision")))
        .or_else(|| format_scalar_value(details.get("candidate_revision")))
        .or_else(|| format_scalar_value(details.get("candidateRevision")))
        .or_else(|| format_scalar_value(details.pointer("/foundry_trial/candidate_revision")))
        .or_else(|| format_scalar_value(details.pointer("/foundry_trial/candidateRevision")))
        .or_else(|| {
            format_scalar_value(details.pointer("/foundry_trial/receipts/0/candidate_revision"))
        })
        .or_else(|| {
            format_scalar_value(details.pointer("/foundry_trial/receipts/0/candidateRevision"))
        })
}

pub(crate) fn extract_comparison_entry_configuration_digest(
    entry: &EvalComparisonEntry,
    runs: &[EvalRunInfo],
) -> Option<String> {
    entry
        .configuration_digest
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
        .or_else(|| {
            runs.iter()
                .find(|r| r.id == entry.eval_run_id)
                .and_then(extract_eval_run_info_configuration_digest)
        })
        .or_else(|| non_empty_json_str(entry.target_ref.get("expected_config_digest")))
        .or_else(|| non_empty_json_str(entry.target_ref.get("expected_configuration_digest")))
        .or_else(|| non_empty_json_str(entry.target_ref.get("config_digest")))
        .or_else(|| non_empty_json_str(entry.target_ref.get("configuration_digest")))
}

pub(crate) fn extract_comparison_entry_candidate_revision(
    entry: &EvalComparisonEntry,
    runs: &[EvalRunInfo],
) -> Option<String> {
    let matched_details = runs
        .iter()
        .find(|r| r.id == entry.eval_run_id)
        .map(|r| &r.details)
        .unwrap_or(&Value::Null);
    extract_run_candidate_revision(
        entry.candidate_revision.as_ref(),
        &entry.target_ref,
        matched_details,
    )
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct SideBySideCaseRow {
    pub(crate) case_id: String,
    pub(crate) kind: String,
    pub(crate) input: Value,
    pub(crate) baseline: Option<EvalRunCaseDetailInfo>,
    pub(crate) candidate: Option<EvalRunCaseDetailInfo>,
}

pub(crate) fn build_traces_path(
    run_id: &str,
    case_id: Option<&str>,
    trial_index: Option<i32>,
) -> String {
    let base = EVAL_RUN_TRACES_ROUTE.replace("{id}", run_id);
    let mut query = Vec::new();
    if let Some(cid) = case_id.map(str::trim).filter(|s| !s.is_empty()) {
        query.push(format!("case_id={}", percent_encode(cid)));
    }
    if let Some(ti) = trial_index {
        query.push(format!("trial_index={ti}"));
    }
    if query.is_empty() {
        base
    } else {
        format!("{base}?{}", query.join("&"))
    }
}

pub(crate) fn build_export_path(run_id: &str, format: &str) -> String {
    let fmt = if format.eq_ignore_ascii_case("csv") {
        "csv"
    } else {
        "json"
    };
    format!(
        "{}?format={fmt}",
        EVAL_RUN_EXPORT_ROUTE.replace("{id}", run_id)
    )
}

pub(crate) fn build_metrics_history_path(
    dataset_id: &str,
    target_kind: &str,
    execution_mode: &str,
    model: &str,
    limit: usize,
) -> String {
    let base = EVAL_DATASET_METRICS_HISTORY_ROUTE.replace("{id}", dataset_id);
    let mut params = vec![format!("limit={}", limit.clamp(1, 200))];
    for (k, v) in [
        ("target_kind", target_kind),
        ("execution_mode", execution_mode),
        ("model", model),
    ] {
        let trimmed = v.trim();
        if !trimmed.is_empty() {
            params.push(format!("{k}={}", percent_encode(trimmed)));
        }
    }
    format!("{base}?{}", params.join("&"))
}

pub(crate) fn build_candidate_run_payload(
    candidate: &EvalCandidateDraft,
    target_kind: &str,
    execution_mode: &str,
    trials_per_case: i32,
    max_cost_usd: Option<f64>,
    max_live_cases: Option<usize>,
    max_live_total_tokens: Option<i64>,
    live_timeout_seconds: Option<u64>,
    use_judge: bool,
    judge_profile: &str,
) -> Result<Value, String> {
    let target_kind = match target_kind.trim() {
        "" | "agent_version" => "agent_version",
        "foundry_workflow_revision" => "foundry_workflow_revision",
        "foundry_function" => "foundry_function",
        "model_config" => "model_config",
        other => return Err(format!("Unsupported target_kind '{other}'.")),
    };
    let execution_mode = match execution_mode.trim() {
        "" | "trajectory_replay" => "trajectory_replay",
        "live_replay" => "live_replay",
        "foundry_trial" => "foundry_trial",
        other => return Err(format!("Unsupported execution_mode '{other}'.")),
    };
    if !(1..=10).contains(&trials_per_case) {
        return Err("trials_per_case must be between 1 and 10.".to_string());
    }
    if target_kind == "agent_version" && candidate.agent_id.trim().is_empty() {
        return Err("agent_id is required when target_kind is agent_version.".to_string());
    }

    let mut obj = Map::new();
    obj.insert("target_kind".to_string(), json!(target_kind));
    obj.insert("execution_mode".to_string(), json!(execution_mode));
    obj.insert("trials_per_case".to_string(), json!(trials_per_case));
    if !candidate.label.trim().is_empty() {
        obj.insert("label".to_string(), json!(candidate.label.trim()));
    }
    if !candidate.agent_id.trim().is_empty() {
        obj.insert("agent_id".to_string(), json!(candidate.agent_id.trim()));
    }
    if !candidate.runtime_adapter.trim().is_empty() {
        obj.insert(
            "runtime_adapter".to_string(),
            json!(candidate.runtime_adapter.trim()),
        );
    }

    let mut target_ref = Map::new();
    match target_kind {
        "foundry_workflow_revision" => {
            if candidate.workflow_id.trim().is_empty() {
                return Err(
                    "workflow_id is required when target_kind is foundry_workflow_revision."
                        .to_string(),
                );
            }
            for (key, value) in [
                ("mcp_server_id", &candidate.mcp_server_id),
                ("workflow_id", &candidate.workflow_id),
                ("base_revision", &candidate.base_revision),
                ("candidate_revision", &candidate.candidate_revision),
                ("expected_body_digest", &candidate.expected_body_digest),
                (
                    "expected_configuration_digest",
                    &candidate.expected_configuration_digest,
                ),
                ("goal", &candidate.goal),
            ] {
                let trimmed = value.trim();
                if !trimmed.is_empty() {
                    target_ref.insert(key.to_string(), json!(trimmed));
                }
            }
            let provider = candidate.provider.trim();
            let model = candidate.model.trim();
            let system_prompt = candidate.system_prompt.trim();
            let no_tool_reminder = candidate.no_tool_reminder.trim();
            let goal = candidate.goal.trim();
            let has_candidate_rev = !candidate.candidate_revision.trim().is_empty();
            let has_inline_override = !provider.is_empty()
                || !model.is_empty()
                || !system_prompt.is_empty()
                || !no_tool_reminder.is_empty()
                || !goal.is_empty();
            if has_candidate_rev && has_inline_override {
                return Err(
                    "Cannot combine immutable candidate_revision with inline llm or goal overrides; evaluate either a staged candidate_revision or inline overrides."
                        .to_string(),
                );
            }
            if !provider.is_empty() && model.is_empty() {
                return Err(
                    "Model name is required alongside provider for foundry_workflow_revision target_ref.llm.model."
                        .to_string(),
                );
            }
            let mut llm = Map::new();
            if !model.is_empty() {
                let mut model_obj = Map::new();
                if !provider.is_empty() {
                    model_obj.insert("provider".to_string(), json!(provider));
                }
                model_obj.insert("name".to_string(), json!(model));
                llm.insert("model".to_string(), Value::Object(model_obj));
            }
            if !system_prompt.is_empty() {
                llm.insert("systemPrompt".to_string(), json!(system_prompt));
            }
            if !no_tool_reminder.is_empty() {
                llm.insert("noToolReminder".to_string(), json!(no_tool_reminder));
            }
            if !llm.is_empty() {
                target_ref.insert("llm".to_string(), Value::Object(llm));
            }
        }
        "foundry_function" => {
            if candidate.function_name.trim().is_empty() {
                return Err(
                    "function_name is required when target_kind is foundry_function.".to_string(),
                );
            }
            for (key, value) in [
                ("mcp_server_id", &candidate.mcp_server_id),
                ("function_name", &candidate.function_name),
                ("base_revision", &candidate.base_revision),
            ] {
                let trimmed = value.trim();
                if !trimmed.is_empty() {
                    target_ref.insert(key.to_string(), json!(trimmed));
                }
            }
        }
        "model_config" => {
            if candidate.model.trim().is_empty() {
                return Err("model is required when target_kind is model_config.".to_string());
            }
            for (key, value) in [
                ("mcp_server_id", &candidate.mcp_server_id),
                ("provider", &candidate.provider),
                ("model", &candidate.model),
                ("system_prompt", &candidate.system_prompt),
            ] {
                let trimmed = value.trim();
                if !trimmed.is_empty() {
                    target_ref.insert(key.to_string(), json!(trimmed));
                }
            }
        }
        _ => {
            for (key, value) in [
                ("mcp_server_id", &candidate.mcp_server_id),
                ("provider", &candidate.provider),
                ("model", &candidate.model),
                ("system_prompt", &candidate.system_prompt),
            ] {
                let trimmed = value.trim();
                if !trimmed.is_empty() {
                    target_ref.insert(key.to_string(), json!(trimmed));
                }
            }
        }
    }
    if !target_ref.is_empty() {
        obj.insert("target_ref".to_string(), Value::Object(target_ref));
    }

    if let Some(cost) = max_cost_usd {
        if !cost.is_finite() || cost <= 0.0 {
            return Err("max_cost_usd must be a positive number.".to_string());
        }
        obj.insert("max_cost_usd".to_string(), json!(cost));
    }
    if let Some(max_cases) = max_live_cases {
        if !(1..=200).contains(&max_cases) {
            return Err("max_live_cases must be between 1 and 200.".to_string());
        }
        obj.insert("max_live_cases".to_string(), json!(max_cases));
    }
    if let Some(tokens) = max_live_total_tokens {
        if tokens <= 0 {
            return Err("max_live_total_tokens must be positive.".to_string());
        }
        obj.insert("max_live_total_tokens".to_string(), json!(tokens));
    }
    if let Some(timeout) = live_timeout_seconds {
        if !(1..=300).contains(&timeout) {
            return Err("live_timeout_seconds must be between 1 and 300.".to_string());
        }
        obj.insert("live_timeout_seconds".to_string(), json!(timeout));
    }
    if use_judge {
        obj.insert("use_judge".to_string(), json!(true));
        if !judge_profile.trim().is_empty() {
            obj.insert("judge_profile".to_string(), json!(judge_profile.trim()));
        }
    }
    Ok(Value::Object(obj))
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn build_generate_cases_body(
    source_kind: &str,
    mcp_server_id: &str,
    object_type: &str,
    workflow_id: &str,
    base_revision: &str,
    limit_raw: &str,
    grading_kind: &str,
    rubric: &str,
    judge_profile: &str,
    persist: bool,
) -> Result<Value, String> {
    let source_kind = match source_kind.trim() {
        "failed_workflow_runs" | "recent_sessions" | "foundry_object_set" => source_kind.trim(),
        other => return Err(format!("Unsupported source_kind '{other}'.")),
    };
    let limit = if limit_raw.trim().is_empty() {
        10_usize
    } else {
        let parsed = limit_raw
            .trim()
            .parse::<usize>()
            .map_err(|_| "limit must be an integer between 1 and 50.".to_string())?;
        if !(1..=50).contains(&parsed) {
            return Err("limit must be between 1 and 50.".to_string());
        }
        parsed
    };
    let mut body = Map::new();
    body.insert("source_kind".to_string(), json!(source_kind));
    body.insert("limit".to_string(), json!(limit));
    body.insert("persist".to_string(), json!(persist));
    for (k, v) in [
        ("mcp_server_id", mcp_server_id),
        ("object_type", object_type),
        ("workflow_id", workflow_id),
        ("base_revision", base_revision),
        ("grading_kind", grading_kind),
        ("rubric", rubric),
        ("judge_profile", judge_profile),
    ] {
        let trimmed = v.trim();
        if !trimmed.is_empty() {
            body.insert(k.to_string(), json!(trimmed));
        }
    }
    Ok(Value::Object(body))
}

pub(crate) fn align_side_by_side_cases(
    baseline: Option<&EvalRunDetailInfo>,
    candidate: Option<&EvalRunDetailInfo>,
) -> Vec<SideBySideCaseRow> {
    let mut rows: BTreeMap<String, SideBySideCaseRow> = BTreeMap::new();
    if let Some(base) = baseline {
        for case in &base.cases {
            rows.insert(
                case.case_id.clone(),
                SideBySideCaseRow {
                    case_id: case.case_id.clone(),
                    kind: case.kind.clone(),
                    input: case.input.clone(),
                    baseline: Some(case.clone()),
                    candidate: None,
                },
            );
        }
    }
    if let Some(cand) = candidate {
        for case in &cand.cases {
            rows.entry(case.case_id.clone())
                .and_modify(|row| {
                    if row.kind.is_empty() {
                        row.kind = case.kind.clone();
                    }
                    if row.input.is_null() {
                        row.input = case.input.clone();
                    }
                    row.candidate = Some(case.clone());
                })
                .or_insert_with(|| SideBySideCaseRow {
                    case_id: case.case_id.clone(),
                    kind: case.kind.clone(),
                    input: case.input.clone(),
                    baseline: None,
                    candidate: Some(case.clone()),
                });
        }
    }
    rows.into_values().collect()
}

pub(crate) fn format_pct(value: Option<f64>) -> String {
    value
        .map(|v| format!("{:.1}%", v * 100.0))
        .unwrap_or_else(|| "—".to_string())
}

pub(crate) fn format_usd(value: Option<f64>) -> String {
    value
        .map(|v| format!("${v:.4}"))
        .unwrap_or_else(|| "—".to_string())
}

pub(crate) fn format_delta_pct(delta: f64) -> String {
    let sign = if delta > 0.0 { "+" } else { "" };
    format!("{sign}{:.1}pp", delta * 100.0)
}

#[derive(Properties, Clone, PartialEq)]
pub(crate) struct AipEvalsProps {
    pub(crate) data: ConsoleData,
    pub(crate) lang: UiLang,
    pub(crate) on_status: Callback<String>,
}

#[component]
pub(crate) fn AipEvalsView(props: &AipEvalsProps) -> Html {
    let lang = props.lang;
    let data = &props.data;
    let active_tab = use_state(|| EvalsWorkbenchTab::Datasets);
    let refresh = use_state(|| 0_u32);

    // Core collections
    let datasets = use_state(Vec::<EvalDatasetInfo>::new);
    let selected_dataset_id = use_state(String::new);
    let cases = use_state(Vec::<EvalCaseInfo>::new);
    let runs = use_state(Vec::<EvalRunInfo>::new);
    let judge_profiles = use_state(Vec::<EvalJudgeProfileInfo>::new);
    let load_error = use_state(String::new);

    // Create dataset & manual case & capture workflow case
    let new_dataset_name = use_state(String::new);
    let new_dataset_desc = use_state(String::new);
    let manual_case_input = use_state(|| r#"{"prompt":"Check order ORD-42 status"}"#.to_string());
    let manual_case_expected = use_state(|| r#"{"contains":["ORD-42"]}"#.to_string());
    let manual_case_policy = use_state(|| r#"{"kind":"multi_turn_sandbox"}"#.to_string());
    let capture_workflow_run_id = use_state(String::new);
    let dataset_busy = use_state(|| false);
    let dataset_notice = use_state(String::new);

    // AI FDE Case / Rubric Generator
    let gen_source_kind = use_state(|| "failed_workflow_runs".to_string());
    let gen_mcp_server_id = use_state(String::new);
    let gen_object_type = use_state(String::new);
    let gen_workflow_id = use_state(String::new);
    let gen_base_revision = use_state(String::new);
    let gen_limit = use_state(|| "10".to_string());
    let gen_grading_kind = use_state(|| "multi_turn_sandbox".to_string());
    let gen_rubric = use_state(String::new);
    let gen_persist = use_state(|| false);
    let gen_result = use_state(|| None::<GenerateEvalCasesResponseInfo>);

    // Run & Compare Launcher
    let execution_mode = use_state(|| "trajectory_replay".to_string());
    let target_kind = use_state(|| "agent_version".to_string());
    let trials_per_case = use_state(|| "1".to_string());
    let max_cost_usd = use_state(|| "2.50".to_string());
    let max_live_cases = use_state(|| "25".to_string());
    let max_live_tokens = use_state(|| "50000".to_string());
    let live_timeout = use_state(|| "45".to_string());
    let min_score_input = use_state(|| "0.85".to_string());
    let use_judge = use_state(|| false);
    let selected_judge_profile = use_state(String::new);
    let baseline_candidate = use_state(|| EvalCandidateDraft {
        label: "baseline".to_string(),
        ..Default::default()
    });
    let challenger_candidate = use_state(|| EvalCandidateDraft {
        label: "candidate-b".to_string(),
        provider: "deepseek".to_string(),
        model: "deepseek-flash".to_string(),
        ..Default::default()
    });
    let launch_busy = use_state(|| false);
    let launch_notice = use_state(String::new);
    let comparison_matrix = use_state(|| None::<EvalComparisonMatrix>);

    // Results, Side-by-Side, Gate, Drift, Export, History, Trace Viewer
    let baseline_run_id = use_state(String::new);
    let candidate_run_id = use_state(String::new);
    let baseline_detail = use_state(|| None::<EvalRunDetailInfo>);
    let candidate_detail = use_state(|| None::<EvalRunDetailInfo>);
    let gate_decision = use_state(|| None::<EvalGateDecisionInfo>);
    let drift_decision = use_state(|| None::<EvalDriftDecisionInfo>);
    let export_preview = use_state(|| None::<(String, String)>);
    let metrics_history = use_state(|| None::<EvalDatasetMetricsHistoryInfo>);
    let history_filter_mode = use_state(String::new);
    let history_filter_model = use_state(String::new);

    // Trace viewer drawer state
    let trace_run_id = use_state(String::new);
    let trace_case_id = use_state(String::new);
    let trace_trial_index = use_state(|| None::<i32>);
    let trace_response = use_state(|| None::<EvalRunTracesInfo>);
    let trace_notice = use_state(String::new);

    // Consume deep-link jump from AIP Evolve (baseline_eval_run_id / candidate_eval_run_id)
    {
        let active_tab = active_tab.clone();
        let baseline_run_id = baseline_run_id.clone();
        let candidate_run_id = candidate_run_id.clone();
        use_effect_with((), move |_| {
            let jump_base = storage_get(EVAL_JUMP_BASELINE_RUN_KEY)
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty());
            let jump_cand = storage_get(EVAL_JUMP_CANDIDATE_RUN_KEY)
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty());
            if jump_base.is_some() || jump_cand.is_some() {
                storage_set(EVAL_JUMP_BASELINE_RUN_KEY, "");
                storage_set(EVAL_JUMP_CANDIDATE_RUN_KEY, "");
                if let Some(id) = jump_base {
                    baseline_run_id.set(id);
                }
                if let Some(id) = jump_cand {
                    candidate_run_id.set(id);
                }
                active_tab.set(EvalsWorkbenchTab::Results);
            }
            || ()
        });
    }

    // Load top-level eval datasets, runs, judge profiles
    {
        let datasets = datasets.clone();
        let runs = runs.clone();
        let judge_profiles = judge_profiles.clone();
        let load_error = load_error.clone();
        use_effect_with(*refresh, move |_| {
            let active = std::rc::Rc::new(std::cell::Cell::new(true));
            let active_task = active.clone();
            spawn_local(async move {
                let mut errs = Vec::new();
                match api_get::<Vec<EvalDatasetInfo>>(EVAL_DATASETS_ROUTE).await {
                    Ok(list) if active_task.get() => datasets.set(list),
                    Err(error) if active_task.get() => errs.push(error),
                    _ => {}
                }
                match api_get::<Vec<EvalRunInfo>>(EVAL_RUNS_ROUTE).await {
                    Ok(list) if active_task.get() => runs.set(list),
                    Err(error) if active_task.get() => errs.push(error),
                    _ => {}
                }
                match api_get::<Vec<EvalJudgeProfileInfo>>(EVAL_JUDGE_PROFILES_ROUTE).await {
                    Ok(list) if active_task.get() => judge_profiles.set(list),
                    Err(error) if active_task.get() => errs.push(error),
                    _ => {}
                }
                if active_task.get() {
                    load_error.set(errs.join(" | "));
                }
            });
            move || active.set(false)
        });
    }

    let effective_dataset_id = if !selected_dataset_id.is_empty()
        && datasets.iter().any(|d| d.id == *selected_dataset_id)
    {
        (*selected_dataset_id).clone()
    } else {
        datasets.first().map(|d| d.id.clone()).unwrap_or_default()
    };

    // Load cases & metrics history for effective dataset
    {
        let ds_id = effective_dataset_id.clone();
        let filter_mode = (*history_filter_mode).clone();
        let filter_model = (*history_filter_model).clone();
        let cases = cases.clone();
        let metrics_history = metrics_history.clone();
        let load_error = load_error.clone();
        use_effect_with(
            (ds_id, filter_mode, filter_model, *refresh),
            move |(ds_id, filter_mode, filter_model, _)| {
                let active = std::rc::Rc::new(std::cell::Cell::new(true));
                if ds_id.is_empty() {
                    cases.set(Vec::new());
                    metrics_history.set(None);
                } else {
                    let cases_path = EVAL_DATASET_CASES_ROUTE.replace("{id}", ds_id);
                    let hist_path =
                        build_metrics_history_path(ds_id, "", filter_mode, filter_model, 40);
                    let active_task = active.clone();
                    spawn_local(async move {
                        match api_get::<Vec<EvalCaseInfo>>(&cases_path).await {
                            Ok(list) if active_task.get() => cases.set(list),
                            Err(error) if active_task.get() => {
                                cases.set(Vec::new());
                                load_error.set(format!("Cases readback failed: {error}"));
                            }
                            _ => {}
                        }
                        match api_get::<EvalDatasetMetricsHistoryInfo>(&hist_path).await {
                            Ok(hist) if active_task.get() => metrics_history.set(Some(hist)),
                            Err(error) if active_task.get() => {
                                metrics_history.set(None);
                                load_error.set(format!("Metrics history readback failed: {error}"));
                            }
                            _ => {}
                        }
                    });
                }
                move || active.set(false)
            },
        );
    }

    // Load baseline / candidate run details
    {
        let base_id = (*baseline_run_id).clone();
        let baseline_detail = baseline_detail.clone();
        let load_error = load_error.clone();
        use_effect_with((base_id, *refresh), move |(base_id, _)| {
            let active = std::rc::Rc::new(std::cell::Cell::new(true));
            baseline_detail.set(None);
            if !base_id.is_empty() {
                let path = EVAL_RUN_DETAIL_ROUTE.replace("{id}", base_id);
                let active_task = active.clone();
                spawn_local(async move {
                    match api_get::<EvalRunDetailInfo>(&path).await {
                        Ok(detail) if active_task.get() => baseline_detail.set(Some(detail)),
                        Err(error) if active_task.get() => {
                            baseline_detail.set(None);
                            load_error.set(format!("Baseline run readback failed: {error}"));
                        }
                        _ => {}
                    }
                });
            }
            move || active.set(false)
        });
    }
    {
        let cand_id = (*candidate_run_id).clone();
        let candidate_detail = candidate_detail.clone();
        let load_error = load_error.clone();
        use_effect_with((cand_id, *refresh), move |(cand_id, _)| {
            let active = std::rc::Rc::new(std::cell::Cell::new(true));
            candidate_detail.set(None);
            if !cand_id.is_empty() {
                let path = EVAL_RUN_DETAIL_ROUTE.replace("{id}", cand_id);
                let active_task = active.clone();
                spawn_local(async move {
                    match api_get::<EvalRunDetailInfo>(&path).await {
                        Ok(detail) if active_task.get() => candidate_detail.set(Some(detail)),
                        Err(error) if active_task.get() => {
                            candidate_detail.set(None);
                            load_error.set(format!("Candidate run readback failed: {error}"));
                        }
                        _ => {}
                    }
                });
            }
            move || active.set(false)
        });
    }

    // Load traces when trace_run_id is selected
    {
        let tr_run = (*trace_run_id).clone();
        let tr_case = (*trace_case_id).clone();
        let tr_trial = *trace_trial_index;
        let trace_response = trace_response.clone();
        let trace_notice = trace_notice.clone();
        use_effect_with(
            (tr_run, tr_case, tr_trial),
            move |(run_id, case_id, trial_idx)| {
                let active = std::rc::Rc::new(std::cell::Cell::new(true));
                if run_id.is_empty() {
                    trace_response.set(None);
                    trace_notice.set(String::new());
                } else {
                    let path = build_traces_path(
                        run_id,
                        (!case_id.is_empty()).then_some(case_id.as_str()),
                        *trial_idx,
                    );
                    trace_notice.set("Loading LLM & tool traces…".to_string());
                    let active_task = active.clone();
                    spawn_local(async move {
                        match api_get::<EvalRunTracesInfo>(&path).await {
                            Ok(resp) if active_task.get() => {
                                trace_notice.set(format!(
                                    "{} case trace(s) loaded.",
                                    resp.case_traces.len()
                                ));
                                trace_response.set(Some(resp));
                            }
                            Err(error) if active_task.get() => {
                                trace_notice.set(format!("Trace readback failed: {error}"));
                                trace_response.set(None);
                            }
                            _ => {}
                        }
                    });
                }
                move || active.set(false)
            },
        );
    }

    let on_create_dataset = {
        let new_dataset_name = new_dataset_name.clone();
        let new_dataset_desc = new_dataset_desc.clone();
        let dataset_busy = dataset_busy.clone();
        let dataset_notice = dataset_notice.clone();
        let selected_dataset_id = selected_dataset_id.clone();
        let refresh = refresh.clone();
        let on_status = props.on_status.clone();
        Callback::from(move |event: SubmitEvent| {
            event.prevent_default();
            if *dataset_busy || new_dataset_name.trim().is_empty() {
                return;
            }
            dataset_busy.set(true);
            let body = json!({
                "name": new_dataset_name.trim(),
                "description": (!new_dataset_desc.trim().is_empty()).then(|| new_dataset_desc.trim()),
            });
            let new_dataset_name = new_dataset_name.clone();
            let new_dataset_desc = new_dataset_desc.clone();
            let dataset_busy = dataset_busy.clone();
            let dataset_notice = dataset_notice.clone();
            let selected_dataset_id = selected_dataset_id.clone();
            let refresh = refresh.clone();
            let on_status = on_status.clone();
            spawn_local(async move {
                match api_post::<EvalDatasetInfo, _>(EVAL_DATASETS_ROUTE, &body).await {
                    Ok(ds) => {
                        let msg = format!(
                            "{} {} ({})",
                            lang.text("Dataset created:", "已创建数据集："),
                            ds.name,
                            short_id(&ds.id)
                        );
                        dataset_notice.set(msg.clone());
                        on_status.emit(msg);
                        selected_dataset_id.set(ds.id);
                        new_dataset_name.set(String::new());
                        new_dataset_desc.set(String::new());
                        refresh.set(refresh.wrapping_add(1));
                    }
                    Err(error) => dataset_notice.set(format!("Create dataset failed: {error}")),
                }
                dataset_busy.set(false);
            });
        })
    };

    let make_bootstrap_suite = |route: &'static str, label_en: &'static str| {
        let dataset_busy = dataset_busy.clone();
        let dataset_notice = dataset_notice.clone();
        let selected_dataset_id = selected_dataset_id.clone();
        let refresh = refresh.clone();
        let on_status = props.on_status.clone();
        Callback::from(move |_| {
            if *dataset_busy {
                return;
            }
            dataset_busy.set(true);
            dataset_notice.set(format!("Bootstrapping {label_en}…"));
            let dataset_busy = dataset_busy.clone();
            let dataset_notice = dataset_notice.clone();
            let selected_dataset_id = selected_dataset_id.clone();
            let refresh = refresh.clone();
            let on_status = on_status.clone();
            spawn_local(async move {
                match api_post::<EvalSuiteBootstrapInfo, _>(route, &json!({})).await {
                    Ok(boot) => {
                        let msg = format!(
                            "Bootstrapped {} ({} cases).",
                            boot.dataset.name,
                            boot.cases.len()
                        );
                        dataset_notice.set(msg.clone());
                        on_status.emit(msg);
                        selected_dataset_id.set(boot.dataset.id);
                        refresh.set(refresh.wrapping_add(1));
                    }
                    Err(error) => dataset_notice.set(format!("Bootstrap failed: {error}")),
                }
                dataset_busy.set(false);
            });
        })
    };

    let on_add_manual_case = {
        let ds_id = effective_dataset_id.clone();
        let manual_case_input = manual_case_input.clone();
        let manual_case_expected = manual_case_expected.clone();
        let manual_case_policy = manual_case_policy.clone();
        let dataset_busy = dataset_busy.clone();
        let dataset_notice = dataset_notice.clone();
        let refresh = refresh.clone();
        Callback::from(move |event: SubmitEvent| {
            event.prevent_default();
            if *dataset_busy || ds_id.is_empty() {
                return;
            }
            let input: Value = match serde_json::from_str(&manual_case_input) {
                Ok(v) => v,
                Err(error) => {
                    dataset_notice.set(format!("Invalid case input JSON: {error}"));
                    return;
                }
            };
            let expected: Option<Value> = if manual_case_expected.trim().is_empty() {
                None
            } else {
                match serde_json::from_str(&manual_case_expected) {
                    Ok(v) => Some(v),
                    Err(error) => {
                        dataset_notice.set(format!("Invalid expected JSON: {error}"));
                        return;
                    }
                }
            };
            let grading_policy: Value = if manual_case_policy.trim().is_empty() {
                json!({})
            } else {
                match serde_json::from_str(&manual_case_policy) {
                    Ok(v) => v,
                    Err(error) => {
                        dataset_notice.set(format!("Invalid grading_policy JSON: {error}"));
                        return;
                    }
                }
            };
            let path = EVAL_DATASET_CASES_ROUTE.replace("{id}", &ds_id);
            let body =
                json!({ "input": input, "expected": expected, "grading_policy": grading_policy });
            dataset_busy.set(true);
            let dataset_busy = dataset_busy.clone();
            let dataset_notice = dataset_notice.clone();
            let refresh = refresh.clone();
            spawn_local(async move {
                match api_post::<EvalCaseInfo, _>(&path, &body).await {
                    Ok(c) => {
                        dataset_notice.set(format!("Case {} added.", short_id(&c.id)));
                        refresh.set(refresh.wrapping_add(1));
                    }
                    Err(error) => dataset_notice.set(format!("Add case failed: {error}")),
                }
                dataset_busy.set(false);
            });
        })
    };

    let on_capture_workflow_case = {
        let ds_id = effective_dataset_id.clone();
        let capture_workflow_run_id = capture_workflow_run_id.clone();
        let dataset_busy = dataset_busy.clone();
        let dataset_notice = dataset_notice.clone();
        let refresh = refresh.clone();
        Callback::from(move |_| {
            if *dataset_busy || ds_id.is_empty() || capture_workflow_run_id.trim().is_empty() {
                return;
            }
            let path = EVAL_DATASET_CAPTURE_WORKFLOW_ROUTE.replace("{id}", &ds_id);
            let body = json!({ "workflow_run_id": capture_workflow_run_id.trim() });
            dataset_busy.set(true);
            let dataset_busy = dataset_busy.clone();
            let dataset_notice = dataset_notice.clone();
            let refresh = refresh.clone();
            spawn_local(async move {
                match api_post::<EvalCaseInfo, _>(&path, &body).await {
                    Ok(c) => {
                        dataset_notice.set(format!("Captured workflow case {}.", short_id(&c.id)));
                        refresh.set(refresh.wrapping_add(1));
                    }
                    Err(error) => dataset_notice.set(format!("Capture failed: {error}")),
                }
                dataset_busy.set(false);
            });
        })
    };

    let on_generate_cases = {
        let ds_id = effective_dataset_id.clone();
        let gen_source_kind = gen_source_kind.clone();
        let gen_mcp_server_id = gen_mcp_server_id.clone();
        let gen_object_type = gen_object_type.clone();
        let gen_workflow_id = gen_workflow_id.clone();
        let gen_base_revision = gen_base_revision.clone();
        let gen_limit = gen_limit.clone();
        let gen_grading_kind = gen_grading_kind.clone();
        let gen_rubric = gen_rubric.clone();
        let selected_judge_profile = selected_judge_profile.clone();
        let gen_persist = gen_persist.clone();
        let dataset_busy = dataset_busy.clone();
        let dataset_notice = dataset_notice.clone();
        let gen_result = gen_result.clone();
        let refresh = refresh.clone();
        let on_status = props.on_status.clone();
        Callback::from(move |event: SubmitEvent| {
            event.prevent_default();
            if *dataset_busy || ds_id.is_empty() {
                return;
            }
            let body = match build_generate_cases_body(
                &gen_source_kind,
                &gen_mcp_server_id,
                &gen_object_type,
                &gen_workflow_id,
                &gen_base_revision,
                &gen_limit,
                &gen_grading_kind,
                &gen_rubric,
                &selected_judge_profile,
                *gen_persist,
            ) {
                Ok(b) => b,
                Err(error) => {
                    dataset_notice.set(error);
                    return;
                }
            };
            dataset_busy.set(true);
            dataset_notice.set(
                lang.text(
                    "Generating AI FDE fixture cases & rubrics…",
                    "正在生成 AI FDE 测试用例与评分标准…",
                )
                .to_string(),
            );
            let path = EVAL_DATASET_GENERATE_CASES_ROUTE.replace("{id}", &ds_id);
            let dataset_busy = dataset_busy.clone();
            let dataset_notice = dataset_notice.clone();
            let gen_result = gen_result.clone();
            let refresh = refresh.clone();
            let on_status = on_status.clone();
            spawn_local(async move {
                match api_post::<GenerateEvalCasesResponseInfo, _>(&path, &body).await {
                    Ok(resp) => {
                        let msg = format!(
                            "Generated {} draft case(s), persisted {} case(s).",
                            resp.draft_cases.len(),
                            resp.created_cases.len()
                        );
                        dataset_notice.set(msg.clone());
                        on_status.emit(msg);
                        gen_result.set(Some(resp));
                        refresh.set(refresh.wrapping_add(1));
                    }
                    Err(error) => dataset_notice.set(format!("Generate cases failed: {error}")),
                }
                dataset_busy.set(false);
            });
        })
    };

    let on_launch_single = {
        let ds_id = effective_dataset_id.clone();
        let baseline_candidate = baseline_candidate.clone();
        let target_kind = target_kind.clone();
        let execution_mode = execution_mode.clone();
        let trials_per_case = trials_per_case.clone();
        let max_cost_usd = max_cost_usd.clone();
        let max_live_cases = max_live_cases.clone();
        let max_live_tokens = max_live_tokens.clone();
        let live_timeout = live_timeout.clone();
        let use_judge = use_judge.clone();
        let selected_judge_profile = selected_judge_profile.clone();
        let launch_busy = launch_busy.clone();
        let launch_notice = launch_notice.clone();
        let baseline_run_id = baseline_run_id.clone();
        let active_tab = active_tab.clone();
        let refresh = refresh.clone();
        let on_status = props.on_status.clone();
        Callback::from(move |_| {
            if *launch_busy || ds_id.is_empty() {
                return;
            }
            let budgets = (|| -> Result<_, String> {
                let trials = trials_per_case
                    .trim()
                    .parse::<i32>()
                    .map_err(|_| "trials_per_case must be 1..=10".to_string())?;
                let cost = (!max_cost_usd.trim().is_empty())
                    .then(|| max_cost_usd.trim().parse::<f64>())
                    .transpose()
                    .map_err(|_| "invalid max_cost_usd".to_string())?;
                let max_cases = (!max_live_cases.trim().is_empty())
                    .then(|| max_live_cases.trim().parse::<usize>())
                    .transpose()
                    .map_err(|_| "invalid max_live_cases".to_string())?;
                let max_tokens = (!max_live_tokens.trim().is_empty())
                    .then(|| max_live_tokens.trim().parse::<i64>())
                    .transpose()
                    .map_err(|_| "invalid max_live_total_tokens".to_string())?;
                let timeout = (!live_timeout.trim().is_empty())
                    .then(|| live_timeout.trim().parse::<u64>())
                    .transpose()
                    .map_err(|_| "invalid live_timeout_seconds".to_string())?;
                Ok((trials, cost, max_cases, max_tokens, timeout))
            })();
            let (trials, cost, max_cases, max_tokens, timeout) = match budgets {
                Ok(b) => b,
                Err(error) => {
                    launch_notice.set(error);
                    return;
                }
            };
            let body = match build_candidate_run_payload(
                &baseline_candidate,
                &target_kind,
                &execution_mode,
                trials,
                cost,
                max_cases,
                max_tokens,
                timeout,
                *use_judge,
                &selected_judge_profile,
            ) {
                Ok(b) => b,
                Err(error) => {
                    launch_notice.set(error);
                    return;
                }
            };
            launch_busy.set(true);
            launch_notice.set(
                lang.text("Executing EvalRun…", "正在执行评测运行…")
                    .to_string(),
            );
            let path = EVAL_DATASET_RUNS_ROUTE.replace("{id}", &ds_id);
            let launch_busy = launch_busy.clone();
            let launch_notice = launch_notice.clone();
            let baseline_run_id = baseline_run_id.clone();
            let active_tab = active_tab.clone();
            let refresh = refresh.clone();
            let on_status = on_status.clone();
            spawn_local(async move {
                match api_post::<EvalRunInfo, _>(&path, &body).await {
                    Ok(run) => {
                        let msg = format!(
                            "EvalRun {} completed ({}, score {}).",
                            short_id(&run.id),
                            run.status,
                            format_pct(run.score)
                        );
                        launch_notice.set(msg.clone());
                        on_status.emit(msg);
                        baseline_run_id.set(run.id);
                        active_tab.set(EvalsWorkbenchTab::Results);
                        refresh.set(refresh.wrapping_add(1));
                    }
                    Err(error) => launch_notice.set(format!("EvalRun failed: {error}")),
                }
                launch_busy.set(false);
            });
        })
    };
    let on_launch_compare = {
        let ds_id = effective_dataset_id.clone();
        let baseline_candidate = baseline_candidate.clone();
        let challenger_candidate = challenger_candidate.clone();
        let target_kind = target_kind.clone();
        let execution_mode = execution_mode.clone();
        let trials_per_case = trials_per_case.clone();
        let max_cost_usd = max_cost_usd.clone();
        let max_live_cases = max_live_cases.clone();
        let max_live_tokens = max_live_tokens.clone();
        let live_timeout = live_timeout.clone();
        let min_score_input = min_score_input.clone();
        let use_judge = use_judge.clone();
        let selected_judge_profile = selected_judge_profile.clone();
        let launch_busy = launch_busy.clone();
        let launch_notice = launch_notice.clone();
        let comparison_matrix = comparison_matrix.clone();
        let baseline_run_id = baseline_run_id.clone();
        let candidate_run_id = candidate_run_id.clone();
        let active_tab = active_tab.clone();
        let refresh = refresh.clone();
        let on_status = props.on_status.clone();
        Callback::from(move |_| {
            if *launch_busy || ds_id.is_empty() {
                return;
            }
            let trials = match trials_per_case.trim().parse::<i32>() {
                Ok(v) => v,
                Err(_) => {
                    launch_notice.set("trials_per_case must be 1..=10".to_string());
                    return;
                }
            };
            let min_score = if min_score_input.trim().is_empty() {
                0.85
            } else {
                match min_score_input.trim().parse::<f64>() {
                    Ok(v) if v.is_finite() && (0.0..=1.0).contains(&v) => v,
                    _ => {
                        launch_notice.set("min_score must be a number in 0.0..=1.0".to_string());
                        return;
                    }
                }
            };
            let cost = if max_cost_usd.trim().is_empty() {
                None
            } else {
                match max_cost_usd.trim().parse::<f64>() {
                    Ok(v) if v.is_finite() && v > 0.0 => Some(v),
                    _ => {
                        launch_notice.set("max_cost_usd must be a positive number".to_string());
                        return;
                    }
                }
            };
            let max_cases = if max_live_cases.trim().is_empty() {
                None
            } else {
                match max_live_cases.trim().parse::<usize>() {
                    Ok(v) if v > 0 => Some(v),
                    _ => {
                        launch_notice.set("max_live_cases must be a positive integer".to_string());
                        return;
                    }
                }
            };
            let max_tokens = if max_live_tokens.trim().is_empty() {
                None
            } else {
                match max_live_tokens.trim().parse::<i64>() {
                    Ok(v) if v > 0 => Some(v),
                    _ => {
                        launch_notice
                            .set("max_live_total_tokens must be a positive integer".to_string());
                        return;
                    }
                }
            };
            let timeout = if live_timeout.trim().is_empty() {
                None
            } else {
                match live_timeout.trim().parse::<u64>() {
                    Ok(v) if v > 0 => Some(v),
                    _ => {
                        launch_notice
                            .set("live_timeout_seconds must be a positive integer".to_string());
                        return;
                    }
                }
            };

            let c1 = match build_candidate_run_payload(
                &baseline_candidate,
                &target_kind,
                &execution_mode,
                trials,
                cost,
                max_cases,
                max_tokens,
                timeout,
                *use_judge,
                &selected_judge_profile,
            ) {
                Ok(v) => v,
                Err(error) => {
                    launch_notice.set(format!("Baseline: {error}"));
                    return;
                }
            };
            let c2 = match build_candidate_run_payload(
                &challenger_candidate,
                &target_kind,
                &execution_mode,
                trials,
                cost,
                max_cases,
                max_tokens,
                timeout,
                *use_judge,
                &selected_judge_profile,
            ) {
                Ok(v) => v,
                Err(error) => {
                    launch_notice.set(format!("Candidate: {error}"));
                    return;
                }
            };
            let mut body = json!({
                "candidates": [c1, c2],
                "min_score": min_score,
                "execution_mode": *execution_mode,
                "trials_per_case": trials,
            });
            if let Some(c) = cost {
                body["max_cost_usd"] = json!(c);
            }
            if let Some(m) = max_cases {
                body["max_live_cases"] = json!(m);
            }
            if let Some(t) = max_tokens {
                body["max_live_total_tokens"] = json!(t);
            }
            if let Some(s) = timeout {
                body["live_timeout_seconds"] = json!(s);
            }
            if *use_judge {
                body["use_judge"] = json!(true);
                if !selected_judge_profile.trim().is_empty() {
                    body["judge_profile"] = json!(selected_judge_profile.trim());
                }
            }

            launch_busy.set(true);
            launch_notice.set(
                lang.text(
                    "Running multi-candidate comparison matrix…",
                    "正在执行多候选对比矩阵评测…",
                )
                .to_string(),
            );
            let path = EVAL_DATASET_COMPARE_ROUTE.replace("{id}", &ds_id);
            let launch_busy = launch_busy.clone();
            let launch_notice = launch_notice.clone();
            let comparison_matrix = comparison_matrix.clone();
            let baseline_run_id = baseline_run_id.clone();
            let candidate_run_id = candidate_run_id.clone();
            let active_tab = active_tab.clone();
            let refresh = refresh.clone();
            let on_status = on_status.clone();
            spawn_local(async move {
                match api_post::<EvalComparisonMatrix, _>(&path, &body).await {
                    Ok(matrix) => {
                        let msg = format!(
                            "Compare completed ({} entries, baseline {}).",
                            matrix.entries.len(),
                            short_id(&matrix.baseline_eval_run_id)
                        );
                        launch_notice.set(msg.clone());
                        on_status.emit(msg);
                        if let Some(first) = matrix.entries.first() {
                            baseline_run_id.set(first.eval_run_id.clone());
                        }
                        if let Some(second) = matrix.entries.get(1) {
                            candidate_run_id.set(second.eval_run_id.clone());
                        }
                        comparison_matrix.set(Some(matrix));
                        active_tab.set(EvalsWorkbenchTab::Results);
                        refresh.set(refresh.wrapping_add(1));
                    }
                    Err(error) => launch_notice.set(format!("Compare failed: {error}")),
                }
                launch_busy.set(false);
            });
        })
    };

    let active_inspect_run_id = if !candidate_run_id.is_empty() {
        (*candidate_run_id).clone()
    } else if !baseline_run_id.is_empty() {
        (*baseline_run_id).clone()
    } else {
        runs.first().map(|r| r.id.clone()).unwrap_or_default()
    };

    let on_check_gate = {
        let run_id = active_inspect_run_id.clone();
        let min_score_input = min_score_input.clone();
        let gate_decision = gate_decision.clone();
        let on_status = props.on_status.clone();
        Callback::from(move |_| {
            if run_id.is_empty() {
                return;
            }
            let min_score = min_score_input.trim().parse::<f64>().unwrap_or(0.85);
            let path = EVAL_RUN_GATE_ROUTE.replace("{id}", &run_id);
            let body = json!({ "min_score": min_score, "require_completed": true });
            let gate_decision = gate_decision.clone();
            let on_status = on_status.clone();
            spawn_local(async move {
                match api_post::<EvalGateDecisionInfo, _>(&path, &body).await {
                    Ok(decision) => {
                        on_status.emit(format!(
                            "Eval gate {}: {}",
                            short_id(&decision.run_id),
                            decision.status
                        ));
                        gate_decision.set(Some(decision));
                    }
                    Err(error) => on_status.emit(format!("Eval gate failed: {error}")),
                }
            });
        })
    };

    let on_check_drift = {
        let run_id = active_inspect_run_id.clone();
        let drift_decision = drift_decision.clone();
        let on_status = props.on_status.clone();
        Callback::from(move |_| {
            if run_id.is_empty() {
                return;
            }
            let path = EVAL_RUN_DRIFT_ROUTE.replace("{id}", &run_id);
            let drift_decision = drift_decision.clone();
            let on_status = on_status.clone();
            spawn_local(async move {
                match api_get::<EvalDriftDecisionInfo>(&path).await {
                    Ok(decision) => {
                        on_status.emit(format!(
                            "Eval drift {}: {}",
                            short_id(&decision.run_id),
                            decision.status
                        ));
                        drift_decision.set(Some(decision));
                    }
                    Err(error) => on_status.emit(format!("Eval drift failed: {error}")),
                }
            });
        })
    };

    let make_export = |fmt: &'static str| {
        let run_id = active_inspect_run_id.clone();
        let export_preview = export_preview.clone();
        let on_status = props.on_status.clone();
        Callback::from(move |_| {
            if run_id.is_empty() {
                return;
            }
            let path = build_export_path(&run_id, fmt);
            let export_preview = export_preview.clone();
            let on_status = on_status.clone();
            spawn_local(async move {
                match api_get_text(&path).await {
                    Ok(content) => {
                        on_status.emit(format!("Exported {} bytes ({fmt}).", content.len()));
                        export_preview.set(Some((fmt.to_string(), content)));
                    }
                    Err(error) => on_status.emit(format!("Export ({fmt}) failed: {error}")),
                }
            });
        })
    };

    let aligned_cases =
        align_side_by_side_cases(baseline_detail.as_ref(), candidate_detail.as_ref());

    html! {
        <div class="page-stack aip-evals-shell">
            <section class="page-purpose">
                <p class="eyebrow">{ lang.text("AIP Evals Workbench / AIP 评测工作台", "AIP 评测工作台 / AIP Evals Workbench") }</p>
                <h2>{ lang.text(
                    "Production-faithful Foundry Ontology trials, multi-trial variance, AI FDE case generation, side-by-side diffs, and step-level LLM trace debugging.",
                    "面向生产的 Foundry 本体试运行评测、多次试验方差统计、AI FDE 用例生成、逐用例对比与步骤级 LLM Trace 调试。"
                ) }</h2>
                <KeyMetrics values={vec![
                    (lang.text("Datasets", "数据集").to_string(), datasets.len().to_string()),
                    (lang.text("Cases in dataset", "当前用例数").to_string(), cases.len().to_string()),
                    (lang.text("Total runs", "评测运行数").to_string(), runs.len().to_string()),
                    (lang.text("Judge profiles", "评审模型配置").to_string(), judge_profiles.len().to_string()),
                ]} />
            </section>

            if !load_error.is_empty() {
                <p role="alert" class="stack-alert">{ (*load_error).clone() }</p>
            }

            <div class="stack-toolbar-bar">
                <div class="stack-segmented" role="tablist">
                    <button
                        type="button"
                        class={classes!("secondary", (*active_tab == EvalsWorkbenchTab::Datasets).then_some("selected"))}
                        aria-pressed={(*active_tab == EvalsWorkbenchTab::Datasets).to_string()}
                        onclick={{
                            let active_tab = active_tab.clone();
                            Callback::from(move |_| active_tab.set(EvalsWorkbenchTab::Datasets))
                        }}
                    >
                        { lang.text("1. Datasets & Cases", "1. 数据集与用例") }
                    </button>
                    <button
                        type="button"
                        class={classes!("secondary", (*active_tab == EvalsWorkbenchTab::Launcher).then_some("selected"))}
                        aria-pressed={(*active_tab == EvalsWorkbenchTab::Launcher).to_string()}
                        onclick={{
                            let active_tab = active_tab.clone();
                            Callback::from(move |_| active_tab.set(EvalsWorkbenchTab::Launcher))
                        }}
                    >
                        { lang.text("2. Run & Compare", "2. 运行与对比") }
                    </button>
                    <button
                        type="button"
                        class={classes!("secondary", (*active_tab == EvalsWorkbenchTab::Results).then_some("selected"))}
                        aria-pressed={(*active_tab == EvalsWorkbenchTab::Results).to_string()}
                        onclick={{
                            let active_tab = active_tab.clone();
                            Callback::from(move |_| active_tab.set(EvalsWorkbenchTab::Results))
                        }}
                    >
                        { lang.text("3. Results, History & Traces", "3. 结果、趋势与追踪") }
                    </button>
                </div>

                <label class="stack-inline-select">
                    <span>{ lang.text("Active Dataset", "当前数据集") }</span>
                    <select
                        value={effective_dataset_id.clone()}
                        onchange={{
                            let selected_dataset_id = selected_dataset_id.clone();
                            Callback::from(move |e: Event| {
                                selected_dataset_id.set(e.target_unchecked_into::<HtmlSelectElement>().value());
                            })
                        }}
                    >
                        { for datasets.iter().map(|ds| html! {
                            <option value={ds.id.clone()} selected={ds.id == effective_dataset_id}>
                                { format!("{} ({})", ds.name, short_id(&ds.id)) }
                            </option>
                        }) }
                    </select>
                </label>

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

            { match *active_tab {
                EvalsWorkbenchTab::Datasets => html! {
                    <div class="page-grid">
                        <Panel title={lang.text("Create Dataset & Bootstrap Suites", "创建数据集与一键标准套件")}>
                            <form class="stack-form-grid" onsubmit={on_create_dataset}>
                                <label>
                                    <span>{ lang.text("Dataset name", "数据集名称") }</span>
                                    <input
                                        value={(*new_dataset_name).clone()}
                                        placeholder={lang.text("e.g. CRM Consultation Production Cases", "例如：CRM 咨询生产回放用例集")}
                                        oninput={{
                                            let new_dataset_name = new_dataset_name.clone();
                                            Callback::from(move |e: InputEvent| new_dataset_name.set(e.target_unchecked_into::<HtmlInputElement>().value()))
                                        }}
                                    />
                                </label>
                                <label>
                                    <span>{ lang.text("Description", "描述") }</span>
                                    <input
                                        value={(*new_dataset_desc).clone()}
                                        oninput={{
                                            let new_dataset_desc = new_dataset_desc.clone();
                                            Callback::from(move |e: InputEvent| new_dataset_desc.set(e.target_unchecked_into::<HtmlInputElement>().value()))
                                        }}
                                    />
                                </label>
                                <div class="stack-actions-row stack-span-full">
                                    <button type="submit" disabled={*dataset_busy || new_dataset_name.trim().is_empty()}>
                                        { lang.text("Create Dataset", "创建数据集") }
                                    </button>
                                    <button
                                        type="button"
                                        class="secondary"
                                        disabled={*dataset_busy}
                                        onclick={make_bootstrap_suite(EVAL_SUITE_STAGE2_ROUTE, "Stage2 Regression Suite")}
                                    >
                                        { lang.text("Bootstrap Stage2 Suite", "初始化 Stage2 回归套件") }
                                    </button>
                                    <button
                                        type="button"
                                        class="secondary"
                                        disabled={*dataset_busy}
                                        onclick={make_bootstrap_suite(EVAL_SUITE_STATEFUL_ROUTE, "Stateful Business Replay Suite")}
                                    >
                                        { lang.text("Bootstrap Stateful Replay Suite", "初始化有状态业务回放套件") }
                                    </button>
                                </div>
                            </form>

                            <div class="stack-subcard">
                                <h3>{ lang.text("Capture Case from WorkflowRun", "从工作流运行捕获用例") }</h3>
                                <div class="stack-inline-composer">
                                    <select
                                        value={(*capture_workflow_run_id).clone()}
                                        onchange={{
                                            let capture_workflow_run_id = capture_workflow_run_id.clone();
                                            Callback::from(move |e: Event| capture_workflow_run_id.set(e.target_unchecked_into::<HtmlSelectElement>().value()))
                                        }}
                                    >
                                        <option value="">{ lang.text("Pick WorkflowRun…", "选择工作流运行…") }</option>
                                        { for data.workflow_runs.data.iter().take(25).map(|wr| html! {
                                            <option value={wr.id.clone()} selected={wr.id == *capture_workflow_run_id}>
                                                { format!("{} · {} ({})", short_id(&wr.id), label_or(&wr.title, "run"), wr.status) }
                                            </option>
                                        }) }
                                    </select>
                                    <button
                                        type="button"
                                        class="secondary"
                                        disabled={*dataset_busy || effective_dataset_id.is_empty() || capture_workflow_run_id.is_empty()}
                                        onclick={on_capture_workflow_case}
                                    >
                                        { lang.text("Capture Trajectory", "捕获轨迹用例") }
                                    </button>
                                </div>
                            </div>

                            if !dataset_notice.is_empty() {
                                <p class="stack-inline-note" role="status">{ (*dataset_notice).clone() }</p>
                            }
                        </Panel>

                        <Panel title={lang.text("AI FDE Case & Rubric Generator", "AI FDE 测试用例与评分标准生成器")}>
                            <form class="stack-form-grid" onsubmit={on_generate_cases}>
                                <label>
                                    <span>{ lang.text("Source", "生成来源") }</span>
                                    <select
                                        value={(*gen_source_kind).clone()}
                                        onchange={{
                                            let gen_source_kind = gen_source_kind.clone();
                                            Callback::from(move |e: Event| gen_source_kind.set(e.target_unchecked_into::<HtmlSelectElement>().value()))
                                        }}
                                    >
                                        <option value="failed_workflow_runs" selected={*gen_source_kind == "failed_workflow_runs"}>{ "failed_workflow_runs" }</option>
                                        <option value="recent_sessions" selected={*gen_source_kind == "recent_sessions"}>{ "recent_sessions" }</option>
                                        <option value="foundry_object_set" selected={*gen_source_kind == "foundry_object_set"}>{ "foundry_object_set" }</option>
                                    </select>
                                </label>
                                <label>
                                    <span>{ lang.text("Grading Policy Kind", "评分策略类型") }</span>
                                    <select
                                        value={(*gen_grading_kind).clone()}
                                        onchange={{
                                            let gen_grading_kind = gen_grading_kind.clone();
                                            Callback::from(move |e: Event| gen_grading_kind.set(e.target_unchecked_into::<HtmlSelectElement>().value()))
                                        }}
                                    >
                                        <option value="multi_turn_sandbox" selected={*gen_grading_kind == "multi_turn_sandbox"}>{ "multi_turn_sandbox" }</option>
                                        <option value="foundry_eval_function" selected={*gen_grading_kind == "foundry_eval_function"}>{ "foundry_eval_function" }</option>
                                        <option value="ontology_edits" selected={*gen_grading_kind == "ontology_edits"}>{ "ontology_edits" }</option>
                                        <option value="trajectory_replay" selected={*gen_grading_kind == "trajectory_replay"}>{ "trajectory_replay" }</option>
                                    </select>
                                </label>
                                <label>
                                    <span>{ lang.text("Limit (1..50)", "生成数量（1..50）") }</span>
                                    <input
                                        value={(*gen_limit).clone()}
                                        oninput={{
                                            let gen_limit = gen_limit.clone();
                                            Callback::from(move |e: InputEvent| gen_limit.set(e.target_unchecked_into::<HtmlInputElement>().value()))
                                        }}
                                    />
                                </label>
                                <label>
                                    <span>{ lang.text("Foundry MCP Server ID (optional)", "Foundry MCP 服务器 ID（可选）") }</span>
                                    <input
                                        value={(*gen_mcp_server_id).clone()}
                                        oninput={{
                                            let gen_mcp_server_id = gen_mcp_server_id.clone();
                                            Callback::from(move |e: InputEvent| gen_mcp_server_id.set(e.target_unchecked_into::<HtmlInputElement>().value()))
                                        }}
                                    />
                                </label>
                                <label>
                                    <span>{ lang.text("Object Type / Workflow ID", "对象类型 / 工作流 ID") }</span>
                                    <input
                                        value={(*gen_object_type).clone()}
                                        placeholder="e.g. ConsultationTask"
                                        oninput={{
                                            let gen_object_type = gen_object_type.clone();
                                            Callback::from(move |e: InputEvent| gen_object_type.set(e.target_unchecked_into::<HtmlInputElement>().value()))
                                        }}
                                    />
                                </label>
                                <label>
                                    <span>{ lang.text("Workflow ID (optional)", "工作流 ID（可选）") }</span>
                                    <input
                                        value={(*gen_workflow_id).clone()}
                                        oninput={{
                                            let gen_workflow_id = gen_workflow_id.clone();
                                            Callback::from(move |e: InputEvent| gen_workflow_id.set(e.target_unchecked_into::<HtmlInputElement>().value()))
                                        }}
                                    />
                                </label>
                                <label>
                                    <span>{ lang.text("Base Revision (optional)", "基线版本（可选）") }</span>
                                    <input
                                        value={(*gen_base_revision).clone()}
                                        oninput={{
                                            let gen_base_revision = gen_base_revision.clone();
                                            Callback::from(move |e: InputEvent| gen_base_revision.set(e.target_unchecked_into::<HtmlInputElement>().value()))
                                        }}
                                    />
                                </label>
                                <label class="stack-span-full">
                                    <span>{ lang.text("Rubric / Evaluation Criteria", "评分标准（Rubric）") }</span>
                                    <textarea
                                        rows="3"
                                        value={(*gen_rubric).clone()}
                                        placeholder={lang.text("Describe safety, accuracy, and Ontology edit assertions…", "描述安全性、准确性与本体变更断言要求…")}
                                        oninput={{
                                            let gen_rubric = gen_rubric.clone();
                                            Callback::from(move |e: InputEvent| gen_rubric.set(e.target_unchecked_into::<HtmlTextAreaElement>().value()))
                                        }}
                                    />
                                </label>
                                <div class="stack-actions-row stack-span-full">
                                    <label class="stack-checkbox-inline">
                                        <input
                                            type="checkbox"
                                            checked={*gen_persist}
                                            onchange={{
                                                let gen_persist = gen_persist.clone();
                                                Callback::from(move |_| gen_persist.set(!*gen_persist))
                                            }}
                                        />
                                        <span>{ lang.text("Persist generated cases directly to dataset", "直接将生成的用例写入数据集") }</span>
                                    </label>
                                    <button type="submit" disabled={*dataset_busy || effective_dataset_id.is_empty()}>
                                        { lang.text("Generate Cases", "生成用例") }
                                    </button>
                                </div>
                            </form>

                            if let Some(resp) = gen_result.as_ref() {
                                <div class="stack-subcard">
                                    <p class="mono-meta">
                                        { format!("source={} · persisted={} · drafts={} · created={}", resp.source_kind, resp.persisted, resp.draft_cases.len(), resp.created_cases.len()) }
                                    </p>
                                    if !resp.warnings.is_empty() {
                                        <ul class="stack-failure-list">
                                            { for resp.warnings.iter().map(|w| html! { <li>{ w }</li> }) }
                                        </ul>
                                    }
                                    <details class="stack-collapsible">
                                        <summary>{ lang.text("Preview generated cases JSON", "预览生成用例 JSON") }</summary>
                                        <JsonPreview value={json!(resp.draft_cases)} />
                                    </details>
                                </div>
                            }
                        </Panel>

                        <Panel title={lang.text("Add Manual Eval Case", "手动添加评测用例")}>
                            <form class="stack-form-grid" onsubmit={on_add_manual_case}>
                                <label class="stack-span-full">
                                    <span>{ lang.text("Input JSON", "输入 JSON") }</span>
                                    <textarea
                                        rows="3"
                                        class="mono-editor"
                                        value={(*manual_case_input).clone()}
                                        oninput={{
                                            let manual_case_input = manual_case_input.clone();
                                            Callback::from(move |e: InputEvent| manual_case_input.set(e.target_unchecked_into::<HtmlTextAreaElement>().value()))
                                        }}
                                    />
                                </label>
                                <label>
                                    <span>{ lang.text("Expected JSON (optional)", "期望输出 JSON（可选）") }</span>
                                    <textarea
                                        rows="3"
                                        class="mono-editor"
                                        value={(*manual_case_expected).clone()}
                                        oninput={{
                                            let manual_case_expected = manual_case_expected.clone();
                                            Callback::from(move |e: InputEvent| manual_case_expected.set(e.target_unchecked_into::<HtmlTextAreaElement>().value()))
                                        }}
                                    />
                                </label>
                                <label>
                                    <span>{ lang.text("Grading Policy JSON", "评分策略 JSON") }</span>
                                    <textarea
                                        rows="3"
                                        class="mono-editor"
                                        value={(*manual_case_policy).clone()}
                                        oninput={{
                                            let manual_case_policy = manual_case_policy.clone();
                                            Callback::from(move |e: InputEvent| manual_case_policy.set(e.target_unchecked_into::<HtmlTextAreaElement>().value()))
                                        }}
                                    />
                                </label>
                                <div class="stack-span-full">
                                    <button type="submit" disabled={*dataset_busy || effective_dataset_id.is_empty()}>
                                        { lang.text("+ Add Case", "+ 添加用例") }
                                    </button>
                                </div>
                            </form>
                        </Panel>

                        <Panel title={lang.text("Dataset Cases", "当前数据集用例列表")}>
                            if cases.is_empty() {
                                <p class="empty">{ lang.text("No cases in this dataset yet.", "此数据集尚无用例。") }</p>
                            } else {
                                <div class="stack-vertical-gap">
                                    { for cases.iter().map(|c| {
                                        let kind = c.grading_policy["kind"].as_str().unwrap_or("default");
                                        html! {
                                            <details class="stack-collapsible" key={c.id.clone()}>
                                                <summary>
                                                    <span class="mono-tag">{ short_id(&c.id) }</span>
                                                    <span class="stack-pill info">{ kind }</span>
                                                    <span class="mono-meta">{ compact_json(&c.input).chars().take(90).collect::<String>() }</span>
                                                </summary>
                                                <JsonPreview value={json!({ "input": c.input, "expected": c.expected, "grading_policy": c.grading_policy })} />
                                            </details>
                                        }
                                    }) }
                                </div>
                            }
                        </Panel>
                    </div>
                },

                EvalsWorkbenchTab::Launcher => html! {
                    <div class="page-stack">
                        <Panel title={lang.text("Execution & Multi-Trial Configuration", "执行模式与多试验配置")}>
                            <div class="stack-form-grid">
                                <label>
                                    <span>{ lang.text("Execution Mode", "执行模式") }</span>
                                    <select
                                        value={(*execution_mode).clone()}
                                        onchange={{
                                            let execution_mode = execution_mode.clone();
                                            Callback::from(move |e: Event| execution_mode.set(e.target_unchecked_into::<HtmlSelectElement>().value()))
                                        }}
                                    >
                                        <option value="trajectory_replay" selected={*execution_mode == "trajectory_replay"}>{ "trajectory_replay (offline deterministic)" }</option>
                                        <option value="live_replay" selected={*execution_mode == "live_replay"}>{ "live_replay (multi-turn sandbox)" }</option>
                                        <option value="foundry_trial" selected={*execution_mode == "foundry_trial"}>{ "foundry_trial (Foundry Ontology Scenario)" }</option>
                                    </select>
                                </label>
                                <label>
                                    <span>{ lang.text("Target Kind", "评测目标类型") }</span>
                                    <select
                                        value={(*target_kind).clone()}
                                        onchange={{
                                            let target_kind = target_kind.clone();
                                            Callback::from(move |e: Event| target_kind.set(e.target_unchecked_into::<HtmlSelectElement>().value()))
                                        }}
                                    >
                                        <option value="agent_version" selected={*target_kind == "agent_version"}>{ "agent_version" }</option>
                                        <option value="foundry_workflow_revision" selected={*target_kind == "foundry_workflow_revision"}>{ "foundry_workflow_revision" }</option>
                                        <option value="foundry_function" selected={*target_kind == "foundry_function"}>{ "foundry_function" }</option>
                                        <option value="model_config" selected={*target_kind == "model_config"}>{ "model_config" }</option>
                                    </select>
                                </label>
                                <label>
                                    <span>{ lang.text("Trials per case (1..10)", "每用例试验次数（1..10）") }</span>
                                    <input
                                        value={(*trials_per_case).clone()}
                                        oninput={{
                                            let trials_per_case = trials_per_case.clone();
                                            Callback::from(move |e: InputEvent| trials_per_case.set(e.target_unchecked_into::<HtmlInputElement>().value()))
                                        }}
                                    />
                                </label>
                                <label>
                                    <span>{ lang.text("Max Cost USD", "成本预算上限（USD）") }</span>
                                    <input
                                        value={(*max_cost_usd).clone()}
                                        oninput={{
                                            let max_cost_usd = max_cost_usd.clone();
                                            Callback::from(move |e: InputEvent| max_cost_usd.set(e.target_unchecked_into::<HtmlInputElement>().value()))
                                        }}
                                    />
                                </label>
                                <label>
                                    <span>{ lang.text("Max Live Cases (1..200)", "最大用例数（1..200）") }</span>
                                    <input
                                        value={(*max_live_cases).clone()}
                                        oninput={{
                                            let max_live_cases = max_live_cases.clone();
                                            Callback::from(move |e: InputEvent| max_live_cases.set(e.target_unchecked_into::<HtmlInputElement>().value()))
                                        }}
                                    />
                                </label>
                                <label>
                                    <span>{ lang.text("Max Total Tokens", "Token 上限") }</span>
                                    <input
                                        value={(*max_live_tokens).clone()}
                                        oninput={{
                                            let max_live_tokens = max_live_tokens.clone();
                                            Callback::from(move |e: InputEvent| max_live_tokens.set(e.target_unchecked_into::<HtmlInputElement>().value()))
                                        }}
                                    />
                                </label>
                                <label>
                                    <span>{ lang.text("Timeout (sec)", "超时（秒）") }</span>
                                    <input
                                        value={(*live_timeout).clone()}
                                        oninput={{
                                            let live_timeout = live_timeout.clone();
                                            Callback::from(move |e: InputEvent| live_timeout.set(e.target_unchecked_into::<HtmlInputElement>().value()))
                                        }}
                                    />
                                </label>
                                <label>
                                    <span>{ lang.text("Gate Min Score", "门禁最低分") }</span>
                                    <input
                                        value={(*min_score_input).clone()}
                                        oninput={{
                                            let min_score_input = min_score_input.clone();
                                            Callback::from(move |e: InputEvent| min_score_input.set(e.target_unchecked_into::<HtmlInputElement>().value()))
                                        }}
                                    />
                                </label>
                                <label>
                                    <span>{ lang.text("LLM-as-a-Judge Profile", "LLM 评审配置") }</span>
                                    <select
                                        value={(*selected_judge_profile).clone()}
                                        onchange={{
                                            let selected_judge_profile = selected_judge_profile.clone();
                                            Callback::from(move |e: Event| selected_judge_profile.set(e.target_unchecked_into::<HtmlSelectElement>().value()))
                                        }}
                                    >
                                        <option value="">{ lang.text("Default / Built-in governed judge", "默认 / 内置受治理评审") }</option>
                                        { for judge_profiles.iter().map(|jp| html! {
                                            <option value={jp.name.clone()} selected={*selected_judge_profile == jp.name}>
                                                { format!("{} ({})", jp.name, jp.default_model.as_deref().unwrap_or("default")) }
                                            </option>
                                        }) }
                                    </select>
                                </label>
                                <label class="stack-checkbox-inline">
                                    <input
                                        type="checkbox"
                                        checked={*use_judge}
                                        onchange={{
                                            let use_judge = use_judge.clone();
                                            Callback::from(move |_| use_judge.set(!*use_judge))
                                        }}
                                    />
                                    <span>{ lang.text("Enable LLM-as-a-Judge (clearance gated)", "启用 LLM 评审（经 Clearance 校验）") }</span>
                                </label>
                            </div>
                        </Panel>

                        <div class="page-grid">
                            { render_candidate_editor(lang.text("Baseline Candidate (Single Run & Compare Base)", "基线候选（单次运行与对比基准）"), &target_kind, baseline_candidate.clone(), data, lang) }
                            { render_candidate_editor(lang.text("Challenger Candidate (Compare Target)", "挑战者候选（横向对比目标）"), &target_kind, challenger_candidate.clone(), data, lang) }
                        </div>

                        <div class="stack-actions-row">
                            <button
                                type="button"
                                disabled={*launch_busy || effective_dataset_id.is_empty()}
                                onclick={on_launch_single}
                            >
                                { lang.text("Run Baseline Eval", "运行单次基线评测") }
                            </button>
                            <button
                                type="button"
                                disabled={*launch_busy || effective_dataset_id.is_empty()}
                                onclick={on_launch_compare}
                            >
                                { lang.text("Run A/B Comparison Matrix", "执行 A/B 对比矩阵") }
                            </button>
                            if !launch_notice.is_empty() {
                                <span class="stack-inline-note" role="status">{ (*launch_notice).clone() }</span>
                            }
                        </div>
                    </div>
                },

                EvalsWorkbenchTab::Results => html! {
                    <div class="page-stack">
                        if let Some(matrix) = comparison_matrix.as_ref() {
                            <Panel title={lang.text("Cross-Run / Cross-Model Comparison Matrix", "跨运行 / 跨模型对比矩阵")}>
                                <div class="stack-table-wrap">
                                    <table class="stack-table">
                                        <thead>
                                            <tr>
                                                <th>{ lang.text("Candidate", "候选") }</th>
                                                <th>{ lang.text("Target / Rev / Mode", "目标 / 版本 / 模式") }</th>
                                                <th>{ lang.text("Effective Model / Digest", "实际模型 / 配置摘要") }</th>
                                                <th>{ lang.text("Score (Δ)", "得分（变化）") }</th>
                                                <th>{ lang.text("Pass@1 / Pass@k / σ", "Pass@1 / Pass@k / 标准差") }</th>
                                                <th>{ lang.text("Latency / Cost", "延迟 / 成本") }</th>
                                                <th>{ lang.text("Blocked / Gate", "拦截 / 门禁") }</th>
                                            </tr>
                                        </thead>
                                        <tbody>
                                            { for matrix.entries.iter().map(|entry| {
                                                let stats = entry.aggregate_stats.as_ref().filter(|s| s.total_trials > 0);
                                                let pass_at_1 = entry.pass_at_1.or_else(|| stats.map(|s| s.pass_at_1));
                                                let pass_at_k = entry.pass_at_k.or_else(|| stats.map(|s| s.pass_at_k));
                                                let score_stddev = entry.score_stddev.or_else(|| stats.map(|s| s.score_stddev));
                                                let latency_p50 = entry.latency_p50_ms.or_else(|| stats.and_then(|s| s.latency_p50_ms)).or(entry.avg_latency_ms);
                                                let est_cost = entry.estimated_cost_usd.or_else(|| stats.map(|s| s.estimated_cost_usd));
                                                let blocked_cases = entry.blocked_cases.or_else(|| stats.map(|s| s.blocked_cases)).unwrap_or(0);
                                                let effective_model_label = format_effective_model_value(entry.effective_model.as_ref())
                                                    .or_else(|| format_effective_model_value(entry.target_ref.pointer("/llm/model")))
                                                    .unwrap_or_else(|| format!("{} / {}", label_or(&entry.provider, "-"), label_or(&entry.model, "-")));
                                                let cand_rev_label = extract_comparison_entry_candidate_revision(entry, &runs);
                                                let cfg_digest_label = extract_comparison_entry_configuration_digest(entry, &runs);
                                                html! {
                                                    <tr key={entry.eval_run_id.clone()}>
                                                        <td>
                                                            <strong>{ label_or(&entry.label, &short_id(&entry.eval_run_id)) }</strong>
                                                            <div class="mono-meta">{ short_id(&entry.eval_run_id) }</div>
                                                        </td>
                                                        <td>
                                                            <div>{ format!("{} · {}", label_or(&entry.target_kind, "agent_version"), label_or(&entry.execution_mode, "trajectory_replay")) }</div>
                                                            if let Some(rev) = cand_rev_label {
                                                                <div class="mono-meta">{ format!("candidate_rev={rev}") }</div>
                                                            }
                                                        </td>
                                                        <td>
                                                            <div>{ effective_model_label }</div>
                                                            if let Some(ref digest) = cfg_digest_label {
                                                                <div class="mono-meta">{ format!("cfg={}", short_id(digest)) }</div>
                                                            }
                                                        </td>
                                                        <td>
                                                            <strong>{ format!("{:.1}%", entry.score * 100.0) }</strong>
                                                            { " " }
                                                            <span class="mono-meta">{ format_delta_pct(entry.score_delta_vs_baseline) }</span>
                                                        </td>
                                                        <td>
                                                            { if let (Some(p1), Some(pk)) = (pass_at_1, pass_at_k) {
                                                                format!("{:.0}% / {:.0}% / σ {:.3}", p1 * 100.0, pk * 100.0, score_stddev.unwrap_or(0.0))
                                                            } else {
                                                                format!("{}/{}", entry.passed_count, entry.case_count)
                                                            } }
                                                        </td>
                                                        <td>
                                                            { format!(
                                                                "{}ms · {}",
                                                                latency_p50.map(|v| format!("{v:.0}")).unwrap_or_else(|| "—".to_string()),
                                                                format_usd(est_cost)
                                                            ) }
                                                        </td>
                                                        <td>
                                                            <span class={classes!("stack-pill", if entry.gate_passed { "good" } else { "bad" })}>
                                                                { if entry.gate_passed { lang.text("PASS", "通过") } else { lang.text("BLOCKED", "未过门禁") } }
                                                            </span>
                                                            { if blocked_cases > 0 {
                                                                format!(" ({blocked_cases} blocked)")
                                                            } else { String::new() } }
                                                        </td>
                                                    </tr>
                                                }
                                            }) }
                                        </tbody>
                                    </table>
                                </div>
                            </Panel>
                        }

                        <Panel title={lang.text("Side-by-Side Run Comparator, Gate, Drift & Export", "逐用例双栏对比、门禁、漂移与导出")}>
                            <div class="stack-form-grid">
                                <label>
                                    <span>{ lang.text("Baseline Run", "基线运行") }</span>
                                    <select
                                        value={(*baseline_run_id).clone()}
                                        onchange={{
                                            let baseline_run_id = baseline_run_id.clone();
                                            Callback::from(move |e: Event| baseline_run_id.set(e.target_unchecked_into::<HtmlSelectElement>().value()))
                                        }}
                                    >
                                        <option value="">{ lang.text("Select baseline run…", "选择基线运行…") }</option>
                                        { for runs.iter().take(40).map(|run| html! {
                                            <option value={run.id.clone()} selected={run.id == *baseline_run_id}>
                                                { format!("{} · {} · {} ({})", short_id(&run.id), run.status, format_pct(run.score), label_or(&run.target_kind, "agent_version")) }
                                            </option>
                                        }) }
                                    </select>
                                </label>
                                <label>
                                    <span>{ lang.text("Candidate Run", "候选运行") }</span>
                                    <select
                                        value={(*candidate_run_id).clone()}
                                        onchange={{
                                            let candidate_run_id = candidate_run_id.clone();
                                            Callback::from(move |e: Event| candidate_run_id.set(e.target_unchecked_into::<HtmlSelectElement>().value()))
                                        }}
                                    >
                                        <option value="">{ lang.text("Select candidate run…", "选择候选运行…") }</option>
                                        { for runs.iter().take(40).map(|run| html! {
                                            <option value={run.id.clone()} selected={run.id == *candidate_run_id}>
                                                { format!("{} · {} · {} ({})", short_id(&run.id), run.status, format_pct(run.score), label_or(&run.target_kind, "agent_version")) }
                                            </option>
                                        }) }
                                    </select>
                                </label>
                            </div>

                            <div class="stack-actions-row">
                                <button type="button" class="secondary" disabled={active_inspect_run_id.is_empty()} onclick={on_check_gate}>
                                    { lang.text("Evaluate Release Gate", "评估发布门禁") }
                                </button>
                                <button type="button" class="secondary" disabled={active_inspect_run_id.is_empty()} onclick={on_check_drift}>
                                    { lang.text("Check Drift", "检查性能漂移") }
                                </button>
                                <button type="button" class="secondary" disabled={active_inspect_run_id.is_empty()} onclick={make_export("json")}>
                                    { lang.text("Export JSON", "导出 JSON") }
                                </button>
                                <button type="button" class="secondary" disabled={active_inspect_run_id.is_empty()} onclick={make_export("csv")}>
                                    { lang.text("Export CSV", "导出 CSV") }
                                </button>
                                <button
                                    type="button"
                                    class="secondary"
                                    disabled={active_inspect_run_id.is_empty()}
                                    onclick={{
                                        let active_inspect_run_id = active_inspect_run_id.clone();
                                        let trace_run_id = trace_run_id.clone();
                                        let trace_case_id = trace_case_id.clone();
                                        let trace_trial_index = trace_trial_index.clone();
                                        Callback::from(move |_| {
                                            trace_case_id.set(String::new());
                                            trace_trial_index.set(None);
                                            trace_run_id.set(active_inspect_run_id.clone());
                                        })
                                    }}
                                >
                                    { lang.text("Open Full Run Traces", "查看完整运行追踪") }
                                </button>
                            </div>

                            if let Some(gate) = gate_decision.as_ref() {
                                <div class="stack-subcard">
                                    <div class="stack-panel-head">
                                        <strong>{ format!("{} {}", lang.text("Gate Decision", "门禁结果"), short_id(&gate.run_id)) }</strong>
                                        <span class={classes!("stack-pill", status_tone(&gate.status))}>{ &gate.status }</span>
                                    </div>
                                    <p class="mono-meta">{ format!("score={} / min_score={:.2}", format_pct(gate.score), gate.min_score) }</p>
                                    if !gate.failure_reasons.is_empty() {
                                        <ul class="stack-failure-list">
                                            { for gate.failure_reasons.iter().map(|r| html! { <li>{ r }</li> }) }
                                        </ul>
                                    }
                                </div>
                            }

                            if let Some(drift) = drift_decision.as_ref() {
                                <div class="stack-subcard">
                                    <div class="stack-panel-head">
                                        <strong>{ format!("{} {}", lang.text("Drift Decision", "漂移检查"), short_id(&drift.run_id)) }</strong>
                                        <span class={classes!("stack-pill", status_tone(&drift.status))}>{ &drift.status }</span>
                                    </div>
                                    <p class="mono-meta">
                                        { format!("score_delta={} · passed_delta={:?}", drift.score_delta.map(format_delta_pct).unwrap_or_else(|| "—".to_string()), drift.passed_count_delta) }
                                    </p>
                                    if !drift.messages.is_empty() {
                                        <ul class="stack-failure-list">
                                            { for drift.messages.iter().map(|m| html! { <li>{ m }</li> }) }
                                        </ul>
                                    }
                                </div>
                            }

                            if let Some((fmt, content)) = export_preview.as_ref() {
                                <details open=true class="stack-collapsible">
                                    <summary>{ format!("{} ({fmt}, {} bytes)", lang.text("Export Preview", "导出内容预览"), content.len()) }</summary>
                                    <pre class="json-preview">{ content.chars().take(6000).collect::<String>() }</pre>
                                </details>
                            }

                            if baseline_detail.is_some() || candidate_detail.is_some() {
                                <div class="page-grid">
                                    { for [
                                        (lang.text("Baseline Identity", "基线执行身份"), baseline_detail.as_ref()),
                                        (lang.text("Candidate Identity", "候选执行身份"), candidate_detail.as_ref()),
                                    ].into_iter().filter_map(|(heading, det_opt)| {
                                        let det = det_opt?;
                                        let eff_model = extract_run_effective_model(det).unwrap_or_else(|| "—".to_string());
                                        let cfg_digest = extract_run_configuration_digest(det);
                                        let cand_rev = extract_run_candidate_revision(
                                            det.run.candidate_revision.as_ref(),
                                            &det.target_ref,
                                            &det.run.details,
                                        );
                                        Some(html! {
                                            <div class="stack-subcard">
                                                <div class="stack-panel-head">
                                                    <strong>{ format!("{heading} · {}", short_id(&det.run.id)) }</strong>
                                                    <span class={classes!("stack-pill", status_tone(&det.run.status))}>{ &det.run.status }</span>
                                                </div>
                                                <p class="mono-meta">
                                                    { format!(
                                                        "effective_model={} · candidate_revision={} · configuration_digest={}",
                                                        eff_model,
                                                        cand_rev.as_deref().unwrap_or("base"),
                                                        cfg_digest.as_deref().map(short_id).unwrap_or_else(|| "—".to_string())
                                                    ) }
                                                </p>
                                            </div>
                                        })
                                    }) }
                                </div>
                            }

                            if aligned_cases.is_empty() {
                                <p class="empty">{ lang.text("Select a baseline and/or candidate EvalRun above to inspect per-case outputs, Scenario diffs, variance, cost, and traces.", "在上方选择基线或候选运行以查看逐用例输出、Scenario 差异、方差、成本与追踪。") }</p>
                            } else {
                                <div class="stack-table-wrap">
                                    <table class="stack-table">
                                        <thead>
                                            <tr>
                                                <th>{ lang.text("Case", "用例") }</th>
                                                <th>{ lang.text("Input", "输入") }</th>
                                                <th>{ lang.text("Baseline Output / Status", "基线输出与状态") }</th>
                                                <th>{ lang.text("Candidate Output / Scenario Diff", "候选输出与 Scenario 差异") }</th>
                                                <th>{ lang.text("Latency / Cost / Trace", "延迟 / 成本 / 追踪") }</th>
                                            </tr>
                                        </thead>
                                        <tbody>
                                            { for aligned_cases.iter().map(|row| {
                                                let cid = row.case_id.clone();
                                                let inspect_run = active_inspect_run_id.clone();
                                                let trace_run_id = trace_run_id.clone();
                                                let trace_case_id = trace_case_id.clone();
                                                let trace_trial_index = trace_trial_index.clone();
                                                html! {
                                                    <tr key={row.case_id.clone()}>
                                                        <td>
                                                            <strong>{ short_id(&row.case_id) }</strong>
                                                            <div class="mono-meta">{ &row.kind }</div>
                                                        </td>
                                                        <td>
                                                            <pre class="mini-code">{ compact_json(&row.input).chars().take(180).collect::<String>() }</pre>
                                                        </td>
                                                        <td>{ render_case_cell(row.baseline.as_ref(), lang) }</td>
                                                        <td>{ render_case_cell(row.candidate.as_ref(), lang) }</td>
                                                        <td>
                                                            { if let Some(c) = row.candidate.as_ref().or(row.baseline.as_ref()) {
                                                                html! {
                                                                    <div class="stack-vertical-gap">
                                                                        <small class="mono-meta">
                                                                            { format!("{}ms · {} · {} trials", c.latency_ms.unwrap_or(0), format_usd(c.estimated_cost_usd), c.trials.len().max(1)) }
                                                                        </small>
                                                                        <button
                                                                            type="button"
                                                                            class="secondary stack-mini-btn"
                                                                            onclick={move |_| {
                                                                                trace_trial_index.set(None);
                                                                                trace_case_id.set(cid.clone());
                                                                                trace_run_id.set(inspect_run.clone());
                                                                            }}
                                                                        >
                                                                            { lang.text("Inspect Trace", "查看 Trace") }
                                                                        </button>
                                                                    </div>
                                                                }
                                                            } else { Html::default() } }
                                                        </td>
                                                    </tr>
                                                }
                                            }) }
                                        </tbody>
                                    </table>
                                </div>
                            }
                        </Panel>

                        // LLM Trace Viewer Drawer / Panel
                        if !trace_run_id.is_empty() {
                            <section class="panel trace-viewer-drawer" aria-label={lang.text("LLM Trace Viewer", "LLM Trace 查看器")}>
                                <header class="stack-panel-head">
                                    <div>
                                        <h2>{ format!("{} · {}", lang.text("LLM Trace Viewer", "LLM 追踪查看器"), short_id(&trace_run_id)) }</h2>
                                        <p class="mono-meta">{ (*trace_notice).clone() }</p>
                                    </div>
                                    <div class="stack-actions-row">
                                        <label class="stack-inline-select">
                                            <span>{ lang.text("Trial # (1-based, blank = all)", "试验序号（从 1 开始，留空=全部）") }</span>
                                            <input
                                                value={trace_trial_index.map(|v| v.to_string()).unwrap_or_default()}
                                                placeholder="all"
                                                oninput={{
                                                    let trace_trial_index = trace_trial_index.clone();
                                                    Callback::from(move |e: InputEvent| {
                                                        let raw = e.target_unchecked_into::<HtmlInputElement>().value();
                                                        let trimmed = raw.trim();
                                                        if trimmed.is_empty() {
                                                            trace_trial_index.set(None);
                                                        } else if let Ok(v) = trimmed.parse::<i32>() {
                                                            trace_trial_index.set(Some(v.max(1)));
                                                        }
                                                    })
                                                }}
                                            />
                                        </label>
                                        <button
                                            type="button"
                                            class="secondary"
                                            onclick={{
                                                let trace_run_id = trace_run_id.clone();
                                                Callback::from(move |_| trace_run_id.set(String::new()))
                                            }}
                                        >
                                            { lang.text("Close Trace Drawer", "关闭追踪面板") }
                                        </button>
                                    </div>
                                </header>

                                if let Some(traces) = trace_response.as_ref() {
                                    if traces.case_traces.is_empty() {
                                        <p class="empty">{ lang.text("No trace entries returned for this filter.", "当前筛选条件下无追踪记录。") }</p>
                                    } else {
                                        <div class="stack-vertical-gap">
                                            { for traces.case_traces.iter().map(|ct| html! {
                                                <article class="stack-subcard" key={format!("{}-{}", ct.case_id, ct.trial_index)}>
                                                    <div class="stack-panel-head">
                                                        <strong>{ format!("Case {} · Trial #{} ({})", short_id(&ct.case_id), ct.trial_index, ct.kind) }</strong>
                                                        <span class={classes!("stack-pill", if ct.blocked { "warn" } else if ct.passed { "good" } else { "bad" })}>
                                                            { if ct.blocked {
                                                                ct.blocked_reason.as_deref().unwrap_or("blocked")
                                                            } else if ct.passed { "passed" } else { "failed" } }
                                                        </span>
                                                    </div>
                                                    <p class="mono-meta">
                                                        { format!("score={} · latency={}ms · tokens={} · cost={}",
                                                            format_pct(ct.score),
                                                            ct.latency_ms.unwrap_or(0),
                                                            ct.total_tokens.unwrap_or(0),
                                                            format_usd(ct.estimated_cost_usd)
                                                        ) }
                                                        { for ct.foundry_receipt_digest.iter().map(|d| format!(" · receipt {}", short_id(d))) }
                                                    </p>
                                                    <ol class="trace-step-list">
                                                        { for ct.steps.iter().map(|step| html! {
                                                            <li key={format!("{}-{}", step.step_index, step.turn)}>
                                                                <details>
                                                                    <summary>
                                                                        <span class="mono-tag">{ format!("T{}·S{}", step.turn, step.step_index) }</span>
                                                                        <span class="stack-pill info">{ &step.step_type }</span>
                                                                        <strong>{ &step.name }</strong>
                                                                        <span class={classes!("stack-pill", status_tone(&step.status))}>{ &step.status }</span>
                                                                        if let Some(ms) = step.latency_ms {
                                                                            <span class="mono-meta">{ format!("{ms}ms") }</span>
                                                                        }
                                                                    </summary>
                                                                    <JsonPreview value={json!({ "input": step.input, "output": step.output, "metadata": step.metadata })} />
                                                                </details>
                                                            </li>
                                                        }) }
                                                    </ol>
                                                    if let Some(packet) = &ct.context_packet {
                                                        <details class="stack-collapsible">
                                                            <summary>{ lang.text("ContextPacket Snapshot", "上下文包快照") }</summary>
                                                            <JsonPreview value={packet.clone()} />
                                                        </details>
                                                    }
                                                    if let Some(diff) = &ct.scenario_diff {
                                                        <details class="stack-collapsible">
                                                            <summary>{ lang.text("Foundry Scenario Diff", "Foundry Scenario 差异") }</summary>
                                                            <JsonPreview value={diff.clone()} />
                                                        </details>
                                                    }
                                                    if let Some(judge) = &ct.judge_verdict {
                                                        <details open=true class="stack-collapsible">
                                                            <summary>{ lang.text("Judge Verdict & Rationale", "评审裁决与理由") }</summary>
                                                            <JsonPreview value={judge.clone()} />
                                                        </details>
                                                    }
                                                </article>
                                            }) }
                                        </div>
                                    }
                                }
                            </section>
                        }

                        // Metrics History Trends
                        <Panel title={lang.text("Metrics History Trends", "历史指标趋势")}>
                            <div class="stack-form-grid">
                                <label>
                                    <span>{ lang.text("Filter execution mode", "按执行模式筛选") }</span>
                                    <select
                                        value={(*history_filter_mode).clone()}
                                        onchange={{
                                            let history_filter_mode = history_filter_mode.clone();
                                            Callback::from(move |e: Event| history_filter_mode.set(e.target_unchecked_into::<HtmlSelectElement>().value()))
                                        }}
                                    >
                                        <option value="">{ lang.text("All modes", "全部模式") }</option>
                                        <option value="trajectory_replay">{ "trajectory_replay" }</option>
                                        <option value="live_replay">{ "live_replay" }</option>
                                        <option value="foundry_trial">{ "foundry_trial" }</option>
                                    </select>
                                </label>
                                <label>
                                    <span>{ lang.text("Filter model", "按模型筛选") }</span>
                                    <input
                                        value={(*history_filter_model).clone()}
                                        placeholder="deepseek-flash / deepseek-chat"
                                        oninput={{
                                            let history_filter_model = history_filter_model.clone();
                                            Callback::from(move |e: InputEvent| history_filter_model.set(e.target_unchecked_into::<HtmlInputElement>().value()))
                                        }}
                                    />
                                </label>
                            </div>

                            if let Some(hist) = metrics_history.as_ref() {
                                <KeyMetrics values={vec![
                                    (lang.text("Historical runs", "历史运行数").to_string(), hist.total_runs.to_string()),
                                    (lang.text("Latest score", "最新得分").to_string(), format_pct(hist.latest_score)),
                                    (lang.text("Best score", "最高得分").to_string(), format_pct(hist.best_score)),
                                    (lang.text("Trend delta", "趋势变化").to_string(), hist.score_trend_delta.map(format_delta_pct).unwrap_or_else(|| "—".to_string())),
                                    (lang.text("Distinct models", "涉及模型数").to_string(), hist.distinct_models.len().to_string()),
                                ]} />
                                if hist.points.is_empty() {
                                    <p class="empty">{ lang.text("No historical eval points yet.", "暂无历史评测趋势点。") }</p>
                                } else {
                                    <div class="history-trend-bars">
                                        { for hist.points.iter().take(20).map(|pt| {
                                            let pct = pt.score.unwrap_or(0.0).clamp(0.0, 1.0) * 100.0;
                                            html! {
                                                <div class="trend-bar-col" key={pt.eval_run_id.clone()} title={format!("{} · {} · {:.1}% · {}", pt.model, pt.execution_mode, pct, pt.created_at)}>
                                                    <span class="trend-bar-val">{ format!("{pct:.0}%") }</span>
                                                    <div class="trend-bar-track">
                                                        <i class={classes!("trend-bar-fill", status_tone(&pt.status))} style={format!("height: {:.1}%;", pct.max(6.0))}></i>
                                                    </div>
                                                    <small>{ short_id(&pt.eval_run_id) }</small>
                                                </div>
                                            }
                                        }) }
                                    </div>
                                }
                            } else {
                                <p class="empty">{ lang.text("Select a dataset to load historical eval metrics.", "请选择数据集加载历史指标。") }</p>
                            }
                        </Panel>
                    </div>
                },
            } }
        </div>
    }
}

fn render_candidate_editor(
    title: &'static str,
    target_kind: &str,
    candidate: UseStateHandle<EvalCandidateDraft>,
    data: &ConsoleData,
    lang: UiLang,
) -> Html {
    html! {
        <Panel title={title}>
            <div class="stack-form-grid">
                <label>
                    <span>{ lang.text("Label", "标签") }</span>
                    <input
                        value={candidate.label.clone()}
                        oninput={{
                            let candidate = candidate.clone();
                            Callback::from(move |e: InputEvent| {
                                let mut next = (*candidate).clone();
                                next.label = e.target_unchecked_into::<HtmlInputElement>().value();
                                candidate.set(next);
                            })
                        }}
                    />
                </label>

                if target_kind == "agent_version" {
                    <label>
                        <span>{ lang.text("Agent (required)", "智能体（必填）") }</span>
                        <select
                            value={candidate.agent_id.clone()}
                            onchange={{
                                let candidate = candidate.clone();
                                Callback::from(move |e: Event| {
                                    let mut next = (*candidate).clone();
                                    next.agent_id = e.target_unchecked_into::<HtmlSelectElement>().value();
                                    candidate.set(next);
                                })
                            }}
                        >
                            <option value="">{ lang.text("Select managed agent…", "选择托管智能体…") }</option>
                            { for data.agents.data.iter().map(|agent| html! {
                                <option value={agent.id.clone()} selected={candidate.agent_id == agent.id}>
                                    { format!("{} ({})", agent.name, short_id(&agent.id)) }
                                </option>
                            }) }
                        </select>
                    </label>
                    <label>
                        <span>{ lang.text("Runtime Adapter (optional)", "运行时适配器（可选）") }</span>
                        <select
                            value={candidate.runtime_adapter.clone()}
                            onchange={{
                                let candidate = candidate.clone();
                                Callback::from(move |e: Event| {
                                    let mut next = (*candidate).clone();
                                    next.runtime_adapter = e.target_unchecked_into::<HtmlSelectElement>().value();
                                    candidate.set(next);
                                })
                            }}
                        >
                            <option value="">{ lang.text("Default", "默认") }</option>
                            { for data.runtime_adapters.data.iter().map(|a| html! {
                                <option value={a.name.clone()} selected={candidate.runtime_adapter == a.name}>{ &a.name }</option>
                            }) }
                        </select>
                    </label>
                    <label>
                        <span>{ lang.text("Foundry MCP Server ID (optional)", "Foundry MCP 服务器 ID（可选）") }</span>
                        <input
                            value={candidate.mcp_server_id.clone()}
                            placeholder="optional UUID"
                            oninput={{
                                let candidate = candidate.clone();
                                Callback::from(move |e: InputEvent| {
                                    let mut next = (*candidate).clone();
                                    next.mcp_server_id = e.target_unchecked_into::<HtmlInputElement>().value();
                                    candidate.set(next);
                                })
                            }}
                        />
                    </label>
                }

                if target_kind == "foundry_workflow_revision" {
                    <label>
                        <span>{ lang.text("Foundry MCP Server ID", "Foundry MCP 服务器 ID") }</span>
                        <input
                            value={candidate.mcp_server_id.clone()}
                            placeholder="Foundry MCP UUID"
                            oninput={{
                                let candidate = candidate.clone();
                                Callback::from(move |e: InputEvent| {
                                    let mut next = (*candidate).clone();
                                    next.mcp_server_id = e.target_unchecked_into::<HtmlInputElement>().value();
                                    candidate.set(next);
                                })
                            }}
                        />
                    </label>
                    <label>
                        <span>{ lang.text("Workflow ID / Base Rev", "工作流 ID / 基线版本") }</span>
                        <div class="stack-two-col">
                            <input
                                value={candidate.workflow_id.clone()}
                                placeholder="workflow_id (required)"
                                oninput={{
                                    let candidate = candidate.clone();
                                    Callback::from(move |e: InputEvent| {
                                        let mut next = (*candidate).clone();
                                        next.workflow_id = e.target_unchecked_into::<HtmlInputElement>().value();
                                        candidate.set(next);
                                    })
                                }}
                            />
                            <input
                                value={candidate.base_revision.clone()}
                                placeholder="base_revision"
                                oninput={{
                                    let candidate = candidate.clone();
                                    Callback::from(move |e: InputEvent| {
                                        let mut next = (*candidate).clone();
                                        next.base_revision = e.target_unchecked_into::<HtmlInputElement>().value();
                                        candidate.set(next);
                                    })
                                }}
                            />
                        </div>
                    </label>
                    <label>
                        <span>{ lang.text("Candidate Rev / Expected Config Digest (optional)", "候选版本号 / 预期配置摘要（可选）") }</span>
                        <div class="stack-two-col">
                            <input
                                value={candidate.candidate_revision.clone()}
                                placeholder="candidate_revision (staged)"
                                oninput={{
                                    let candidate = candidate.clone();
                                    Callback::from(move |e: InputEvent| {
                                        let mut next = (*candidate).clone();
                                        next.candidate_revision = e.target_unchecked_into::<HtmlInputElement>().value();
                                        candidate.set(next);
                                    })
                                }}
                            />
                            <input
                                value={candidate.expected_configuration_digest.clone()}
                                placeholder="expected_configuration_digest"
                                oninput={{
                                    let candidate = candidate.clone();
                                    Callback::from(move |e: InputEvent| {
                                        let mut next = (*candidate).clone();
                                        next.expected_configuration_digest = e.target_unchecked_into::<HtmlInputElement>().value();
                                        candidate.set(next);
                                    })
                                }}
                            />
                        </div>
                    </label>
                    <label>
                        <span>{ lang.text("Nested target_ref.llm.model (Provider / Name)", "嵌套 llm.model（提供商 / 模型名，留空即评测基线）") }</span>
                        <div class="stack-two-col">
                            <input
                                value={candidate.provider.clone()}
                                placeholder="provider (e.g. deepseek)"
                                oninput={{
                                    let candidate = candidate.clone();
                                    Callback::from(move |e: InputEvent| {
                                        let mut next = (*candidate).clone();
                                        next.provider = e.target_unchecked_into::<HtmlInputElement>().value();
                                        candidate.set(next);
                                    })
                                }}
                            />
                            <input
                                value={candidate.model.clone()}
                                placeholder="model name (e.g. deepseek-flash)"
                                oninput={{
                                    let candidate = candidate.clone();
                                    Callback::from(move |e: InputEvent| {
                                        let mut next = (*candidate).clone();
                                        next.model = e.target_unchecked_into::<HtmlInputElement>().value();
                                        candidate.set(next);
                                    })
                                }}
                            />
                        </div>
                    </label>
                    <label>
                        <span>{ lang.text("Nested llm.systemPrompt / llm.noToolReminder", "嵌套 llm.systemPrompt / llm.noToolReminder") }</span>
                        <div class="stack-two-col">
                            <input
                                value={candidate.system_prompt.clone()}
                                placeholder="llm.systemPrompt (optional)"
                                oninput={{
                                    let candidate = candidate.clone();
                                    Callback::from(move |e: InputEvent| {
                                        let mut next = (*candidate).clone();
                                        next.system_prompt = e.target_unchecked_into::<HtmlInputElement>().value();
                                        candidate.set(next);
                                    })
                                }}
                            />
                            <input
                                value={candidate.no_tool_reminder.clone()}
                                placeholder="llm.noToolReminder (optional)"
                                oninput={{
                                    let candidate = candidate.clone();
                                    Callback::from(move |e: InputEvent| {
                                        let mut next = (*candidate).clone();
                                        next.no_tool_reminder = e.target_unchecked_into::<HtmlInputElement>().value();
                                        candidate.set(next);
                                    })
                                }}
                            />
                        </div>
                    </label>
                    <label class="stack-span-full">
                        <span>{ lang.text("Workflow Step Goal Override (target_ref.goal)", "工作流步骤目标覆盖（target_ref.goal，可选）") }</span>
                        <input
                            value={candidate.goal.clone()}
                            placeholder="optional step goal override"
                            oninput={{
                                let candidate = candidate.clone();
                                Callback::from(move |e: InputEvent| {
                                    let mut next = (*candidate).clone();
                                    next.goal = e.target_unchecked_into::<HtmlInputElement>().value();
                                    candidate.set(next);
                                })
                            }}
                        />
                    </label>
                }

                if target_kind == "foundry_function" {
                    <label>
                        <span>{ lang.text("Foundry MCP Server ID", "Foundry MCP 服务器 ID") }</span>
                        <input
                            value={candidate.mcp_server_id.clone()}
                            placeholder="Foundry MCP UUID"
                            oninput={{
                                let candidate = candidate.clone();
                                Callback::from(move |e: InputEvent| {
                                    let mut next = (*candidate).clone();
                                    next.mcp_server_id = e.target_unchecked_into::<HtmlInputElement>().value();
                                    candidate.set(next);
                                })
                            }}
                        />
                    </label>
                    <label>
                        <span>{ lang.text("Function Name / Base Rev", "函数名 / 基线版本") }</span>
                        <div class="stack-two-col">
                            <input
                                value={candidate.function_name.clone()}
                                placeholder="function_name (required)"
                                oninput={{
                                    let candidate = candidate.clone();
                                    Callback::from(move |e: InputEvent| {
                                        let mut next = (*candidate).clone();
                                        next.function_name = e.target_unchecked_into::<HtmlInputElement>().value();
                                        candidate.set(next);
                                    })
                                }}
                            />
                            <input
                                value={candidate.base_revision.clone()}
                                placeholder="optional base_revision"
                                oninput={{
                                    let candidate = candidate.clone();
                                    Callback::from(move |e: InputEvent| {
                                        let mut next = (*candidate).clone();
                                        next.base_revision = e.target_unchecked_into::<HtmlInputElement>().value();
                                        candidate.set(next);
                                    })
                                }}
                            />
                        </div>
                    </label>
                }

                if target_kind == "model_config" {
                    <label>
                        <span>{ lang.text("Provider / Model", "模型提供商 / 模型") }</span>
                        <div class="stack-two-col">
                            <input
                                value={candidate.provider.clone()}
                                placeholder="deepseek"
                                oninput={{
                                    let candidate = candidate.clone();
                                    Callback::from(move |e: InputEvent| {
                                        let mut next = (*candidate).clone();
                                        next.provider = e.target_unchecked_into::<HtmlInputElement>().value();
                                        candidate.set(next);
                                    })
                                }}
                            />
                            <input
                                value={candidate.model.clone()}
                                placeholder="deepseek-flash (required)"
                                oninput={{
                                    let candidate = candidate.clone();
                                    Callback::from(move |e: InputEvent| {
                                        let mut next = (*candidate).clone();
                                        next.model = e.target_unchecked_into::<HtmlInputElement>().value();
                                        candidate.set(next);
                                    })
                                }}
                            />
                        </div>
                    </label>
                    <label class="stack-span-full">
                        <span>{ lang.text("System Prompt Override", "系统提示词覆盖") }</span>
                        <input
                            value={candidate.system_prompt.clone()}
                            placeholder="optional system_prompt"
                            oninput={{
                                let candidate = candidate.clone();
                                Callback::from(move |e: InputEvent| {
                                    let mut next = (*candidate).clone();
                                    next.system_prompt = e.target_unchecked_into::<HtmlInputElement>().value();
                                    candidate.set(next);
                                })
                            }}
                        />
                    </label>
                }
            </div>
        </Panel>
    }
}

fn render_case_cell(case: Option<&EvalRunCaseDetailInfo>, lang: UiLang) -> Html {
    let Some(c) = case else {
        return html! { <span class="mono-meta">{ "—" }</span> };
    };
    let eff_model = extract_case_effective_model(c);
    let cfg_digest = extract_case_configuration_digest(c);
    html! {
        <div class="stack-vertical-gap">
            <div class="stack-actions-row">
                <StatusLogo status={if c.blocked { "blocked".to_string() } else if c.passed { "completed".to_string() } else { "failed".to_string() }} />
                <strong>{ format_pct(c.score) }</strong>
                if c.blocked {
                    <span class="stack-pill warn">{ c.blocked_reason.as_deref().unwrap_or("blocked") }</span>
                }
            </div>
            if eff_model.is_some() || cfg_digest.is_some() {
                <small class="mono-meta">
                    { format!(
                        "{}{}",
                        eff_model.as_deref().map(|m| format!("model={m}")).unwrap_or_default(),
                        cfg_digest.as_deref().map(|d| format!("{}cfg={}", if eff_model.is_some() { " · " } else { "" }, short_id(d))).unwrap_or_default()
                    ) }
                </small>
            }
            <pre class="mini-code">{ compact_json(&c.output).chars().take(180).collect::<String>() }</pre>
            if let Some(rationale) = &c.judge_rationale {
                <small class="mono-meta">{ format!("{}: {}", lang.text("Judge", "评审"), rationale.chars().take(120).collect::<String>()) }</small>
            }
            if let Some(diff) = &c.scenario_diff {
                <details class="stack-collapsible">
                    <summary>{ lang.text("Scenario diff", "Scenario 差异") }</summary>
                    <JsonPreview value={diff.clone()} />
                </details>
            }
        </div>
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn eval_url_and_payload_builders_match_backend_contracts() {
        assert_eq!(
            build_traces_path("run-1", Some("case/a"), Some(2)),
            "/api/eval/runs/run-1/traces?case_id=case%2Fa&trial_index=2"
        );
        assert_eq!(
            build_export_path("run-1", "csv"),
            "/api/eval/runs/run-1/export?format=csv"
        );
        assert_eq!(
            build_export_path("run-1", "other"),
            "/api/eval/runs/run-1/export?format=json"
        );
        assert_eq!(
            build_metrics_history_path(
                "ds-1",
                "foundry_workflow_revision",
                "foundry_trial",
                "deepseek-flash",
                250
            ),
            "/api/eval/datasets/ds-1/metrics-history?limit=200&target_kind=foundry_workflow_revision&execution_mode=foundry_trial&model=deepseek-flash"
        );

        let mut cand = EvalCandidateDraft::default();
        assert!(
            build_candidate_run_payload(
                &cand,
                "agent_version",
                "live_replay",
                3,
                Some(2.0),
                Some(20),
                Some(10000),
                Some(30),
                false,
                ""
            )
            .is_err()
        );
        cand.workflow_id = "wf-1".into();
        cand.base_revision = "4".into();
        let foundry_payload = build_candidate_run_payload(
            &cand,
            "foundry_workflow_revision",
            "foundry_trial",
            3,
            Some(5.0),
            Some(50),
            Some(25000),
            Some(45),
            true,
            "governed-deepseek",
        )
        .unwrap();
        assert_eq!(foundry_payload["target_kind"], "foundry_workflow_revision");
        assert_eq!(foundry_payload["execution_mode"], "foundry_trial");
        assert_eq!(foundry_payload["trials_per_case"], 3);
        assert_eq!(foundry_payload["target_ref"]["workflow_id"], "wf-1");
        assert!(foundry_payload["target_ref"].get("provider").is_none());
        assert!(foundry_payload["target_ref"].get("model").is_none());
        assert!(foundry_payload["target_ref"].get("system_prompt").is_none());
        assert!(foundry_payload["target_ref"].get("llm").is_none());
        assert_eq!(foundry_payload["use_judge"], true);
        assert_eq!(foundry_payload["judge_profile"], "governed-deepseek");

        let mut override_cand = cand.clone();
        override_cand.provider = "deepseek".into();
        override_cand.model = "deepseek-flash".into();
        override_cand.system_prompt = "Be concise and grounded.".into();
        override_cand.no_tool_reminder = "Use read-only tools.".into();
        override_cand.goal = "Draft concise reply".into();
        let override_payload = build_candidate_run_payload(
            &override_cand,
            "foundry_workflow_revision",
            "foundry_trial",
            2,
            Some(5.0),
            None,
            None,
            None,
            false,
            "",
        )
        .unwrap();
        let tr = &override_payload["target_ref"];
        assert!(tr.get("provider").is_none());
        assert!(tr.get("model").is_none());
        assert!(tr.get("system_prompt").is_none());
        assert_eq!(tr["llm"]["model"]["provider"], "deepseek");
        assert_eq!(tr["llm"]["model"]["name"], "deepseek-flash");
        assert_eq!(tr["llm"]["systemPrompt"], "Be concise and grounded.");
        assert_eq!(tr["llm"]["noToolReminder"], "Use read-only tools.");
        assert_eq!(tr["goal"], "Draft concise reply");

        // Immutable staged candidate_revision with expected digest (no inline overrides)
        let mut staged_cand = cand.clone();
        staged_cand.candidate_revision = "7".into();
        staged_cand.expected_configuration_digest = "sha256:cfg777".into();
        let staged_payload = build_candidate_run_payload(
            &staged_cand,
            "foundry_workflow_revision",
            "foundry_trial",
            2,
            Some(5.0),
            None,
            None,
            None,
            false,
            "",
        )
        .unwrap();
        assert_eq!(staged_payload["target_ref"]["candidate_revision"], "7");
        assert_eq!(
            staged_payload["target_ref"]["expected_configuration_digest"],
            "sha256:cfg777"
        );
        assert!(staged_payload["target_ref"].get("llm").is_none());

        // Combining immutable candidate_revision with inline llm/goal fails closed (matches Foundry #161)
        let mut conflicting_cand = override_cand.clone();
        conflicting_cand.candidate_revision = "7".into();
        assert!(
            build_candidate_run_payload(
                &conflicting_cand,
                "foundry_workflow_revision",
                "foundry_trial",
                1,
                None,
                None,
                None,
                None,
                false,
                ""
            )
            .is_err()
        );

        // Provider without model fails closed for foundry_workflow_revision
        let mut bad_cand = cand.clone();
        bad_cand.provider = "deepseek".into();
        bad_cand.model.clear();
        assert!(
            build_candidate_run_payload(
                &bad_cand,
                "foundry_workflow_revision",
                "foundry_trial",
                1,
                None,
                None,
                None,
                None,
                false,
                ""
            )
            .is_err()
        );

        // Results identity helpers extract effective_model, configuration_digest, candidate_revision
        let case = EvalRunCaseDetailInfo {
            case_id: "c-1".into(),
            details: json!({
                "effective_model": {"provider": "deepseek", "name": "deepseek-flash"},
                "configuration_digest": "sha256:abcdef123456"
            }),
            ..Default::default()
        };
        assert_eq!(
            extract_case_effective_model(&case).as_deref(),
            Some("deepseek/deepseek-flash")
        );
        assert_eq!(
            extract_case_configuration_digest(&case).as_deref(),
            Some("sha256:abcdef123456")
        );
        let run_detail = EvalRunDetailInfo {
            target_ref: json!({"workflow_id": "wf-1", "candidate_revision": 7}),
            cases: vec![case],
            ..Default::default()
        };
        assert_eq!(
            extract_run_effective_model(&run_detail).as_deref(),
            Some("deepseek/deepseek-flash")
        );
        assert_eq!(
            extract_run_configuration_digest(&run_detail).as_deref(),
            Some("sha256:abcdef123456")
        );
        assert_eq!(
            extract_run_candidate_revision(None, &run_detail.target_ref, &run_detail.run.details)
                .as_deref(),
            Some("7")
        );

        // #174 parity: Foundry abafb83 / eval_foundry_trial.rs config_digest + nested details.foundry_trial.receipts[0]
        let foundry_case: EvalRunCaseDetailInfo = serde_json::from_value(json!({
            "case_id": "c-foundry",
            "details": {
                "configuration_digest": null,
                "config_digest": "sha256:jcs_case_999"
            }
        }))
        .unwrap();
        assert_eq!(
            extract_case_configuration_digest(&foundry_case).as_deref(),
            Some("sha256:jcs_case_999")
        );

        let foundry_run: EvalRunInfo = serde_json::from_value(json!({
            "id": "run-foundry-1",
            "details": {
                "foundry_trial": {
                    "candidate_revision": 9,
                    "receipts": [
                        {
                            "candidate_revision": 9,
                            "candidate_config_digest": "sha256:cand_cfg_888",
                            "config_digest": "sha256:cfg_888",
                            "base_config_digest": "sha256:base_cfg_777"
                        }
                    ]
                }
            }
        }))
        .unwrap();
        let foundry_detail = EvalRunDetailInfo {
            run: foundry_run.clone(),
            ..Default::default()
        };
        assert_eq!(
            extract_run_configuration_digest(&foundry_detail).as_deref(),
            Some("sha256:cand_cfg_888")
        );
        assert_eq!(
            extract_run_candidate_revision(None, &Value::Null, &foundry_run.details).as_deref(),
            Some("9")
        );

        // Comparison matrix falls back to matched EvalRunInfo details["foundry_trial"] and target_ref
        let matrix_entry: EvalComparisonEntry = serde_json::from_value(json!({
            "eval_run_id": "run-foundry-1",
            "target_kind": "foundry_workflow_revision",
            "target_ref": { "workflow_id": "wf-1" }
        }))
        .unwrap();
        assert_eq!(
            extract_comparison_entry_configuration_digest(&matrix_entry, &[foundry_run.clone()])
                .as_deref(),
            Some("sha256:cand_cfg_888")
        );
        assert_eq!(
            extract_comparison_entry_candidate_revision(&matrix_entry, &[foundry_run]).as_deref(),
            Some("9")
        );

        // Serde config_digest / candidate_config_digest aliases in api.rs
        let alias_entry: EvalComparisonEntry = serde_json::from_value(json!({
            "eval_run_id": "run-alias",
            "config_digest": "sha256:alias_cfg"
        }))
        .unwrap();
        assert_eq!(
            alias_entry.configuration_digest.as_deref(),
            Some("sha256:alias_cfg")
        );
        let alias_ev: crate::api::EvolveFleetEvidenceInfo = serde_json::from_value(json!({
            "overall_passed": true,
            "candidate_config_digest": "sha256:ev_cand_cfg"
        }))
        .unwrap();
        assert_eq!(
            alias_ev.candidate_configuration_digest.as_deref(),
            Some("sha256:ev_cand_cfg")
        );
    }

    #[test]
    fn generate_cases_and_side_by_side_alignment_work_cleanly() {
        let gen_body = build_generate_cases_body(
            "foundry_object_set",
            "mcp-1",
            "ConsultationTask",
            "wf-1",
            "3",
            "10",
            "ontology_edits",
            "must preserve SLA",
            "judge-1",
            false,
        )
        .unwrap();
        assert_eq!(gen_body["source_kind"], "foundry_object_set");
        assert_eq!(gen_body["limit"], 10);
        assert_eq!(gen_body["persist"], false);
        assert!(
            build_generate_cases_body("bad_source", "", "", "", "", "10", "", "", "", false)
                .is_err()
        );

        let base = EvalRunDetailInfo {
            cases: vec![EvalRunCaseDetailInfo {
                case_id: "c-1".into(),
                kind: "ontology_edits".into(),
                passed: false,
                score: Some(0.5),
                ..Default::default()
            }],
            ..Default::default()
        };
        let cand = EvalRunDetailInfo {
            cases: vec![
                EvalRunCaseDetailInfo {
                    case_id: "c-1".into(),
                    kind: "ontology_edits".into(),
                    passed: true,
                    score: Some(1.0),
                    ..Default::default()
                },
                EvalRunCaseDetailInfo {
                    case_id: "c-2".into(),
                    kind: "ontology_edits".into(),
                    passed: true,
                    score: Some(1.0),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let aligned = align_side_by_side_cases(Some(&base), Some(&cand));
        assert_eq!(aligned.len(), 2);
        assert!(aligned[0].baseline.is_some() && aligned[0].candidate.is_some());
        assert!(aligned[1].baseline.is_none() && aligned[1].candidate.is_some());
        assert_eq!(format_delta_pct(0.125), "+12.5pp");
        assert_eq!(format_usd(Some(0.0125)), "$0.0125");
    }
}
