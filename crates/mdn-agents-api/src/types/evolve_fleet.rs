use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use crate::{
    AppError, EvolveAggregateMetrics, EvolveConstraints, FdeProposalRecord, ManagerAgentPlan,
    SessionThread,
};

pub(crate) const EVOLVE_FLEET_RUN_STATUSES: &[&str] = &[
    "created",
    "running",
    "proposal_ready",
    "completed_no_improvement",
    "budget_exhausted",
    "stale_base",
    "applied",
    "failed",
    "cancelled",
];

pub(crate) const EVOLVE_CANDIDATE_STAGE_STATUSES: &[&str] = &[
    "none",
    "draft_candidate",
    "staging_failed",
    "staged",
    "verified",
];

fn default_evolve_run_version() -> i64 {
    1
}

fn default_candidate_stage_status() -> String {
    "none".to_string()
}

pub(crate) const EVOLVE_FLEET_GOAL_KINDS: &[&str] = &[
    "migrate_model",
    "reduce_cost",
    "reduce_latency",
    "improve_eval_score",
    "custom",
];

pub(crate) const EVOLVE_FLEET_VALIDATION_KINDS: &[&str] = &["suite", "representative_cases"];

pub(crate) const EVOLVE_FLEET_SPECIALIST_ROLES: &[&str] = &[
    "analysis",
    "test_creation",
    "model_swapping",
    "prompt_engineering",
    "evaluation",
    "proposal_writing",
];

pub(crate) const EVOLVE_FLEET_NODE_ROLES: &[&str] = &[
    "orchestrator",
    "analysis",
    "test_creation",
    "model_swapping",
    "prompt_engineering",
    "evaluation",
    "proposal_writing",
];

pub(crate) const EVOLVE_FLEET_NODE_STATUSES: &[&str] = &[
    "pending",
    "running",
    "completed",
    "blocked",
    "failed",
    "skipped",
];

pub(crate) const EVOLVE_FLEET_ALLOWED_PROMPT_FIELDS: &[&str] = &["systemPrompt", "goal"];

pub(crate) const DEFAULT_EVOLVE_FLEET_MAX_ITERATIONS: i32 = 5;
pub(crate) const MAX_EVOLVE_FLEET_MAX_ITERATIONS: i32 = 20;
pub(crate) const DEFAULT_EVOLVE_FLEET_MAX_CASES: i32 = 10;
pub(crate) const MAX_EVOLVE_FLEET_MAX_CASES: i32 = 50;
pub(crate) const DEFAULT_EVOLVE_FLEET_MAX_SPEND_USD: f64 = 5.0;
pub(crate) const MAX_EVOLVE_FLEET_MAX_SPEND_USD: f64 = 1000.0;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct EvolveAllowedModel {
    pub(crate) provider: String,
    pub(crate) name: String,
}

impl EvolveAllowedModel {
    pub(crate) fn from_value(value: &Value) -> Result<Self, AppError> {
        if let Some(obj) = value.as_object() {
            let provider = obj
                .get("provider")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    AppError::bad_request("allowed model object requires non-empty string provider")
                })?;
            let name = obj
                .get("name")
                .or_else(|| obj.get("model"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    AppError::bad_request("allowed model object requires non-empty string name")
                })?;
            validate_bounded_fleet_token(provider, "model.provider", 128)?;
            validate_bounded_fleet_token(name, "model.name", 128)?;
            return Ok(Self {
                provider: provider.to_string(),
                name: name.to_string(),
            });
        }
        if let Some(raw) = value.as_str() {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                return Err(AppError::bad_request(
                    "allowed model string must not be empty",
                ));
            }
            if let Some((provider, name)) = trimmed.split_once('/') {
                let p = provider.trim();
                let n = name.trim();
                validate_bounded_fleet_token(p, "model.provider", 128)?;
                validate_bounded_fleet_token(n, "model.name", 128)?;
                return Ok(Self {
                    provider: p.to_string(),
                    name: n.to_string(),
                });
            }
            validate_bounded_fleet_token(trimmed, "model.name", 128)?;
            let lowered = trimmed.to_ascii_lowercase();
            let inferred_provider = if lowered.starts_with("deepseek") {
                "deepseek"
            } else if lowered.starts_with("claude") {
                "anthropic"
            } else if lowered.starts_with("gemini") {
                "google"
            } else if lowered.starts_with("gpt-")
                || lowered.starts_with("o1")
                || lowered.starts_with("o3")
                || lowered.starts_with("o4")
            {
                "openai"
            } else {
                return Err(AppError::bad_request(format!(
                    "ambiguous bare model '{trimmed}'; specify 'provider/name' or {{ provider, name }}"
                )));
            };
            return Ok(Self {
                provider: inferred_provider.to_string(),
                name: trimmed.to_string(),
            });
        }
        Err(AppError::bad_request(
            "allowed model entry must be { provider, name } or a 'provider/name' string",
        ))
    }

    pub(crate) fn canonical_key(&self) -> String {
        format!(
            "{}/{}",
            self.provider.trim().to_ascii_lowercase(),
            self.name.trim().to_ascii_lowercase()
        )
    }
}

pub(crate) fn validate_bounded_fleet_token(
    raw: &str,
    label: &str,
    max_len: usize,
) -> Result<String, AppError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > max_len || trimmed.chars().any(|ch| ch.is_control()) {
        return Err(AppError::bad_request(format!(
            "{label} must be a non-empty string up to {max_len} characters without control characters"
        )));
    }
    Ok(trimmed.to_string())
}

pub(crate) fn parse_revision_value(value: &Value, label: &str) -> Result<String, AppError> {
    if let Some(n) = value.as_u64() {
        if n == 0 {
            return Err(AppError::bad_request(format!(
                "{label} must be a positive integer or non-empty string"
            )));
        }
        return Ok(n.to_string());
    }
    if let Some(s) = value.as_str() {
        return validate_bounded_fleet_token(s, label, 128);
    }
    Err(AppError::bad_request(format!(
        "{label} must be a positive integer or non-empty string"
    )))
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct EvolveFleetTarget {
    pub(crate) mcp_server_id: Uuid,
    pub(crate) workflow_id: String,
    pub(crate) base_revision: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) step_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) target_ontology: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct EvolveFleetTargetInput {
    pub(crate) mcp_server_id: Uuid,
    #[serde(alias = "workflowId")]
    pub(crate) workflow_id: String,
    #[serde(alias = "baseRevision")]
    pub(crate) base_revision: Value,
    #[serde(default, alias = "stepId")]
    pub(crate) step_id: Option<String>,
    #[serde(default, alias = "targetOntology", alias = "ontology")]
    pub(crate) target_ontology: Option<String>,
}

impl EvolveFleetTargetInput {
    pub(crate) fn validate(self) -> Result<EvolveFleetTarget, AppError> {
        let workflow_id =
            validate_bounded_fleet_token(&self.workflow_id, "target.workflow_id", 128)?;
        let base_revision = parse_revision_value(&self.base_revision, "target.base_revision")?;
        let step_id = self
            .step_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| validate_bounded_fleet_token(s, "target.step_id", 128))
            .transpose()?;
        let target_ontology = self
            .target_ontology
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| crate::validate_ontology_scope_filter(s, "target.target_ontology"))
            .transpose()?;
        Ok(EvolveFleetTarget {
            mcp_server_id: self.mcp_server_id,
            workflow_id,
            base_revision,
            step_id,
            target_ontology,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct EvolveFleetGoal {
    pub(crate) kind: String,
    pub(crate) text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) target_model: Option<EvolveAllowedModel>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct EvolveFleetGoalInput {
    pub(crate) kind: String,
    #[serde(default)]
    pub(crate) text: String,
    #[serde(default, alias = "targetModel")]
    pub(crate) target_model: Option<Value>,
}

impl EvolveFleetGoalInput {
    pub(crate) fn validate(self) -> Result<EvolveFleetGoal, AppError> {
        let kind = self.kind.trim().to_ascii_lowercase();
        if !EVOLVE_FLEET_GOAL_KINDS.contains(&kind.as_str()) {
            return Err(AppError::bad_request(format!(
                "goal.kind must be one of: {}",
                EVOLVE_FLEET_GOAL_KINDS.join(", ")
            )));
        }
        let trimmed_text = self.text.trim();
        let text = if trimmed_text.is_empty() {
            match kind.as_str() {
                "migrate_model" => "Migrate workflow cognitive step to target cleared model without regressing quality".to_string(),
                "reduce_cost" => "Reduce per-execution cost while preserving validation and safety quality".to_string(),
                "reduce_latency" => "Reduce median execution latency while preserving validation and safety quality".to_string(),
                "improve_eval_score" => "Maximize validation and rubric evaluation quality".to_string(),
                _ => {
                    return Err(AppError::bad_request(
                        "goal.text is required when goal.kind is 'custom'",
                    ));
                }
            }
        } else {
            if trimmed_text.len() > 2000
                || trimmed_text
                    .chars()
                    .any(|ch| ch.is_control() && !matches!(ch, '\n' | '\r' | '\t'))
            {
                return Err(AppError::bad_request(
                    "goal.text must be at most 2000 characters without control characters",
                ));
            }
            trimmed_text.to_string()
        };
        let target_model = self
            .target_model
            .as_ref()
            .filter(|v| !v.is_null())
            .map(EvolveAllowedModel::from_value)
            .transpose()?;
        Ok(EvolveFleetGoal {
            kind,
            text,
            target_model,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct EvolveFleetValidation {
    pub(crate) kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) dataset_id: Option<Uuid>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) object_set: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) count: Option<i32>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct EvolveFleetValidationInput {
    pub(crate) kind: String,
    #[serde(default, alias = "datasetId")]
    pub(crate) dataset_id: Option<Uuid>,
    #[serde(default, alias = "objectSet")]
    pub(crate) object_set: Option<String>,
    #[serde(default)]
    pub(crate) count: Option<i32>,
}

impl EvolveFleetValidationInput {
    pub(crate) fn validate(self, max_cases: i32) -> Result<EvolveFleetValidation, AppError> {
        let kind = self.kind.trim().to_ascii_lowercase();
        if !EVOLVE_FLEET_VALIDATION_KINDS.contains(&kind.as_str()) {
            return Err(AppError::bad_request(format!(
                "validation.kind must be one of: {}",
                EVOLVE_FLEET_VALIDATION_KINDS.join(", ")
            )));
        }
        let object_set = self
            .object_set
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| validate_bounded_fleet_token(s, "validation.object_set", 256))
            .transpose()?;
        let count = match kind.as_str() {
            "suite" => {
                if self.dataset_id.is_none() {
                    return Err(AppError::bad_request(
                        "validation.dataset_id is required when validation.kind is 'suite'",
                    ));
                }
                match self.count {
                    Some(raw) => {
                        if !(1..=MAX_EVOLVE_FLEET_MAX_CASES).contains(&raw) {
                            return Err(AppError::bad_request(format!(
                                "validation.count must be between 1 and {MAX_EVOLVE_FLEET_MAX_CASES}"
                            )));
                        }
                        Some(raw.min(max_cases))
                    }
                    None => None,
                }
            }
            "representative_cases" => {
                if self.dataset_id.is_some() {
                    return Err(AppError::bad_request(
                        "validation.dataset_id is only allowed when validation.kind is 'suite'",
                    ));
                }
                let raw = self.count.unwrap_or(DEFAULT_EVOLVE_FLEET_MAX_CASES);
                if !(1..=MAX_EVOLVE_FLEET_MAX_CASES).contains(&raw) {
                    return Err(AppError::bad_request(format!(
                        "validation.count must be between 1 and {MAX_EVOLVE_FLEET_MAX_CASES}"
                    )));
                }
                Some(raw.min(max_cases))
            }
            _ => unreachable!(),
        };
        Ok(EvolveFleetValidation {
            kind,
            dataset_id: self.dataset_id,
            object_set,
            count,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct EvolveFleetLimits {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) specialist_model: Option<EvolveAllowedModel>,
    pub(crate) allowed_models: Vec<EvolveAllowedModel>,
    pub(crate) allowed_prompt_fields: Vec<String>,
    pub(crate) max_iterations: i32,
    pub(crate) max_cases: i32,
    pub(crate) max_spend_usd: f64,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub(crate) struct EvolveFleetLimitsInput {
    #[serde(default, alias = "specialistModel")]
    pub(crate) specialist_model: Option<Value>,
    #[serde(default, alias = "allowedModels")]
    pub(crate) allowed_models: Vec<Value>,
    #[serde(default, alias = "allowedPromptFields")]
    pub(crate) allowed_prompt_fields: Option<Vec<String>>,
    #[serde(default, alias = "maxIterations")]
    pub(crate) max_iterations: Option<i32>,
    #[serde(default, alias = "maxCases")]
    pub(crate) max_cases: Option<i32>,
    #[serde(default, alias = "maxSpendUsd", alias = "maxSpend")]
    pub(crate) max_spend_usd: Option<f64>,
}

impl EvolveFleetLimitsInput {
    pub(crate) fn validate(self, goal: &EvolveFleetGoal) -> Result<EvolveFleetLimits, AppError> {
        let mut allowed_models = Vec::new();
        let mut seen_models = std::collections::BTreeSet::new();
        for raw in &self.allowed_models {
            let parsed = EvolveAllowedModel::from_value(raw)?;
            if seen_models.insert(parsed.canonical_key()) {
                allowed_models.push(parsed);
            }
        }
        if let Some(ref target_model) = goal.target_model
            && allowed_models.is_empty()
        {
            allowed_models.push(target_model.clone());
        } else if let Some(ref target_model) = goal.target_model
            && !allowed_models
                .iter()
                .any(|m| m.canonical_key() == target_model.canonical_key())
        {
            return Err(AppError::bad_request(format!(
                "goal.target_model '{}/{}' must be included in limits.allowed_models",
                target_model.provider, target_model.name
            )));
        }

        let raw_fields = self.allowed_prompt_fields.unwrap_or_else(|| {
            EVOLVE_FLEET_ALLOWED_PROMPT_FIELDS
                .iter()
                .map(|f| (*f).to_string())
                .collect()
        });
        let mut allowed_prompt_fields = Vec::new();
        let mut seen_fields = std::collections::BTreeSet::new();
        for field in raw_fields {
            let canonical = match field.trim().to_ascii_lowercase().as_str() {
                "systemprompt" | "system_prompt" => "systemPrompt",
                "goal" => "goal",
                other => {
                    return Err(AppError::bad_request(format!(
                        "unsupported limits.allowed_prompt_fields entry '{other}'; valid fields: {}",
                        EVOLVE_FLEET_ALLOWED_PROMPT_FIELDS.join(", ")
                    )));
                }
            };
            if seen_fields.insert(canonical) {
                allowed_prompt_fields.push(canonical.to_string());
            }
        }
        if allowed_prompt_fields.is_empty() && allowed_models.is_empty() {
            return Err(AppError::bad_request(
                "limits must permit at least one allowed_model or allowed_prompt_field",
            ));
        }

        let max_iterations = self
            .max_iterations
            .unwrap_or(DEFAULT_EVOLVE_FLEET_MAX_ITERATIONS);
        if !(1..=MAX_EVOLVE_FLEET_MAX_ITERATIONS).contains(&max_iterations) {
            return Err(AppError::bad_request(format!(
                "limits.max_iterations must be between 1 and {MAX_EVOLVE_FLEET_MAX_ITERATIONS}"
            )));
        }

        let max_cases = self.max_cases.unwrap_or(DEFAULT_EVOLVE_FLEET_MAX_CASES);
        if !(1..=MAX_EVOLVE_FLEET_MAX_CASES).contains(&max_cases) {
            return Err(AppError::bad_request(format!(
                "limits.max_cases must be between 1 and {MAX_EVOLVE_FLEET_MAX_CASES}"
            )));
        }

        let max_spend_usd = self
            .max_spend_usd
            .unwrap_or(DEFAULT_EVOLVE_FLEET_MAX_SPEND_USD);
        if !max_spend_usd.is_finite()
            || max_spend_usd <= 0.0
            || max_spend_usd > MAX_EVOLVE_FLEET_MAX_SPEND_USD
        {
            return Err(AppError::bad_request(format!(
                "limits.max_spend_usd must be finite and in (0, {MAX_EVOLVE_FLEET_MAX_SPEND_USD}]"
            )));
        }

        Ok(EvolveFleetLimits {
            specialist_model: self
                .specialist_model
                .as_ref()
                .map(EvolveAllowedModel::from_value)
                .transpose()?,
            allowed_models,
            allowed_prompt_fields,
            max_iterations,
            max_cases,
            max_spend_usd,
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct EvolveResumeInstruction {
    pub(crate) sequence: i32,
    pub(crate) instructions: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) rebased_from_revision: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) rebased_to_revision: Option<String>,
    pub(crate) requested_by: String,
    pub(crate) created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct EvolveFleetRun {
    pub(crate) id: Uuid,
    pub(crate) tenant_id: Uuid,
    pub(crate) team_id: Uuid,
    pub(crate) session_id: Uuid,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) manager_plan_id: Option<Uuid>,
    pub(crate) title: String,
    pub(crate) status: String,
    #[serde(default = "default_evolve_run_version")]
    pub(crate) version: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) execution_lease_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) checkpoint: Option<Value>,
    pub(crate) target: EvolveFleetTarget,
    pub(crate) goal: EvolveFleetGoal,
    pub(crate) engine_objective: String,
    pub(crate) validation: EvolveFleetValidation,
    pub(crate) limits: EvolveFleetLimits,
    pub(crate) constraints: EvolveConstraints,
    pub(crate) brief: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) data_classification: Option<String>,
    pub(crate) current_iteration: i32,
    pub(crate) total_spend_usd: f64,
    pub(crate) total_tokens: i64,
    pub(crate) blocked_cases_count: i32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) eval_dataset_id: Option<Uuid>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) baseline_eval_run_id: Option<Uuid>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) candidate_eval_run_id: Option<Uuid>,
    #[serde(default = "default_candidate_stage_status")]
    pub(crate) candidate_stage_status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) dataset_snapshot_digest: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) foundry_receipt_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) foundry_receipt_digest: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) baseline_metrics: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) best_candidate: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) evidence_summary: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) fde_proposal_id: Option<Uuid>,
    pub(crate) resume_count: i32,
    #[serde(default)]
    pub(crate) resume_instructions: Vec<EvolveResumeInstruction>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) stop_reason: Option<String>,
    pub(crate) created_by: String,
    pub(crate) created_at: DateTime<Utc>,
    pub(crate) updated_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) completed_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct EvolveFleetNode {
    pub(crate) id: Uuid,
    pub(crate) tenant_id: Uuid,
    pub(crate) run_id: Uuid,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) parent_node_id: Option<Uuid>,
    pub(crate) role: String,
    pub(crate) iteration: i32,
    pub(crate) status: String,
    pub(crate) goal: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) session_thread_id: Option<Uuid>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) handoff_event_id: Option<Uuid>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) specialist_session_id: Option<Uuid>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) summary: Option<String>,
    pub(crate) metrics: Value,
    pub(crate) started_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) completed_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct EvolveFleetInsight {
    pub(crate) id: Uuid,
    pub(crate) tenant_id: Uuid,
    pub(crate) run_id: Uuid,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) node_id: Option<Uuid>,
    pub(crate) iteration: i32,
    pub(crate) category: String,
    pub(crate) title: String,
    pub(crate) detail: String,
    pub(crate) severity: String,
    pub(crate) evidence_ref: Value,
    pub(crate) created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct EvolveFleetArtifact {
    pub(crate) id: Uuid,
    pub(crate) tenant_id: Uuid,
    pub(crate) run_id: Uuid,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) node_id: Option<Uuid>,
    pub(crate) iteration: i32,
    pub(crate) artifact_kind: String,
    pub(crate) title: String,
    pub(crate) digest: String,
    pub(crate) payload: Value,
    pub(crate) created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct EvolveFleetGraphEdge {
    pub(crate) from_node_id: Uuid,
    pub(crate) to_node_id: Uuid,
    pub(crate) kind: String,
    pub(crate) intent: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) handoff_event_id: Option<Uuid>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct EvolveFleetRunDetail {
    pub(crate) run: EvolveFleetRun,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) proposal: Option<FdeProposalRecord>,
    pub(crate) nodes: Vec<EvolveFleetNode>,
    pub(crate) insights: Vec<EvolveFleetInsight>,
    pub(crate) artifacts: Vec<EvolveFleetArtifact>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct EvolveFleetAgentGraphResponse {
    pub(crate) run_id: Uuid,
    pub(crate) session_id: Uuid,
    pub(crate) status: String,
    pub(crate) goal: EvolveFleetGoal,
    pub(crate) current_iteration: i32,
    pub(crate) max_iterations: i32,
    pub(crate) total_spend_usd: f64,
    pub(crate) max_spend_usd: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) manager_plan: Option<ManagerAgentPlan>,
    pub(crate) threads: Vec<SessionThread>,
    pub(crate) nodes: Vec<EvolveFleetNode>,
    pub(crate) edges: Vec<EvolveFleetGraphEdge>,
    pub(crate) insights: Vec<EvolveFleetInsight>,
    pub(crate) artifacts: Vec<EvolveFleetArtifact>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) proposal_id: Option<Uuid>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct PreviewEvolveFleetBriefRequest {
    #[serde(default)]
    pub(crate) title: Option<String>,
    pub(crate) target: EvolveFleetTargetInput,
    pub(crate) goal: EvolveFleetGoalInput,
    pub(crate) validation: EvolveFleetValidationInput,
    #[serde(default)]
    pub(crate) limits: EvolveFleetLimitsInput,
    #[serde(default, alias = "dataClassification")]
    pub(crate) data_classification: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct PreviewEvolveFleetBriefResponse {
    pub(crate) suggested_title: String,
    pub(crate) brief: String,
    pub(crate) engine_objective: String,
    pub(crate) target: EvolveFleetTarget,
    pub(crate) goal: EvolveFleetGoal,
    pub(crate) validation: EvolveFleetValidation,
    pub(crate) limits: EvolveFleetLimits,
    pub(crate) specialists: Vec<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct CreateEvolveFleetRunRequest {
    #[serde(default)]
    pub(crate) title: Option<String>,
    #[serde(default)]
    pub(crate) team_id: Option<Uuid>,
    #[serde(default)]
    pub(crate) agent_id: Option<Uuid>,
    #[serde(default)]
    pub(crate) environment_id: Option<Uuid>,
    pub(crate) target: EvolveFleetTargetInput,
    pub(crate) goal: EvolveFleetGoalInput,
    pub(crate) validation: EvolveFleetValidationInput,
    #[serde(default)]
    pub(crate) limits: EvolveFleetLimitsInput,
    #[serde(default)]
    pub(crate) constraints: Option<EvolveConstraints>,
    #[serde(default)]
    pub(crate) brief: Option<String>,
    #[serde(default, alias = "dataClassification")]
    pub(crate) data_classification: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub(crate) struct EvolveFleetRunFilter {
    #[serde(default)]
    pub(crate) team_id: Option<Uuid>,
    #[serde(default)]
    pub(crate) mcp_server_id: Option<Uuid>,
    #[serde(default)]
    pub(crate) workflow_id: Option<String>,
    #[serde(default)]
    pub(crate) status: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct EvolveCandidateVariantSpec {
    pub(crate) name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) model: Option<EvolveAllowedModel>,
    #[serde(
        default,
        alias = "systemPrompt",
        skip_serializing_if = "Option::is_none"
    )]
    pub(crate) system_prompt: Option<String>,
    #[serde(
        default,
        alias = "noToolReminder",
        skip_serializing_if = "Option::is_none"
    )]
    pub(crate) no_tool_reminder: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) goal: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) rationale: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub(crate) struct ExecuteEvolveFleetRunRequest {
    #[serde(default)]
    pub(crate) max_iterations_this_call: Option<i32>,
    #[serde(default)]
    pub(crate) additional_instructions: Option<String>,
    #[serde(default)]
    pub(crate) candidate_overrides: Vec<EvolveCandidateVariantSpec>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct ResumeEvolveFleetRunRequest {
    pub(crate) instructions: String,
    #[serde(default, alias = "rebaseBaseRevision")]
    pub(crate) rebase_base_revision: Option<Value>,
    #[serde(default, alias = "maxAdditionalIterations")]
    pub(crate) max_additional_iterations: Option<i32>,
    #[serde(default, alias = "additionalSpendUsd")]
    pub(crate) additional_spend_usd: Option<f64>,
    #[serde(default, alias = "autoExecute")]
    pub(crate) auto_execute: Option<bool>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub(crate) struct CancelEvolveFleetRunRequest {
    #[serde(default)]
    pub(crate) reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct EvolveVariantScoredSummary {
    pub(crate) name: String,
    pub(crate) is_baseline: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) effective_model: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) configuration_digest: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) body_digest: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) candidate_revision: Option<String>,
    pub(crate) total_cases: i64,
    pub(crate) completed_cases: i64,
    pub(crate) failed_cases: i64,
    pub(crate) blocked_cases: i64,
    pub(crate) validation_pass_rate: f64,
    pub(crate) median_quality: f64,
    pub(crate) median_cost_usd: f64,
    pub(crate) median_latency_ms: f64,
    pub(crate) total_cost_usd: f64,
    pub(crate) total_tokens: i64,
    pub(crate) constraints_passed: bool,
    pub(crate) constraint_violations: Vec<String>,
    pub(crate) objective_delta_vs_baseline: f64,
    pub(crate) strictly_beats_baseline: bool,
    pub(crate) quality_delta: f64,
    pub(crate) cost_delta_pct: Option<f64>,
    pub(crate) latency_delta_pct: Option<f64>,
    pub(crate) aggregate_metrics: EvolveAggregateMetrics,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct EvolveTrialScoringOutput {
    pub(crate) engine_objective: String,
    pub(crate) receipt_id: Option<String>,
    pub(crate) receipt_digest: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) base_body_digest: Option<String>,
    pub(crate) baseline: EvolveVariantScoredSummary,
    pub(crate) candidates: Vec<EvolveVariantScoredSummary>,
    pub(crate) winning_variant_name: Option<String>,
    pub(crate) winning_objective_delta: Option<f64>,
    pub(crate) total_blocked_cases: i64,
    pub(crate) blocked_counts: Value,
    pub(crate) per_case_comparison: Vec<Value>,
    pub(crate) confidence: Value,
    pub(crate) limitations: Vec<String>,
}
