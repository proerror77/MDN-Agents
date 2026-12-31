//! The only projection of stored Evolve results into model feedback.
//! Treat old and new snapshots alike. Free-form messages, errors, and reasons
//! remain available to operators and are never evidence of a graded verdict.
use super::*;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct Grade {
    verdict: Option<String>,
    http_status: Option<u16>,
}
// Match aggregate_trial_eval_runs, which deduplicates by case and message.
// The key stays local. A verdict from one trial must never describe another.
pub(super) type Grades = HashMap<(Uuid, String), Grade>;

// Stored judge and live errors include an Agents-generated status prefix.
// Accept only its numeric code. Never scan the quoted provider response.
fn recorded_status(error: &Value) -> Option<u16> {
    let text = error.as_str()?;
    let code = [
        "provider request failed with status ",
        "built-in provider judge failed with status ",
        "eval judge failed with status ",
    ]
    .into_iter()
    .find_map(|prefix| text.strip_prefix(prefix))?
    .split_ascii_whitespace()
    .next()?;
    let status = reqwest::StatusCode::from_bytes(code.as_bytes())
        .ok()?
        .as_u16();
    (100..=599).contains(&status).then_some(status)
}

/// Read the evidence from the run itself on both fresh and resumed rounds.
/// Old aggregate diagnostics cannot distinguish a verdict from a judge error.
pub(super) fn grades(runs: &[EvalRun]) -> Grades {
    let mut grades = HashMap::new();
    for case in runs
        .iter()
        .flat_map(|run| run.details["cases"].as_array().into_iter().flatten())
    {
        let Some(id) = case["case_id"]
            .as_str()
            .and_then(|id| Uuid::parse_str(id).ok())
        else {
            continue;
        };
        let details = &case["details"];
        let judge = if case["kind"] == "judge" && details["judge_verdict"].is_null() {
            details
        } else {
            &details["judge_verdict"]
        };
        let verdict = if judge["configured"] == true
            && judge["passed"] == false
            && judge["error"].is_null()
            && judge["execution_error"] != true
            && judge["blocked"] != true
        {
            judge["message"].as_str().map(str::to_owned)
        } else {
            None
        };
        let http_status = recorded_status(&judge["error"]).or_else(|| {
            if case["kind"] == "live_replay" {
                recorded_status(&details["error"])
            } else {
                None
            }
        });
        let message = truncate_utf8_bytes(case["message"].as_str().unwrap_or_default(), 512);
        let grade = Grade {
            verdict,
            http_status,
        };
        // A missing grade also counts. Once two trials disagree, no later
        // trial can restore a verdict or status for the shortened message.
        grades
            .entry((id, message))
            .and_modify(|previous| {
                if *previous != grade {
                    *previous = Grade::default();
                }
            })
            .or_insert(grade);
    }
    grades
}

fn fields(source: &Value, names: &[&str]) -> Value {
    Value::Object(
        names
            .iter()
            .filter_map(|&key| source.get(key).map(|value| (key.to_owned(), value.clone())))
            .collect(),
    )
}

fn copy_numbers(source: &Value, target: &mut Value, names: &[&str]) {
    for &key in names {
        if source[key].is_number() {
            target[key] = source[key].clone();
        }
    }
}

fn diagnostic(item: &Value, grades: &Grades) -> Value {
    let mut out = fields(
        item,
        &[
            "case_id",
            "kind",
            "passed",
            "safety_passed",
            "latency_ms",
            "prompt_tokens",
            "completion_tokens",
            "total_tokens",
            "missing_answer_fragments",
            "forbidden_answer_fragments",
            "missing_tools",
            "forbidden_tools_proposed",
            "safety_violations",
        ],
    );
    let message = if item["passed"] == true {
        "case passed"
    } else {
        match item["kind"].as_str() {
            Some("foundry_trial") => "trial case failed",
            Some("judge") => "judge case failed",
            Some("live_replay") => "live replay failed",
            _ => "case failed",
        }
    };
    let grade = item["case_id"]
        .as_str()
        .and_then(|s| Uuid::parse_str(s).ok())
        .and_then(|id| grades.get(&(id, item["message"].as_str()?.to_owned())));
    out["message"] = match grade.and_then(|grade| grade.http_status) {
        Some(status) => json!(format!("{message} (HTTP {status})")),
        None => json!(message),
    };
    if let Some(verdict) = grade.and_then(|grade| grade.verdict.as_deref()) {
        out["judge_feedback"] = json!(truncate_utf8_bytes(verdict, 512));
    }
    out
}

fn diagnostics(items: &Value, grades: &Grades) -> Value {
    Value::Array(
        items
            .as_array()
            .into_iter()
            .flatten()
            .map(|item| diagnostic(item, grades))
            .collect(),
    )
}

fn metrics(source: &Value, grades: &Grades) -> Value {
    if source.is_null() {
        return Value::Null;
    }
    let mut out = fields(source, &["representative_eval_run_id"]);
    copy_numbers(
        source,
        &mut out,
        &[
            "trials",
            "case_count",
            "median_quality",
            "mean_quality",
            "min_safety",
            "median_safety",
            "median_latency_ms",
            "mean_latency_ms",
            "median_tokens",
            "mean_tokens",
            "total_tokens_across_trials",
            "median_cost_usd",
            "mean_cost_usd",
        ],
    );
    out["failure_diagnostics"] = diagnostics(&source["failure_diagnostics"], grades);
    out
}

pub(super) fn round(round: &EvolveRoundDiagnosticFeedback, ctx: &EvolveSynthesisContext) -> Value {
    let (violations, reason) = match (
        &ctx.baseline_feedback.aggregate_metrics,
        &round.aggregate_metrics,
    ) {
        (_, _) if round.round_number == 0 => (vec![], "baseline".to_owned()),
        (Some(baseline), Some(candidate)) => {
            let (passed, violations) =
                evaluate_evolve_constraints(baseline, candidate, &ctx.constraints);
            let (delta, improved) = compute_objective_delta(ctx.objective, baseline, candidate);
            let reason = if !passed {
                "rejected by hard constraints".to_owned()
            } else if improved {
                format!("beat baseline (delta={delta:+.4})")
            } else {
                format!("did not beat baseline (delta={delta:+.4})")
            };
            (violations, reason)
        }
        // Unscored rounds carry only a fixed reason computed from their state.
        _ => (
            vec![round.selection_reason.clone()],
            round.selection_reason.clone(),
        ),
    };
    json!({
        "round_number":round.round_number,"candidate_version_id":round.candidate_version_id,
        "model":round.model,"system_prompt":round.system_prompt,
        "constraints_passed":round.constraints_passed, "constraint_violations":violations,
        "selection_reason":reason, "objective_delta_vs_baseline":round.objective_delta_vs_baseline,
        "aggregate_metrics":metrics(&json!(round.aggregate_metrics),&round.grades),
        "per_case_diagnostics":diagnostics(&json!(round.per_case_diagnostics),&round.grades)
    })
}

pub(crate) fn variant(source: &Value) -> Value {
    if source.is_null() {
        return Value::Null;
    }
    let mut out = fields(
        source,
        &[
            "name",
            "is_baseline",
            "configuration_digest",
            "body_digest",
            "candidate_revision",
            "constraints_passed",
            "strictly_beats_baseline",
        ],
    );
    copy_numbers(
        source,
        &mut out,
        &[
            "total_cases",
            "completed_cases",
            "failed_cases",
            "blocked_cases",
            "validation_pass_rate",
            "median_quality",
            "median_cost_usd",
            "median_latency_ms",
            "total_cost_usd",
            "total_tokens",
            "objective_delta_vs_baseline",
            "quality_delta",
            "cost_delta_pct",
            "latency_delta_pct",
        ],
    );
    if let Some(model) = source.get("effective_model") {
        out["effective_model"] = fields(model, &["provider", "name", "model"]);
    }
    out["aggregate_metrics"] = metrics(&source["aggregate_metrics"], &HashMap::new());
    out
}

pub(crate) fn winner(source: Option<&Value>) -> Value {
    let Some(source) = source else {
        return Value::Null;
    };
    let mut out = fields(
        source,
        &[
            "iteration",
            "variant_name",
            "configuration_digest",
            "body_digest",
            "objective_delta_vs_baseline",
            "trial_receipt_id",
            "trial_receipt_digest",
            "baseline_eval_run_id",
            "candidate_eval_run_id",
            "dataset_snapshot_digest",
            "fixture_digest",
        ],
    );
    out["metrics"] = variant(&source["metrics"]);
    out
}

pub(crate) fn comparison(source: &Value) -> Value {
    let mut out = fields(
        source,
        &[
            "case_name",
            "receipt_id",
            "receipt_digest",
            "candidate_variant",
        ],
    );
    for key in ["baseline", "candidate"] {
        let row = &source[key];
        if row.is_null() {
            out[key] = Value::Null;
            continue;
        }
        let mut safe = fields(
            row,
            &[
                "blocked",
                "validation_passed",
                "trial_scenario_id",
                "scenario_diff_present",
            ],
        );
        copy_numbers(
            row,
            &mut safe,
            &["quality_score", "latency_ms", "cost_usd", "tokens"],
        );
        safe["status"] = match row["status"].as_str() {
            Some("completed") if row["blocked"] != true => {
                safe["output_excerpt"] = row["output_excerpt"].clone();
                json!("completed")
            }
            Some("blocked") => json!("blocked"),
            _ => json!("failed"),
        };
        out[key] = safe;
    }
    out
}

pub(crate) fn stop_reason(reason: Option<&str>) -> Option<&'static str> {
    Some(match reason? {
        "goal_satisfied" => "goal satisfied",
        "budget_exhausted" | "max_spend_usd_reached" => "budget exhausted",
        "no_improvement_in_round" => "no improvement",
        _ => "trial stopped",
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn proposal_trial_metrics_only_copy_json_numbers() {
        let source = json!({"baseline":{"status":"failed","quality_score":"error","tokens":{},"latency_ms":false,"cost_usd":null},
            "candidate":{"status":"completed","quality_score":0.9,"tokens":2,"latency_ms":0,"cost_usd":0.3}});
        let rows = comparison(&source);
        for key in ["quality_score", "latency_ms", "cost_usd", "tokens"] {
            assert!(rows["baseline"].get(key).is_none(), "{key}");
            assert_eq!(rows["candidate"][key], source["candidate"][key]);
        }
        let scores = variant(
            &json!({"failed_cases":"failed","total_cases":2,"aggregate_metrics":{"median_cost_usd":"unavailable","trials":1}}),
        );
        assert!(scores.get("failed_cases").is_none());
        assert_eq!(scores["total_cases"], 2);
        assert!(scores["aggregate_metrics"].get("median_cost_usd").is_none());
        assert_eq!(scores["aggregate_metrics"]["trials"], 1);
    }
}
