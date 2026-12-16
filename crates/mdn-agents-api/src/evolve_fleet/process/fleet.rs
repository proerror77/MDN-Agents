//! A fresh model-driven Fleet can choose among constrained graph edits.
//! Use the same lease, budget ledger, clearance checks and specialist artifacts
//! as cognitive optimization. Only aggregate diagnostics reach the model.
use super::*;

pub(in crate::evolve_fleet) struct Manager {
    pub(in crate::evolve_fleet) parent: Uuid,
    pub(in crate::evolve_fleet) thread: Option<Uuid>,
    pub(in crate::evolve_fleet) plan: Uuid,
    pub(in crate::evolve_fleet) agent: Uuid,
}

pub(in crate::evolve_fleet) struct Experiment<'a> {
    pub(super) args: Value,
    pub(super) evidence: &'a Value,
    pub(in crate::evolve_fleet) version: i64,
    pub(super) counterexamples: Option<usize>,
}

impl Experiment<'_> {
    pub(in crate::evolve_fleet) async fn review(
        mut self,
        state: &AppState,
        server: &McpServerRecord,
        run: &mut EvolveFleetRun,
        manager: Manager,
    ) -> Result<(), AppError> {
        let w = &self.evidence["workflows"][0];
        let diagnosis = diagnose(self.evidence)?;
        let options=items(&self.args["variants"])?.iter().enumerate().map(|(index,v)|{
            let steps=v["steps"].as_array().unwrap();
            json!({"index":index,"step_count":steps.len(),"guards":steps.iter().filter(|s|s.get("when").is_some()).count(),
                "expanded_actions":steps.iter().map(|s|s["repeat"].as_u64().unwrap_or(1)).sum::<u64>()})
        }).collect::<Vec<_>>();
        let mut selected = None;
        let mut minimum = 0;
        let mut contract_safe = false;
        // Pin the validated assertion type before model selection can remove
        // the related option. Even a control replay sees relation evidence.
        let mut collaboration = if self.counterexamples.is_some() {
            specialists::Collaboration::with_related_type(text(
                &self.args["cases"][0]["relatedAssertion"]["type"],
            )?)
        } else {
            specialists::Collaboration::default()
        };
        let mut report = Value::Null;
        for &role in EVOLVE_FLEET_SPECIALIST_ROLES {
            if role == "evaluation" {
                report = compare(state, server, self.evidence, self.args.clone()).await?;
                // A quality fix alone cannot meet a cost-reduction goal.
                let saved_work = report["winner"].as_str().is_some_and(|winner| {
                    ["train", "holdout"].iter().all(|&split| {
                        let metrics = &report["metrics"];
                        let candidate = metrics[winner][split]["actionCount"].as_u64();
                        let baseline = metrics["baseline"][split]["actionCount"].as_u64();
                        candidate
                            .zip(baseline)
                            .is_some_and(|(cost, base)| cost < base)
                    })
                });
                report["goalMet"] = json!(saved_work);
                if !saved_work {
                    report["proposal"] = Value::Null;
                }
                if let Some(hint) = self.counterexamples {
                    let proof = &report["relatedEvidence"];
                    let retained = proof["retainedTrain"].as_u64();
                    let eligible = contract_safe
                        && proof["verified"] == true
                        && retained == Some(hint as u64)
                        && minimum == hint as u64
                        && report["proposal"].is_object();
                    report["contractSafe"] = json!(contract_safe);
                    report["minCounterexamples"] = json!(minimum);
                    report["selectedIndex"] = json!(selected);
                    report["goalMet"] = json!(eligible);
                    if !eligible {
                        report["proposal"] = Value::Null;
                    }
                }
                run.foundry_receipt_id = Some(text(&report["receiptId"])?.to_owned());
                run.foundry_receipt_digest = Some(text(&report["receiptDigest"])?.to_owned());
            }
            let context = if let Some(count) = self.counterexamples {
                related::context(count, selected, &report)
            } else {
                json!({"mode":"workflow_graph","issues":diagnosis["workflows"][0]["issues"],
                "baseline_steps":items(&w["body"]["steps"])?.len(),"options":options,
                "metrics":report["metrics"],"winner":report["winner"],
                "baseline_execution_failed":report["baselineExecutionFailed"]})
            };
            let specialist = Box::pin(dispatch_specialist_node(
                state,
                run,
                manager.parent,
                manager.thread,
                manager.plan,
                manager.agent,
                role,
                1,
                "review-workflow-graph",
                "Evaluate authorized Action graph changes in isolated Scenarios",
                context.clone(),
            ))
            .await?;
            let decision = Box::pin(collaboration.turn(
                state,
                server,
                run,
                &specialist,
                Some(text(&w["targetType"])?),
                context,
            ))
            .await?;
            match role {
                "test_creation" if self.counterexamples.is_some() => {
                    minimum = decision["min_counterexamples"]
                        .as_u64()
                        .ok_or_else(invalid)?;
                }
                "prompt_engineering" if self.counterexamples.is_some() => {
                    contract_safe = decision["contract_safe"] == true;
                }
                "model_swapping" => {
                    let index = decision["model_index"].as_u64().ok_or_else(invalid)? as usize;
                    let chosen = items(&self.args["variants"])?
                        .get(index)
                        .ok_or_else(invalid)?
                        .clone();
                    self.args["variants"] = json!([chosen]);
                    selected = Some(index);
                }
                "evaluation" => {
                    report["expertAccepted"] = decision["accept"].clone();
                    if decision["accept"] != true {
                        report["proposal"] = Value::Null;
                    }
                }
                "proposal_writing" => {
                    if self.counterexamples.is_some() {
                        let name = text(&self.args["variants"][0]["name"])?;
                        let saved = related::savings(&report["metrics"], name)?;
                        check(decision["saved_actions"] == saved)?;
                        report["savedActions"] = json!(saved);
                    }
                    report["summary"] = decision["summary"].clone();
                }
                _ => {}
            }
            Box::pin(finish_specialist_node(
                state,
                run.session_id,
                &run.created_by,
                specialist,
                "completed",
                "Reviewed scoped workflow graph".to_string(),
                json!({"decision_digest":compute_artifact_digest(&decision)}),
            ))
            .await?;
        }
        run.current_iteration = 1;
        run.status = if report["proposal"].is_object() {
            "proposal_ready"
        } else {
            "completed_no_improvement"
        }
        .to_string();
        run.stop_reason = Some("graph_review_complete".into());
        run.completed_at = Some(Utc::now());
        report["fleetRunId"] = json!(run.id);
        report["usage"] =
            json!({"totalTokens":run.total_tokens,"estimatedCostUsd":run.total_spend_usd});
        run.evidence_summary = Some(report);
        Ok(())
    }
}
