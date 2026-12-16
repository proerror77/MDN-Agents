//! Server-side process review. Foundry owns execution and publication. No input
//! accepted by this controller grants the right to publish or adjudicate a run.
use super::*;
use crate::eval_foundry_trial::compute_jcs_sha256_hex;
use chrono::{DateTime, FixedOffset};
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Request {
    pub(crate) mcp_server_id: Uuid,
    ontology: String,
    workflow_id: Option<Uuid>,
    cursor: Option<Uuid>,
    base_revision: Option<u64>,
    expected_generation: Option<String>,
    cases: Option<Vec<Value>>,
    variants: Option<Vec<Value>>,
    pub(crate) fleet_run_id: Option<Uuid>,
    guard_candidates: Option<Vec<Value>>,
    related_guard_candidates: Option<Vec<Value>>,
    related_counterexample_count: Option<usize>,
    branch: Option<Value>,
    cognitive_budget: Option<mixed::Budget>,
    receipt_id: Option<Uuid>,
}

fn invalid() -> AppError {
    AppError::bad_gateway("incomplete, inconsistent or mismatched Foundry process evidence")
}

fn items(v: &Value) -> Result<&Vec<Value>, AppError> {
    v.as_array().ok_or_else(invalid)
}

fn text(v: &Value) -> Result<&str, AppError> {
    v.as_str()
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(invalid)
}

fn timestamp(v: &Value) -> Result<DateTime<FixedOffset>, AppError> {
    DateTime::parse_from_rfc3339(text(v)?).map_err(|_| invalid())
}

fn check(ok: bool) -> Result<(), AppError> {
    if ok { Ok(()) } else { Err(invalid()) }
}

fn tool<'a>(server: &McpServerRecord, canonical: &'a str) -> Result<&'a str, AppError> {
    resolve_foundry_tool_on_allowlist(server, canonical, canonical.trim_start_matches("ontology_"))
        .ok_or_else(|| AppError::forbidden("required Foundry workflow tool is not allowlisted"))
}

const EVIDENCE: &str = "ontology_inspect_workflow_evidence";
const TRIAL: &str = "ontology_trial_workflow_graph";
const RECEIPT: &str = "ontology_get_workflow_graph_receipt";

pub(crate) async fn dispatch(
    state: &AppState,
    principal: &Principal,
    action: &str,
    input: Request,
    run: Option<&EvolveFleetRun>,
) -> Result<Value, AppError> {
    let subject = validate_human_requester_subject(&principal.subject_id)?;
    let server = state.get_mcp_server_by_id(input.mcp_server_id).await?;
    let ontology = validate_bounded_fleet_token(&input.ontology, "ontology", 128)?;
    if server.config["pinned_ontology"] != ontology {
        return Err(AppError::forbidden(
            "process review requires a matching pinned ontology",
        ));
    }
    let trial_args = input.cognitive_budget.is_some()
        || input.branch.is_some()
        || input.guard_candidates.is_some()
        || input.related_guard_candidates.is_some()
        || input.related_counterexample_count.is_some()
        || input.base_revision.is_some()
        || input.expected_generation.is_some()
        || input.variants.is_some()
        || input.cases.is_some()
        || run.is_some();
    let valid = match action {
        "diagnose" => {
            !trial_args
                && input.receipt_id.is_none()
                && !(input.workflow_id.is_some() && input.cursor.is_some())
        }
        "trial" => {
            input.workflow_id.is_some()
                && input.cursor.is_none()
                && input.base_revision.is_some_and(|b| b > 0)
                && input
                    .expected_generation
                    .as_ref()
                    .is_some_and(|g| g.parse::<u64>().is_ok_and(|value| value.to_string() == *g))
                && input.receipt_id.is_none()
                && input
                    .cases
                    .as_ref()
                    .is_some_and(|c| (2..=20).contains(&c.len()))
                && input.variants.as_ref().map_or(0, Vec::len)
                    + input.guard_candidates.as_ref().map_or(0, Vec::len)
                    + input.related_guard_candidates.as_ref().map_or(0, Vec::len)
                    <= 5
        }
        "followup" => {
            !trial_args
                && input.workflow_id.is_some()
                && input.cursor.is_none()
                && input.receipt_id.is_some()
        }
        _ => false,
    };
    if !valid {
        return Err(AppError::bad_request("invalid process action or scope"));
    }
    let mut args = json!({"_ontology":ontology});
    if let Some(id) = input.workflow_id {
        args["workflowId"] = json!(id);
    }
    if let Some(cursor) = input.cursor {
        args["cursor"] = json!(cursor);
    }
    let evidence =
        invoke_foundry_mcp_tool(state, &server, tool(&server, EVIDENCE)?, args, None).await?;
    let workflows = items(&evidence["workflows"])?;
    text(&evidence["owner"])?;
    if let Some(org) = server.config["pinned_organization_id"].as_str() {
        check(evidence["owner"] == format!("org:{org}"))?;
    }
    text(&evidence["release"])?;
    check(evidence["ontology"] == ontology)?;
    if let Some(id) = input.workflow_id {
        check(workflows.len() == 1 && workflows[0]["workflowId"] == json!(id))?;
    }
    let result = match action {
        "diagnose" => diagnose(&evidence)?,
        "trial" => trial(state, &server, &input, principal, run, &evidence).await?,
        _ => {
            let receipt =
                read_receipt(state, &server, &evidence, input.receipt_id.unwrap()).await?;
            followup(&workflows[0], &receipt)?
        }
    };
    state.append_audit_log(new_audit_log(
        None,"user",None,"evolve.process","mcp_server",Some(server.id),
        json!({"action":action,"subject":subject,"ontology":ontology,"workflow_id":input.workflow_id,
            "fleet_run_id":input.fleet_run_id,"receipt_id":result["receiptId"],"result_digest":compute_artifact_digest(&result)})
    )).await?;
    Ok(result)
}

// Restrict derived candidates to contraction of the original graph. Never
// invent a new Action, edit a binding or weaken a predicate automatically.
fn derived(steps: &[Value]) -> Vec<Value> {
    let mut candidates = vec![];
    for (i, step) in steps.iter().enumerate() {
        if candidates.len() >= 3 {
            break;
        }
        let mut next = steps.to_vec();
        let kind = if step["repeat"].as_u64().is_some_and(|n| n > 1) {
            next[i]["repeat"] = json!(1);
            "reduceRepeat"
        } else if i > 0
            && ["action", "input", "when", "repeat"]
                .iter()
                .all(|k| steps[i - 1][*k] == step[*k])
        {
            next.remove(i);
            "deduplicate"
        } else {
            continue;
        };
        if recommendations::valid_advice("workflow_structure", &json!({"steps":next})) {
            candidates.push(json!({"name":format!("{kind}{i}"),"steps":next}));
        }
    }
    candidates
}

fn diagnose(evidence: &Value) -> Result<Value, AppError> {
    let mut findings = vec![];
    let mut ids = BTreeSet::new();
    for w in items(&evidence["workflows"])? {
        check(ids.insert(text(&w["workflowId"])?))?;
        let runs = items(&w["runs"])?;
        let mut counts = BTreeMap::new();
        let mut add = |kind: String| *counts.entry(kind).or_insert(0u64) += 1;
        let mut latency = vec![];
        for r in runs {
            check(
                r["workflowRevision"] == w["baseRevision"]
                    && r["publicationGeneration"] == w["expectedGeneration"],
            )?;
            if r["state"] == "failed" {
                add("execution_failed".into());
            }
            if r["accepted"] == false {
                add("business_rejected".into());
            }
            if r["state"] == "completed" && r["accepted"].is_null() {
                add("unadjudicated".into());
            }
            if r["attempts"].as_u64().is_some_and(|n| n > 1) {
                add("retried".into());
            }
            for step in items(&r["steps"])? {
                if step["state"] == "failed"
                    || (r["state"] == "failed" && step["state"] == "started")
                {
                    add(format!("failed_step_{}", step["position"]));
                }
            }
            if let Some(ms) = r["latencyMs"].as_f64() {
                latency.push(ms);
            }
        }
        let steps = items(&w["body"]["steps"])?;
        let variants = if w["body"]["proposal"].is_null() {
            derived(steps)
        } else {
            vec![]
        };
        if !variants.is_empty() {
            add("redundant_action_candidate".into());
        }
        let score: u64 = counts
            .iter()
            .filter(|(k, _)| k.as_str() != "unadjudicated")
            .map(|(_, n)| n)
            .sum();
        let mut issues: Vec<_> = counts.into_iter().collect();
        issues.sort_by_key(|(_, n)| std::cmp::Reverse(*n));
        latency.sort_by(f64::total_cmp);
        findings.push(json!({"workflowId":w["workflowId"],"name":w["name"],"baseRevision":w["baseRevision"],
            "expectedGeneration":w["expectedGeneration"],"attribution":w["attribution"],"targetType":w["targetType"],
            "observedRuns":runs.len(),"priority":score,"p95LatencyMs":latency.get((latency.len()*95).div_ceil(100).saturating_sub(1)),
            "issues":issues.into_iter().map(|(kind,count)|json!({"kind":kind,"count":count})).collect::<Vec<_>>(),
            "variants":variants}));
    }
    findings.sort_by_key(|x| std::cmp::Reverse(x["priority"].as_u64()));
    Ok(
        json!({"workflows":findings,"nextCursor":evidence["nextCursor"],"ontology":evidence["ontology"],"release":evidence["release"]}),
    )
}

async fn read_receipt(
    state: &AppState,
    server: &McpServerRecord,
    evidence: &Value,
    id: Uuid,
) -> Result<Value, AppError> {
    let r = invoke_foundry_mcp_tool(
        state,
        server,
        tool(server, RECEIPT)?,
        json!({"_ontology":evidence["ontology"],"receiptId":id}),
        None,
    )
    .await?;
    verify_receipt(&r, evidence, id)?;
    Ok(r)
}

fn verify_receipt(r: &Value, evidence: &Value, id: Uuid) -> Result<(), AppError> {
    let mut payload = r.clone();
    payload
        .as_object_mut()
        .ok_or_else(invalid)?
        .remove("receiptDigest");
    let w = &evidence["workflows"][0];
    check(
        r["receiptDigest"] == compute_jcs_sha256_hex(&payload)
            && r["receiptId"] == json!(id)
            && r["owner"] == evidence["owner"]
            && r["ontology"] == evidence["ontology"]
            && r["release"] == evidence["release"]
            && r["workflowId"] == w["workflowId"]
            && r["targetType"] == w["targetType"],
    )?;
    text(&r["actorOwner"])?;
    timestamp(&r["createdAt"])?;
    Ok(())
}

fn validate_cases(cases: &[Value], target: &Value) -> Result<(), AppError> {
    let mut names = BTreeSet::new();
    let mut objects = BTreeSet::new();
    let mut splits = BTreeSet::new();
    for case in cases {
        let object = &case["object"];
        check(
            names.insert(text(&case["name"])?)
                && object["type"] == *target
                && objects.insert(text(&object["id"])?)
                && case["revision"]
                    .as_u64()
                    .is_some_and(|revision| revision > 0)
                && (1..=12).contains(&items(&case["assertions"])?.len()),
        )?;
        splits.insert(text(&case["split"])?);
    }
    check(splits == BTreeSet::from(["train", "holdout"]))
}

async fn trial(
    state: &AppState,
    server: &McpServerRecord,
    input: &Request,
    principal: &Principal,
    run: Option<&EvolveFleetRun>,
    evidence: &Value,
) -> Result<Value, AppError> {
    let w = &evidence["workflows"][0];
    if w["baseRevision"] != json!(input.base_revision)
        || w["expectedGeneration"] != json!(input.expected_generation)
    {
        return Err(AppError::conflict("stale process baseline"));
    }
    let cases = input.cases.as_ref().unwrap();
    validate_cases(cases, &w["targetType"]).map_err(|_| {
        AppError::bad_request(
            "provide independent training and holdout objects, revisions and assertions",
        )
    })?;
    let mut variants = input.variants.clone().unwrap_or_default();
    if let Some(guards) = &input.guard_candidates {
        for (index, guard) in guards.iter().enumerate() {
            let mut next = items(&w["body"]["steps"])?.clone();
            let step = next
                .iter_mut()
                .find(|s| s["name"] == guard["step"])
                .ok_or_else(|| AppError::bad_request("unknown guard target"))?;
            if step.get("when").is_some()
                || guard.get("equals").is_none()
                || !guard.as_object().is_some_and(|g| g.len() == 3)
            {
                return Err(AppError::bad_request(
                    "guards must target a previously unconditional step",
                ));
            }
            step["when"] = json!({"property":guard["property"],"equals":guard["equals"]});
            variants.push(json!({"name":format!("guard{index}"),"steps":next}));
        }
    }
    let related_trial = related::append(input, w, cases, &mut variants, run.is_some_and(|r| r.status == "created"))
        .map_err(|_| AppError::bad_request("related trials require a fresh Fleet, a single unconditional step, matching control, related assertions and training counterexamples"))?;
    if let Some(run) = run {
        if run.team_id != server.team_id
            || run.target.mcp_server_id != server.id
            || run.target.workflow_id != text(&w["workflowId"])?
            || run.target.base_revision != input.base_revision.unwrap().to_string()
            || run.target.target_ontology.as_deref() != Some(&input.ontology)
            || !principal
                .subject_id
                .trim()
                .eq_ignore_ascii_case(&run.created_by)
        {
            return Err(AppError::forbidden(
                "Fleet advice requires the original requester and exact target",
            ));
        }
        if run.status != "created" {
            let advice = recommendations::verified_advice(state, run, "workflow_structure").await?;
            let evidence_summary = run.evidence_summary.as_ref().ok_or_else(invalid)?;
            if evidence_summary["structure_base_digest"] != w["bodyDigest"]
                || evidence_summary["structure_base_release"] != evidence["release"]
                || !advice["steps"].is_array()
                || advice.get("actions").is_some()
                || advice.get("functions").is_some()
            {
                return Err(AppError::conflict(
                    "Fleet suggestion must be a steps-only edit against this published body",
                ));
            }
            variants.push(json!({"name":"fleet","steps":advice["steps"]}));
        }
    }
    if variants.is_empty() {
        variants = derived(items(&w["body"]["steps"])?);
    }
    let mut names = BTreeSet::new();
    if variants.is_empty()
        || variants.len() > 5
        || variants.iter().any(|v| {
            !v.as_object().is_some_and(|o| o.len() == 2)
                || v["name"] == "baseline"
                || !v["name"]
                    .as_str()
                    .is_some_and(|name| !name.is_empty() && names.insert(name))
                || v["steps"] == w["body"]["steps"]
                || !(related_trial && v["name"] == "related0"
                    || recommendations::valid_advice(
                        "workflow_structure",
                        &json!({"steps":v["steps"]}),
                    ))
        })
    {
        return Err(AppError::bad_request(
            "no distinct bounded step variants available",
        ));
    }
    if !w["body"]["proposal"].is_null() {
        if input.branch.is_some() || run.is_some_and(|r| r.status == "created") {
            return Err(AppError::bad_request(
                "mixed graph trials require a live published definition and reviewed structure",
            ));
        }
        return Box::pin(mixed::execute(state, server, evidence, input, &variants)).await;
    }
    if input.cognitive_budget.is_some() {
        return Err(AppError::bad_request(
            "deterministic trials do not consume a model budget",
        ));
    }
    // Check that readback is possible before creating any trial record.
    validate_governed_foundry_server(server, tool(server, RECEIPT)?)?;
    let mut args = json!({"_ontology":input.ontology,"workflowId":w["workflowId"],
        "baseRevision":w["baseRevision"],"expectedGeneration":w["expectedGeneration"],
        "variants":variants,"cases":cases});
    if let Some(pin) = &input.branch {
        args["branch"] = pin.clone();
    }
    validate_governed_foundry_server(server, tool(server, TRIAL)?)?;
    if let Some(run) = run.filter(|r| r.status == "created") {
        // Caller-pinned graph cases are not a Foundry Object Set sample.
        // Reject any contract this path cannot enforce before acquiring a lease.
        if run.target.step_id.is_some()
            || run.validation.object_set.is_some()
            || run.validation.dataset_id.is_some()
            || run.goal.kind != "reduce_cost"
            || run.goal.target_model.is_some()
            || serde_json::to_value(&run.constraints)?
                != serde_json::to_value(default_constraints_for_goal(&run.goal))?
        {
            return Err(AppError::bad_request(
                "graph fleets support only whole-workflow cost reduction, default constraints and explicit representative cases without an object set or dataset",
            ));
        }
        if run.limits.specialist_model.is_none()
            || input.variants.is_some()
            || cases.len() > run.limits.max_cases as usize
            || !w["body"]["proposal"].is_null()
            || run.validation.kind != "representative_cases"
            || run.validation.count != Some(cases.len() as i32)
        {
            return Err(AppError::bad_request(
                "a graph fleet requires a specialist model, a matching representative case count, an Action workflow and bounded automatic edits",
            ));
        }
        let experiment = Experiment {
            args,
            evidence,
            version: run.version,
            counterexamples: input.related_counterexample_count,
        };
        let detail = Box::pin(execute_fleet(
            state,
            principal,
            run.id,
            ExecuteEvolveFleetRunRequest::default(),
            Some(experiment),
        ))
        .await?;
        return detail.run.evidence_summary.ok_or_else(invalid);
    }
    compare(state, server, evidence, args).await
}

async fn compare(
    state: &AppState,
    server: &McpServerRecord,
    evidence: &Value,
    args: Value,
) -> Result<Value, AppError> {
    let w = &evidence["workflows"][0];
    let variants = items(&args["variants"])?;
    let first =
        invoke_foundry_mcp_tool(state, server, tool(server, TRIAL)?, args.clone(), None).await?;
    let id = Uuid::parse_str(text(&first["receiptId"])?).map_err(|_| invalid())?;
    let r = read_receipt(state, server, evidence, id).await?;
    check(
        r == first
            && r["branch"] == args["branch"]
            && r["baseBodyDigest"] == w["bodyDigest"]
            && r["baseRevision"] == w["baseRevision"]
            && r["publicationGeneration"] == w["expectedGeneration"]
            && r["cases"] == args["cases"]
            && items(&r["variants"])?.len() == variants.len(),
    )?;
    for (v, requested) in items(&r["variants"])?.iter().zip(variants) {
        check(v["name"] == requested["name"] && v["steps"] == requested["steps"])?;
    }
    score(&r)
}

/// The holdout is a veto, never a second training set. Rank on the training
/// partition alone, then test exactly one winner against the untouched cases.
fn score(r: &Value) -> Result<Value, AppError> {
    validate_cases(items(&r["cases"])?, &r["targetType"])?;
    let mut by_case = BTreeMap::new();
    for cell in items(&r["cells"])? {
        let key = (text(&cell["variant"])?, text(&cell["caseName"])?);
        check(by_case.insert(key, cell).is_none())?;
    }
    let mut variants = BTreeSet::from(["baseline"]);
    for v in items(&r["variants"])? {
        check(
            variants.insert(text(&v["name"])?)
                && strip_sha256_prefix(text(&v["candidateBodyDigest"])?).is_some(),
        )?;
    }
    let related = related::verify(r, &by_case)?;
    let mut summary = BTreeMap::new();
    let mut best = None;
    let mut baseline_failed = false;
    for name in variants {
        let mut counts = [0u64; 2];
        let mut passed = [0u64; 2];
        let mut totals = [0u64; 2];
        let mut latency = 0f64;
        let mut avoided = 0;
        let mut saved = [0i64; 2];
        let mut fixed = [0u64; 2];
        let mut safe = [true; 2];
        for case in items(&r["cases"])? {
            let case_name = text(&case["name"])?;
            let cell = by_case.get(&(name, case_name)).ok_or_else(invalid)?;
            let base = by_case.get(&("baseline", case_name)).ok_or_else(invalid)?;
            let part = usize::from(case["split"] == "holdout");
            let cost = cell["actionCount"]
                .as_u64()
                .filter(|v| *v <= 1_000)
                .ok_or_else(invalid)?;
            let base_cost = base["actionCount"]
                .as_u64()
                .filter(|v| *v <= 1_000)
                .ok_or_else(invalid)?;
            let ok = cell["passed"].as_bool().ok_or_else(invalid)?;
            let clean = items(&cell["failedAssertions"])?.is_empty();
            check(
                cell["split"] == case["split"]
                    && matches!(text(&cell["status"])?, "ok" | "failed")
                    && ok == (cell["status"] == "ok" && clean)
                    && (!ok || strip_sha256_prefix(text(&cell["resultDigest"])?).is_some()),
            )?;
            let ms = cell["latencyMs"]
                .as_f64()
                .filter(|v| *v >= 0.0)
                .ok_or_else(invalid)?;
            latency += ms;
            counts[part] += cost;
            passed[part] += u64::from(ok);
            totals[part] += 1;
            saved[part] += base_cost as i64 - cost as i64;
            fixed[part] += u64::from(ok && base["passed"] == false);
            baseline_failed |= base["status"] == "failed";
            if ok && base["status"] == "failed" {
                avoided += 1;
            }
            safe[part] &= ok && (base["passed"] == false || cost <= base_cost);
        }
        summary.insert(name,json!({"train":{"cases":totals[0],"passed":passed[0],"actionCount":counts[0]},
            "holdout":{"cases":totals[1],"passed":passed[1],"actionCount":counts[1]},"totalLatencyMs":latency,"avoidedFailures":avoided}));
        if name != "baseline" && safe[0] && (fixed[0] > 0 || saved[0] > 0) {
            let rank = (fixed[0], saved[0]);
            if best.is_none_or(|(old, _, _)| rank > old) {
                best = Some((rank, name, safe[1] && (fixed[1] > 0 || saved[1] > 0)));
            }
        }
    }
    check(by_case.len() == summary.len() * items(&r["cases"])?.len())?;
    let winner = best.filter(|(_, _, safe)| *safe).map(|(_, name, _)| name);
    let eligible = related
        .as_ref()
        .is_none_or(|e| e["verified"] == true && Some("related0") == winner)
        && !baseline_failed
        && r["branch"].is_null()
        && r["publicationGeneration"]
            .as_str()
            .is_some_and(|g| g.parse::<u64>().is_ok_and(|n| n > 0));
    let proposal=winner.filter(|_| eligible).map(|name|
        json!({"workflowId":r["workflowId"],"baseRevision":r["baseRevision"],"expectedGeneration":r["publicationGeneration"],
            "receiptId":r["receiptId"],"variant":name}));
    let mut report = json!({"status":if winner.is_some() {"replay_only"}else{"no_improvement"},"receiptId":r["receiptId"],
        "receiptDigest":r["receiptDigest"],"winner":winner,"baselineExecutionFailed":baseline_failed,"proposal":proposal,"metrics":summary});
    if let Some(proof) = related {
        report["relatedEvidence"] = proof;
    }
    Ok(report)
}

/// Pair independently judged, distinct executions of each non-fixture object
/// across adjacent publications. Missing or ambiguous evidence remains unknown.
fn followup(w: &Value, r: &Value) -> Result<Value, AppError> {
    let replay = score(r)?;
    let p = &w["promotion"];
    let pending =
        |why: &str| json!({"status":"replay_only","reason":why,"receiptId":r["receiptId"]});
    if p.is_null() || p["receiptId"] != r["receiptId"] {
        return Ok(pending("no_matching_publication"));
    }
    let winner = &replay["proposal"]["variant"];
    let variant = items(&r["variants"])?
        .iter()
        .find(|v| v["name"] == *winner)
        .ok_or_else(invalid)?;
    let adopted = timestamp(&p["adoptedAt"])?;
    let proposer = text(&p["proposer"])?;
    let approver = text(&p["approvedBy"])?;
    let publisher = text(&p["publisher"])?;
    let previous_generation = text(&r["publicationGeneration"])?
        .parse::<u64>()
        .map_err(|_| invalid())?;
    let generation = text(&p["generation"])?
        .parse::<u64>()
        .map_err(|_| invalid())?;
    check(
        w["attribution"]["status"] == "verified"
            && p["workflowId"] == w["workflowId"]
            && p["receiptId"] == r["receiptId"]
            && p["receiptDigest"] == r["receiptDigest"]
            && p["variant"] == *winner
            && w["body"]["steps"] == variant["steps"]
            && p["generation"] == w["expectedGeneration"]
            && previous_generation.checked_add(1) == Some(generation)
            && p["candidateRevision"] == w["baseRevision"]
            && p["baseRevision"] == r["baseRevision"]
            && p["expectedGeneration"] == r["publicationGeneration"]
            && w["baselineGeneration"] == r["publicationGeneration"]
            && p["candidateRevision"] != p["baseRevision"]
            && r["actorOwner"] == proposer
            && proposer != approver
            && timestamp(&r["createdAt"])? < adopted,
    )?;
    let mut seen = BTreeSet::new();
    let excluded = items(&r["cases"])?
        .iter()
        .map(|c| text(&c["object"]["id"]))
        .collect::<Result<BTreeSet<_>, _>>()?;
    let mut paired: BTreeMap<&str, [Option<bool>; 2]> = BTreeMap::new();
    let mut consumed = 0;
    for (index, source, version, generation) in [
        (
            0,
            "previousRuns",
            &p["baseRevision"],
            &w["baselineGeneration"],
        ),
        (1, "runs", &w["baseRevision"], &w["expectedGeneration"]),
    ] {
        for run in items(&w[source])? {
            let object = text(&run["object"]["id"])?;
            let start = timestamp(&run["admittedAt"])?;
            let end = timestamp(&run["observedAt"])?;
            check(
                seen.insert(text(&run["runId"])?)
                    && run["workflowRevision"] == *version
                    && run["publicationGeneration"] == *generation
                    && run["object"]["type"] == r["targetType"]
                    && start <= end
                    && if index == 1 {
                        start > adopted
                    } else {
                        start < adopted
                    },
            )?;
            if index == 1 && run["attempts"].as_u64().is_some_and(|n| n > 0) {
                consumed += 1;
            }
            if excluded.contains(object) {
                continue;
            }
            if run["state"] != "completed" || run["accepted"].is_null() {
                return Ok(pending("awaiting_independent_outcomes"));
            }
            let reviewer = text(&run["reviewer"])?;
            let judged = timestamp(&run["adjudicatedAt"])?;
            check(
                judged >= end
                    && (index == 1 || judged < adopted)
                    && ![proposer, publisher, approver, text(&run["actor"])?].contains(&reviewer)
                    && run["attempts"].as_u64().is_some_and(|n| n > 0),
            )?;
            let slot = &mut paired.entry(object).or_default()[index];
            if slot
                .replace(run["accepted"].as_bool().ok_or_else(invalid)?)
                .is_some()
            {
                return Ok(pending("ambiguous_pair"));
            }
        }
    }
    if paired.is_empty() || paired.values().any(|v| v.contains(&None)) {
        return Ok(pending("insufficient_independent_pairs"));
    }
    let count = |expected| paired.values().filter(|v| **v == expected).count();
    let fixes = count([Some(false), Some(true)]);
    let regressions = count([Some(true), Some(false)]);
    Ok(
        json!({"receiptId":r["receiptId"],"publicationGeneration":p["generation"],
        "status":if fixes>0 && regressions==0 {"improved"}else{"not_improved"},
        "pairedObjects":paired.len(),"fixes":fixes,"regressions":regressions,"consumedRuns":consumed}),
    )
}

mod fleet;
mod mixed;
mod related;
#[cfg(test)]
mod tests;
pub(super) use fleet::{Experiment, Manager};
