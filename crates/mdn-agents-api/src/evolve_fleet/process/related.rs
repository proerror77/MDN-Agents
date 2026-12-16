//! Relation-aware changes are compiled from one bounded feature and an
//! unmodified published step. Only Foundry can resolve the relation and
//! authorize the contract. The caller's training hint is never execution proof.
use super::*;

fn token(v: &Value) -> Result<&str, AppError> {
    let s = text(v)?;
    check(
        s.len() <= 80
            && s.bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-'),
    )?;
    Ok(s)
}

fn contract(guard: &Value, cases: &[Value]) -> Result<(), AppError> {
    check(guard.as_object().is_some_and(|o| o.len() == 5))?;
    for key in ["property", "relatedType", "idPrefix"] {
        token(&guard[key])?;
    }
    let max = guard["maxIdLength"].as_u64().ok_or_else(invalid)?;
    check((1..=256).contains(&max) && text(&guard["idPrefix"])?.len() < max as usize)?;
    let values = items(&guard["values"])?;
    let mut seen = BTreeSet::new();
    check((1..=20).contains(&values.len()))?;
    for value in values {
        check(seen.insert(token(value)?))?;
    }
    for case in cases {
        let a = &case["relatedAssertion"];
        check(
            a.as_object().is_some_and(|o| o.len() == 5)
                && a["type"] == guard["relatedType"]
                && a["idPrefix"] == guard["idPrefix"]
                && a["maxIdLength"] == guard["maxIdLength"]
                && a["property"] == cases[0]["relatedAssertion"]["property"]
                && a.get("expected")
                    .is_some_and(|v| v.is_null() || token(v).is_ok()),
        )?;
        token(&a["property"])?;
    }
    Ok(())
}

// Mirror Foundry’s direct target binding gate before spending any model budget.
fn direct_target(step: &Value) -> bool {
    step["input"].as_object().is_some_and(|bindings| {
        bindings.len() == 1
            && bindings
                .values()
                .all(|binding| binding == &json!({"object":true}))
    })
}

pub(super) fn append(
    input: &Request,
    w: &Value,
    cases: &[Value],
    variants: &mut Vec<Value>,
    fresh: bool,
) -> Result<bool, AppError> {
    let Some(options) = &input.related_guard_candidates else {
        check(
            input.related_counterexample_count.is_none()
                && cases.iter().all(|c| c.get("relatedAssertion").is_none()),
        )?;
        return Ok(false);
    };
    let steps = items(&w["body"]["steps"])?;
    check(
        fresh
            && options.len() == 1
            && input.variants.is_none()
            && input.branch.is_none()
            && w["body"]["proposal"].is_null()
            && steps.len() == 1
            && direct_target(&steps[0])
            && steps[0].get("when").is_none()
            && steps[0].get("repeat").is_none()
            && recommendations::valid_advice("workflow_structure", &json!({"steps":steps}))
            && variants.len() == 1
            && variants[0]["name"] == "guard0",
    )?;
    let option = &options[0];
    let guard = &option["skipIfUnrelated"];
    contract(guard, cases)?;
    let control = &variants[0]["steps"][0]["when"];
    token(&control["equals"])?;
    check(
        option.as_object().is_some_and(|o| o.len() == 2)
            && option["step"] == steps[0]["name"]
            && control["property"] == guard["property"]
            && !items(&guard["values"])?.contains(&control["equals"]),
    )?;
    let possible = cases
        .iter()
        .filter(|c| c["split"] == "train" && !c["relatedAssertion"]["expected"].is_null())
        .count();
    check(
        input
            .related_counterexample_count
            .is_some_and(|n| n > 0 && n <= possible),
    )?;
    let mut step = steps[0].clone();
    step["skipIfUnrelated"] = guard.clone();
    variants.push(json!({"name":"related0","steps":[step]}));
    Ok(true)
}

fn digest(v: &Value) -> bool {
    v.as_str().is_some_and(|s| {
        s.len() == 64
            && s.bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
    })
}

pub(super) fn verify(
    r: &Value,
    cells: &BTreeMap<(&str, &str), &Value>,
) -> Result<Option<Value>, AppError> {
    let cases = items(&r["cases"])?;
    let variants = items(&r["variants"])?;
    let related = variants
        .iter()
        .find(|v| v["steps"][0].get("skipIfUnrelated").is_some());
    if related.is_none() && cases.iter().all(|c| c.get("relatedAssertion").is_none()) {
        check(
            r.get("relatedContractDigest").is_none()
                && variants.iter().all(|v| {
                    v["steps"].as_array().is_none_or(|steps| {
                        steps.iter().all(|s| s.get("skipIfUnrelated").is_none())
                    })
                }),
        )?;
        return Ok(None);
    }
    let Some(variant) = related else {
        // The target-only control can be replayed, but never recommended.
        return Ok(Some(json!({"verified":false})));
    };
    let step = &variant["steps"][0];
    check(
        variant["name"] == "related0"
            && items(&variant["steps"])?.len() == 1
            && direct_target(step)
            && step.get("when").is_none()
            && step.get("repeat").is_none()
            && digest(&r["relatedContractDigest"]),
    )?;
    contract(&step["skipIfUnrelated"], cases)?;
    let mut retained = [0usize; 2];
    let mut skipped = [0usize; 2];
    let mut verified = true;
    for case in cases {
        let name = text(&case["name"])?;
        let base = cells.get(&("baseline", name)).ok_or_else(invalid)?;
        let candidate = cells.get(&("related0", name)).ok_or_else(invalid)?;
        let part = usize::from(case["split"] == "holdout");
        for cell in [base, candidate] {
            if cell["status"] != "ok" {
                verified = false;
                continue;
            }
            check(
                digest(&cell["relatedBeforeDigest"])
                    && digest(&cell["relatedAfterDigest"])
                    && cell["relatedCounterexample"].is_boolean()
                    && items(&cell["failedAssertions"])?.iter().all(|v| {
                        v.as_u64().is_some_and(|n| {
                            n <= case["assertions"].as_array().unwrap().len() as u64
                        })
                    }),
            )?;
        }
        if base["status"] != "ok" || candidate["status"] != "ok" {
            continue;
        }
        let skip = candidate["actionCount"] == 0;
        check(
            base["actionCount"] == 1
                && base["skippedSteps"] == json!([])
                && base["relatedBeforeDigest"] == candidate["relatedBeforeDigest"]
                && if skip {
                    candidate["skippedSteps"] == json!([step["name"]])
                } else {
                    candidate["actionCount"] == 1 && candidate["skippedSteps"] == json!([])
                },
        )?;
        verified &= base["passed"] == true
            && candidate["passed"] == true
            && candidate["resultDigest"] == base["resultDigest"]
            && candidate["relatedAfterDigest"] == base["relatedAfterDigest"]
            && candidate["relatedCounterexample"] == base["relatedCounterexample"];
        if skip {
            verified &= case["relatedAssertion"]["expected"].is_null()
                && base["relatedCounterexample"] == false;
            skipped[part] += 1;
        } else if candidate["relatedCounterexample"] == true {
            verified &= !case["relatedAssertion"]["expected"].is_null();
            retained[part] += 1;
        }
    }
    verified &= retained.iter().all(|n| *n > 0) && skipped.iter().all(|n| *n > 0);
    Ok(Some(
        json!({"verified":verified,"retainedTrain":retained[0],"retainedHoldout":retained[1],
        "skippedTrain":skipped[0],"skippedHoldout":skipped[1]}),
    ))
}

pub(super) fn context(count: usize, selected: Option<usize>, report: &Value) -> Value {
    json!({"mode":"related_graph","baseline":"One unconditional action per target. Preserve all target and related assertions. The action can close existing active related objects even for a target outside the core group.",
        "training_counterexamples_reported":count,"counterexample":"Non-core target with active relation requiring closure. The training count is a hint, not verified until replay.",
        "options":[
            {"index":0,"condition":"target_only","execute":"Only on the core category, regardless of related state."},
            {"index":1,"condition":"related_absence","execute":"Unless the target is in a reviewed non-core category AND the related object is confirmed absent. An unresolved lookup fails closed."}
        ],
        "selected_index":selected, "metrics":report["metrics"], "winner":report["winner"],
        "related_evidence":report["relatedEvidence"],"goal_met":report["goalMet"],
        "eligible_for_human_review":report["proposal"].is_object()})
}

pub(super) fn savings(metrics: &Value, name: &str) -> Result<i64, AppError> {
    let mut saved = 0;
    for part in ["train", "holdout"] {
        saved += metrics["baseline"][part]["actionCount"]
            .as_i64()
            .ok_or_else(invalid)?
            - metrics[name][part]["actionCount"]
                .as_i64()
                .ok_or_else(invalid)?;
    }
    Ok(saved)
}
