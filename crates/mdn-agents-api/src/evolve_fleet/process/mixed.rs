//! Optional cognitive stage after the deterministic prefix in the same
//! Scenario. A mixed replay has no graph publication authority.
use super::*;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Budget {
    max_calls: usize,
    max_cost_usd: f64,
}

pub(super) async fn execute(
    state: &AppState,
    server: &McpServerRecord,
    evidence: &Value,
    input: &Request,
    variants: &[Value],
) -> Result<Value, AppError> {
    let cases = input.cases.as_ref().unwrap();
    let Some(budget) = &input.cognitive_budget else {
        return Err(AppError::bad_request(
            "a cognitive trial requires explicit call and USD limits",
        ));
    };
    let w = &evidence["workflows"][0];
    let calls = (variants.len() + 1) * cases.len();
    if !w["body"]["proposal"]["llm"].is_object()
        || budget.max_calls < calls
        || budget.max_cost_usd <= 0.
        || !budget.max_cost_usd.is_finite()
    {
        return Err(AppError::bad_request(
            "missing pinned LLM or insufficient cognitive trial limits",
        ));
    }
    let mut wire = vec![];
    for c in cases {
        let mut assertions = vec![];
        for a in items(&c["assertions"])? {
            if !a
                .as_object()
                .is_some_and(|o| o.len() == 2 && o.contains_key("equals"))
                || !a["property"].is_string()
            {
                return Err(AppError::bad_request(
                    "expected target property equality assertions",
                ));
            }
            assertions.push(
                json!({"kind":"object_property","property":a["property"],"equals":a["equals"]}),
            );
        }
        wire.push(
            json!({"name":c["name"],"split":c["split"],"object":c["object"],"assertions":assertions,
            "evidence":[{"object":c["object"],"revision":c["revision"]}]}),
        );
    }
    let args = json!({"workflowId":w["workflowId"],"baseRevision":w["baseRevision"],"variants":variants,"cases":wire,
        "budget":{"maxCalls":calls,"maxCostUsd":budget.max_cost_usd,"maxConcurrency":1},
        "execution":{"mode":"full_workflow","expectedGeneration":w["expectedGeneration"]}});
    let read = tool(server, "ontology_get_trial_workflow_receipt")?;
    validate_governed_foundry_server(server, read)?;
    let mut scoped = args.clone();
    scoped["_ontology"] = json!(input.ontology);
    let first = invoke_foundry_mcp_tool(
        state,
        server,
        tool(server, "ontology_trial_workflow_step")?,
        scoped,
        None,
    )
    .await?;
    let id = Uuid::parse_str(text(&first["receiptId"])?).map_err(|_| invalid())?;
    let r = invoke_foundry_mcp_tool(
        state,
        server,
        read,
        json!({"_ontology":input.ontology,"receiptId":id}),
        None,
    )
    .await?;
    check(first == r)?;
    verify(evidence, &args, &r)
}

fn projection(r: &Value, fields: &[&str]) -> Value {
    Value::Object(
        fields
            .iter()
            .map(|f| (f.to_string(), r[*f].clone()))
            .collect(),
    )
}

fn verify(evidence: &Value, args: &Value, r: &Value) -> Result<Value, AppError> {
    let e = &r["execution"];
    let w = &evidence["workflows"][0];
    let mut bound = args.clone();
    bound["ontology"] = evidence["ontology"].clone();
    bound["release"] = evidence["release"].clone();
    bound["execution"] = e.clone();
    let result_payload = projection(
        r,
        &[
            "execution",
            "blockedCounts",
            "datasetSnapshot",
            "variants",
            "results",
            "budget",
        ],
    );
    let proof = projection(
        r,
        &[
            "version",
            "receiptId",
            "ontology",
            "release",
            "workflowId",
            "baseRevision",
            "inputDigest",
            "resultDigest",
        ],
    );
    check(
        r["digestAlgorithm"] == "mdn-jcs-v1"
            && r["version"] == "mdn-workflow-trial-receipt-v1"
            && r["status"] == "completed"
            && r["blockedCounts"]["total"] == 0
            && r["budget"]["exhausted"] == false
            && r["inputDigest"] == compute_jcs_sha256_hex(&bound)
            && r["resultDigest"] == compute_jcs_sha256_hex(&result_payload)
            && r["receiptDigest"] == compute_jcs_sha256_hex(&proof)
            && r["ontology"] == evidence["ontology"]
            && r["release"] == evidence["release"]
            && r["workflowId"] == w["workflowId"]
            && r["targetType"] == w["targetType"]
            && r["baseRevision"] == w["baseRevision"]
            && e["mode"] == "full_workflow"
            && e["owner"] == evidence["owner"]
            && e["baseBodyDigest"] == w["bodyDigest"]
            && e["expectedGeneration"] == w["expectedGeneration"],
    )?;
    text(&e["actorOwner"])?;
    let mut sequences =
        vec![json!({"name":"baseline","stepsDigest":compute_jcs_sha256_hex(&w["body"]["steps"])})];
    let mut variants = vec![];
    for v in items(&args["variants"])? {
        let digest = compute_jcs_sha256_hex(&v["steps"]);
        sequences.push(json!({"name":v["name"],"stepsDigest":digest}));
        variants.push(json!({"name":v["name"],"candidateBodyDigest":digest}));
    }
    check(e["variants"] == json!(sequences))?;
    let mut cases = vec![];
    let mut expected = vec![];
    for c in items(&args["cases"])? {
        let mut case = projection(c, &["name", "split", "object"]);
        case["revision"] = c["evidence"][0]["revision"].clone();
        case["assertionsDigest"] = json!(compute_jcs_sha256_hex(&c["assertions"]));
        expected.push(case.clone());
        case["assertions"] = c["assertions"].clone();
        cases.push(case);
    }
    check(e["cases"] == json!(expected))?;
    let mut cells = vec![];
    let mut costs = BTreeMap::new();
    for cell in items(&r["results"])? {
        let variant = text(&cell["variantName"])?;
        let sequence = sequences
            .iter()
            .find(|v| v["name"] == variant)
            .ok_or_else(invalid)?;
        let c = cases
            .iter()
            .find(|c| c["name"] == cell["caseName"])
            .ok_or_else(invalid)?;
        check(
            cell["status"] == "completed"
                && cell["targetObject"] == c["object"]
                && cell["prefix"]["stepsDigest"] == sequence["stepsDigest"]
                && items(&cell["assertions"])?.len() == items(&c["assertions"])?.len()
                && cell["validation"]["skipped"] == false
                && cell["validation"]["error"].is_null(),
        )?;
        let ok = cell["validation"]["passed"] == true
            && items(&cell["assertions"])?
                .iter()
                .all(|a| a["passed"] == true);
        let cost = cell["costUsd"]
            .as_f64()
            .filter(|x| *x >= 0.)
            .ok_or_else(invalid)?;
        *costs.entry(variant).or_insert(0.0) += cost;
        cells.push(json!({"caseName":c["name"],"split":c["split"],"variant":variant,
            "passed":ok,"status":"ok","failedAssertions":if ok{vec![]}else{vec![0]},
            "resultDigest":compute_jcs_sha256_hex(cell),"latencyMs":cell["latencyMs"],"actionCount":cell["prefix"]["actionCount"]}));
    }
    let total: f64 = costs.values().sum();
    check(
        r["budget"]["callsUsed"] == cells.len()
            && r["budget"]["maxCalls"] == args["budget"]["maxCalls"]
            && (r["budget"]["costUsd"].as_f64().ok_or_else(invalid)? - total).abs() < 1e-8
            && total <= args["budget"]["maxCostUsd"].as_f64().ok_or_else(invalid)?,
    )?;
    let mut report = score(
        &json!({"targetType":w["targetType"],"receiptId":r["receiptId"],"receiptDigest":r["receiptDigest"],
        "cases":cases,"variants":variants,"cells":cells}),
    )?;
    report["proposal"] = Value::Null;
    report["execution"] = json!("full_workflow");
    report["modelCostUsd"] = json!(costs);
    Ok(report)
}

#[cfg(test)]
#[test]
fn verify_foundry_mixed_fixture_and_reject_changed_prefix() {
    let sample: Value = serde_json::from_str(include_str!("mixed.synthetic.json")).unwrap();
    let mut r = sample["receipt"].clone();
    let steps=["A","B"].map(|name|json!({"name":name,"action":"Rename",
        "input":{"object":{"object":true},"revision":{"property":"$revision"},"name":{"literal":name}}}));
    let evidence = json!({"owner":r["execution"]["owner"],"ontology":r["ontology"],"release":r["release"],
        "workflows":[{"workflowId":r["workflowId"],"baseRevision":1,"expectedGeneration":"1",
        "bodyDigest":r["execution"]["baseBodyDigest"],"targetType":"TestRecord","body":{"steps":steps}}]});
    let result = verify(&evidence, &sample["request"], &r).unwrap();
    assert_eq!(result["winner"], "lean");
    assert_eq!(result["modelCostUsd"]["lean"], 0.002);
    assert!(result["proposal"].is_null());
    r["results"][0]["prefix"]["actionCount"] = json!(100);
    assert!(verify(&evidence, &sample["request"], &r).is_err());
}
