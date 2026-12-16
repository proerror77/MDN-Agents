use super::*;
fn receipt() -> Value {
    let mut cases = Vec::new();
    let mut cells = Vec::new();
    for split in ["train", "holdout"] {
        cases.push(
            json!({"name":split,"split":split,"object":{"type":"Lead","id":split},
            "revision":1,"assertions":[{"property":"checked","equals":true}]}),
        );
        for (variant, action_count) in [("baseline", 2), ("check", 1)] {
            cells.push(
                json!({"variant":variant,"caseName":split,"split":split,"passed":true,
                "status":"ok","actionCount":action_count,"failedAssertions":[],"skippedSteps":[],
                "resultDigest":"a".repeat(64),"latencyMs":5}),
            );
        }
    }
    let mut r = json!({"workflowId":Uuid::new_v4(),"owner":"org","actorOwner":"analyst","ontology":"CRM",
        "release":"a".repeat(64),"createdAt":"2026-05-20T05:00:00Z","targetType":"Lead",
        "baseBodyDigest":"b".repeat(64),"baseRevision":4,"publicationGeneration":"5",
        "variants":[{"name":"check","candidateBodyDigest":"c".repeat(64),
            "steps":[{"action":"Check","name":"Check","input":{}}]}],
        "cases":cases,"cells":cells,"receiptId":Uuid::new_v4()});
    r["receiptDigest"] = json!(compute_jcs_sha256_hex(&r));
    r
}

#[test]
fn diagnose_ranks_verified_failures_and_preserves_dependencies() {
    let w = json!({"workflowId":"w1","baseRevision":1,"expectedGeneration":"2",
        "body":{"steps":[{"name":"a","input":{},"action":"Check"},{"name":"b","input":{},"action":"Check"}]},
        "runs":[{"workflowRevision":1,"publicationGeneration":"2","state":"failed","attempts":2,"steps":[]}]});
    let e = json!({"workflows":[{"workflowId":"w0","body":{"steps":[]},"runs":[]},w]});
    let report = diagnose(&e).unwrap();
    assert_eq!(report["workflows"][0]["priority"], 3);
    assert_eq!(
        report["workflows"][0]["variants"][0]["name"],
        "deduplicate1"
    );
    let mut steps = w["body"]["steps"].as_array().unwrap().clone();
    steps.push(json!({"name":"c","action":"Review","input":{"result":{"step":"b"}}}));
    assert!(derived(&steps).is_empty());
}

#[test]
fn paired_trials_are_not_live_improvement() {
    let r = receipt();
    let summary = score(&r).unwrap();
    assert_eq!(summary["status"], "replay_only");
    assert_eq!(summary["proposal"]["variant"], "check");
    let mut failed = r.clone();
    failed["cells"][0]["status"] = json!("failed");
    failed["cells"][0]["passed"] = json!(false);
    let report = score(&failed).unwrap();
    assert_eq!(report["metrics"]["check"]["avoidedFailures"], 1);
    assert!(report["proposal"].is_null());
    let mut branch = r.clone();
    branch["branch"] = json!({"branchRevision":2});
    assert!(score(&branch).unwrap()["proposal"].is_null());
    let mut regression = r.clone();
    regression["cells"][3]["passed"] = json!(false);
    regression["cells"][3]["failedAssertions"] = json!([0]);
    assert_eq!(score(&regression).unwrap()["status"], "no_improvement");
}

#[test]
fn reject_forged_or_unpaired_receipt() {
    let r = receipt();
    let e = json!({"owner":"org","ontology":"CRM","release":r["release"],"workflows":[{"workflowId":r["workflowId"],"targetType":"Lead"}]});
    let id = serde_json::from_value(r["receiptId"].clone()).unwrap();
    verify_receipt(&r, &e, id).unwrap();
    let mut changed = r.clone();
    changed["cells"][0]["actionCount"] = json!(3);
    assert!(verify_receipt(&changed, &e, id).is_err());
    for (path, wrong) in [
        ("/cells/1", r["cells"][0].clone()),
        ("/cells/2/split", json!("train")),
        ("/cases/0/object/id", json!("holdout")),
        ("/cells/0/status", json!("failed")),
    ] {
        let mut bad = r.clone();
        *bad.pointer_mut(path).unwrap() = wrong;
        assert!(score(&bad).is_err(), "{path}");
    }
}

#[test]
fn only_distinct_post_adoption_executions_and_independent_outcomes_count() {
    let r = receipt();
    let run = |time: &str, generation: &str, revision: u32, accepted: bool| {
        json!({
            "runId":Uuid::new_v4(),"actor":"runner","reviewer":"judge","accepted":accepted,
            "adjudicatedAt":time,"observedAt":time,"admittedAt":time,"state":"completed","attempts":1,
            "object":{"type":"Lead","id":"new"},"publicationGeneration":generation,"workflowRevision":revision
        })
    };
    let mut w = json!({"workflowId":r["workflowId"],"baseRevision":8,"expectedGeneration":"6",
        "body":{"steps":r["variants"][0]["steps"]},"baselineGeneration":"5","attribution":{"status":"verified"},
        "promotion":{"receiptId":r["receiptId"],"receiptDigest":r["receiptDigest"],"workflowId":r["workflowId"],
            "generation":"6","expectedGeneration":"5","candidateRevision":8,"baseRevision":4,
            "publisher":"publisher","proposer":"analyst","approvedBy":"chief","variant":"check",
            "adoptedAt":"2026-05-21T12:00:00Z"},
        "runs":[run("2026-05-22T12:00:00Z","6",8,true)],
        "previousRuns":[run("2026-05-18T12:00:00Z","5",4,false)]});
    assert_eq!(followup(&w, &r).unwrap()["status"], "improved");
    let mut stale = w.clone();
    stale["promotion"]["receiptId"] = json!(Uuid::new_v4());
    assert_eq!(
        followup(&stale, &r).unwrap()["reason"],
        "no_matching_publication"
    );
    stale = w.clone();
    stale["promotion"]["generation"] = json!("7");
    stale["expectedGeneration"] = json!("7");
    stale["runs"][0]["publicationGeneration"] = json!("7");
    assert!(followup(&stale, &r).is_err());
    w["runs"][0]["reviewer"] = json!("analyst");
    assert!(followup(&w, &r).is_err());
    w["runs"][0]["accepted"] = Value::Null;
    assert_eq!(followup(&w, &r).unwrap()["status"], "replay_only");
    w["runs"][0]["publicationGeneration"] = json!("5");
    assert!(followup(&w, &r).is_err());
}

fn related_receipt() -> Value {
    let mut r = receipt();
    r["relatedContractDigest"] = json!("a".repeat(64));
    r["variants"][0]["name"] = json!("related0");
    r["variants"][0]["steps"][0]["input"] = json!({"lead":{"object":true}});
    r["variants"][0]["steps"][0]["skipIfUnrelated"] = json!({"property":"kind",
        "values":["optional"],"relatedType":"Ticket","idPrefix":"ticket-","maxIdLength":80});
    let mut cases = vec![];
    let mut cells = vec![];
    for (name, split, required) in [
        ("empty", "train", false),
        ("linked", "train", true),
        ("held", "holdout", false),
        ("held-linked", "holdout", true),
    ] {
        let mut case = r["cases"][0].clone();
        case["name"] = json!(name);
        case["object"]["id"] = json!(name);
        case["split"] = json!(split);
        case["relatedAssertion"] = json!({"type":"Ticket","property":"status","idPrefix":"ticket-",
            "maxIdLength":80,"expected":required.then_some("resolved")});
        cases.push(case);
        for variant in ["baseline", "related0"] {
            let skip = !required && variant == "related0";
            let mut cell = json!({"variant":variant,"caseName":name,"split":split,"passed":true,
                "status":"ok","actionCount":u64::from(!skip),"failedAssertions":[],"skippedSteps":[],
                "relatedBeforeDigest":"b".repeat(64),"relatedAfterDigest":"c".repeat(64),
                "relatedCounterexample":required,"resultDigest":"d".repeat(64),"latencyMs":2});
            if skip {
                cell["skippedSteps"] = json!(["Check"]);
            }
            cells.push(cell);
        }
    }
    r["cases"] = json!(cases);
    r["cells"] = json!(cells);
    r
}

#[test]
fn related_trials_require_matching_proof_of_skips_and_retained_transitions() {
    let r = related_receipt();
    let report = score(&r).unwrap();
    assert_eq!(report["proposal"]["variant"], "related0");
    assert_eq!(related::savings(&report["metrics"], "related0").unwrap(), 2);
    for (path, wrong) in [
        ("/relatedContractDigest", Value::Null),
        ("/cases/1/relatedAssertion/idPrefix", json!("another-")),
        ("/cases/2/relatedAssertion", Value::Null),
        ("/cells/3/relatedBeforeDigest", json!("e".repeat(64))),
        ("/cells/1/skippedSteps", json!(["other"])),
        ("/cells/5/relatedAfterDigest", Value::Null),
        ("/cells/1/failedAssertions", json!([2])),
        ("/cells/3/relatedCounterexample", json!("yes")),
    ] {
        let mut bad = r.clone();
        *bad.pointer_mut(path).unwrap() = wrong;
        assert!(score(&bad).is_err(), "{path}");
    }
    for (path, wrong) in [
        ("/cells/3/relatedCounterexample", json!(false)),
        ("/cells/3/relatedAfterDigest", json!("a".repeat(64))),
        ("/cases/2/relatedAssertion/expected", json!("active")),
    ] {
        let mut bad = r.clone();
        *bad.pointer_mut(path).unwrap() = wrong;
        assert!(score(&bad).unwrap()["proposal"].is_null(), "{path}");
    }
    let mut control = r;
    control["variants"][0]["steps"][0]
        .as_object_mut()
        .unwrap()
        .remove("skipIfUnrelated");
    assert!(score(&control).unwrap()["proposal"].is_null());
}

#[test]
fn related_replay_rejects_target_drift_even_with_passing_assertions() {
    let mut r = related_receipt();
    r["cells"][5]["resultDigest"] = json!("f".repeat(64));
    let report = score(&r).unwrap();
    assert_eq!(report["relatedEvidence"]["verified"], false);
    assert!(report["proposal"].is_null());
}

#[test]
fn related_replay_requires_a_witness_in_each_split() {
    for index in [2, 6] {
        let mut r = related_receipt();
        // Match baseline and candidate flags to isolate the missing witness.
        for i in index..=index + 1 {
            r["cells"][i]["relatedCounterexample"] = json!(false);
        }
        let report = score(&r).unwrap();
        assert_eq!(report["relatedEvidence"]["verified"], false);
        assert!(report["proposal"].is_null());
    }
}

#[test]
fn related_changes_are_bounded_to_one_preserved_step_and_independent_cases() {
    let r = related_receipt();
    let cases = items(&r["cases"]).unwrap();
    let guard = &r["variants"][0]["steps"][0]["skipIfUnrelated"];
    let mut input = json!({"mcp_server_id":Uuid::new_v4(),"ontology":"CRM",
        "related_guard_candidates":[{"step":"Check","skipIfUnrelated":guard}],"related_counterexample_count":1});
    let mut w = json!({"body":{"steps":[{"name":"Check","action":"Check","input":{"lead":{"object":true}}}]}});
    let control = json!({"name":"guard0","steps":[{"name":"Check","action":"Check","input":{"lead":{"object":true}},
        "when":{"property":"kind","equals":"required"}}]});
    let attempt = |input: &Value, w: &Value, fresh| {
        let mut variants = vec![control.clone()];
        let request = serde_json::from_value(input.clone()).unwrap();
        related::append(&request, w, cases, &mut variants, fresh).map(|_| variants)
    };
    assert_eq!(
        attempt(&input, &w, true).unwrap()[1]["steps"],
        r["variants"][0]["steps"]
    );
    assert!(attempt(&input, &w, false).is_err());
    for bindings in [
        json!({}),
        json!({"lead":{"property":"leadId"}}),
        json!({"lead":{"literal":"fixed"}}),
        json!({"lead":{"object":false}}),
        json!({"lead":{"object":true},"extra":{"object":true}}),
        json!({"lead":{"object":true},"extra":{"literal":1}}),
    ] {
        let mut altered = w.clone();
        altered["body"]["steps"][0]["input"] = bindings.clone();
        assert!(attempt(&input, &altered, true).is_err(), "{bindings}");
    }
    for (path, bad) in [
        ("/related_counterexample_count", json!(0)),
        ("/related_counterexample_count", json!(2)),
        ("/related_guard_candidates/0/step", json!("Other")),
        (
            "/related_guard_candidates/0/skipIfUnrelated/values",
            json!(["required"]),
        ),
        (
            "/related_guard_candidates/0/skipIfUnrelated/values",
            json!(["duplicate", "duplicate"]),
        ),
    ] {
        let mut altered = input.clone();
        *altered.pointer_mut(path).unwrap() = bad;
        assert!(attempt(&altered, &w, true).is_err(), "{path}");
    }
    w["body"]["steps"][0]["repeat"] = json!(2);
    assert!(attempt(&input, &w, true).is_err());
    w["body"]["steps"][0]
        .as_object_mut()
        .unwrap()
        .remove("repeat");
    input["related_guard_candidates"][0]["skipIfUnrelated"]["action"] = json!("Other");
    assert!(attempt(&input, &w, true).is_err());
}
