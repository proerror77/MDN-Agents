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
