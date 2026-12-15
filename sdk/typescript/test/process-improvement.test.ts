import assert from "node:assert/strict";
import { describe, it } from "node:test";
import {
  MdnValidationError, readWorkflowEvaluation, reviewProcess,
  type EvalRunDetail, type JsonObject, type ProcessReview, type ProcessRun,
} from "../src/index.ts";

const scope = { owner: "org:library", ontology: "Loans", workflowId: "return-books" };
const issue = "missing_return_receipt";
const at = (day: number) => `2026-01-0${day}T12:00:00Z`;

function run(revision: string, day: number, snapshotId: string): ProcessRun {
  return {
    ...scope, revision, runId: "run-" + day, observedAt: at(day), evaluator: "qa",
    evidenceKind: "execution", snapshotId, cases: [
      { caseId: "book", sourceId: snapshotId + "-1", score: 1 },
      { caseId: "disc", sourceId: snapshotId + "-2", score: revision === "v1" ? 0 : 1,
        ...(revision === "v1" ? { issue } : {}) },
    ],
  };
}

function fixture() {
  return {
    objective: { ...scope, baseRevision: "v1", proposer: "author", allowedKinds: ["workflow", "model"], allowTraining: false },
    baseline: run("v1", 1, "first"), candidate: run("v2", 2, "first"),
    catalog: [
      { kind: "model", issue, change: "Fit a classifier", revision: "v3", requiresTraining: true },
      { kind: "workflow", issue, change: "Attach the return receipt", revision: "v2", requiresTraining: false },
    ],
    adoption: { ...scope, receiptId: "publication", approvedBy: "reviewer", adoptedAt: at(3),
      baseRevision: "v1", revision: "v2", baselineRunId: "run-1", candidateRunId: "run-2", nextRunId: "run-5" },
    followup: { baseline: run("v1", 4, "second"), candidate: run("v2", 5, "second") },
  } satisfies ProcessReview;
}

function detail(id: string, passed: boolean) {
  return {
    target_kind: "agent_version", target_ref: {}, execution_mode: "trajectory_replay",
    trials_per_case: 1, aggregate_stats: { total_trials: 1 },
    run: { id, agent_id: scope.workflowId, agent_version_id: id, dataset_id: "set", score: 1,
      status: passed ? "completed" : "failed", created_at: at(1), trials_per_case: 1,
      target_kind: "agent_version", target_ref: {} },
    cases: [{ case_id: "1", kind: "final_answer", input: { final_answer: "recorded" }, expected: {},
      grading_policy: {}, passed, score: Number(passed), safety_passed: true, blocked: false,
      trials: [{ id: id + "-1", trial_index: 1, eval_run_id: id, dataset_id: "set", case_id: "1",
        kind: "final_answer", passed, score: Number(passed), safety_passed: true, blocked: false }] }],
  } as unknown as EvalRunDetail;
}
const read = (record: EvalRunDetail) => readWorkflowEvaluation(
  { getEvalRun: async () => record }, record.run.id, { ...scope, evaluator: "qa" });

describe("process improvement", () => {
  it("diagnoses before selecting an intervention, without compute endpoints", () => {
    const { objective, baseline, catalog, candidate, adoption } = fixture();
    const first = reviewProcess({ objective, baseline, catalog });
    assert.equal(first.status, "diagnosed");
    assert.deepEqual(first.diagnoses, [{ issue, caseIds: ["disc"], count: 1 }]);
    assert.deepEqual(first.proposals, [catalog[1]]);
    assert.equal(reviewProcess({ objective, baseline, catalog: catalog.slice(0, 1) }).status, "no_proposal");
    assert.equal(reviewProcess({ objective, baseline, catalog, candidate }).status, "awaiting_adoption");
    assert.equal(reviewProcess({ objective, baseline, catalog, candidate, adoption }).status, "awaiting_followup");
    const result = reviewProcess(fixture());
    assert.equal(result.status, "improved");
    assert.deepEqual(result.outcome, { before: 0.5, after: 1, resolved: 1, regressions: [] });
  });

  it("excludes regressions and ties and records failed follow-up", () => {
    const { objective, baseline, catalog, candidate } = fixture();
    candidate.cases[0]!.score = 0.9;
    assert.equal(reviewProcess({ objective, baseline, catalog, candidate }).status, "rejected");
    candidate.cases = baseline.cases;
    assert.equal(reviewProcess({ objective, baseline, catalog, candidate }).status, "rejected");
    const f = fixture();
    f.followup.candidate.cases = f.followup.baseline.cases;
    assert.equal(reviewProcess(f).status, "not_improved");
  });

  it("never upgrades reused evidence to independent improvement", () => {
    const f = fixture();
    for (const row of [f.followup.baseline, f.followup.candidate]) row.cases[1]!.sourceId = "first-2";
    assert.equal(reviewProcess(f).status, "replay_only");
    const replay = fixture();
    replay.followup.baseline.evidenceKind = replay.followup.candidate.evidenceKind = "replay";
    assert.equal(reviewProcess(replay).status, "replay_only");
  });

  it("rejects drift, mismatched evidence, self-approval and stale consumption", () => {
    const edits: ((f: ReturnType<typeof fixture>) => void)[] = [
      f => f.baseline.revision = "v0", f => f.adoption.owner = "other",
      f => f.candidate.ontology = "other", f => f.candidate.snapshotId = "other",
      f => f.candidate.cases[0]!.sourceId = "other", f => f.candidate.cases[0]!.caseId = "disc",
      f => f.candidate.cases[0]!.score = NaN, f => f.candidate.cases = [],
      f => f.candidate.evaluator = "author", f => f.candidate.revision = "v3",
      f => f.adoption.approvedBy = "author", f => f.adoption.approvedBy = "qa",
      f => f.adoption.baselineRunId = "other", f => f.adoption.candidateRunId = "other",
      f => f.followup.candidate.revision = "v1", f => f.followup.candidate.runId = "other",
      f => f.followup.baseline.runId = "run-1", f => f.followup.candidate.observedAt = at(1),
    ];
    for (const edit of edits) {
      const f = fixture();
      edit(f);
      assert.throws(() => reviewProcess(f), MdnValidationError);
    }
  });

  it("reads paired AIP Eval cases without trusting aggregate claims or treating a fixture as adoption", async () => {
    const baseline = await read(detail("v1", false));
    const row = detail("v2", true);
    const candidate = await read(row);
    const { objective, catalog, adoption } = fixture();
    catalog[1]!.issue = "final_answer";
    const input = { objective, baseline, candidate, catalog };
    assert.equal(reviewProcess(input).status, "replay_only");
    assert.throws(() => reviewProcess({ ...input, adoption }), MdnValidationError);
    row.cases[0]!.input = { final_answer: "substituted" };
    const changed = await read(row);
    assert.throws(() => reviewProcess({ ...input, candidate: changed }), MdnValidationError);
    row.cases[0]!.blocked = true;
    await assert.rejects(read(row), MdnValidationError);
  });

  it("binds Foundry aliases, MCP server and parent revision before comparing targets", async () => {
    function foundry(id: string, target: JsonObject) {
      const row = detail(id, id !== "base");
      row.execution_mode = "foundry_trial";
      row.run.target_kind = row.target_kind = "foundry_workflow_revision";
      row.run.target_ref = row.target_ref = target;
      return read(row);
    }
    const server = "031a414b-3d1c-4b13-a4ab-e6d7752d7074";
    const base = { mcp_server_id: server, workflow_id: scope.workflowId, base_revision: 1 };
    const baseline = await foundry("base", base);
    const target = { ...base, candidateRevision: 2 };
    const candidate = await foundry("new", target);
    assert.equal(candidate.revision, "2");
    assert.equal(baseline.snapshotId, candidate.snapshotId);
    const aliases = await foundry("aliases", { mcpServerId: server, workflowId: scope.workflowId,
      baseRevision: "1", candidate_revision: "2" });
    assert.equal(aliases.snapshotId, baseline.snapshotId);
    assert.equal(aliases.revision, "2");
    for (const changed of [{ ...target, base_revision: 3 }, { ...target, mcp_server_id: "other" }]) {
      assert.notEqual((await foundry("other", changed)).snapshotId, baseline.snapshotId);
    }
    for (const bad of [{ ...target, candidate_revision: 4 }, { ...target, candidateRevision: "0" },
      { ...target, base_revision: null }, { ...target, mcp_server_id: null }, { ...target, workflowId: "other" }]) {
      await assert.rejects(foundry("invalid", bad), MdnValidationError);
    }
  });

  it("checks trial witnesses even when total_trials and case summaries look complete", async () => {
    const row = detail("r", false);
    const c = row.cases[0]!;
    const witness = c.trials[0] as JsonObject;
    c.trials = [];
    await assert.rejects(read(row), MdnValidationError);
    const changes: JsonObject[] = [{ blocked: true }, { safety_passed: false }, { eval_run_id: "other" },
      { case_id: "other" }, { dataset_id: "other" }, { trial_index: 0 }, { score: null }, { passed: true }];
    for (const change of changes) {
      c.trials = [{ ...witness, ...change }];
      await assert.rejects(read(row), MdnValidationError);
    }
    row.aggregate_stats.total_trials = row.trials_per_case = row.run.trials_per_case = 2;
    c.trials = [witness, { ...witness, id: "r-2" }];
    await assert.rejects(read(row), MdnValidationError);
    c.trials = [witness, { ...witness, trial_index: 2 }];
    await assert.rejects(read(row), MdnValidationError);
    c.trials = [witness, { ...witness, id: "r-2", trial_index: 2, score: 1, passed: true }];
    assert.equal((await read(row)).cases[0]!.score, 0.5);
  });
});
