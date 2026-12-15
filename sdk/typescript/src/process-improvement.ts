import type { MdnAgentClient } from "./client.ts";
import type { EvalCaseOutcomeDetail, EvalRunDetail, JsonObject, JsonValue } from "./types.ts";
import { MdnValidationError } from "./errors.ts";

export interface ProcessScope {
  owner: string;
  ontology: string;
  workflowId: string;
}

export type InterventionKind = "workflow" | "ontology" | "function" | "agent" | "model";

export interface ProcessObjective extends ProcessScope {
  baseRevision: string;
  proposer: string;
  allowedKinds: readonly InterventionKind[];
  allowTraining: boolean;
}

export interface ProcessIntervention {
  kind: InterventionKind;
  issue: string;
  revision: string;
  change: string;
  requiresTraining: boolean;
}

export interface ProcessCase {
  caseId: string;
  sourceId: string;
  score: number;
  issue?: string;
}

export interface ProcessRun extends ProcessScope {
  runId: string;
  evaluator: string;
  revision: string;
  snapshotId: string;
  cases: readonly ProcessCase[];
  evidenceKind: "execution" | "replay";
  observedAt: string;
}

export interface ProcessComparison {
  baseline: ProcessRun;
  candidate: ProcessRun;
}

/** Read back from the deployment authority. The SDK never grants approval. */
export interface ProcessAdoption extends ProcessScope {
  receiptId: string;
  approvedBy: string;
  adoptedAt: string;
  baseRevision: string;
  revision: string;
  baselineRunId: string;
  candidateRunId: string;
  nextRunId: string;
}

export interface ProcessReview {
  objective: ProcessObjective;
  baseline: ProcessRun;
  catalog: readonly ProcessIntervention[];
  candidate?: ProcessRun;
  adoption?: ProcessAdoption;
  followup?: ProcessComparison;
}

function check(condition: unknown, reason: string): asserts condition {
  if (!condition) throw new MdnValidationError(reason);
}

function ids(...values: string[]) {
  check(values.every(v => typeof v === "string" && v.length && v.trim() === v), "Missing or invalid identity");
}

function sameScope(objective: ProcessScope, observed: ProcessScope) {
  check(observed.owner === objective.owner && observed.ontology === objective.ontology &&
    observed.workflowId === objective.workflowId, "Process scope mismatch");
}

function validateRun(run: ProcessRun) {
  ids(run.runId, run.revision, run.snapshotId, run.evaluator, run.observedAt);
  check(Number.isFinite(Date.parse(run.observedAt)), "Invalid observation time");
  check(run.evidenceKind === "execution" || run.evidenceKind === "replay", "Unknown evidence kind");
  check(Array.isArray(run.cases) && run.cases.length > 0, "Missing case evidence");
  const seen = new Set<string>();
  for (const c of run.cases) {
    ids(c.caseId, c.sourceId);
    if (c.issue !== undefined) ids(c.issue);
    check(!seen.has(c.caseId), "Duplicate case");
    seen.add(c.caseId);
    check(Number.isFinite(c.score) && c.score >= 0 && c.score <= 1, "Invalid case score");
  }
}

function compare(baseline: ProcessRun, candidate: ProcessRun, issue: string) {
  const rows = new Map(candidate.cases.map(c => [c.caseId, c]));
  check(baseline.evaluator === candidate.evaluator && baseline.snapshotId === candidate.snapshotId &&
    baseline.evidenceKind === candidate.evidenceKind && baseline.cases.length === rows.size, "Unpaired evaluations");
  let before = 0, after = 0, resolved = 0;
  const regressions: string[] = [];
  for (const c of baseline.cases) {
    const next = rows.get(c.caseId);
    check(next && c.sourceId === next.sourceId, "Case or source drift");
    before += c.score;
    after += next.score;
    if (next.score < c.score || (next.issue && next.issue !== c.issue)) regressions.push(c.caseId);
    if (c.issue === issue && !next.issue && next.score > c.score) resolved++;
  }
  return { before: before / rows.size, after: after / rows.size, resolved, regressions };
}

/** Recompute every decision from caller-supplied, independently read evidence. Never dispatch a change. */
export function reviewProcess(input: ProcessReview) {
  const { objective, baseline, catalog, candidate, adoption, followup } = input;
  ids(objective.owner, objective.ontology, objective.workflowId, objective.baseRevision, objective.proposer);
  const runs = new Set<string>();
  function observe(run: ProcessRun, revision: string) {
    sameScope(objective, run);
    validateRun(run);
    check(run.revision === revision, "Stale process revision");
    check(run.evaluator !== objective.proposer, "Independent evaluator required");
    check(!runs.has(run.runId), "Reused run");
    runs.add(run.runId);
  }
  observe(baseline, objective.baseRevision);
  const issues = new Map<string, string[]>();
  for (const c of baseline.cases) {
    if (c.issue) {
      if (!issues.has(c.issue)) issues.set(c.issue, []);
      issues.get(c.issue)!.push(c.caseId);
    }
  }
  const diagnoses = Array.from(issues, ([issue, caseIds]) => ({ issue, caseIds, count: caseIds.length }))
    .sort((a, b) => b.count - a.count);
  const revisions = new Set([objective.baseRevision]);
  const eligible = catalog.filter(item => {
    ids(item.revision, item.change, item.issue);
    check(!revisions.has(item.revision), "Duplicate or stale catalog revision");
    revisions.add(item.revision);
    check(["workflow", "ontology", "function", "agent", "model"].includes(item.kind) &&
      typeof item.requiresTraining === "boolean", "Invalid intervention");
    return objective.allowedKinds.includes(item.kind) && (!item.requiresTraining || objective.allowTraining === true);
  });
  const proposals = diagnoses.flatMap(d => eligible.filter(item => item.issue === d.issue));
  const diagnosis = { diagnoses, proposals, baselineRunId: baseline.runId };
  if (!candidate) {
    check(!adoption && !followup, "Missing candidate");
    return { ...diagnosis, status: proposals.length ? "diagnosed" : "no_proposal" } as const;
  }
  const proposal = proposals.find(p => p.revision === candidate.revision);
  check(proposal, "Candidate does not match an eligible intervention");
  observe(candidate, proposal.revision);
  const comparison = compare(baseline, candidate, proposal.issue);
  const evaluation = { ...diagnosis, proposal, candidateRunId: candidate.runId, comparison };
  if (!comparison.resolved || comparison.regressions.length || comparison.after <= comparison.before) {
    check(!adoption && !followup, "Rejected change cannot support adoption");
    return { ...evaluation, status: "rejected" } as const;
  }
  if (baseline.evidenceKind === "replay") {
    check(!adoption && !followup, "Replay cannot justify adoption");
    return { ...evaluation, status: "replay_only" } as const;
  }
  if (!adoption) {
    check(!followup, "Missing adoption receipt");
    return { ...evaluation, status: "awaiting_adoption" } as const;
  }
  sameScope(objective, adoption);
  ids(adoption.receiptId, adoption.approvedBy, adoption.nextRunId, adoption.adoptedAt);
  check(adoption.approvedBy !== objective.proposer && adoption.approvedBy !== candidate.evaluator,
    "Independent approval required");
  check(adoption.baselineRunId === baseline.runId && adoption.candidateRunId === candidate.runId &&
    adoption.baseRevision === baseline.revision && adoption.revision === candidate.revision &&
    !runs.has(adoption.nextRunId) && !runs.has(adoption.receiptId) && adoption.nextRunId !== adoption.receiptId &&
    Date.parse(adoption.adoptedAt) > Math.max(Date.parse(baseline.observedAt), Date.parse(candidate.observedAt)),
  "Stale adoption receipt");
  const adopted = { ...evaluation, receiptId: adoption.receiptId };
  if (!followup) return { ...adopted, status: "awaiting_followup" } as const;
  runs.add(adoption.receiptId);
  observe(followup.baseline, baseline.revision);
  observe(followup.candidate, candidate.revision);
  check(followup.candidate.runId === adoption.nextRunId &&
    [followup.baseline, followup.candidate].every(run =>
      run.evaluator === baseline.evaluator && Date.parse(run.observedAt) > Date.parse(adoption.adoptedAt)),
  "Next run did not consume the adopted revision under the same evaluator");
  const outcome = compare(followup.baseline, followup.candidate, proposal.issue);
  const result = { ...adopted, nextRunId: adoption.nextRunId, outcome };
  const sources = new Set(baseline.cases.map(c => c.sourceId));
  if (followup.baseline.evidenceKind === "replay" || followup.baseline.snapshotId === baseline.snapshotId ||
    followup.baseline.cases.some(c => sources.has(c.sourceId))) return { ...result, status: "replay_only" } as const;
  return { ...result, status: outcome.resolved && !outcome.regressions.length && outcome.after > outcome.before
    ? "improved" : "not_improved" } as const;
}

async function contentId(value: unknown) {
  const json = JSON.stringify(value, (_, v) => v && typeof v === "object" && !Array.isArray(v)
    ? Object.fromEntries(Object.keys(v).sort().map(k => [k, v[k]])) : v);
  const digest = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(json));
  return Array.from(new Uint8Array(digest), n => n.toString(16).padStart(2, "0")).join("");
}

// Foundry persists the raw request. Match its non-null aliases before choosing a revision.
function alias(target: JsonObject, ...keys: string[]) {
  const values = keys.map(key => target[key]).filter(v => v != null);
  check(values.every(v => v === values[0]), "Conflicting Foundry target aliases");
  return values[0];
}

function positiveRevision(value: JsonValue | undefined) {
  const n = typeof value === "string" && /^\+?\d+$/.test(value.trim()) ? Number(value) : value;
  check(typeof n === "number" && Number.isInteger(n) && n > 0 && n <= 2147483647, "Invalid workflow revision");
  return String(n);
}

function trialMean(detail: EvalRunDetail, c: EvalCaseOutcomeDetail, trialIds: Set<string>) {
  check(Array.isArray(c.trials) && c.trials.length === detail.trials_per_case, "Missing Eval case trials");
  const indexes = new Set<number>();
  let score = 0, passed = true;
  for (const t of c.trials) {
    check(t && typeof t === "object" && !Array.isArray(t) && typeof t.id === "string" &&
      t.eval_run_id === detail.run.id && t.dataset_id === detail.run.dataset_id && t.case_id === c.case_id &&
      t.kind === c.kind && t.blocked === false && t.safety_passed === true && typeof t.passed === "boolean",
    "Mismatched, blocked or unsafe Eval trial");
    ids(t.id);
    const index = t.trial_index;
    check(typeof index === "number" && Number.isInteger(index) && index >= 1 && index <= detail.trials_per_case &&
      !indexes.has(index) && !trialIds.has(t.id), "Duplicate or invalid Eval trial");
    indexes.add(index);
    trialIds.add(t.id);
    check(typeof t.score === "number" && t.score >= 0 && t.score <= 1, "Missing or invalid Eval trial score");
    score += t.score;
    passed = passed && t.passed;
  }
  check(c.passed === passed, "Eval case contradicts trial outcomes");
  return score / c.trials.length;
}

/**
 * Import a recorded AIP Eval as diagnostic evidence. Even a passed trial is
 * not proof that the published process ran. Never forward prompts or answers.
 */
export async function readWorkflowEvaluation(
  client: Pick<MdnAgentClient, "getEvalRun">,
  runId: string,
  scope: ProcessScope & { evaluator: string },
): Promise<ProcessRun> {
  ids(runId, scope.owner, scope.ontology, scope.workflowId, scope.evaluator);
  const detail = await client.getEvalRun(runId);
  const { run, target_ref: target, target_kind: kind } = detail;
  check(run.id === runId && (run.status === "completed" || run.status === "failed") &&
    run.target_kind === kind && await contentId(run.target_ref) === await contentId(target),
  "Incomplete or inconsistent Eval run");
  ids(run.dataset_id, detail.execution_mode);
  check(Number.isSafeInteger(detail.trials_per_case) && detail.trials_per_case > 0 &&
    run.trials_per_case === detail.trials_per_case && detail.aggregate_stats.total_trials ===
    detail.trials_per_case * detail.cases.length, "Incomplete Eval trials");
  let revision: string;
  let parent: string[] = [];
  if (kind === "agent_version") {
    check(run.agent_id === scope.workflowId, "Agent identity mismatch");
    revision = run.agent_version_id;
  } else {
    check(kind === "foundry_workflow_revision" && target && alias(target, "workflow_id", "workflowId") === scope.workflowId &&
      target.llm == null && target.goal == null, "Expected a pinned Foundry workflow revision");
    const server = alias(target, "mcp_server_id", "foundry_mcp_server_id", "mcpServerId");
    check(typeof server === "string", "Missing Foundry server");
    ids(server);
    const base = positiveRevision(alias(target, "base_revision", "baseRevision"));
    const candidate = alias(target, "candidate_revision", "candidateRevision");
    revision = candidate === undefined ? base : positiveRevision(candidate);
    parent = [server, base];
  }
  const trialIds = new Set<string>();
  const cases = await Promise.all(detail.cases.map(async c => {
    ids(c.case_id, c.kind);
    check(c.blocked === false && c.safety_passed === true && typeof c.passed === "boolean" &&
      typeof c.score === "number" && c.score >= 0 && c.score <= 1 && c.input !== undefined && c.grading_policy !== undefined,
    "Blocked, unsafe or incomplete Eval case");
    return {
      caseId: c.case_id,
      sourceId: await contentId([c.kind, c.input, c.expected, c.grading_policy]),
      score: trialMean(detail, c, trialIds),
      ...(!c.passed ? { issue: c.kind } : {}),
    };
  }));
  const snapshotId = await contentId([kind, parent, run.dataset_id, detail.execution_mode, detail.trials_per_case,
    cases.map(c => [c.caseId, c.sourceId]).sort(([a], [b]) => a! < b! ? -1 : a! > b! ? 1 : 0)]);
  const observed: ProcessRun = {
    owner: scope.owner, ontology: scope.ontology, workflowId: scope.workflowId, evaluator: scope.evaluator,
    revision, runId, snapshotId, cases, observedAt: run.created_at, evidenceKind: "replay",
  };
  validateRun(observed);
  return observed;
}
