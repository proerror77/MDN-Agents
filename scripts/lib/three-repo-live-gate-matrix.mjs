// The release manifest remains authoritative for released siblings. Candidate
// runs share its contract checks, but never copy release or asset attestations.
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { readFileSync } from "node:fs";

const release = JSON.parse(readFileSync(new URL("../../release/three-repo-manifest.json", import.meta.url)));
const agentsSha = execFileSync("git", ["rev-parse", "HEAD"], { encoding: "utf8" }).trim();
if (process.env.GITHUB_ACTIONS === "true") assert.equal(agentsSha, process.env.GITHUB_SHA, "Agents checkout SHA");

const { MDN_EVENT_PAGE_FOUNDRY_SHA: foundrySha, MDN_CANDIDATE_APOLLO_SHA: apolloSha } = process.env;
for (const sha of [foundrySha, apolloSha]) assert.match(sha, /^[a-f0-9]{40}$/);
const { mdnFoundry, mdnApollo, mdnAgents } = release.repos;
const candidate = {
  schemaVersion: release.schemaVersion,
  contracts: release.contracts,
  repos: {
    mdnFoundry: { repository: mdnFoundry.repository, sha: foundrySha, engineEntrypoints: mdnFoundry.engineEntrypoints },
    mdnApollo: { repository: mdnApollo.repository, sha: apolloSha, entrypoints: mdnApollo.entrypoints },
    mdnAgents: {
      repository: mdnAgents.repository, sha: agentsSha,
      packerScript: mdnAgents.packerScript, packerTestScript: mdnAgents.packerTestScript,
    },
  },
};

const scenarios = [
  "1.1_foundry_object_change_wakes_existing_session",
  "1.2_atomic_audit_and_dropped_response_replay_idempotency",
  "1.3_foundry_wake_permission_fail_closed",
  "1.4_1.5_closed_loop_governed_action_tool_result_and_worker_restart_recovery",
  "1.6_native_foundry_event_pages",
  "1.7_foundry_rule_starts_one_agent_run",
  "2.1_agents_apollo_hub_channel_registration_zero_skip",
  "2.2_apollo_real_agents_artifacts_vm_and_k8s_zero_skip",
  "2.3_apollo_step1_correctness_suite_zero_skip",
  "2.4_real_packer_hub_spoke_vm_tamper_and_full_partial_rollback",
  "3.1_evolve_autonomous_multi_round_cost_reduction_apollo_readback_zero_skip",
];

function verify(report, manifest) {
  assert.equal(report.schemaVersion, "three-repo-live-gate-report.v1");
  assert.equal(report.gate, "three_repo_live_integration_gate");
  assert.equal(report.status, "passed");
  assert.equal(report.zeroSkipEnforced, true);
  assert.equal(report.totalScenarios, scenarios.length);
  assert.equal(report.passedScenarios, scenarios.length);
  assert.equal(report.failedScenarios, 0);
  assert.equal(report.skippedScenarios, 0);
  const { repos } = manifest;
  assert.deepEqual(report.repos, {
    mdnAgents: { repository: mdnAgents.repository, sha: agentsSha },
    mdnFoundry: { repository: mdnFoundry.repository, sha: repos.mdnFoundry.sha },
    mdnFoundryEventPages: { repository: mdnFoundry.repository, sha: foundrySha },
    mdnApollo: { repository: mdnApollo.repository, sha: repos.mdnApollo.sha },
  });
  assert.deepEqual(report.scenarios.map(s => s.name).sort(), [...scenarios].sort());
  for (const { name, status, details } of report.scenarios) {
    assert.equal(status, "passed", name);
    assert.ok(details && Object.keys(details).length, name + " lacks evidence");
    if (/^2\.[123]_/.test(name)) {
      const { tests, pass, fail, cancelled, skipped, todo } = details.counts;
      assert.ok(Number.isInteger(tests) && tests > 0, name);
      assert.deepEqual([pass, fail, cancelled, skipped, todo], [tests, 0, 0, 0, 0], name);
    }
  }
  const native = report.scenarios.find(s => s.name === "1.6_native_foundry_event_pages").details;
  assert.equal(native.sessionEvents, 6);
  assert.equal(native.replayedWakes, 4);
  assert.equal(native.pushFirstDuplicates, 2);
  assert.equal(native.dispatchedAfterReplay, 2);
  assert.equal(native.unsupportedPolicyStatus, 400);
  assert.equal(Object.keys(native.cursors).length, 3);
  for (const kind of ["subscribe_changes", "watch_machinery_process", "inbound_listeners"]) {
    assert.match(native.cursors[kind], new RegExp("^v1:" + kind + ":[0-9a-f-]{36}:[0-9]+$"));
  }

  const { delivered, lostReply, refused, sessions } = report.scenarios
    .find(s => s.name === "1.7_foundry_rule_starts_one_agent_run").details;
  const { runs, sessions: initialSessions } = delivered.before;
  assert.ok([runs, initialSessions].every(n => Number.isSafeInteger(n) && n >= 0));
  const counts = n => ({ runs: runs + n, sessions: initialSessions + n });
  assert.deepEqual(delivered.after, counts(1));
  assert.deepEqual(lostReply.before, counts(1));
  assert.deepEqual(lostReply.afterLoss, counts(2));
  assert.deepEqual(lostReply.after, counts(2));
  for (const check of [refused, sessions]) {
    assert.deepEqual(check.before, counts(2));
    assert.deepEqual(check.after, counts(2));
  }
  assert.equal(delivered.state, "delivered");
  assert.equal(lostReply.initialState, "delivery_unknown");
  assert.equal(lostReply.state, "delivered");
  assert.match(delivered.runId, /^[a-f0-9-]{36}$/);
  assert.match(lostReply.firstRunId, /^[a-f0-9-]{36}$/);
  assert.notEqual(lostReply.firstRunId, delivered.runId);
  assert.equal(lostReply.retryRunId, lostReply.firstRunId, "Lost reply retry must recover the original run");
  assert.equal(refused.state, "rejected");
  assert.equal(refused.status, 400);
  assert.equal(refused.businessCode, refused.code ?? `HTTP_${refused.status}`);
  assert.deepEqual([delivered.requests, lostReply.requests, refused.requests], [1, 2, 1]);
  assert.equal(sessions.status, 403);
}

const [command, matrix, path] = process.argv.slice(2);
if (command === "candidate-manifest") {
  console.log(JSON.stringify(candidate, null, 2));
} else {
  assert.equal(command, "verify");
  assert.ok(matrix === "release" || matrix === "candidate");
  const report = JSON.parse(readFileSync(path));
  const { status, repos, totalScenarios, passedScenarios, failedScenarios, skippedScenarios, durationMs } = report;
  console.log(JSON.stringify({ matrix, status, repos, totalScenarios, passedScenarios, failedScenarios, skippedScenarios, durationMs }, null, 2));
  verify(report, matrix === "release" ? release : candidate);
}
