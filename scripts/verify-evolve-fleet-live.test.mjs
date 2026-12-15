import test from 'node:test';
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { withSyntheticWorkbench, parseFixtures, turnsOf, trialSummary } from './verify-evolve-fleet-live.mjs';

test('requires explicit isolated and live opt-ins before startup', () => {
  for (const env of [{}, { EVOLVE_ALLOW_LIVE: '1' }, { EVOLVE_ISOLATED_FOUNDRY: '1' }]) {
    const p = spawnSync(process.execPath, [fileURLToPath(new URL('./verify-evolve-fleet-live.mjs', import.meta.url))],
      { env, encoding: 'utf8' });
    assert.equal(p.status, 1);
    assert.match(p.stderr, /Require EVOLVE_ALLOW_LIVE/);
  }
});

test('case inputs remain explicit and names are unique', () => {
  const row = { name: 'invoice', inputs: {}, fixtureEdits: [], assertions: [] };
  assert.deepEqual(parseFixtures(JSON.stringify([row])), [row]);
  for (const bad of [[], [row, row], [{ name: 'no inputs' }], [{ ...row, unsupported: true }]]) {
    assert.throws(() => parseFixtures(JSON.stringify(bad)));
  }
});

test('require pack-bound, metered, distinct child sessions and linked outputs', () => {
  const c = { provider: 'provider', model: 'model' };
  const roles = ['analysis', 'test_creation', 'model_swapping', 'prompt_engineering', 'evaluation', 'proposal_writing'];
  const nodes = roles.map(role => ({ id: role, status: 'completed', role, specialist_session_id: role, handoff_event_id: role,
    metrics: { from_workflow_pack: true, pack_installation_id: 'pack' }, started_at: '2026-01-01', completed_at: '2026-01-02' }));
  const artifacts = roles.map((role, i) => ({
    artifact_kind: 'specialist_model_turn', digest: role, node_id: role, payload: {
      role, ...c, specialist_session_id: role, agent_version_id: role, input_digest: 'input',
      upstream_digests: roles.slice(0, i), result: { selection: 2 },
      usage: { total_tokens: 3, prompt_tokens: 2, completion_tokens: 1, estimated_cost_usd: 0.001 },
    },
  }));
  assert.equal(turnsOf({ nodes, artifacts }, 'pack', c).length, 6);
  for (const damage of [
    d => d.artifacts.pop(), d => { d.artifacts[4].payload.upstream_digests = []; },
    d => { d.artifacts[3].payload.usage.total_tokens = 0; }, d => { d.nodes[5].metrics.from_workflow_pack = false; },
    d => { d.nodes[2].specialist_session_id = d.artifacts[2].payload.specialist_session_id = roles[0]; },
  ]) {
    const d = structuredClone({ nodes, artifacts });
    damage(d);
    assert.throws(() => turnsOf(d, 'pack', c));
  }
});

test('EvalRun and every trial must match persisted receipt and frozen cases', () => {
  const receipt = { foundry_receipt_id: 'receipt', foundry_receipt_digest: 'hash' };
  const setup = { datasetId: 'dataset', runId: 'job', ids: ['case1', 'case2'] };
  const detail = {
    run: { id: 'eval', status: 'completed', dataset_id: 'dataset', target_kind: 'foundry_workflow_revision',
      target_ref: { is_baseline: true, evolve_run_id: 'job', variant_name: 'baseline' },
      details: { readback_verified: true, ...receipt } },
    cases: setup.ids.map(id => ({ trials: [{ case_id: id, eval_run_id: 'eval', ...receipt, blocked: false,
      total_tokens: 128, estimated_cost_usd: 0.01, score: 1, latency_ms: 500,
      details_json: { variant_name: 'baseline', status: 'completed' } }] })),
  };
  assert.equal(trialSummary(detail, receipt, setup, true).costUsd, 0.02);
  for (const damage of [
    d => { d.run.details.readback_verified = false; },
    d => { d.cases[0].trials[0].foundry_receipt_digest = 'wrong'; },
    d => { d.cases[0].trials[0].estimated_cost_usd = null; },
    d => { d.cases[0].trials[0].blocked = true; },
    d => { d.cases[0].trials[0].case_id = 'case2'; },
  ]) {
    const d = structuredClone(detail);
    damage(d);
    assert.throws(() => trialSummary(d, receipt, setup, true));
  }
});

test('synthetic Workbench rejects non-loopback services before starting anything', async () => {
  const previous = process.env.MDN_AGENTS_API_BIN;
  process.env.MDN_AGENTS_API_BIN = process.execPath;
  try {
    const endpoint = 'http://127.0.0.1:1234/mcp';
    const external = 'https://remote.invalid:443/v1';
    await assert.rejects(withSyntheticWorkbench({ endpoint, modelURL: external }), /IPv4 loopback/);
    await assert.rejects(withSyntheticWorkbench({ endpoint: external, modelURL: endpoint }), /IPv4 loopback/);
  } finally {
    if (previous === undefined) delete process.env.MDN_AGENTS_API_BIN;
    else process.env.MDN_AGENTS_API_BIN = previous;
  }
});
