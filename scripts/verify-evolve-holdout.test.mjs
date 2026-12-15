import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { canonicalJson } from './pack-apollo-release.mjs';
import { checkCohorts, checkReceipt, checkTraining, main, summarize } from './verify-evolve-holdout.mjs';

const hash = data => createHash('sha256').update(data).digest('hex');
const digest = obj => hash(canonicalJson(obj));
const training = [{ name: 'training', inputs: { id: 0 } }];
const cases = [{ name: 'first', inputs: { id: 1 }, assertions: [{ kind: 'validation_passed' }] },
  { name: 'second', inputs: { id: 2 } }];
const labels = { first: 'review' };
const fleet = {
  mode: 'isolated_fleet_training', deployment: false, status: 'completed_no_improvement',
  runId: 'fleet', workflow: 'workflow', revision: 1, step: 'review', receiptId: 'train',
  receiptDigest: hash('train'), caseDigest: hash(JSON.stringify(training)),
  specialistCostUsd: 0.02, totalSpendUsd: 0.03, candidate: { name: 'new', goal: 'improve' },
  before: { variant: 'baseline', configDigest: hash('old') },
  after: { variant: 'new', configDigest: hash('new') },
};

function receipt(change = () => {}) {
  const variants = [fleet.before, fleet.after].map(({ variant, configDigest }, i) =>
    ({ name: variant, configDigest, isBaseline: !i, effectiveModel: 'provider', goal: 'task' }));
  const results = variants.flatMap(v => cases.map(c => ({
    caseName: c.name, variantName: v.name, configDigest: v.configDigest, isBaseline: v.isBaseline,
    status: 'completed', trialScenarioId: v.name + c.name, costUsd: 0.001, latencyMs: 15,
    tokens: { input: 5, output: 4, total: 9, source: 'driver' },
    validation: { passed: true, output: { recommendedDisposition: v.isBaseline ? 'review' : 'wait' } },
    assertions: (c.assertions ?? []).map(a => ({ ...a, passed: true })), evalFunctions: [],
  })));
  const identity = { ontology: 'sandbox', release: 'v1', workflowId: fleet.workflow, baseRevision: 1 };
  const budget = { maxCalls: 4, maxCostUsd: 1, maxConcurrency: 2 };
  const datasetSnapshot = { caseCount: 2, release: 'v1' };
  const blockedCounts = { total: 0 };
  change({ results, variants, blockedCounts });
  const inputDigest = digest({ ...identity, budget, datasetSnapshot,
    variants: variants.map(({ effectiveModel, ...v }) => ({ ...v, model: effectiveModel })),
    cases: cases.map(c => ({ ...c, fixtureActions: [], fixtureEdits: [], evalFunctions: [],
      assertions: (c.assertions ?? []).map(a => ({ ...a, expected: true })) })) });
  const resultDigest = digest({ variants, datasetSnapshot, blockedCounts, results: results.map(
    ({ isBaseline, trialScenarioId, costUsd, latencyMs, tokens, ...rest }) => rest) });
  const anchor = { ...identity, receiptId: 'holdout', version: 'mdn-workflow-trial-receipt-v1',
    inputDigest, resultDigest };
  return { ...anchor, receiptDigest: digest(anchor), digestAlgorithm: 'mdn-jcs-v1', stepName: 'review',
    variants, results, budget: { ...budget, costUsd: 0.004 }, datasetSnapshot, blockedCounts };
}
const verify = (r, copy = structuredClone(r), examples = cases) =>
  checkReceipt(r, copy, fleet, examples, 'sandbox', labels, 'recommendedDisposition', new Set());

test('requires a locked disjoint cohort and labels only for adjudicated cases', () => {
  checkTraining(fleet, training);
  checkCohorts(training, cases, labels);
  assert.throws(() => checkTraining(fleet, cases), /mismatched/);
  assert.throws(() => checkCohorts(training, [{ name: 'renamed', inputs: { id: 0 } }], {}), /overlap/);
  assert.throws(() => checkCohorts(training, [{ name: ' training ', inputs: { id: 1 } }], {}), /overlap/);
  const object = { type: 'sample', id: 'one' };
  assert.throws(() => checkCohorts([{ ...training[0], object }], [{ ...cases[0], object }], {}), /overlap/);
  assert.throws(() => checkCohorts(training, cases, { training: 'review' }), /label/);
  assert.throws(() => checkCohorts(training, Array(9).fill(cases[0]), {}), /1–8/);
});

test('keeps losing, invalid, blocked and unlabeled cases in their respective denominators', () => {
  const rows = verify(receipt(({ results, blockedCounts }) => {
    results[1].status = 'blocked';
    blockedCounts.total++;
    results[3].validation.passed = false;
  }));
  assert.deepEqual(summarize(rows.filter(r => r.baseline)), { cases: 2, valid: 1, failed: 1, blocked: 1,
    labeled: 1, correct: 1, tokens: 18, costUsd: 0.002, meanLatencyMs: 15 });
  assert.deepEqual(summarize(rows.filter(r => !r.baseline)), { cases: 2, valid: 1, failed: 1, blocked: 0,
    labeled: 1, correct: 0, tokens: 18, costUsd: 0.002, meanLatencyMs: 15 });
});

test('checks independent copy, result digest, locked inputs, variants, coverage and usage', () => {
  const original = receipt();
  const changed = structuredClone(original);
  changed.results[0].validation.passed = false;
  assert.throws(() => verify(changed, original), /readback/);
  assert.throws(() => verify(changed), /result digest/);
  assert.throws(() => verify(original, original, cases.toReversed()), /locked cases/);
  assert.throws(() => verify(receipt(({ variants }) => { variants[0].configDigest = hash('x'); })), /training/);
  for (const [key, value] of [['caseName', 'second'], ['variantName', 'new'], ['costUsd', -1],
    ['latencyMs', -1], ['tokens', { input: 1, output: 2, total: 4 }], ['trialScenarioId', 'newfirst']]) {
    assert.throws(() => verify(receipt(({ results }) => { results[0][key] = value; })));
  }
});

test('requires isolation, refuses modified holdout and replays via independent readback only', async t => {
  const dir = mkdtempSync(join(tmpdir(), 'holdout-'));
  t.after(() => rmSync(dir, { force: true, recursive: true }));
  const save = (name, obj) => {
    const path = join(dir, name);
    writeFileSync(path, JSON.stringify(obj));
    return path;
  };
  const env = { EVOLVE_ISOLATED_FOUNDRY: '1', EVOLVE_MCP_URL: 'http://127.0.0.1:7777/mcp',
    EVOLVE_MCP_TOKEN: 'local-test', EVOLVE_ONTOLOGY: 'sandbox', EVOLVE_MAX_SPEND_USD: '1',
    EVOLVE_REPORT_PATH: save('fleet', fleet), EVOLVE_CASES_FILE: save('train', training),
    EVOLVE_HOLDOUT_REPORT_PATH: join(dir, 'report'), EVOLVE_HOLDOUT_FILE: save('cases', cases),
    EVOLVE_HOLDOUT_SHA256: hash(JSON.stringify(cases)), EVOLVE_LABELS_FILE: save('labels', { gold: labels }) };
  await assert.rejects(main(env), /opt-in/);
  env.EVOLVE_RECEIPT_FILES = JSON.stringify([save('receipt', receipt())]);
  await assert.rejects(main({ ...env, EVOLVE_MCP_URL: 'http://example.org:8888' }), /loopback/);
  await assert.rejects(main({ ...env, EVOLVE_HOLDOUT_SHA256: hash('other') }), /freeze/);
  const requests = [];
  t.mock.method(globalThis, 'fetch', async (url, options) => {
    requests.push([url, JSON.parse(options.body)]);
    assert.equal(options.redirect, 'error');
    return Response.json({ receipt: receipt() });
  });
  await main(env);
  assert.deepEqual(requests, [['http://127.0.0.1:7777/ontology/services/get_trial_workflow_receipt',
    { receiptId: 'holdout' }]]);
  const report = JSON.parse(readFileSync(env.EVOLVE_HOLDOUT_REPORT_PATH));
  assert.equal(report.before.correct, 1);
  assert.equal(report.after.correct, 0);
  assert.equal(report.rows.length, 4);
  await assert.rejects(main(env), /EEXIST/);

  // The live path sends the same cases for both variants. Labels never leave the process.
  t.mock.restoreAll();
  t.mock.method(globalThis, 'fetch', async (url, options) => {
    if (url.endsWith('/trial_workflow_step')) {
      assert.deepEqual(JSON.parse(options.body), { workflowId: fleet.workflow, baseRevision: 1, cases,
        variants: [fleet.candidate], budget: { maxCalls: 4, maxCostUsd: 1, maxConcurrency: 2 } });
      return Response.json(receipt());
    }
    return Response.json(receipt());
  });
  await main({ ...env, EVOLVE_RECEIPT_FILES: undefined, EVOLVE_ALLOW_LIVE: '1',
    EVOLVE_HOLDOUT_REPORT_PATH: join(dir, 'live') });
});
