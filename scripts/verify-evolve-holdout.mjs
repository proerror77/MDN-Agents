#!/usr/bin/env node
// Isolated workflow comparisons only. A failed case remains in the denominator.
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { readFileSync, writeFileSync } from 'node:fs';
import { pathToFileURL } from 'node:url';
import { canonicalJson } from './pack-apollo-release.mjs';
import { parseFixtures } from './verify-evolve-fleet-live.mjs';

const hash = data => createHash('sha256').update(data).digest('hex');
const digest = obj => hash(canonicalJson(obj));
const money = v => Number.isFinite(v) && v >= 0;
const read = file => JSON.parse(readFileSync(file, 'utf8'));
const asHex = s => {
  assert(typeof s === 'string' && /^(sha256:)?[0-9a-f]{64}$/.test(s), 'Missing or invalid digest');
  return s.replace(/^sha256:/, '');
};

// Foundry records the parsed fixture, including defaults, in its mdn-jcs-v1 input digest.
function normalized(row) {
  const assertions = (row.assertions ?? []).map(a => {
    if (a.kind === 'tool_called') return { minCalls: 1, ...a };
    if (['validation_passed', 'link_exists', 'scenario_has_edits'].includes(a.kind)) return { expected: true, ...a };
    return a;
  });
  return { fixtureEdits: [], evalFunctions: [], ...row, name: row.name.trim(), assertions,
    fixtureActions: (row.fixtureActions ?? []).map(a => ({ input: {}, ...a })) };
}

export function checkCohorts(training, holdout, labels) {
  assert(holdout.length >= 1 && holdout.length <= 8, 'Expected 1–8 holdout fixtures');
  const used = new Set();
  for (const example of [...training, ...holdout]) {
    const { name, object, inputs, fixtureEdits, fixtureActions } = normalized(example);
    const target = object ?? inputs.object;
    const keys = ['name:' + name, 'input:' + digest({ inputs, fixtureEdits, fixtureActions })];
    if (target?.type && target.id) keys.push('object:' + digest([target.type, target.id]));
    for (const key of keys) {
      assert(!used.has(key), 'Duplicate fixture or overlap between cohorts');
      used.add(key);
    }
  }
  assert(labels && typeof labels === 'object' && !Array.isArray(labels), 'Invalid labels');
  for (const [name, value] of Object.entries(labels)) {
    assert(holdout.some(r => r.name.trim() === name) && typeof value === 'string' && value.trim(),
      'Expected one nonempty label per adjudicated holdout case');
  }
}

export function checkTraining(fleet, training) {
  assert(fleet.mode === 'isolated_fleet_training' && fleet.deployment === false &&
    ['proposal_ready', 'completed_no_improvement'].includes(fleet.status) &&
    fleet.runId && fleet.receiptId && fleet.workflow && Number.isSafeInteger(Number(fleet.revision)) &&
    Number(fleet.revision) > 0 && fleet.caseDigest === hash(JSON.stringify(training)), 'Invalid or mismatched training run');
  assert(fleet.before.variant === 'baseline' && fleet.after.variant === fleet.candidate.name &&
    fleet.candidate.name && fleet.after.variant !== 'baseline' && fleet.candidate.candidateRevision === undefined &&
    money(fleet.specialistCostUsd) && money(fleet.totalSpendUsd), 'Invalid training comparison');
  asHex(fleet.before.configDigest);
  asHex(fleet.after.configDigest);
  asHex(fleet.receiptDigest);
}

export function checkReceipt(r, readback, fleet, cases, ontology, labels, field, seen) {
  assert(digest(r) === digest(readback), 'Inline receipt differs from independent readback');
  assert(r.version === 'mdn-workflow-trial-receipt-v1' && r.digestAlgorithm === 'mdn-jcs-v1' &&
    r.receiptId && r.receiptId !== fleet.receiptId && r.workflowId === fleet.workflow &&
    r.baseRevision === Number(fleet.revision) && r.ontology === ontology && r.release &&
    (!fleet.step || r.stepName === fleet.step) && !seen.has(r.receiptId), 'Wrong or repeated receipt');
  seen.add(r.receiptId);
  const { version, receiptId, release, workflowId, baseRevision, inputDigest, resultDigest, datasetSnapshot,
    baseConfigDigest, candidateConfigDigest, candidateRevision } = r;
  assert(digest({ version, receiptId, ontology, release, workflowId, baseRevision, inputDigest, resultDigest }) ===
    r.receiptDigest, 'Invalid receipt identity');
  assert(r.variants.length === 2 && r.results.length === 2 * cases.length &&
    datasetSnapshot.caseCount === cases.length && datasetSnapshot.release === release, 'Incomplete receipt');
  const { maxCalls, maxCostUsd, maxConcurrency } = r.budget;
  const variants = r.variants.map(({ name, isBaseline, candidateRevision, configDigest, configurationDigest, goal, effectiveModel }) =>
    ({ name, isBaseline, candidateRevision, configDigest, configurationDigest, goal, model: effectiveModel }));
  assert(digest({ ontology, release, workflowId, baseRevision, candidateRevision, baseConfigDigest,
    candidateConfigDigest, variants, cases: cases.map(normalized), datasetSnapshot,
    budget: { maxCalls, maxCostUsd, maxConcurrency } }) === inputDigest, 'Receipt input differs from locked cases');
  // Match Foundry's result projection. Timing and metering are checked separately.
  const fields = ['caseName', 'variantName', 'candidateRevision', 'status', 'blockedReason', 'error',
    'targetObject', 'effectiveModel', 'configDigest', 'configurationDigest', 'finalOutput', 'scenarioDiff',
    'stepDiff', 'validation', 'assertions'];
  const results = r.results.map(cell => ({
    ...Object.fromEntries(fields.map(key => [key, cell[key]])),
    evalFunctions: cell.evalFunctions.map(({ durationMs, ...rest }) => rest),
  }));
  assert(digest({ blockedCounts: r.blockedCounts, datasetSnapshot, variants: r.variants, results }) === resultDigest,
    'Receipt result digest mismatch');
  const rows = [];
  for (const expected of [fleet.before, fleet.after]) {
    const baseline = expected === fleet.before;
    const variant = variants.find(v => v.name === expected.variant);
    assert(variant && variant.isBaseline === baseline && asHex(variant.configDigest) === asHex(expected.configDigest),
      'Configuration differs from training');
    for (const example of cases) {
      const name = example.name.trim();
      const cell = r.results.find(c => c.caseName === name && c.variantName === expected.variant);
      assert(cell && cell.isBaseline === baseline && cell.configDigest === variant.configDigest &&
        ['completed', 'blocked', 'failed'].includes(cell.status), 'Missing or mismatched trial cell');
      const { input, output, total } = cell.tokens;
      assert([input, output, total].every(v => Number.isSafeInteger(v) && v >= 0) && input + output === total &&
        money(cell.costUsd) && money(cell.latencyMs), 'Invalid usage');
      if (cell.status === 'completed') {
        assert(cell.tokens.source === 'driver' && total > 0 && cell.trialScenarioId &&
          !seen.has(cell.trialScenarioId), 'Missing driver usage or repeated Scenario');
        seen.add(cell.trialScenarioId);
      }
      const valid = cell.status === 'completed' && !cell.blockedReason && !cell.error &&
        cell.validation?.passed === true && !cell.validation.skipped &&
        Array.isArray(cell.assertions) && cell.assertions.length === (example.assertions ?? []).length &&
        cell.assertions.every((a, i) => a.passed === true && a.kind === example.assertions[i].kind) &&
        cell.evalFunctions?.length === (example.evalFunctions ?? []).length &&
        cell.evalFunctions.every(e => e.passed === true);
      const outcome = cell.validation?.output?.[field];
      rows.push({ name, baseline, status: cell.status, valid,
        correct: Object.hasOwn(labels, name) ? valid && outcome === labels[name] : null,
        costUsd: cell.costUsd, latencyMs: cell.latencyMs, input, output, total, receiptId,
        receiptDigest: r.receiptDigest, scenario: cell.trialScenarioId, configDigest: cell.configDigest });
    }
  }
  assert(money(r.budget.costUsd) && Math.abs(rows.reduce((s, row) => s + row.costUsd, 0) - r.budget.costUsd)
    <= rows.length * 0.000001 && r.blockedCounts.total === rows.filter(row => row.status === 'blocked').length,
    'Receipt accounting mismatch');
  return rows;
}

export function summarize(rows) {
  const count = predicate => rows.filter(predicate).length;
  const sum = key => rows.reduce((s, row) => s + row[key], 0);
  const valid = count(r => r.valid);
  return { cases: rows.length, valid, failed: rows.length - valid, blocked: count(r => r.status === 'blocked'),
    labeled: count(r => r.correct !== null), correct: count(r => r.correct === true),
    tokens: sum('total'), costUsd: sum('costUsd'), meanLatencyMs: sum('latencyMs') / rows.length };
}

export async function main(env = process.env) {
  const replay = env.EVOLVE_RECEIPT_FILES !== undefined;
  assert(env.EVOLVE_ISOLATED_FOUNDRY === '1' && (replay || env.EVOLVE_ALLOW_LIVE === '1'),
    'Require isolated Foundry and explicit live opt-in or recorded receipts');
  const url = new URL(env.EVOLVE_MCP_URL);
  assert(url.protocol === 'http:' && url.hostname === '127.0.0.1' && url.port && !url.password &&
    !url.username && !url.search && !url.hash && env.EVOLVE_MCP_TOKEN && env.EVOLVE_ONTOLOGY, 'Require isolated IPv4 loopback');
  const fleet = read(env.EVOLVE_REPORT_PATH);
  const training = parseFixtures(readFileSync(env.EVOLVE_CASES_FILE, 'utf8'));
  checkTraining(fleet, training);
  const raw = readFileSync(env.EVOLVE_HOLDOUT_FILE);
  assert(hash(raw) === env.EVOLVE_HOLDOUT_SHA256, 'Holdout changed after freeze');
  const cases = parseFixtures(raw.toString('utf8'));
  const source = env.EVOLVE_LABELS_FILE ? read(env.EVOLVE_LABELS_FILE) : {};
  const labels = source.gold ?? source;
  checkCohorts(training, cases, labels);
  const cap = Number(env.EVOLVE_MAX_SPEND_USD);
  assert(money(cap) && cap > 0 && cap <= 5, 'Invalid holdout cap');
  const receipts = replay ? JSON.parse(env.EVOLVE_RECEIPT_FILES).map(read) : [];
  const batches = Math.ceil(cases.length / 2);
  assert(!replay || receipts.length === batches, 'Expected one receipt per consecutive pair of cases');
  const post = async (op, params) => {
    const res = await fetch(url.origin + '/ontology/services/' + op, { method: 'POST',
      headers: { 'content-type': 'application/json', authorization: 'Bearer ' + env.EVOLVE_MCP_TOKEN },
      body: JSON.stringify(params), redirect: 'error', signal: AbortSignal.timeout(600000) });
    assert(res.ok, op + ' HTTP ' + res.status);
    return res.json();
  };
  const file = env.EVOLVE_HOLDOUT_REPORT_PATH;
  writeFileSync(file, '{"status":"incomplete"}', { flag: 'wx', mode: 0o600 });
  const rows = [], seen = new Set();
  let spent = 0, release;
  for (let i = 0; i < batches; i++) {
    const batch = cases.slice(i * 2, i * 2 + 2);
    assert(spent < cap, 'Holdout cap reached');
    const r = replay ? receipts[i] : await post('trial_workflow_step', {
      workflowId: fleet.workflow, baseRevision: Number(fleet.revision), cases: batch, variants: [fleet.candidate],
      budget: { maxCalls: 2 * batch.length, maxCostUsd: cap - spent, maxConcurrency: 2 },
    });
    const readback = await post('get_trial_workflow_receipt', { receiptId: r.receiptId });
    release ??= r.release;
    assert(release === r.release, 'Ontology release changed');
    rows.push(...checkReceipt(r, readback.receipt ?? readback, fleet, batch, env.EVOLVE_ONTOLOGY,
      labels, env.EVOLVE_OUTCOME_FIELD || 'recommendedDisposition', seen));
    spent += r.budget.costUsd;
    assert(spent <= cap, 'Holdout budget exceeded');
  }
  const before = summarize(rows.filter(r => r.baseline));
  const after = summarize(rows.filter(r => !r.baseline));
  const report = { status: 'measured', deployment: false, replay, runId: fleet.runId, release,
    trainingReceiptId: fleet.receiptId, holdoutDigest: hash(raw), labelsDigest: digest(labels),
    specialistCostUsd: fleet.specialistCostUsd, trainingCostUsd: fleet.totalSpendUsd, before, after, rows };
  writeFileSync(file, JSON.stringify(report, null, 2));
  if (before.failed || after.failed) throw new Error('Holdout contains failed or blocked cases, see report');
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  main().catch(error => { console.error(error.message); process.exitCode = 1; });
}
