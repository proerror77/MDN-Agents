#!/usr/bin/env node
// Opt-in local integration only. See docs/evolve-fleet-live.md.
// Only the operator's isolated Foundry gateway and metered model proxy are external to this run.
import assert from 'node:assert/strict';
import { execFileSync, spawn } from 'node:child_process';
import { createHash, randomBytes } from 'node:crypto';
import { once } from 'node:events';
import { accessSync, constants, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath, pathToFileURL } from 'node:url';

const root = fileURLToPath(new URL('../', import.meta.url));
const roles = ['analysis', 'test_creation', 'model_swapping', 'prompt_engineering', 'evaluation', 'proposal_writing'];
const tools = ['inspect_workflow_revisions', 'check_model_clearance', 'trial_workflow_step',
  'get_trial_workflow_receipt', 'create_workflow_candidate_revision'].map(name => 'ontology_' + name);
const secret = () => randomBytes(24).toString('hex');
const sha256 = data => createHash('sha256').update(data).digest('hex');
const positive = v => Number.isFinite(v) && v > 0;
const input = key => {
  const value = process.env[key]?.trim();
  assert(value, 'Missing ' + key);
  return value;
};
function localURL(key, value = input(key)) {
  const url = new URL(value);
  assert(url.protocol === 'http:' && url.hostname === '127.0.0.1' && url.port &&
    !url.username && !url.password && !url.search && !url.hash, key + ' must use IPv4 loopback');
  return url.href.replace(/\/$/, '');
}
export function parseFixtures(raw) {
  const rows = JSON.parse(raw);
  assert(Array.isArray(rows) && rows.length >= 1 && rows.length <= 50, 'Expected 1–50 training fixtures');
  const names = new Set();
  const fields = ['name', 'inputs', 'object', 'fixtureActions', 'fixtureEdits', 'evidence', 'assertions', 'evalFunctions'];
  for (const row of rows) {
    assert(typeof row.name === 'string' && row.name.trim() && !names.has(row.name), 'Duplicate or missing fixture name');
    assert(row.inputs && typeof row.inputs === 'object' && !Array.isArray(row.inputs), 'Each fixture requires inputs');
    assert(Object.keys(row).every(k => fields.includes(k)), 'Unexpected fixture field');
    names.add(row.name);
  }
  return rows;
}

function config() {
  const bootstrap = process.env.EVOLVE_BOOTSTRAP_ONLY === '1';
  if (!bootstrap) {
    assert(process.env.EVOLVE_ALLOW_LIVE === '1' && process.env.EVOLVE_ISOLATED_FOUNDRY === '1',
      'Require EVOLVE_ALLOW_LIVE=1 and EVOLVE_ISOLATED_FOUNDRY=1 for paid isolated trials');
  }
  const bin = resolve(input('MDN_AGENTS_API_BIN'));
  accessSync(bin, constants.X_OK);
  const cases = parseFixtures(readFileSync(input('EVOLVE_CASES_FILE'), 'utf8'));
  const limit = Number(input('EVOLVE_MAX_SPEND_USD'));
  const pricing = {
    per_1k_prompt_tokens_cents: Number(input('EVOLVE_PROMPT_CENTS_PER_1K')),
    per_1k_completion_tokens_cents: Number(input('EVOLVE_COMPLETION_CENTS_PER_1K')),
  };
  assert(positive(limit) && limit <= 5 && Object.values(pricing).every(positive), 'Invalid pricing or budget');
  return {
    bootstrap, bin, cases, limit, pricing,
    output: resolve(input('EVOLVE_REPORT_PATH')),
    provider: input('EVOLVE_PROVIDER'), model: input('EVOLVE_MODEL'),
    modelURL: localURL('EVOLVE_MODEL_BASE_URL'), endpoint: localURL('EVOLVE_MCP_URL'),
    modelKey: input('EVOLVE_MODEL_API_KEY'), bearer: input('EVOLVE_MCP_TOKEN'),
    ontology: input('EVOLVE_ONTOLOGY'), workflow: input('EVOLVE_WORKFLOW_ID'),
    step: process.env.EVOLVE_STEP_ID || undefined, revision: input('EVOLVE_BASE_REVISION'),
  };
}

const docker = (...args) => execFileSync('docker', args, { encoding: 'utf8', stdio: 'pipe' }).trim();
async function waitFor(check, label) {
  for (let i = 0; i < 180; i++) {
    if (await check()) return;
    await delay(500);
  }
  throw new Error(label + ' startup timed out');
}
async function start(c, resources, syntheticToken) {
  const startContainer = (image, port, env) => {
    const id = docker('run', '--rm', '-d', '-p', '127.0.0.1::' + port,
      ...env.flatMap(pair => ['-e', pair]), image);
    resources.containers.push(id);
    return docker('port', id, port + '/tcp').split('\n')[0];
  };
  const pw = secret(), token = secret();
  const addr = startContainer('postgres:17', 5432, ['POSTGRES_PASSWORD=' + pw]);
  const vault = 'http://' + startContainer('hashicorp/vault:1.17', 8200,
    ['VAULT_DEV_ROOT_TOKEN_ID=' + token, 'VAULT_DEV_LISTEN_ADDRESS=0.0.0.0:8200']);
  await waitFor(async () => {
    try {
      docker('exec', resources.containers[0], 'pg_isready', '-h', '127.0.0.1', '-U', 'postgres');
      return (await fetch(vault + '/v1/sys/health')).ok;
    } catch { return false; }
  }, 'Postgres/Vault');
  const seed = await fetch(vault + '/v1/secret/data/mcp/evolve', {
    method: 'POST', headers: { 'x-vault-token': token, 'content-type': 'application/json' },
    body: JSON.stringify({ data: { bearer_token: c.bearer } }),
  });
  assert(seed.ok, 'Could not seed disposable MCP credential');
  const socket = createServer().listen(0, '127.0.0.1');
  await once(socket, 'listening');
  const port = socket.address().port;
  await new Promise(resolve => socket.close(resolve));
  const base = 'http://127.0.0.1:' + port;
  if (syntheticToken) resources.baseUrl = base;
  const child = resources.api = spawn(c.bin, [], { cwd: root, stdio: ['ignore', 'ignore', 'pipe'], env: {
    PATH: process.env.PATH, HOME: resources.work,
    ...(syntheticToken ? { MDN_AGENTS_DEV_ADMIN_TOKEN: syntheticToken } : {}),
    MDN_AGENTS_ADDR: '127.0.0.1:' + port, MDN_AGENTS_WORKSPACE_ROOT: resources.work,
    DATABASE_URL: 'postgres://postgres:' + pw + '@' + addr + '/postgres',
    MDN_AGENTS_EXECUTION_WORKER: 'queue', MDN_AGENTS_INSECURE_DEV_AUTH: 'true',
    MDN_AGENTS_SECRET_PROVIDER: 'vault', MDN_AGENTS_VAULT_ADDR: vault,
    MDN_AGENTS_VAULT_TOKEN: token, MDN_AGENTS_VAULT_MOUNT: 'secret',
    MDN_AGENTS_MCP_ALLOWED_HOSTS: '127.0.0.1', MDN_AGENTS_EVAL_ALLOWED_HOSTS: '127.0.0.1',
    MDN_AGENTS_EVAL_JUDGE_TIMEOUT_SECONDS: '120', MDN_AGENTS_EVOLVE_LLM_API_KEY: c.modelKey,
  }});
  let startupError = '';
  child.stderr.on('data', d => { startupError = (startupError + d).slice(-1000); });
  await once(child, 'spawn');
  await waitFor(async () => {
    if (child.exitCode !== null) throw new Error('Agents exited before readiness: ' +
      [token, pw, c.bearer, c.modelKey, syntheticToken].filter(Boolean).reduce((s, v) => s.replaceAll(v, '[redacted]'), startupError));
    return fetch(base + '/healthz').then(r => r.ok, () => false);
  }, 'API');
  return async (path, payload) => {
    const res = await fetch(base + '/api/' + path, {
      method: payload === undefined ? 'GET' : 'POST',
      headers: { 'content-type': 'application/json', 'x-mdn-agents-roles': 'admin', 'x-mdn-agents-subject': 'fleet-reviewer' },
      body: JSON.stringify(payload), redirect: 'error', signal: AbortSignal.timeout(900000),
    });
    const body = await res.json();
    if (!res.ok) {
      const reason = [c.bearer, c.modelKey, token, pw].reduce((s, v) => s.replaceAll(v, '[redacted]'),
        String(body.message || body.error?.message || body.error || 'rejected').slice(0, 500));
      throw new Error(path + ' HTTP ' + res.status + ' ' + reason);
    }
    return body;
  };
}

async function bootstrap(api, c, workbench) {
  const pack = await api('workflow-packs/install', { manifest_path: join(root, 'packs/aip-evolve/package.yaml') });
  const staged = await api('workflow-packs/installations/' + pack.id + '/stage', { reason: 'Isolated six-role evaluation' });
  assert.equal(staged.status, 'staged');
  await api('providers', {
    name: c.provider, provider_type: 'openai_compatible', base_url: c.modelURL,
    default_model: c.model, config: { api_key_env: 'MDN_AGENTS_EVOLVE_LLM_API_KEY', pricing: c.pricing },
  });
  const org = await api('organizations', { name: 'Evaluation', slug: 'isolated-evaluation' });
  const team = await api('organizations/' + org.id + '/teams', { name: 'Fleet', slug: 'isolated-fleet' });
  await api('organizations/' + org.id + '/memberships', {
    user_id: 'fleet-reviewer', team_id: team.id, role: 'operator',
  });
  const teamPath = 'teams/' + team.id;
  await api(teamPath + '/provider-access', { provider_name: c.provider, model_allowlist: [c.model] });
  await api('vault/secrets', {
    name: 'isolated-foundry', path: 'mcp/evolve', key: 'bearer_token', scope_type: 'team', scope_id: team.id,
  });
  const mcp = await api(teamPath + '/mcp-servers', {
    name: 'isolated-foundry', transport: 'streamable_http',
    config: {
      endpoint: c.endpoint, auth_secret_ref: 'vault:mcp/evolve#bearer_token',
      timeout_seconds: 60, discovery_mode: 'all', pinned_ontology: c.ontology,
    },
    tool_allowlist: workbench ? [...tools, 'ontology_preview_workflow_structure', 'ontology_inspect_workflow_adoption',
      'ontology_create_branch', 'ontology_update_branch', 'ontology_prepare_branch', 'ontology_prepare_evolve_ontology_branch', 'ontology_analyze_change_impact'] : tools,
    status: 'active',
  });
  const dataset = await api('eval/datasets', { name: 'Frozen workflow training cases' });
  const ids = [];
  for (const row of c.cases) {
    const saved = await api('eval/datasets/' + dataset.id + '/cases', { input: row });
    assert(saved.id, 'Case creation did not return an ID');
    ids.push(saved.id);
  }
  const model = { provider: c.provider, name: c.model };
  const evolve = workbench ? await workbench(mcp.id) : api;
  const run = await evolve('evolve/runs', {
    target: {
      mcp_server_id: mcp.id, workflow_id: c.workflow, base_revision: c.revision,
      step_id: c.step, target_ontology: c.ontology,
    },
    goal: {
      kind: 'reduce_cost',
      text: (!workbench && process.env.EVOLVE_GOAL) || 'Reduce inference cost while preserving task accuracy, output schema and every business rule.',
    },
    validation: { kind: 'suite', dataset_id: dataset.id, count: ids.length },
    limits: {
      specialist_model: model, allowed_models: [model], allowed_prompt_fields: ['systemPrompt'],
      max_iterations: 1, max_cases: ids.length, max_spend_usd: c.limit,
    },
    ...(workbench ? {} : { data_classification: process.env.EVOLVE_CLASSIFICATION || 'confidential' }),
  });
  assert.equal(run.status, 'created');
  assert.deepEqual(run.limits.specialist_model, model, 'API build lacks governed specialist model support');
  const setup = { packId: pack.id, runId: run.id, datasetId: dataset.id, ids };
  return workbench ? { ...setup, teamId: team.id, mcpId: mcp.id, evolve } : setup;
}

// Test-only entry point for Foundry's two-repo Evolve fixture. No paid CLI settings are read.
export async function withSyntheticWorkbench(config, mount, verify) {
  const c = {
    ...config,
    bin: resolve(input('MDN_AGENTS_API_BIN')),
    endpoint: localURL('synthetic MCP', config.endpoint),
    modelURL: localURL('synthetic model', config.modelURL),
    modelKey: secret(),
    cases: parseFixtures(JSON.stringify(config.cases)),
    pricing: { per_1k_prompt_tokens_cents: 1, per_1k_completion_tokens_cents: 2 },
    limit: 1,
  };
  accessSync(c.bin, constants.X_OK);
  const classification = { sensitivity: 'CONFIDENTIAL', compartments: ['evolve-suite'] };
  c.cases[0].data_classification = classification;
  const resources = { work: mkdtempSync(join(tmpdir(), 'synthetic-workbench-')), containers: [] };
  const token = secret();
  try {
    const direct = await start(c, resources, token);
    const setup = await bootstrap(direct, c,
      mcpId => mount({ baseUrl: resources.baseUrl, token, defaultMcpServerId: mcpId, defaultOntology: c.ontology }));
    await verify({ ...setup, direct });
    const { run } = await direct('evolve/runs/' + setup.runId);
    const response = await fetch(new URL('/ontology/services/get_trial_workflow_receipt', c.endpoint), {
      method: 'POST', redirect: 'error',
      headers: { authorization: 'Bearer ' + c.bearer, 'content-type': 'application/json' },
      body: JSON.stringify({ receiptId: run.foundry_receipt_id }),
    });
    assert.equal(response.status, 200, 'Read back the labelled trial from Foundry');
    const receipt = await response.json();
    assert.equal(receipt.receiptDigest, run.foundry_receipt_digest);
    assert.deepEqual(receipt.classification, classification, 'Foundry must retain the case label');
  } finally {
    resources.api?.kill();
    for (const id of resources.containers) {
      try { docker('rm', '-f', id); }
      catch { process.exitCode = 1; console.error('Inspect temporary container ' + id); }
    }
    rmSync(resources.work, { recursive: true, force: true });
  }
}

export function turnsOf(detail, packId, c) {
  const turns = detail.artifacts.filter(a => a.artifact_kind === 'specialist_model_turn');
  assert.equal(turns.length, roles.length, 'Expected six specialist model turns');
  const seen = [];
  const sessions = new Set();
  return roles.map(role => {
    const node = detail.nodes.find(n => n.role === role);
    const turn = turns.find(a => a.payload.role === role);
    assert(node && turn && node.id === turn.node_id && turn.digest, 'Missing model evidence for ' + role);
    assert(node.status === 'completed' && node.metrics.from_workflow_pack === true &&
      node.metrics.pack_installation_id === packId && node.handoff_event_id, 'Incomplete pack handoff for ' + role);
    const p = turn.payload;
    assert(p.provider === c.provider && p.model === c.model, 'Unexpected model for ' + role);
    assert(p.specialist_session_id && p.specialist_session_id === node.specialist_session_id &&
      !sessions.has(p.specialist_session_id), 'Invalid child session for ' + role);
    sessions.add(p.specialist_session_id);
    assert(p.agent_version_id && p.input_digest && p.result && Object.keys(p.result).length, 'Incomplete model artifact');
    assert(Array.isArray(p.upstream_digests) && p.upstream_digests.every(hash => seen.includes(hash)) &&
      (!seen.length || p.upstream_digests.includes(seen.at(-1))), 'Unverified upstream turn for ' + role);
    assert(!seen.includes(turn.digest), 'Duplicate turn digest');
    seen.push(turn.digest);
    const usage = p.usage;
    assert(positive(usage.prompt_tokens) && positive(usage.completion_tokens) &&
      positive(usage.total_tokens) && positive(usage.estimated_cost_usd), 'Missing specialist metering for ' + role);
    return { role, artifactId: turn.id, sessionId: p.specialist_session_id, versionId: p.agent_version_id, handoff: node.handoff_event_id,
      inputDigest: p.input_digest, upstream: p.upstream_digests, digest: turn.digest, usage,
      elapsedMs: Date.parse(node.completed_at) - Date.parse(node.started_at) };
  });
}

export function trialSummary(detail, run, setup, baseline) {
  const record = detail.run;
  assert(record.status === 'completed' && record.dataset_id === setup.datasetId &&
    record.target_kind === 'foundry_workflow_revision' && record.target_ref.is_baseline === baseline &&
    record.target_ref.evolve_run_id === setup.runId, 'EvalRun does not match this trial');
  assert(record.details.readback_verified === true &&
    record.details.foundry_receipt_id === run.foundry_receipt_id &&
    record.details.foundry_receipt_digest === run.foundry_receipt_digest, 'Receipt readback mismatch');
  const rows = detail.cases.flatMap(row => row.trials);
  assert.deepEqual(rows.map(row => row.case_id).sort(), [...setup.ids].sort(), 'Nonidentical trial case sets');
  const trials = rows.map(row => {
    assert(row.eval_run_id === record.id && row.foundry_receipt_id === run.foundry_receipt_id &&
      row.foundry_receipt_digest === run.foundry_receipt_digest && !row.blocked &&
      row.details_json.status === 'completed' && row.details_json.variant_name === record.target_ref.variant_name,
      'Missing, blocked or mismatched trial result');
    assert(positive(row.total_tokens) && Number.isFinite(row.estimated_cost_usd) && row.estimated_cost_usd >= 0 &&
      Number.isFinite(row.score) && Number.isFinite(row.latency_ms), 'Missing trial metrics');
    return { caseId: row.case_id, passed: row.passed, safetyPassed: row.safety_passed, score: row.score,
      latencyMs: row.latency_ms, tokens: row.total_tokens, costUsd: row.estimated_cost_usd };
  });
  return { evalRunId: record.id, variant: record.target_ref.variant_name,
    configDigest: record.target_ref.configuration_digest, trials, score: record.score,
    costUsd: trials.reduce((sum, t) => sum + t.costUsd, 0), tokens: trials.reduce((sum, t) => sum + t.tokens, 0) };
}

function wireVariant(v) {
  const llm = {};
  if (v.model) llm.model = v.model;
  if (v.system_prompt) llm.systemPrompt = v.system_prompt;
  if (v.no_tool_reminder) llm.noToolReminder = v.no_tool_reminder;
  return { name: v.name, ...(Object.keys(llm).length && { llm }), ...(v.goal && { goal: v.goal }) };
}

async function execute(api, setup, c) {
  const path = 'evolve/runs/' + setup.runId;
  const started = Date.now();
  console.log('Executing governed Fleet run ' + setup.runId);
  await api(path + '/execute', {});
  const detail = await api(path);
  const { run, artifacts } = detail;
  assert(['proposal_ready', 'completed_no_improvement'].includes(run.status),
    'Incomplete run: ' + run.status + ' (' + run.stop_reason + ')');
  assert(run.id === setup.runId && run.eval_dataset_id === setup.datasetId &&
    run.foundry_receipt_id && run.foundry_receipt_digest && run.dataset_snapshot_digest &&
    run.baseline_eval_run_id && run.candidate_eval_run_id && !run.blocked_cases_count,
    'Expected linked EvalRuns and one unblocked verified receipt');
  if (run.status === 'proposal_ready') {
    assert(run.candidate_stage_status === 'verified' && detail.proposal?.id, 'Unverified candidate staging');
  }
  const turns = turnsOf(detail, setup.packId, c);
  for (const turn of turns) {
    const sessionPath = 'sessions/' + turn.sessionId;
    const session = await api(sessionPath);
    const events = await api(sessionPath + '/events');
    const event = events.find(e => e.event_type === 'evolve_fleet.model_turn' &&
      e.payload.artifact_id === turn.artifactId && e.payload.digest === turn.digest);
    assert(session.agent_version_id === turn.versionId && event?.payload.role === turn.role,
      'Session event did not confirm model turn for ' + turn.role);
    turn.eventId = event.id;
  }
  const [b, a] = await Promise.all([run.baseline_eval_run_id, run.candidate_eval_run_id].map(id => api('eval/runs/' + id)));
  const before = trialSummary(b, run, setup, true);
  const after = trialSummary(a, run, setup, false);
  const variants = artifacts.find(a => a.artifact_kind === 'candidate_variants')?.payload.variants;
  const spec = variants?.find(v => v.name === after.variant);
  assert(spec, 'No candidate input for persisted EvalRun');
  const specialistCostUsd = turns.reduce((sum, t) => sum + t.usage.estimated_cost_usd, 0);
  assert(positive(run.total_spend_usd) && run.total_spend_usd <= c.limit &&
    run.total_spend_usd + 1e-6 >= specialistCostUsd + before.costUsd + after.costUsd,
    'Inconsistent total spend or budget breach');
  return {
    mode: 'isolated_fleet_training', deployment: false, status: run.status, elapsedMs: Date.now() - started,
    runId: run.id, datasetId: setup.datasetId, packId: setup.packId, proposalId: detail.proposal?.id,
    workflow: c.workflow, revision: c.revision, step: c.step, provider: c.provider, model: c.model,
    caseDigest: sha256(JSON.stringify(c.cases)), datasetDigest: run.dataset_snapshot_digest,
    receiptId: run.foundry_receipt_id, receiptDigest: run.foundry_receipt_digest,
    before, after, candidate: wireVariant(spec), turns, specialistCostUsd,
    pricing: c.pricing, totalSpendUsd: run.total_spend_usd,
    holdout: 'Requires separate evaluation of the frozen candidate on unseen inputs',
  };
}

async function main() {
  const c = config();
  const resources = { work: mkdtempSync(join(tmpdir(), 'evolve-fleet-')), containers: [] };
  const cleanup = () => {
    resources.api?.kill();
    for (const id of resources.containers.splice(0)) {
      try { docker('rm', '-f', id); }
      catch { process.exitCode = 1; console.error('Inspect temporary container ' + id); }
    }
    rmSync(resources.work, { recursive: true, force: true });
  };
  const stop = () => { cleanup(); process.exit(1); };
  process.once('SIGINT', stop);
  process.once('SIGTERM', stop);
  try {
    // Reserve the path before any paid calls; interrupted runs cannot be mistaken for previous successes.
    writeFileSync(c.output, JSON.stringify({ status: 'incomplete' }), { mode: 0o600, flag: 'wx' });
    const api = await start(c, resources);
    const setup = await bootstrap(api, c);
    let report;
    try {
      report = c.bootstrap
        ? { status: 'bootstrap_only', paidTrialExecuted: false, ...setup }
        : await execute(api, setup, c);
    } catch (error) {
      const detail = await api('evolve/runs/' + setup.runId).catch(() => null);
      const diagnostic = {
        status: 'incomplete', runId: setup.runId, runStatus: detail?.run.status,
        spendUsd: detail?.run.total_spend_usd, receiptId: detail?.run.foundry_receipt_id,
        nodes: detail?.nodes.map(n => ({ role: n.role, status: n.status })),
        turns: detail?.artifacts.filter(a => a.artifact_kind === 'specialist_model_turn')
          .map(a => ({ digest: a.digest, role: a.payload.role, usage: a.payload.usage })),
      };
      writeFileSync(c.output, JSON.stringify(diagnostic, null, 2) + '\n');
      throw error;
    }
    writeFileSync(c.output, JSON.stringify(report, null, 2) + '\n');
    console.log('Fleet result: ' + report.status + ' (' + c.output + ')');
  } finally {
    cleanup();
  }
}
if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  main().catch(err => { console.error(err.message); process.exitCode = 1; });
}
