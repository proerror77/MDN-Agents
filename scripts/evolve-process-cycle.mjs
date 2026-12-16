#!/usr/bin/env node
// A bounded scheduler tick. Foundry alone decides whether any publication is authorized.
import { createHash, randomUUID } from 'node:crypto';
import { closeSync, openSync, lstatSync, readFileSync, realpathSync } from 'node:fs';
import { dirname, join, resolve } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { fileURLToPath } from 'node:url';

const generation = /^(0|[1-9][0-9]{0,18})$/;
const uuid = /^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/;
const sha = /^[0-9a-f]{64}$/;
const token = /^[a-zA-Z0-9_.:@-]{1,128}$/;
const valid = (pattern, v) => typeof v === 'string' && pattern.test(v);
// Foundry trims graph labels. Require their canonical spelling before pinning a receipt.
const label = v => typeof v === 'string' && v.length > 0 && v.length <= 80
  && v === v.trim() && v.isWellFormed() && !/\p{Cc}/u.test(v);
const candidateName = v => label(v) && v !== 'baseline';
const fingerprint = value => createHash('sha256').update(JSON.stringify(value)).digest('hex');
class Rejected extends Error {}
function requireThat(condition, message = 'invalid cycle configuration') {
  if (!condition) throw new Rejected(message);
}
function fields(o, names) {
  requireThat(o && typeof o === 'object' && !Array.isArray(o) && Object.keys(o).every(k => names.includes(k)));
}
function origin(value) {
  const url = new URL(value);
  requireThat(value === url.origin && (url.protocol === 'https:' ||
    (url.protocol === 'http:' && url.hostname === '127.0.0.1' && url.port)), 'unsafe origin');
}

function validate(config) {
  fields(config, ['agentsOrigin', 'subject', 'tenantId', 'mcpServerId', 'ontology', 'targets']);
  origin(config.agentsOrigin);
  requireThat(valid(token, config.subject) && valid(token, config.ontology) && valid(uuid, config.mcpServerId));
  if (config.tenantId !== undefined) requireThat(valid(uuid, config.tenantId));
  if (config.targets === undefined) config.targets = [];
  requireThat(Array.isArray(config.targets) && config.targets.length <= 50);
  const seen = new Set();
  for (const t of config.targets) {
    fields(t, ['workflowId', 'baseRevision', 'expectedGeneration', 'release', 'cases', 'variants', 'guard_candidates', 'automatic']);
    requireThat(valid(uuid, t.workflowId) && !seen.has(t.workflowId) && valid(sha, t.release)
      && Number.isSafeInteger(t.baseRevision) && t.baseRevision > 0
      && valid(generation, t.expectedGeneration));
    seen.add(t.workflowId);
    requireThat(Array.isArray(t.cases) && t.cases.length >= 2 && t.cases.length <= 20
      && ['train', 'holdout'].every(split => t.cases.some(c => c.split === split))
      && new Set(t.cases.map(c => c.name)).size === t.cases.length
      && new Set(t.cases.map(c => JSON.stringify([c.object.type, c.object.id]))).size === t.cases.length);
    for (const c of t.cases) {
      fields(c, ['name', 'object', 'revision', 'split', 'assertions']);
      requireThat(['train', 'holdout'].includes(c.split) && label(c.name)
        && typeof c.object.id === 'string' && c.object.id && valid(token, c.object.type)
        && Number.isSafeInteger(c.revision) && c.revision > 0 && Array.isArray(c.assertions) && c.assertions.length);
    }
    for (const candidates of [t.guard_candidates, t.variants]) {
      if (candidates !== undefined) requireThat(Array.isArray(candidates) && candidates.length > 0);
    }
    requireThat((t.guard_candidates?.length ?? 0) + (t.variants?.length ?? 0) <= 5);
    const names = new Set((t.guard_candidates ?? []).map((_, i) => 'guard'+i));
    for (const v of t.variants ?? []) {
      requireThat(candidateName(v?.name) && !names.has(v.name));
      names.add(v.name);
    }
    if (t.automatic !== undefined) {
      const p = t.automatic;
      fields(p, ['foundryOrigin', 'actor', 'organization', 'approvedBy', 'variant', 'candidateBodyDigest', 'expiresAt']);
      origin(p.foundryOrigin);
      requireThat(t.expectedGeneration !== '0' && valid(token, p.actor) && valid(token, p.approvedBy)
        && p.actor !== p.approvedBy && valid(sha, p.candidateBodyDigest) && candidateName(p.variant)
        && (!names.size || names.has(p.variant))
        && (p.organization === undefined || valid(token, p.organization))
        && typeof p.expiresAt === 'string' && p.expiresAt.endsWith('Z') && Number.isFinite(Date.parse(p.expiresAt)));
    }
  }
}

async function request(url, credential, headers = {}, body) {
  requireThat(credential && !/\s/.test(credential), 'missing or invalid credential');
  const res = await fetch(url, {
    method: body === undefined ? 'GET' : 'POST', redirect: 'error', signal: AbortSignal.timeout(90000),
    headers: { ...headers, 'content-type': 'application/json', authorization: 'Bearer ' + credential },
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  requireThat(res.ok, 'service rejected request (HTTP ' + res.status + ')');
  return res.json();
}

async function discover(api) {
  const workflows = new Map();
  const cursors = new Set();
  let cursor, release;
  do {
    requireThat(!cursors.has(cursor) && cursors.size < 1000, 'invalid workflow cursor');
    cursors.add(cursor);
    const page = await api('diagnose', { cursor });
    release ??= page.release;
    requireThat(valid(sha, release) && page.release === release && Array.isArray(page.workflows), 'inconsistent diagnosis');
    for (const w of page.workflows) {
      requireThat(valid(uuid, w.workflowId) && !workflows.has(w.workflowId)
        && Number.isSafeInteger(w.baseRevision) && w.baseRevision > 0 && valid(generation, w.expectedGeneration)
        && Number.isSafeInteger(w.priority) && w.priority >= 0 && Array.isArray(w.issues)
        && w.issues.every(i => valid(token, i.kind) && Number.isSafeInteger(i.count) && i.count > 0)
        && Array.isArray(w.variants), 'invalid workflow diagnosis');
      workflows.set(w.workflowId, w);
    }
    cursor = page.nextCursor;
    requireThat(cursor === null || valid(uuid, cursor), 'malformed cursor');
  } while (cursor);
  return { release, ranked: [...workflows.values()].sort((a,b) => b.priority - a.priority || a.workflowId.localeCompare(b.workflowId)) };
}

function journal(path) {
  const file = join(dirname(path), 'evolve-process.sqlite');
  try { closeSync(openSync(file, 'wx', 0o600)); }
  catch (error) { if (error.code !== 'EEXIST') throw error; }
  privatePath(file);
  const db = new DatabaseSync(file);
  db.exec(`PRAGMA busy_timeout=2000; PRAGMA synchronous=FULL;
    CREATE TABLE IF NOT EXISTS cycles (
      key TEXT PRIMARY KEY, experiment TEXT NOT NULL, phase TEXT NOT NULL, receipt TEXT, digest TEXT,
      winner TEXT, request TEXT, generation TEXT
    ) STRICT`);
  // Every transition is one durable compare-and-swap. Persist intent *before* a mutating call.
  const get = key => db.prepare('SELECT * FROM cycles WHERE key=?').get(key);
  const transition = (key, from, to, values = {}) => {
    const assignments = Object.keys(values).map(k => ', '+k+'=?').join('');
    const r = db.prepare('UPDATE cycles SET phase=?'+assignments+' WHERE key=? AND phase=?')
      .run(to, ...Object.values(values), key, from);
    requireThat(r.changes === 1, 'concurrent transition');
    return get(key);
  };
  return {
    get, transition,
    claim: (key, experiment) => db.prepare("INSERT INTO cycles (key,experiment,phase) VALUES (?,?,'trial_pending') ON CONFLICT DO NOTHING")
      .run(key, experiment).changes === 1,
    close: () => db.close(),
  };
}

function pin(t) {
  return { workflowId: t.workflowId, baseRevision: t.baseRevision, expectedGeneration: t.expectedGeneration };
}

async function promote(config, target, row, store, env) {
  const p = target.automatic;
  requireThat(Date.now() < Date.parse(p.expiresAt) && p.variant === row.winner, 'policy expired or winner mismatch');
  const call = (path, body) => request(p.foundryOrigin + path, env.EVOLVE_FOUNDRY_TOKEN, {}, body);
  const scope = { _ontology: config.ontology, _organization: p.organization };
  const identity = await call('/identity');
  requireThat(identity.owner === p.actor, 'Foundry actor mismatch');
  const r = await call('/ontology/services/get_workflow_graph_receipt', { ...scope, receiptId: row.receipt });
  const matches = r.variants.filter(v => v.name === row.winner);
  requireThat(!r.branch && r.actorOwner === p.actor && r.owner === (p.organization ? 'org:'+p.organization : p.actor)
    && r.ontology === config.ontology && r.release === target.release
    && r.workflowId === target.workflowId && r.baseRevision === target.baseRevision
    && r.publicationGeneration === target.expectedGeneration && r.receiptId === row.receipt
    && r.receiptDigest === row.digest && matches.length === 1 && matches[0].candidateBodyDigest === p.candidateBodyDigest
    && Date.now() < Date.parse(p.expiresAt), 'Foundry receipt does not match policy');
  const requestId = randomUUID();
  store.transition(row.key, 'review', 'promotion_pending', { request: requestId });
  const result = await call('/ontology/services/promote_workflow_graph', {
    ...scope, ...pin(target), variant: row.winner, receiptId: row.receipt, requestId, automatic: true,
  });
  requireThat(result.requestId === requestId && result.receiptId === row.receipt && result.receiptDigest === row.digest
    && result.workflowId === target.workflowId && result.baseRevision === target.baseRevision
    && result.expectedGeneration === target.expectedGeneration && result.variant === row.winner && result.automatic === true
    && result.release === target.release && result.publisher === p.actor && result.approvedBy === p.approvedBy
    && result.bodyDigest === p.candidateBodyDigest && result.generation === String(BigInt(target.expectedGeneration)+1n),
  'publication result mismatch');
  return store.transition(row.key, 'promotion_pending', 'monitoring', { generation: result.generation });
}

async function tick(config, target, workflow, release, api, store, env) {
  const { automatic, ...experiment } = target;
  const key = fingerprint([config.agentsOrigin, config.subject, config.tenantId, config.mcpServerId,
    config.ontology, target.release, pin(target)]);
  let row = store.get(key);
  const current = release === target.release && workflow.baseRevision === target.baseRevision
    && workflow.expectedGeneration === target.expectedGeneration;
  if (release !== target.release) return { phase: 'stale_release' };
  if (!row) {
    if (!current) return { phase: 'stale_publication' };
    if (!target.variants && !target.guard_candidates && !workflow.variants.length) return { phase: 'no_candidates' };
    requireThat(store.claim(key, fingerprint(experiment)), 'concurrent trial');
    const trial = await api('trial', {
      workflow_id: target.workflowId, base_revision: target.baseRevision, expected_generation: target.expectedGeneration,
      cases: target.cases, variants: target.variants, guard_candidates: target.guard_candidates,
    });
    requireThat(valid(uuid, trial.receiptId) && valid(sha, trial.receiptDigest)
      && ['no_improvement','replay_only'].includes(trial.status), 'invalid trial receipt');
    const winner = trial.proposal?.variant ?? null;
    if (trial.proposal !== null) {
      requireThat(trial.status === 'replay_only' && trial.baselineExecutionFailed === false
        && candidateName(winner) && trial.winner === winner && trial.proposal.receiptId === trial.receiptId
        && Object.entries(pin(target)).every(([k,v]) => trial.proposal[k] === v), 'invalid proposal');
    }
    row = store.transition(key, 'trial_pending', winner ? 'review' : trial.status,
      { receipt: trial.receiptId, digest: trial.receiptDigest, winner });
  }
  requireThat(row.experiment === fingerprint(experiment), 'experiment changed for fixed publication');
  requireThat(row.phase !== 'trial_pending', 'trial outcome unknown; reconcile the original receipt');
  if (row.phase === 'review' && automatic && current) {
    requireThat(workflow.attribution?.status === 'verified', 'unverified generation');
    row = await promote(config, target, row, store, env);
  }
  const summary = { phase: row.phase, receiptId: row.receipt, requestId: row.request, variant: row.winner };
  // An independent publication can use the same receipt. Only the original
  // verified response proves which request, mode and approver authorized it.
  if (row.phase === 'promotion_pending') {
    return { ...summary, phase: 'blocked', reason: 'publication outcome unknown; inspect original request' };
  }
  if (!['monitoring', 'review'].includes(row.phase)) return summary;
  const next = String(BigInt(target.expectedGeneration) + 1n);
  if (!current && workflow.expectedGeneration !== next) return { ...summary, phase: 'superseded' };
  const observed = await api('followup', { workflow_id: target.workflowId, receipt_id: row.receipt });
  requireThat(observed.receiptId === row.receipt && ['improved', 'not_improved', 'replay_only'].includes(observed.status),
    'invalid followup');
  if (observed.status !== 'replay_only') {
    requireThat(observed.publicationGeneration === next
      && Number.isSafeInteger(observed.pairedObjects) && observed.pairedObjects > 0
      && Number.isSafeInteger(observed.consumedRuns) && observed.consumedRuns >= observed.pairedObjects,
    'missing independent outcome evidence');
    return { ...summary, outcome: observed.status, pairedObjects: observed.pairedObjects };
  }
  if (!current && observed.reason === 'no_matching_publication') return { ...summary, phase: 'superseded' };
  return { ...summary, outcome: 'replay_only' };
}

function privatePath(path, directory = false) {
  const stat = lstatSync(path);
  requireThat(stat.uid === process.getuid() && !(stat.mode & 0o077)
    && (directory ? stat.isDirectory() : stat.isFile() && stat.nlink === 1)
    && realpathSync(path) === path, 'expected private owner-controlled path');
}

// Output is intentionally restricted to identifiers, aggregate counts and closed-set decisions.
export async function cycle(path, env = process.env) {
  path = resolve(path);
  privatePath(dirname(path), true);
  privatePath(path);
  const config = JSON.parse(readFileSync(path, 'utf8'));
  validate(config);
  const api = async (action, args) => {
    const body = { mcp_server_id: config.mcpServerId, ontology: config.ontology, ...args };
    const headers = { 'x-mdn-agents-subject': config.subject };
    if (config.tenantId) headers['x-mdn-agents-tenant-id'] = config.tenantId;
    const result = await request(config.agentsOrigin+'/api/evolve/process/'+action, env.EVOLVE_AGENTS_TOKEN, headers, body);
    if (action === 'diagnose') requireThat(result.ontology === config.ontology, 'wrong ontology');
    return result;
  };
  const { release, ranked } = await discover(api);
  const results = [];
  const store = journal(path);
  try {
    for (const workflow of ranked) {
      const { workflowId, priority, issues } = workflow;
      const item = { ...pin(workflow), priority, issues: issues.map(({ kind, count }) => ({ kind, count })) };
      const target = config.targets.find(t => t.workflowId === workflowId);
      try {
        const detail = target ? await tick(config, target, workflow, release, api, store, env) : { phase: 'discovered' };
        results.push({ ...item, ...detail });
      } catch (error) {
        results.push({ ...item, phase: 'blocked', reason: diagnostic(error) });
      }
    }
    for (const t of config.targets) {
      if (!ranked.some(w => w.workflowId === t.workflowId)) results.push({ workflowId:t.workflowId, phase:'unavailable' });
    }
    const ok = results.every(r => !['unavailable', 'blocked', 'stale_release', 'stale_publication'].includes(r.phase));
    return { ok, release, workflows: results };
  } finally { store.close(); }
}

const diagnostic = error => error instanceof Rejected ? error.message : 'cycle failed; check private service and state logs';
if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  process.umask(0o077);
  try {
    requireThat(process.argv.length === 3, 'usage: node scripts/evolve-process-cycle.mjs /private/path/cycle.json');
    const report = await cycle(process.argv[2]);
    console.log(JSON.stringify(report));
    if (!report.ok) process.exitCode = 1;
  } catch (error) {
    console.error(diagnostic(error));
    process.exitCode = 1;
  }
}
