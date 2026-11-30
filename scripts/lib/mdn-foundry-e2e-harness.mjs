#!/usr/bin/env node
/**
 * Isolated MDN Foundry v0.10.0 Gateway harness for MandoForge live E2E drills.
 *
 * Supports two explicit modes against a disposable loopback PostgreSQL 17 database
 * (password MUST be "synthetic-only" so resident/production DBs can never be touched):
 *
 * 1. "forge_mdn_company" (when --forge-mdn-foundry-dir points to Forge/mdn-foundry):
 *    - Packages & publishes the real MDNCompany 0.3.0 ontology via package-installation.mjs
 *    - Starts the real Indexing loop and Gateway HTTP/MCP server
 *    - Generates a synthetic operation-forge-ontology Turtle snapshot (.ttl)
 *    - Runs the real Forge/mdn-foundry/sync/sync-crm-state.mjs --apply CLI to ingest
 *      Organization/Person via submit_index (edit_policy=user_wins) and Opportunity via
 *      RecordOpportunity + Machinery
 *    - Prepares a v0.3.0-e2e-candidate release and creates a D2 CandidateBundle requiring
 *      evaluatorKind="agent_eval" (policy="agent_eval_gate")
 *
 * 2. "standalone_foundry" (only when --forge-mdn-foundry-dir is omitted):
 *    - Publishes a self-contained OperationForge CRM ontology directly onto the real
 *      MDN-Man-Do-Nothing-Foundry dist/engine runtime, seeds an Opportunity, and creates
 *      the same D2 CandidateBundle requiring evaluatorKind="agent_eval"
 */

import assert from 'node:assert/strict';
import { execFile, execFileSync } from 'node:child_process';
import { createHash, randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { existsSync } from 'node:fs';
import { mkdtemp, rename, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { promisify } from 'node:util';

const execFileAsync = promisify(execFile);

function requireFlagValue(argv, index, flag) {
  const next = argv[index + 1];
  if (next === undefined || next === '' || next.startsWith('--')) {
    throw new Error(`Missing value for ${flag}`);
  }
  return next;
}

function parseArgs(argv) {
  const opts = {
    engineDir: process.env.MDN_FOUNDRY_ENGINE_DIR ? resolve(process.env.MDN_FOUNDRY_ENGINE_DIR) : '',
    forgeMdnFoundryDir: process.env.FORGE_MDN_FOUNDRY_DIR ? resolve(process.env.FORGE_MDN_FOUNDRY_DIR) : '',
    databaseUrl: process.env.MDN_TEST_DATABASE_URL || '',
    readyFile: '',
    token: process.env.MDN_FOUNDRY_E2E_TOKEN || '',
    policyName: 'agent_eval_gate',
  };
  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    if (arg === '--engine-dir') {
      opts.engineDir = resolve(requireFlagValue(argv, i, arg));
      i += 1;
    } else if (arg === '--forge-mdn-foundry-dir') {
      opts.forgeMdnFoundryDir = resolve(requireFlagValue(argv, i, arg));
      i += 1;
    } else if (arg === '--database-url') {
      opts.databaseUrl = requireFlagValue(argv, i, arg);
      i += 1;
    } else if (arg === '--ready-file') {
      opts.readyFile = resolve(requireFlagValue(argv, i, arg));
      i += 1;
    } else if (arg === '--policy-name') {
      opts.policyName = requireFlagValue(argv, i, arg);
      i += 1;
    } else if (arg === '--token') {
      throw new Error('Refusing --token on CLI argv; pass MDN_FOUNDRY_E2E_TOKEN via environment');
    } else {
      throw new Error(`Unknown argument: ${arg}`);
    }
  }
  if (!opts.engineDir) throw new Error('Missing --engine-dir (or MDN_FOUNDRY_ENGINE_DIR)');
  if (!opts.databaseUrl) throw new Error('Missing --database-url (or MDN_TEST_DATABASE_URL)');
  if (!opts.readyFile) throw new Error('Missing --ready-file');
  if (!opts.token || opts.token.length < 32) {
    throw new Error('Missing or too-short MDN_FOUNDRY_E2E_TOKEN (must be >= 32 characters)');
  }
  const parsedDb = new URL(opts.databaseUrl);
  if (
    parsedDb.protocol !== 'postgres:' ||
    parsedDb.hostname !== '127.0.0.1' ||
    parsedDb.password !== 'synthetic-only'
  ) {
    throw new Error(
      'Safety guard: mdn-foundry-e2e-harness only runs against disposable loopback Postgres with password "synthetic-only"',
    );
  }
  return opts;
}

function sha256Hex(value) {
  return createHash('sha256').update(value).digest('hex');
}

function redactSecret(text, secret) {
  if (!secret) return text;
  return String(text).split(secret).join('[REDACTED]');
}

function standaloneOperationForgeDoc(version = '1.0.0') {
  return {
    id: 'OperationForge',
    version,
    objectTypes: [
      {
        apiName: 'Account',
        displayName: 'Account',
        description: 'Synthetic CRM Account',
        primaryKey: 'id',
        titleProperty: 'name',
        properties: {
          id: { description: 'Account ID', schema: { type: 'string' }, required: true },
          name: { description: 'Account Name', schema: { type: 'string' }, required: true },
          industry: { description: 'Industry', schema: { type: 'string' }, required: false },
        },
        interfaces: {},
      },
      {
        apiName: 'Opportunity',
        displayName: 'Opportunity',
        description: 'Synthetic CRM Opportunity',
        primaryKey: 'id',
        titleProperty: 'name',
        properties: {
          id: { description: 'Opportunity ID', schema: { type: 'string' }, required: true },
          name: { description: 'Opportunity Name', schema: { type: 'string' }, required: true },
          stage: { description: 'Sales Stage', schema: { type: 'string' }, required: true },
          amount: { description: 'Amount USD', schema: { type: 'number' }, required: false },
          currency: { description: 'ISO Currency', schema: { type: 'string' }, required: false },
          nextAction: { description: 'Next Action', schema: { type: 'string' }, required: false },
        },
        interfaces: {},
      },
    ],
    interfaceTypes: [],
    linkTypes: [],
    actionTypes: [
      {
        apiName: 'CreateOpportunity',
        description: 'Create an Opportunity',
        parameters: {
          type: 'object',
          properties: {
            id: { type: 'string' },
            name: { type: 'string' },
            stage: { type: 'string' },
            amount: { type: 'number' },
            currency: { type: 'string' },
            nextAction: { type: 'string' },
          },
          required: ['id', 'name', 'stage'],
        },
        objectParameters: {},
        submissionCriteria: [],
        rules: [
          {
            op: 'createObject',
            object: { type: 'Opportunity', id: { parameter: 'id' } },
            properties: {
              id: { parameter: 'id' },
              name: { parameter: 'name' },
              stage: { parameter: 'stage' },
              amount: { parameter: 'amount' },
              currency: { parameter: 'currency' },
              nextAction: { parameter: 'nextAction' },
            },
          },
        ],
        result: { type: 'Opportunity', id: { parameter: 'id' } },
      },
      {
        apiName: 'AdvanceOpportunityStage',
        description: 'Advance an Opportunity to a new sales stage',
        parameters: {
          type: 'object',
          properties: {
            opportunity: {
              type: 'object',
              properties: { type: { type: 'string' }, id: { type: 'string' } },
              required: ['type', 'id'],
            },
            expectedRevision: { type: 'integer', minimum: 1 },
            stage: { type: 'string' },
            nextAction: { type: 'string' },
          },
          required: ['opportunity', 'expectedRevision', 'stage'],
        },
        objectParameters: { opportunity: 'Opportunity' },
        submissionCriteria: [],
        rules: [
          {
            op: 'editObject',
            object: { parameter: 'opportunity' },
            expectedRevision: { parameter: 'expectedRevision' },
            properties: {
              stage: { parameter: 'stage' },
              nextAction: { parameter: 'nextAction' },
            },
          },
        ],
        result: { type: 'Opportunity', id: { parameter: 'opportunity', path: ['id'] } },
      },
    ],
    functionTypes: [],
    dataSources: [],
  };
}

function buildSyntheticOperationForgeTtl() {
  return [
    '@prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .',
    '@prefix of: <https://operation-forge.mandonothing.ai/ontology#> .',
    '',
    'of:acc_e2e_acme a of:Account ;',
    '    of:name "Acme Robotics Synthetic" ;',
    '    of:hasCustomerStatus of:CS_Contacted ;',
    '    of:industry "Enterprise Robotics" ;',
    '    of:hasPrimaryContact of:con_e2e_alice .',
    '',
    'of:con_e2e_alice a of:Contact ;',
    '    of:name "Alice Chen" ;',
    '    of:jobTitle "VP Engineering" ;',
    '    of:contactOfAccount of:acc_e2e_acme ;',
    '    of:contactValidity of:CV_Reachable .',
    '',
    'of:opp_e2e_robotics a of:Opportunity ;',
    '    of:name "Acme Robotics Agent OS Rollout" ;',
    '    of:hasStage of:SS_Lead ;',
    '    of:opportunityOfAccount of:acc_e2e_acme ;',
    '    of:opportunityType of:OT_Sales ;',
    '    of:amountUSD 180000 ;',
    '    of:currency "USD" ;',
    '    of:winRate 45 ;',
    '    of:nextAction "Prepare architecture workshop" .',
    '',
  ].join('\n');
}

const opts = parseArgs(process.argv.slice(2));
const fromEngine = p => import(pathToFileURL(resolve(opts.engineDir, p)).href);

const [
  { loadInstallation },
  { Database },
  { Metadata },
  { Indexing },
  { Access, businessGrants, setGrants },
  { assembleRuntime },
  { createHostApp },
  { readConfig },
] = await Promise.all([
  fromEngine('packages/runtime/installation.js'),
  fromEngine('packages/runtime/database.js'),
  fromEngine('packages/runtime/metadata.js'),
  fromEngine('packages/runtime/indexing.js'),
  fromEngine('packages/runtime/access.js'),
  fromEngine('packages/runtime/assembly.js'),
  fromEngine('apps/gateway/host.js'),
  fromEngine('packages/core/config.js'),
]);

const workDir = await mkdtemp(join(tmpdir(), 'mandoforge-mdn-foundry-e2e-'));
const schema = 'eigos_mf_e2e_' + randomUUID().replaceAll('-', '').slice(0, 12);
let db = null;
let server = null;
let indexerAbort = null;
let indexerTask = null;
let syncAbort = null;
let shuttingDown = false;

async function shutdown(exitCode = 0) {
  if (shuttingDown) return;
  shuttingDown = true;
  const failsafe = setTimeout(() => process.exit(exitCode), 3_000);
  failsafe.unref?.();
  try {
    if (syncAbort) syncAbort.abort();
  } catch {}
  try {
    if (indexerAbort) indexerAbort.abort();
    if (indexerTask) await indexerTask.catch(() => {});
  } catch {}
  try {
    if (server) {
      server.closeAllConnections?.();
      await Promise.race([
        new Promise(resolveClose => server.close(() => resolveClose())),
        new Promise(resolveWait => setTimeout(resolveWait, 1_500)),
      ]);
    }
  } catch {}
  try {
    if (db) {
      await db.query(`DROP SCHEMA IF EXISTS ${schema} CASCADE`).catch(() => {});
      await db.close();
    }
  } catch {}
  try {
    await rm(workDir, { recursive: true, force: true });
  } catch {}
  process.exit(exitCode);
}

process.on('SIGTERM', () => void shutdown(0));
process.on('SIGINT', () => void shutdown(0));

async function postJson(baseUrl, path, token, body) {
  const res = await fetch(`${baseUrl}${path}`, {
    method: 'POST',
    headers: {
      authorization: `Bearer ${token}`,
      'content-type': 'application/json',
    },
    body: JSON.stringify(body),
  });
  const text = await res.text();
  let data;
  try {
    data = JSON.parse(text);
  } catch {
    data = { raw: text };
  }
  return { status: res.status, data };
}

try {
  const owner = 'mandoforge-e2e-operator';
  const principal = {
    owner,
    scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'],
    clientId: 'mandoforge-e2e',
  };

  let useForgeMdnCompany = false;
  if (opts.forgeMdnFoundryDir) {
    const pkgScript = join(opts.forgeMdnFoundryDir, 'package-installation.mjs');
    const syncScript = join(opts.forgeMdnFoundryDir, 'sync', 'sync-crm-state.mjs');
    if (!existsSync(pkgScript) || !existsSync(syncScript)) {
      throw new Error(
        `Configured --forge-mdn-foundry-dir is missing required Forge/mdn-foundry files: ${opts.forgeMdnFoundryDir}`,
      );
    }
    useForgeMdnCompany = true;
  }

  let mode;
  let ontologyId;
  let model;
  let capabilities;
  let metadata;
  let indexing = null;
  let candidateDoc;

  if (useForgeMdnCompany) {
    mode = 'forge_mdn_company';
    const pkgDir = join(workDir, 'mdn-company-pkg');
    const manifestPath = execFileSync(
      process.execPath,
      [join(opts.forgeMdnFoundryDir, 'package-installation.mjs'), opts.engineDir, pkgDir],
      { encoding: 'utf8' },
    ).trim();
    const installation = await loadInstallation(manifestPath);
    model = installation.model;
    ontologyId = model.document.id;
    db = new Database(opts.databaseUrl, schema, installation.runtimeId('mandoforge-e2e'));
    await db.initialize();
    capabilities = installation.assemble(db);
    metadata = new Metadata(db, ontologyId);
    await setGrants(db, owner, [{ resource: ontologyId, permission: 'manage_definition' }]);
    const publisher = await Access.load(db, principal);
    const published = await metadata.publish(model.document, capabilities, publisher);
    model = published;

    await setGrants(db, owner, [
      ...businessGrants(published),
      { resource: ontologyId, permission: 'view_definition' },
      { resource: ontologyId, permission: 'edit_definition' },
      { resource: ontologyId, permission: 'manage_definition' },
      { resource: `${ontologyId}/datasource/CrmOrganizationSource`, permission: 'ingest_source' },
      { resource: `${ontologyId}/datasource/CrmPersonSource`, permission: 'ingest_source' },
    ]);

    indexing = new Indexing(db, metadata, capabilities);
    candidateDoc = {
      ...installation.model.document,
      version: `${installation.model.document.version}-e2e-candidate`,
    };
  } else {
    mode = 'standalone_foundry';
    const docV1 = standaloneOperationForgeDoc('1.0.0');
    ontologyId = docV1.id;
    db = new Database(opts.databaseUrl, schema);
    await db.initialize();
    capabilities = assembleRuntime(db, docV1.functionTypes, new Map(), new Map());
    metadata = new Metadata(db, ontologyId);
    await setGrants(db, owner, [{ resource: ontologyId, permission: 'manage_definition' }]);
    const publisher = await Access.load(db, principal);
    const published = await metadata.publish(docV1, capabilities, publisher);
    model = published;

    await setGrants(db, owner, [
      ...businessGrants(published),
      { resource: ontologyId, permission: 'view_definition' },
      { resource: ontologyId, permission: 'edit_definition' },
      { resource: ontologyId, permission: 'manage_definition' },
    ]);
    candidateDoc = standaloneOperationForgeDoc('1.0.1-e2e-candidate');
  }

  const config = readConfig({
    DATABASE_URL: opts.databaseUrl,
    EIGOS_AUTH_MODE: 'development',
    EIGOS_DEV_TOKEN: opts.token,
    PUBLIC_URL: 'http://127.0.0.1',
  });
  const runtime = { ...capabilities, projectTaskResult: result => result };
  const { app } = createHostApp(config, db, runtime, ontologyId, async supplied => {
    if (supplied === opts.token) return principal;
    throw new Error('Unauthorized');
  });

  server = app.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const address = server.address();
  const baseUrl = `http://127.0.0.1:${address.port}`;

  let opportunityId;
  let opportunityRevision;
  let crmSyncSummary = null;

  if (useForgeMdnCompany) {
    const orgPol = await postJson(baseUrl, '/ontology/services/edit_policy', opts.token, {
      type: 'Organization',
      policy: 'user_wins',
    });
    assert.equal(orgPol.status, 200, JSON.stringify(orgPol));
    const personPol = await postJson(baseUrl, '/ontology/services/edit_policy', opts.token, {
      type: 'Person',
      policy: 'user_wins',
    });
    assert.equal(personPol.status, 200, JSON.stringify(personPol));

    const seedOwner = await postJson(baseUrl, '/ontology/actions', opts.token, {
      action: 'RegisterPerson',
      requestId: 'e2e-seed-person-sonic',
      input: {
        id: 'person-sonic',
        name: 'Sonic Synthetic Owner',
        roleTitle: 'Managing Partner',
        contactValidity: 'reachable',
        sourceSystem: 'forge_repo',
        sourceId: 'synthetic-seed',
        sourceVersion: 'e2e:v1',
        confirmationState: 'confirmed',
      },
    });
    assert.equal(seedOwner.status, 200, JSON.stringify(seedOwner));

    indexerAbort = new AbortController();
    indexerTask = indexing.run(indexerAbort.signal);

    const ttlPath = join(workDir, 'synthetic-state.ttl');
    const checkpointPath = join(workDir, 'crm-sync-checkpoint.json');
    await writeFile(ttlPath, buildSyntheticOperationForgeTtl(), 'utf8');

    syncAbort = new AbortController();
    const syncEnv = { ...process.env, MDN_CRM_SYNC_TOKEN: opts.token };
    delete syncEnv.MDN_GATEWAY_URL;
    delete syncEnv.MDN_OPERATOR_TOKEN;

    const { stdout: syncStdout } = await execFileAsync(
      process.execPath,
      [
        join(opts.forgeMdnFoundryDir, 'sync', 'sync-crm-state.mjs'),
        '--state',
        ttlPath,
        '--apply',
        '--gateway',
        baseUrl,
        '--checkpoint',
        checkpointPath,
      ],
      {
        env: syncEnv,
        signal: syncAbort.signal,
        maxBuffer: 10 * 1024 * 1024,
      },
    );
    syncAbort = null;
    const syncReport = JSON.parse(syncStdout);
    assert.equal(syncReport.status, 'ok', JSON.stringify(syncReport));
    assert.equal(syncReport.errors?.length ?? 0, 0, JSON.stringify(syncReport));
    crmSyncSummary = {
      parsedCounts: syncReport.parsedCounts,
      executedWrites: syncReport.executedWrites,
    };

    const qRes = await postJson(baseUrl, '/ontology/query', opts.token, {
      query: { type: 'Opportunity', where: { id: 'opp-opp_e2e_robotics' } },
    });
    assert.equal(qRes.status, 200, JSON.stringify(qRes));
    assert.equal(qRes.data.items.length, 1, JSON.stringify(qRes.data));
    opportunityId = qRes.data.items[0].ref.id;
    opportunityRevision = qRes.data.items[0].revision;
  } else {
    const createOpp = await postJson(baseUrl, '/ontology/actions', opts.token, {
      action: 'CreateOpportunity',
      requestId: 'e2e-seed-opp-1',
      input: {
        id: 'opp-opp_e2e_robotics',
        name: 'Acme Robotics Agent OS Rollout',
        stage: 'lead',
        amount: 180000,
        currency: 'USD',
        nextAction: 'Prepare architecture workshop',
      },
    });
    assert.equal(createOpp.status, 200, JSON.stringify(createOpp));
    const qRes = await postJson(baseUrl, '/ontology/query', opts.token, {
      query: { type: 'Opportunity', where: { id: 'opp-opp_e2e_robotics' } },
    });
    assert.equal(qRes.status, 200, JSON.stringify(qRes));
    opportunityId = qRes.data.items[0].ref.id;
    opportunityRevision = qRes.data.items[0].revision;
  }

  const policyRes = await postJson(baseUrl, '/ontology/services/set_bundle_policy', opts.token, {
    requiredPolicies: [{ policy: opts.policyName, evaluatorKind: 'agent_eval' }],
  });
  assert.equal(policyRes.status, 200, JSON.stringify(policyRes));

  const publisher = await Access.load(db, principal);
  const prepared = await metadata.prepare(candidateDoc, capabilities, publisher);
  const bundleRes = await postJson(
    baseUrl,
    '/ontology/services/create_candidate_bundle',
    opts.token,
    {
      name: 'mandoforge-e2e-bundle',
      ontologyRelease: prepared.release,
      agentConfigDigest: sha256Hex('mandoforge-e2e-agent-config-v1'),
    },
  );
  assert.equal(bundleRes.status, 200, JSON.stringify(bundleRes));
  const bundleDigest = bundleRes.data.bundleDigest;

  const initialGate = await postJson(
    baseUrl,
    '/ontology/services/evaluate_bundle_gate',
    opts.token,
    { bundleDigest },
  );
  assert.equal(initialGate.status, 200, JSON.stringify(initialGate));
  assert.equal(initialGate.data.passed, false, 'D2 gate must start blocked before agent_eval attestation');

  const readyPayload = {
    mode,
    baseUrl,
    mcpUrl: `${baseUrl}/mcp`,
    healthUrl: `${baseUrl}/health`,
    ontologyId,
    ontologyRelease: model.release,
    candidateRelease: prepared.release,
    opportunityId,
    opportunityRevision,
    bundleDigest,
    policyName: opts.policyName,
    initialGatePassed: initialGate.data.passed,
    crmSyncSummary,
    pid: process.pid,
  };
  const tmpReadyFile = join(dirname(opts.readyFile), `.ready-${randomUUID()}.tmp`);
  await writeFile(tmpReadyFile, JSON.stringify(readyPayload, null, 2), { encoding: 'utf8', mode: 0o600 });
  await rename(tmpReadyFile, opts.readyFile);
  console.log(JSON.stringify({ event: 'ready', ...readyPayload }));

  // Keep process alive until terminated by caller script.
  await new Promise(() => {});
} catch (error) {
  const message = error instanceof Error ? (error.stack || error.message) : String(error);
  console.error('mdn-foundry-e2e-harness failed:', redactSecret(message, opts.token));
  await shutdown(1);
}
