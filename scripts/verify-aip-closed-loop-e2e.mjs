#!/usr/bin/env node
/**
 * Real Cross-Process Zero-Mock Closed-Loop E2E Gate:
 *   Real MDN-Foundry (dist/engine Gateway + MCP + PG17)
 *   <-> Real MDN-Agents (target/debug/mdn-agents-api + PG17, migrations 0001..0106)
 *   <-> Local deterministic loopback OpenAI-compatible model server + loopback Vault KV v2
 *
 * Evidence class: local_live_two_repo_closed_loop_e2e (customer_grade: false).
 * Always cleans up its disposable Docker postgres:17 container, child processes,
 * HTTP listeners, and temporary directories on exit.
 */

import assert from "node:assert/strict";
import { execFileSync, spawn } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
import { once } from "node:events";
import { existsSync } from "node:fs";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

const __filename = fileURLToPath(import.meta.url);
const __dirname = dirname(__filename);
const AGENTS_ROOT = resolve(__dirname, "..");

const FOUNDRY_DIR = resolve(
  process.env.MDN_FOUNDRY_DIR ||
    "/Users/proerror/Documents/foundry-worktrees/aip-eval-trial-step",
);
const FOUNDRY_ENGINE_DIR = resolve(FOUNDRY_DIR, "dist/engine");
const AGENTS_API_BIN = resolve(
  process.env.MDN_AGENTS_API_BIN ||
    join(AGENTS_ROOT, "target/debug/mdn-agents-api"),
);
const POSTGRES_IMAGE = process.env.POSTGRES_IMAGE || "postgres:17";
const REPORT_PATH = process.env.AIP_CLOSED_LOOP_REPORT_PATH
  ? resolve(process.env.AIP_CLOSED_LOOP_REPORT_PATH)
  : "";

const delay = (ms) => new Promise((r) => setTimeout(r, ms));

function gitShaSafe(dir) {
  try {
    return execFileSync("git", ["-C", dir, "rev-parse", "HEAD"], {
      encoding: "utf8",
    }).trim();
  } catch {
    return "unknown";
  }
}

function gitBranchSafe(dir) {
  try {
    return execFileSync("git", ["-C", dir, "rev-parse", "--abbrev-ref", "HEAD"], {
      encoding: "utf8",
    }).trim();
  } catch {
    return "unknown";
  }
}

async function allocatePort() {
  const srv = createServer();
  srv.listen(0, "127.0.0.1");
  await once(srv, "listening");
  const port = srv.address().port;
  await new Promise((r) => srv.close(() => r()));
  return port;
}

async function readJsonBody(req) {
  const chunks = [];
  for await (const chunk of req) chunks.push(chunk);
  const raw = Buffer.concat(chunks).toString("utf8");
  return raw ? JSON.parse(raw) : {};
}

// ============================================================================
// 1. Local Deterministic Loopback Vault KV v2 + OpenAI-Compatible Model Server
// ============================================================================

async function startLoopbackVault(expectedToken, secretMap) {
  const srv = createServer(async (req, res) => {
    const token = req.headers["x-vault-token"] || "";
    if (token !== expectedToken) {
      res.writeHead(403, { "content-type": "application/json" });
      res.end(JSON.stringify({ errors: ["permission denied"] }));
      return;
    }
    const url = new URL(req.url || "/", "http://127.0.0.1");
    const prefix = "/v1/secret/data/";
    if (req.method === "GET" && url.pathname.startsWith(prefix)) {
      const secretPath = url.pathname.slice(prefix.length);
      const data = secretMap.get(secretPath);
      if (!data) {
        res.writeHead(404, { "content-type": "application/json" });
        res.end(JSON.stringify({ errors: [] }));
        return;
      }
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ data: { data, metadata: { version: 1 } } }));
      return;
    }
    res.writeHead(404, { "content-type": "application/json" });
    res.end(JSON.stringify({ errors: ["not found"] }));
  });
  srv.listen(0, "127.0.0.1");
  await once(srv, "listening");
  const { port } = srv.address();
  return {
    addr: `http://127.0.0.1:${port}`,
    close: () =>
      new Promise((r) => {
        srv.closeAllConnections?.();
        srv.close(() => r());
      }),
  };
}

async function startLoopbackModelServer() {
  const state = {
    calls: [],
    delayMs: 0,
    onCallHook: null,
  };
  const srv = createServer(async (req, res) => {
    const url = new URL(req.url || "/", "http://127.0.0.1");
    if (req.method === "POST" && url.pathname === "/v1/chat/completions") {
      const body = await readJsonBody(req);
      const model = String(body.model || "fixture-base-model");
      state.calls.push({ model, ts: Date.now() });
      if (state.onCallHook) {
        await state.onCallHook({ model, body });
      }
      if (state.delayMs > 0) {
        await delay(state.delayMs);
      }

      // Distinguish built-in MDN-Agents LLM Judge calls vs Foundry Workflow trial model calls.
      const isJudge = model === "gpt-4o" || String(body?.messages?.[0]?.content || "").includes("judge");
      if (isJudge) {
        const judgeContent = JSON.stringify({
          passed: true,
          score: 0.94,
          rationale: "Grounded consultation edit passed ValidateEdit inside isolated Foundry trial Scenario.",
          criteria_scores: { accuracy: 0.94, governance: 1.0 },
        });
        res.writeHead(200, { "content-type": "application/json" });
        res.end(
          JSON.stringify({
            id: `chatcmpl-judge-${randomUUID().slice(0, 8)}`,
            object: "chat.completion",
            model,
            choices: [
              {
                index: 0,
                message: { role: "assistant", content: judgeContent },
                finish_reason: "stop",
              },
            ],
            usage: {
              prompt_tokens: 200,
              completion_tokens: 100,
              total_tokens: 300,
            },
          }),
        );
        return;
      }

      // Foundry trial model call: candidate model (`fixture-fast-model`) is strictly cheaper & faster.
      const isFast = model === "fixture-fast-model";
      if (!isFast) {
        // Give baseline slightly higher deterministic latency so cost & latency improve on candidate.
        await delay(15);
      }
      const usage = isFast
        ? { prompt_tokens: 120, completion_tokens: 40, total_tokens: 160, cost_usd: 0.0012 }
        : { prompt_tokens: 200, completion_tokens: 80, total_tokens: 280, cost_usd: 0.003 };
      res.writeHead(200, { "content-type": "application/json" });
      res.end(
        JSON.stringify({
          id: `chatcmpl-trial-${randomUUID().slice(0, 8)}`,
          object: "chat.completion",
          model,
          choices: [
            {
              index: 0,
              message: {
                role: "assistant",
                content: JSON.stringify({ action: "StageEdit", validate: "ValidateEdit", submit: true }),
              },
              finish_reason: "stop",
            },
          ],
          usage,
        }),
      );
      return;
    }
    res.writeHead(404, { "content-type": "application/json" });
    res.end(JSON.stringify({ error: "not found" }));
  });
  srv.listen(0, "127.0.0.1");
  await once(srv, "listening");
  const { port } = srv.address();
  return {
    baseUrl: `http://127.0.0.1:${port}`,
    state,
    close: () =>
      new Promise((r) => {
        srv.closeAllConnections?.();
        srv.close(() => r());
      }),
  };
}

// ============================================================================
// 2. Real MDN-Foundry Gateway (imported directly from dist/engine — ZERO mocks)
// ============================================================================

const BASELINE_MODEL = { provider: "synthetic-provider", name: "fixture-base-model" };
const CANDIDATE_MODEL = { provider: "synthetic-provider", name: "fixture-fast-model" };
const JUDGE_MODEL = { provider: "loopback-judge", name: "gpt-4o" };
const UNCLEARED_MODEL = { provider: "synthetic-provider", name: "fixture-uncleared-model" };
const TARGET_TYPE = "TestRecord";
const OWNER_CLASSIFICATION = { sensitivity: "CONFIDENTIAL", compartments: ["evolve-suite"] };

function buildOntologyDoc() {
  const objectParameter = {
    type: "object",
    properties: { type: { const: TARGET_TYPE }, id: { type: "string" } },
    required: ["type", "id"],
    additionalProperties: false,
  };
  return {
    id: "AipClosedLoopOntology",
    version: "2.0.0",
    objectTypes: [
      {
        apiName: TARGET_TYPE,
        displayName: "Test Record",
        description: "Governed consultation record for AIP Eval & Evolve closed-loop gate",
        primaryKey: "id",
        titleProperty: "name",
        classification: {
          sensitivity: OWNER_CLASSIFICATION.sensitivity,
          compartments: [...OWNER_CLASSIFICATION.compartments],
        },
        properties: {
          id: { description: "Record ID", schema: { type: "string" }, required: true },
          name: { description: "Record Name", schema: { type: "string" }, required: true },
        },
        interfaces: {},
      },
    ],
    interfaceTypes: [],
    linkTypes: [],
    functionTypes: [
      {
        apiName: "ValidateEdit",
        description: "Checks isolated Scenario edit equals 'isolated edit'",
        parameters: {
          type: "object",
          properties: { object: objectParameter },
          required: ["object"],
          additionalProperties: false,
        },
        returns: { type: "boolean" },
      },
      {
        apiName: "ScoreEditNumeric",
        description: "Numeric quality score against isolated Scenario edits",
        parameters: {
          type: "object",
          properties: { object: objectParameter },
          required: ["object"],
          additionalProperties: false,
        },
        returns: { type: "number" },
      },
      {
        apiName: "ScoreEditStruct",
        description: "Structured Ontology Edits Eval metrics",
        parameters: {
          type: "object",
          properties: { object: objectParameter },
          required: ["object"],
          additionalProperties: false,
        },
        returns: { type: "object" },
      },
    ],
    actionTypes: [
      {
        apiName: "SeedRecord",
        description: "Fixture action creating a TestRecord inside trial Scenario",
        parameters: {
          type: "object",
          properties: { id: { type: "string" }, name: { type: "string" } },
          required: ["id", "name"],
          additionalProperties: false,
        },
        objectParameters: {},
        submissionCriteria: [],
        result: { type: TARGET_TYPE, id: { parameter: "id" } },
        rules: [
          {
            op: "createObject",
            object: { type: TARGET_TYPE, id: { parameter: "id" } },
            properties: { id: { parameter: "id" }, name: { parameter: "name" } },
          },
        ],
      },
      {
        apiName: "StageEdit",
        description: "Stage consultation edit inside isolated Scenario",
        parameters: {
          type: "object",
          properties: {
            object: objectParameter,
            revision: { type: "integer" },
            nextName: { type: "string" },
          },
          required: ["object", "revision"],
          additionalProperties: false,
        },
        objectParameters: { object: TARGET_TYPE },
        submissionCriteria: [],
        result: { type: TARGET_TYPE, id: { parameter: "object", path: ["id"] } },
        rules: [
          {
            op: "editObject",
            object: { parameter: "object" },
            expectedRevision: { parameter: "revision" },
            properties: { name: { literal: "isolated edit" } },
          },
        ],
      },
      {
        apiName: "MergeEdit",
        description: "Merge scenario (MUST NEVER be called during trial)",
        parameters: {
          type: "object",
          properties: {
            object: objectParameter,
            revision: { type: "integer" },
            scenarioId: { type: "string" },
          },
          required: ["object", "revision", "scenarioId"],
          additionalProperties: false,
        },
        objectParameters: { object: TARGET_TYPE },
        submissionCriteria: [],
        result: { type: TARGET_TYPE, id: { parameter: "object", path: ["id"] } },
        rules: [
          {
            op: "applyScenario",
            scenario: { parameter: "scenarioId" },
            expectedRevision: { parameter: "revision" },
            objectTypes: [TARGET_TYPE],
            linkTypes: [],
          },
        ],
      },
    ],
    dataSources: [],
  };
}

function buildWorkflowBody(llm, goal = "Stage the consultation edit in the Scenario and submit.") {
  return {
    name: "AIP Consultation Workflow",
    steps: [],
    proposal: {
      name: "ProposeConsultationEdit",
      goal,
      actions: ["StageEdit"],
      functions: ["ValidateEdit"],
      mergeAction: "MergeEdit",
      mergeObjectParameter: "object",
      validation: { function: "ValidateEdit", objectParameter: "object" },
      reviewers: ["independent-reviewer"],
      llm,
    },
  };
}

async function startRealFoundry({ foundryDbUrl, foundryToken, modelServer }) {
  assert.ok(
    existsSync(join(FOUNDRY_ENGINE_DIR, "apps/gateway/host.js")),
    `MDN-Foundry dist/engine not built at ${FOUNDRY_ENGINE_DIR}`,
  );
  process.env.FOUNDRY_RULE_WORKFLOW_RESOLUTION = "published-v1";

  const fromEngine = (rel) => import(pathToFileURL(resolve(FOUNDRY_ENGINE_DIR, rel)).href);
  const [
    { Database },
    { Metadata },
    { Access, businessGrants, setGrants },
    { assembleRuntime },
    { createHostApp },
    { readConfig },
    { ontologySchema },
    { setModelClearance },
    { Objects },
  ] = await Promise.all([
    fromEngine("packages/runtime/database.js"),
    fromEngine("packages/runtime/metadata.js"),
    fromEngine("packages/runtime/access.js"),
    fromEngine("packages/runtime/assembly.js"),
    fromEngine("apps/gateway/host.js"),
    fromEngine("packages/core/config.js"),
    fromEngine("packages/ontology/schema.js"),
    fromEngine("packages/runtime/model-egress.js"),
    fromEngine("packages/runtime/objects.js"),
  ]);

  const schema = `foundry_aip_closed_loop_${randomUUID().replaceAll("-", "").slice(0, 12)}`;
  const owner = "foundry-e2e-operator";
  const principal = {
    owner,
    scopes: ["ontology:read", "ontology:write", "tasks:read", "tasks:write", "workflow:trial"],
    clientId: "aip-closed-loop-e2e",
  };

  const db = new Database(foundryDbUrl, schema);
  await db.initialize();

  const doc = buildOntologyDoc();
  const parsed = ontologySchema.safeParse(doc);
  assert.ok(parsed.success, `Ontology schema invalid: ${JSON.stringify(parsed.error?.issues)}`);

  const capabilities = {
    ...assembleRuntime(
      db,
      doc.functionTypes,
      new Map([
        [
          "ValidateEdit",
          async (input, context) => {
            assert.ok(context.objects.model.scenario, "ValidateEdit MUST execute in isolated Scenario");
            const obj = await context.objects.read(input.object);
            return obj.properties.name === "isolated edit";
          },
        ],
        [
          "ScoreEditNumeric",
          async (input, context) => {
            assert.ok(context.objects.model.scenario, "ScoreEditNumeric MUST execute in isolated Scenario");
            const obj = await context.objects.read(input.object);
            return obj.properties.name === "isolated edit" ? 0.95 : 0.1;
          },
        ],
        [
          "ScoreEditStruct",
          async (input, context) => {
            assert.ok(context.objects.model.scenario, "ScoreEditStruct MUST execute in isolated Scenario");
            const obj = await context.objects.read(input.object);
            const ok = obj.properties.name === "isolated edit";
            return { passed: ok, score: ok ? 1.0 : 0.0, observedName: obj.properties.name };
          },
        ],
      ]),
    ),
    projectTaskResult: (result) => result,
  };

  const metadata = new Metadata(db, doc.id);
  await setGrants(db, owner, [{ resource: doc.id, permission: "manage_definition" }]);
  const publisher = await Access.load(db, principal);
  const model = await metadata.publish(doc, capabilities, publisher);

  await setGrants(db, owner, [
    ...businessGrants(model),
    { resource: doc.id, permission: "view_definition" },
    { resource: doc.id, permission: "edit_definition" },
    { resource: doc.id, permission: "manage_definition" },
  ]);

  // Seed compartment markings so real Foundry trial_workflow_step and getReceipt pass
  // Access.requireDataClassification both on dd473b69 and 1a9b33a6+.
  for (const marking of OWNER_CLASSIFICATION.compartments) {
    await db.query(
      `INSERT INTO ${db.schema}.security_memberships(subject, kind, name) VALUES ($1, 'marking', $2) ON CONFLICT DO NOTHING`,
      [owner, marking],
    );
  }

  // Grant clearances for baselineModel, candidateModel, and judgeModel (leave unclearedModel uncleared).
  for (const m of [BASELINE_MODEL, CANDIDATE_MODEL, JUDGE_MODEL]) {
    await setModelClearance(db, {
      owner,
      provider: m.provider,
      model: m.name,
      active: true,
      clearance: {
        sensitivity: OWNER_CLASSIFICATION.sensitivity,
        compartments: [...OWNER_CLASSIFICATION.compartments],
      },
    });
  }

  // Real WorkflowLlmDriver backed by our local deterministic loopback OpenAI-compatible HTTP server.
  const driverCalls = [];
  const driver = {
    model: BASELINE_MODEL.name,
    provider: BASELINE_MODEL.provider,
    supportedModels: [BASELINE_MODEL, CANDIDATE_MODEL, JUDGE_MODEL, UNCLEARED_MODEL],
    async run() {
      throw new Error("Legacy run() must not be called for configured workflow trials");
    },
    async runConfigured(prompt, tools, signal, configuration, authorizeSend) {
      assert.deepEqual(
        [...tools.keys()].sort(),
        ["apply_action", "evaluate_function", "submit_workflow_proposal"],
      );
      await authorizeSend();

      const llmRes = await fetch(`${modelServer.baseUrl}/v1/chat/completions`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        signal,
        body: JSON.stringify({
          model: configuration.model.name,
          messages: [
            { role: "system", content: configuration.systemPrompt || "" },
            { role: "user", content: prompt },
          ],
        }),
      });
      assert.equal(llmRes.status, 200, "Loopback model server failed during Foundry trial");
      const llmJson = await llmRes.json();
      driverCalls.push({
        model: configuration.model,
        systemPrompt: configuration.systemPrompt,
        workflow: configuration.workflow,
      });

      const context = JSON.parse(prompt.split("\n").at(-1));
      await tools.get("apply_action").invoke({
        action: "StageEdit",
        scenarioId: context.scenarioId,
        input: { object: context.object, revision: context.revision },
      });
      const valid = await tools.get("evaluate_function").invoke({
        function: "ValidateEdit",
        scenarioId: context.scenarioId,
        input: { object: context.object },
      });
      assert.equal(valid, true, "ValidateEdit inside trial Scenario must return true");
      await tools.get("submit_workflow_proposal").invoke({});

      return {
        usage: {
          inputTokens: llmJson.usage.prompt_tokens,
          outputTokens: llmJson.usage.completion_tokens,
          totalTokens: llmJson.usage.total_tokens,
          costUsd: llmJson.usage.cost_usd,
          turns: 1,
        },
      };
    },
  };

  const config = readConfig({
    DATABASE_URL: foundryDbUrl,
    EIGOS_AUTH_MODE: "development",
    EIGOS_DEV_TOKEN: foundryToken,
    PUBLIC_URL: "http://127.0.0.1",
  });
  const host = createHostApp(
    config,
    db,
    capabilities,
    doc.id,
    async (cred) => {
      if (cred === foundryToken) return principal;
      throw new Error("Unauthorized");
    },
    undefined,
    {
      licenseGate: false,
      warmKernel: false,
      workflowLlmDriver: driver,
    },
  );

  const server = host.app.listen(0, "127.0.0.1");
  await once(server, "listening");
  const origin = `http://127.0.0.1:${server.address().port}`;

  const callService = async (operation, input, expectedStatus = 200) => {
    const res = await fetch(`${origin}/ontology/services/${operation}`, {
      method: "POST",
      headers: {
        authorization: `Bearer ${foundryToken}`,
        "content-type": "application/json",
      },
      body: JSON.stringify(input),
    });
    const text = await res.text();
    const data = text ? JSON.parse(text) : null;
    if (expectedStatus !== null) {
      assert.equal(
        res.status,
        expectedStatus,
        `Foundry service ${operation} expected ${expectedStatus}, got ${res.status}: ${text}`,
      );
    }
    return { status: res.status, data, raw: text };
  };

  // Seed published workflow rev 1 + human draft rev 2 (NOT published, must stay untouched!).
  const baselineLlm = {
    model: BASELINE_MODEL,
    systemPrompt: "Baseline system prompt for governed consultation workflow.",
    noToolReminder: "Call StageEdit and submit_workflow_proposal.",
  };
  const saved = (await callService("save_workflow", buildWorkflowBody(baselineLlm))).data;
  assert.equal(saved.revision, 1);
  await callService("publish_workflow", {
    id: saved.id,
    revision: 1,
    targetType: TARGET_TYPE,
  });
  const draft2 = (
    await callService("save_workflow", {
      ...buildWorkflowBody(baselineLlm, "Human WIP draft goal (must remain untouched by Evolve)."),
      id: saved.id,
      revision: 1,
    })
  ).data;
  assert.equal(draft2.revision, 2);

  const checkZeroLiveMutationsAndScenarios = async () => {
    const access = await Access.load(db, principal);
    const liveObjects = await new Objects(db, model, access).query({ type: TARGET_TYPE, limit: 50 });
    assert.equal(liveObjects.items.length, 0, "Trial executions MUST NOT mutate live Foundry objects");
    const openScenarios = (
      await db.query(`SELECT count(*)::int AS cnt FROM ${db.schema}.scenarios WHERE state = 'open'`)
    ).rows[0].cnt;
    assert.equal(openScenarios, 0, "Temporary trial Scenarios MUST be cleaned up after trials");
  };

  return {
    origin,
    mcpUrl: `${origin}/mcp`,
    healthUrl: `${origin}/health`,
    ontologyId: doc.id,
    ontologyRelease: model.release,
    workflowId: saved.id,
    baseRevision: 1,
    humanDraftRevision: 2,
    driverCalls,
    callService,
    checkZeroLiveMutationsAndScenarios,
    close: async () => {
      try {
        server.closeAllConnections?.();
        await new Promise((r) => server.close(() => r()));
      } catch {}
      try {
        await db.query(`DROP SCHEMA IF EXISTS ${schema} CASCADE`).catch(() => {});
        await db.close();
      } catch {}
    },
  };
}

// ============================================================================
// 3. Disposable Loopback Docker Postgres 17 + Real mdn-agents-api
// ============================================================================

async function startDisposablePg17(runSuffix) {
  const containerName = `mf-aip-closed-loop-pg17-${runSuffix}`;
  const cid = execFileSync(
    "docker",
    [
      "run",
      "-d",
      "--rm",
      "--name",
      containerName,
      "-p",
      "127.0.0.1:0:5432",
      "-e",
      "POSTGRES_USER=mdn_agents",
      "-e",
      "POSTGRES_PASSWORD=synthetic-only",
      "-e",
      "POSTGRES_DB=postgres",
      POSTGRES_IMAGE,
    ],
    { encoding: "utf8" },
  ).trim();

  const portLine = execFileSync("docker", ["port", cid, "5432/tcp"], {
    encoding: "utf8",
  })
    .trim()
    .split("\n")[0];
  const port = portLine.split(":").at(-1);

  let ready = false;
  for (let i = 0; i < 60; i += 1) {
    try {
      execFileSync(
        "docker",
        [
          "exec",
          "-e",
          "PGPASSWORD=synthetic-only",
          cid,
          "psql",
          "-h",
          "127.0.0.1",
          "-p",
          "5432",
          "-U",
          "mdn_agents",
          "-d",
          "postgres",
          "-tAc",
          "SELECT 1",
        ],
        { stdio: "ignore" },
      );
      ready = true;
      break;
    } catch {
      await delay(500);
    }
  }
  if (!ready) {
    throw new Error(`Disposable PG17 container ${cid} did not become TCP-ready`);
  }

  // Create separate isolated databases for MDN-Agents and MDN-Foundry inside the same disposable PG17.
  for (const dbName of ["mdn_agents_e2e", "mdn_foundry_e2e"]) {
    execFileSync(
      "docker",
      [
        "exec",
        "-e",
        "PGPASSWORD=synthetic-only",
        cid,
        "psql",
        "-h",
        "127.0.0.1",
        "-p",
        "5432",
        "-U",
        "mdn_agents",
        "-d",
        "postgres",
        "-c",
        `CREATE DATABASE ${dbName};`,
      ],
      { stdio: "ignore" },
    );
  }

  return {
    cid,
    containerName,
    port,
    agentsDbUrl: `postgres://mdn_agents:synthetic-only@127.0.0.1:${port}/mdn_agents_e2e`,
    foundryDbUrl: `postgres://mdn_agents:synthetic-only@127.0.0.1:${port}/mdn_foundry_e2e`,
    close: () => {
      try {
        execFileSync("docker", ["rm", "-f", cid], { stdio: "ignore" });
      } catch {}
    },
  };
}

async function startRealAgentsApi({ agentsDbUrl, vaultAddr, vaultToken, workspaceRoot }) {
  assert.ok(existsSync(AGENTS_API_BIN), `mdn-agents-api binary not found at ${AGENTS_API_BIN}`);
  const port = await allocatePort();
  const baseUrl = `http://127.0.0.1:${port}`;
  const logs = [];

  const env = { ...process.env };
  for (const k of [
    "MDN_AGENTS_PROCESS_ROLE",
    "MDN_AGENTS_PROVIDER_RUNTIME_ENV",
    "MDN_AGENTS_AGENT_RELEASE_ENFORCEMENT",
    "MDN_AGENTS_DEV_ADMIN_TOKEN",
    "MDN_AGENTS_WORKER_TOKEN",
    "MDN_AGENTS_EXECUTION_MODE",
    "MDN_AGENTS_TRUST_X_MDN_AGENTS_SUBJECT",
    "MDN_AGENTS_TRUST_X_MDN_AGENTS_TENANT_ID",
    "MDN_AGENTS_TENANT_ROUTING_MODE",
    "MDN_AGENTS_PROVIDER_BASE_URL",
    "MDN_AGENTS_PROVIDER_API_KEY",
    "MDN_AGENTS_PROVIDER_MODEL",
    "MDN_AGENTS_ALLOW_IN_MEMORY_STORE",
    "MDN_AGENTS_VAULT_NAMESPACE",
  ]) {
    delete env[k];
  }
  Object.assign(env, {
    MDN_AGENTS_ADDR: `127.0.0.1:${port}`,
    MDN_AGENTS_WORKSPACE_ROOT: workspaceRoot,
    DATABASE_URL: agentsDbUrl,
    MDN_AGENTS_EXECUTION_WORKER: "inline",
    MDN_AGENTS_INSECURE_DEV_AUTH: "true",
    MDN_AGENTS_SECRET_PROVIDER: "vault",
    MDN_AGENTS_VAULT_ADDR: vaultAddr,
    MDN_AGENTS_VAULT_TOKEN: vaultToken,
    MDN_AGENTS_VAULT_MOUNT: "secret",
    MDN_AGENTS_MCP_ALLOWED_HOSTS: "127.0.0.1",
    MDN_AGENTS_EVAL_ALLOWED_HOSTS: "127.0.0.1",
    MDN_AGENTS_E2E_JUDGE_API_KEY: "sk-loopback-judge-synthetic-key",
  });

  const proc = spawn(AGENTS_API_BIN, [], {
    cwd: AGENTS_ROOT,
    env,
    stdio: ["ignore", "pipe", "pipe"],
  });
  proc.stdout.on("data", (d) => logs.push(d.toString("utf8")));
  proc.stderr.on("data", (d) => logs.push(d.toString("utf8")));

  let ready = false;
  for (let i = 0; i < 120; i += 1) {
    if (proc.exitCode !== null) {
      throw new Error(`mdn-agents-api exited early (${proc.exitCode}):\n${logs.join("")}`);
    }
    try {
      const h = await fetch(`${baseUrl}/healthz`);
      if (h.ok) {
        ready = true;
        break;
      }
    } catch {}
    await delay(250);
  }
  assert.ok(ready, `mdn-agents-api /healthz timed out:\n${logs.join("")}`);

  const req = async (
    method,
    path,
    body,
    { subject = "alice-requester", roles = "admin", headers = {} } = {},
  ) => {
    const res = await fetch(`${baseUrl}${path}`, {
      method,
      headers: {
        ...(body !== undefined ? { "content-type": "application/json" } : {}),
        "x-mdn-agents-subject": subject,
        "x-mdn-agents-roles": roles,
        ...headers,
      },
      body: body !== undefined ? JSON.stringify(body) : undefined,
    });
    const text = await res.text();
    let json = null;
    try {
      json = text ? JSON.parse(text) : null;
    } catch {
      json = { raw: text };
    }
    return { status: res.status, json, raw: text };
  };

  return {
    baseUrl,
    proc,
    logs,
    req,
    close: async () => {
      if (proc.exitCode === null) {
        proc.kill("SIGTERM");
        for (let i = 0; i < 30 && proc.exitCode === null; i += 1) {
          await delay(100);
        }
        if (proc.exitCode === null) proc.kill("SIGKILL");
      }
    },
  };
}

// ============================================================================
// 4. Main Closed-Loop Gate Orchestration
// ============================================================================

async function main() {
  const startedAt = new Date().toISOString();
  const runSuffix = randomBytes(4).toString("hex");
  const workDir = await mkdtemp(join(tmpdir(), `mdn-aip-closed-loop-${runSuffix}-`));

  const checks = {};
  const recordCheck = (id, description, details = {}) => {
    checks[id] = { ...details, status: "PASS", description };
    console.error(`[PASS] ${id}: ${description}`);
  };

  let pg = null;
  let vault = null;
  let modelServer = null;
  let foundry = null;
  let agents = null;

  const cleanupAll = async () => {
    if (agents) await agents.close().catch(() => {});
    if (foundry) await foundry.close().catch(() => {});
    if (modelServer) await modelServer.close().catch(() => {});
    if (vault) await vault.close().catch(() => {});
    if (pg) pg.close();
    await rm(workDir, { recursive: true, force: true }).catch(() => {});
  };

  const onSignal = () => {
    void cleanupAll().finally(() => process.exit(130));
  };
  process.once("SIGINT", onSignal);
  process.once("SIGTERM", onSignal);

  try {
    console.error("Starting disposable PG17, loopback Vault, loopback LLM, real MDN-Foundry, and real mdn-agents-api...");
    pg = await startDisposablePg17(runSuffix);

    const foundryToken = `synthetic-aip-closed-loop-foundry-${randomBytes(16).toString("hex")}`;
    const vaultToken = `synthetic-aip-closed-loop-vault-${randomBytes(16).toString("hex")}`;
    const vaultSecretPath = `mcp/foundry-closed-loop-${runSuffix}`;
    const secretMap = new Map([[vaultSecretPath, { bearer_token: foundryToken }]]);
    vault = await startLoopbackVault(vaultToken, secretMap);
    modelServer = await startLoopbackModelServer();

    foundry = await startRealFoundry({
      foundryDbUrl: pg.foundryDbUrl,
      foundryToken,
      modelServer,
    });
    agents = await startRealAgentsApi({
      agentsDbUrl: pg.agentsDbUrl,
      vaultAddr: vault.addr,
      vaultToken,
      workspaceRoot: join(workDir, "agents-workspaces"),
    });

    // Bootstrap MDN-Agents Org, Team, Memberships, Built-in Judge Provider, Vault Secret Ref.
    const orgRes = await agents.req("POST", "/api/organizations", {
      name: "AIP Closed Loop Org",
      slug: `aip-closed-loop-${runSuffix}`,
    });
    assert.equal(orgRes.status, 200, `create org: ${orgRes.raw}`);
    const orgId = orgRes.json.id;

    const teamRes = await agents.req("POST", `/api/organizations/${orgId}/teams`, {
      name: "AIP Closed Loop Team",
      slug: `aip-team-${runSuffix}`,
    });
    assert.equal(teamRes.status, 200, `create team: ${teamRes.raw}`);
    const teamId = teamRes.json.id;

    for (const [userId, role] of [
      ["alice-requester", "admin"],
      ["bob-approver", "approver"],
    ]) {
      const mRes = await agents.req("POST", `/api/organizations/${orgId}/memberships`, {
        user_id: userId,
        team_id: role === "admin" ? undefined : teamId,
        role,
      });
      assert.equal(mRes.status, 200, `membership ${userId}: ${mRes.raw}`);
    }

    const judgeProvRes = await agents.req("POST", "/api/providers", {
      provider_type: "openai_compatible",
      name: "loopback-judge",
      base_url: modelServer.baseUrl,
      default_model: "gpt-4o",
      config: { api_key_env: "MDN_AGENTS_E2E_JUDGE_API_KEY" },
    });
    assert.equal(judgeProvRes.status, 200, `create judge provider: ${judgeProvRes.raw}`);

    const provAccessRes = await agents.req("POST", `/api/teams/${teamId}/provider-access`, {
      provider_name: "loopback-judge",
      model_allowlist: ["gpt-4o"],
    });
    assert.equal(provAccessRes.status, 200, `provider access: ${provAccessRes.raw}`);

    const vaultRegRes = await agents.req("POST", "/api/vault/secrets", {
      name: "foundry-closed-loop-token",
      path: vaultSecretPath,
      key: "bearer_token",
      scope_type: "team",
      scope_id: teamId,
    });
    assert.equal(vaultRegRes.status, 200, `register vault secret: ${vaultRegRes.raw}`);

    // ========================================================================
    // CHECK A03: Real /mcp tools/list discovery via MDN-Agents (7 new tools present,
    // publish_workflow_candidate strictly excluded as httpOnly)
    // ========================================================================
    const mcpCreateRes = await agents.req("POST", `/api/teams/${teamId}/mcp-servers`, {
      name: "foundry-real-e2e",
      transport: "streamable_http",
      config: {
        endpoint: foundry.mcpUrl,
        health_url: foundry.healthUrl,
        auth_secret_ref: `vault:${vaultSecretPath}#bearer_token`,
        timeout_seconds: 30,
        discovery_mode: "all",
        pinned_ontology: foundry.ontologyId,
      },
      tool_allowlist: ["ontology_inspect_workflow_revisions"],
    });
    assert.equal(mcpCreateRes.status, 200, `create MCP server: ${mcpCreateRes.raw}`);
    const mcpServerId = mcpCreateRes.json.id;

    const discoverRes = await agents.req(
      "POST",
      `/api/teams/${teamId}/mcp-servers/${mcpServerId}/discover`,
      {},
    );
    assert.equal(discoverRes.status, 200, `MCP discover: ${discoverRes.raw}`);
    const discoveredTools = new Set(discoverRes.json.tool_allowlist || []);
    const required7 = [
      "ontology_inspect_workflow_revisions",
      "ontology_check_model_clearance",
      "ontology_list_cleared_models",
      "ontology_trial_workflow_step",
      "ontology_get_trial_workflow_receipt",
      "ontology_list_trial_workflow_receipts",
      "ontology_create_workflow_candidate_revision",
    ];
    for (const tool of required7) {
      assert.ok(
        discoveredTools.has(tool),
        `A03 FAILED: real Foundry /mcp tools/list missing '${tool}'. Found: ${[...discoveredTools].join(", ")}`,
      );
    }
    assert.equal(
      discoveredTools.has("ontology_publish_workflow_candidate"),
      false,
      "A03 FAILED: ontology_publish_workflow_candidate MUST remain httpOnly (excluded from /mcp)",
    );
    assert.equal(
      discoveredTools.has("publish_workflow_candidate"),
      false,
      "A03 FAILED: publish_workflow_candidate MUST remain httpOnly (excluded from /mcp)",
    );
    const mcpHealthRes = await agents.req("GET", `/api/teams/${teamId}/mcp-servers/${mcpServerId}/health`);
    assert.equal(mcpHealthRes.status, 200, `MCP health: ${mcpHealthRes.raw}`);
    assert.equal(mcpHealthRes.json.healthy, true);

    recordCheck("A03", "Real /mcp tools/list discovered all 7 Foundry Evolve/Eval tools and excluded httpOnly publish_workflow_candidate", {
      discovered_count: discoveredTools.size,
      verified_tools: required7,
      publish_workflow_candidate_excluded: true,
    });

    // ========================================================================
    // Create shared EvalDataset + 2 real Foundry fixtureEdits EvalCases
    // ========================================================================
    const dsRes = await agents.req("POST", "/api/eval/datasets", {
      name: "AIP Closed-Loop Real Foundry Consultation Suite",
    });
    assert.equal(dsRes.status, 200, `create dataset: ${dsRes.raw}`);
    const datasetId = dsRes.json.id;

    for (let idx = 1; idx <= 2; idx += 1) {
      const recId = `rec-e2e-${idx}`;
      const caseRes = await agents.req("POST", `/api/eval/datasets/${datasetId}/cases`, {
        input: {
          name: `consultation-case-${idx}`,
          object: { type: TARGET_TYPE, id: recId },
          fixtureEdits: [
            {
              op: "create",
              object: { type: TARGET_TYPE, id: recId },
              properties: { id: recId, name: `initial-record-${idx}` },
            },
          ],
          inputs: { object: { type: TARGET_TYPE, id: recId } },
          evalFunctions: [{ functionName: "ScoreEditNumeric" }, { functionName: "ScoreEditStruct" }],
          assertions: [
            { kind: "validation_passed", expected: true },
            { kind: "object_property", property: "name", equals: "isolated edit" },
            { kind: "tool_called", tool: "apply_action", action: "StageEdit", minCalls: 1 },
            { kind: "scenario_has_edits", expected: true },
          ],
        },
        expected: { require_validation_passed: true },
        grading_policy: { kind: "foundry_trial" },
      });
      assert.equal(caseRes.status, 200, `create case ${idx}: ${caseRes.raw}`);
    }

    // ========================================================================
    // CHECK A02: Reject flat provider/model on foundry_workflow_revision (HTTP 400)
    // ========================================================================
    const callsBeforeFlat = foundry.driverCalls.length;
    const flatRes = await agents.req("POST", `/api/eval/datasets/${datasetId}/runs`, {
      target_kind: "foundry_workflow_revision",
      target_ref: {
        mcp_server_id: mcpServerId,
        workflow_id: foundry.workflowId,
        base_revision: foundry.baseRevision,
        provider: CANDIDATE_MODEL.provider,
        model: CANDIDATE_MODEL.name,
      },
      execution_mode: "foundry_trial",
    });
    assert.equal(
      flatRes.status,
      400,
      `A02 FAILED: flat provider/model must return 400, got ${flatRes.status}: ${flatRes.raw}`,
    );
    assert.equal(
      foundry.driverCalls.length,
      callsBeforeFlat,
      "A02 FAILED: rejected flat payload must dispatch 0 Foundry trial calls",
    );
    recordCheck("A02", "Flat provider/model on foundry_workflow_revision rejected with HTTP 400 (0 Foundry calls)", {
      http_status: flatRes.status,
      error: flatRes.json?.error,
    });

    // ========================================================================
    // CHECK A08 / A10 / A11: Nested target_ref.llm real Foundry trial + JCS receipt readback
    // ========================================================================
    const nestedEvalRes = await agents.req("POST", `/api/eval/datasets/${datasetId}/runs`, {
      target_kind: "foundry_workflow_revision",
      target_ref: {
        mcp_server_id: mcpServerId,
        workflow_id: foundry.workflowId,
        base_revision: foundry.baseRevision,
        llm: {
          model: CANDIDATE_MODEL,
          systemPrompt: "Concise governed consultation prompt (nested llm eval).",
        },
      },
      execution_mode: "foundry_trial",
    });
    assert.equal(
      nestedEvalRes.status,
      200,
      `A08 nested llm eval failed (${nestedEvalRes.status}): ${nestedEvalRes.raw}`,
    );
    assert.equal(nestedEvalRes.json.status, "completed", `nested eval status: ${nestedEvalRes.raw}`);
    assert.equal(
      nestedEvalRes.json.details?.foundry_trial?.all_receipts_verified,
      true,
      `A10/A11 failed: ${JSON.stringify(nestedEvalRes.json.details?.foundry_trial)}`,
    );
    await foundry.checkZeroLiveMutationsAndScenarios();

    // Also test immutable candidateRevision binding + A12 unified baseline+candidate+judge budget!
    const evalCandStage = (
      await foundry.callService("create_workflow_candidate_revision", {
        workflowId: foundry.workflowId,
        baseRevision: foundry.baseRevision,
        candidateStepConfig: {
          stepId: "ProposeConsultationEdit",
          llm: {
            model: CANDIDATE_MODEL,
            systemPrompt: "Immutable staged candidate revision prompt for AIP Eval.",
          },
        },
        sourceRef: "aip-eval-immutable-cand-test",
      })
    ).data;
    assert.equal(evalCandStage.candidateRevision, 3);

    const candEvalRes = await agents.req("POST", `/api/eval/datasets/${datasetId}/runs`, {
      target_kind: "foundry_workflow_revision",
      target_ref: {
        mcp_server_id: mcpServerId,
        workflow_id: foundry.workflowId,
        base_revision: foundry.baseRevision,
        candidate_revision: evalCandStage.candidateRevision,
        expected_config_digest: evalCandStage.configDigest,
        expected_configuration_digest: evalCandStage.configurationDigest,
      },
      execution_mode: "foundry_trial",
      use_judge: true,
      judge_profile: "loopback-judge",
      max_cost_usd: 1.0,
    });
    assert.equal(
      candEvalRes.status,
      200,
      `A08/A12 immutable candidateRevision eval failed (${candEvalRes.status}): ${candEvalRes.raw}`,
    );
    assert.equal(candEvalRes.json.status, "completed", `candEvalRes status != completed: ${candEvalRes.raw}`);
    assert.equal(candEvalRes.json.details?.foundry_trial?.all_receipts_verified, true);
    assert.equal(
      candEvalRes.json.details?.foundry_trial?.candidate_revision,
      evalCandStage.candidateRevision,
    );
    const ba = candEvalRes.json.details?.foundry_trial?.budget_accounting;
    assert.ok(ba, "A12 FAILED: missing foundry_trial.budget_accounting");
    assert.ok(ba.baseline_total_tokens > 0, `expected baseline_total_tokens > 0: ${JSON.stringify(ba)}`);
    assert.ok(ba.candidate_total_tokens > 0, `expected candidate_total_tokens > 0: ${JSON.stringify(ba)}`);
    assert.ok(ba.judge_total_tokens > 0, `expected judge_total_tokens > 0: ${JSON.stringify(ba)}`);
    assert.equal(
      ba.total_tokens,
      ba.baseline_total_tokens + ba.candidate_total_tokens + ba.judge_total_tokens,
      `A12 FAILED: total_tokens mismatch: ${JSON.stringify(ba)}`,
    );
    assert.ok(
      ba.baseline_cost_usd > 0 && ba.candidate_cost_usd > 0 && ba.judge_cost_usd > 0,
      `A12 FAILED: expected positive baseline/candidate/judge costs: ${JSON.stringify(ba)}`,
    );
    assert.ok(
      Math.abs(ba.total_cost_usd - (ba.baseline_cost_usd + ba.candidate_cost_usd + ba.judge_cost_usd)) < 1e-6,
      `A12 FAILED: total_cost_usd sum mismatch: ${JSON.stringify(ba)}`,
    );
    await foundry.checkZeroLiveMutationsAndScenarios();

    recordCheck(
      "A08_A10_A11_A12",
      "Real Foundry nested llm + immutable candidateRevision trial, JCS receipt readback parity, zero live mutations, and unified baseline+candidate+judge budget accounting",
      {
        nested_eval_run_id: nestedEvalRes.json.id,
        immutable_candidate_eval_run_id: candEvalRes.json.id,
        candidate_revision: evalCandStage.candidateRevision,
        budget_accounting: ba,
      },
    );

    // ========================================================================
    // CHECK A04: Install & stage packs/aip-evolve
    // ========================================================================
    const packManifestPath = resolve(AGENTS_ROOT, "packs/aip-evolve/package.yaml");
    const packInstallRes = await agents.req("POST", "/api/workflow-packs/install", {
      manifest_path: packManifestPath,
    });
    assert.equal(packInstallRes.status, 200, `install aip-evolve pack: ${packInstallRes.raw}`);
    const installationId = packInstallRes.json.id;

    const packStageRes = await agents.req(
      "POST",
      `/api/workflow-packs/installations/${installationId}/stage`,
      { reason: "Closed-loop real Foundry E2E verification" },
    );
    assert.equal(packStageRes.status, 200, `stage aip-evolve pack: ${packStageRes.raw}`);
    assert.equal(packStageRes.json.status, "staged");

    const bindingsRes = await agents.req(
      "GET",
      `/api/workflow-packs/installations/${installationId}/bindings`,
    );
    assert.equal(bindingsRes.status, 200, `pack bindings: ${bindingsRes.raw}`);
    const agentBindings = (bindingsRes.json || []).filter((b) => b.binding_type === "agent");
    assert.equal(agentBindings.length, 7, `expected 7 aip-evolve agent bindings, got ${agentBindings.length}`);

    recordCheck("A04", "Installed and staged packs/aip-evolve with all 7 agent bindings materialized", {
      installation_id: installationId,
      agent_binding_count: agentBindings.length,
    });

    // ========================================================================
    // CHECK A05 / A06 / A09 / A10 / A11 / A13: Full Evolve Fleet Run against Real Foundry
    // ========================================================================
    const createRunRes = await agents.req("POST", "/api/evolve/runs", {
      title: "Real Foundry Closed-Loop Cost Optimization",
      target: {
        mcp_server_id: mcpServerId,
        workflow_id: foundry.workflowId,
        base_revision: foundry.baseRevision,
      },
      goal: {
        kind: "reduce_cost",
        text: "Reduce consultation workflow cost using cleared fixture-fast-model while maintaining validation pass rate",
      },
      validation: {
        kind: "suite",
        dataset_id: datasetId,
        count: 2,
      },
      limits: {
        allowed_models: [CANDIDATE_MODEL],
        allowed_prompt_fields: ["systemPrompt", "goal"],
        max_iterations: 2,
        max_cases: 5,
        max_spend_usd: 10.0,
      },
      data_classification: "confidential",
    });
    assert.equal(createRunRes.status, 200, `create evolve run: ${createRunRes.raw}`);
    const evolveRunId = createRunRes.json.id;

    const execRunRes = await agents.req("POST", `/api/evolve/runs/${evolveRunId}/execute`, {});
    assert.equal(execRunRes.status, 200, `execute evolve run: ${execRunRes.raw}`);
    const runDetail = execRunRes.json;
    assert.equal(
      runDetail.run.status,
      "proposal_ready",
      `Expected proposal_ready, got ${runDetail.run.status}: ${JSON.stringify(runDetail.run.evidence_summary)}`,
    );
    assert.equal(runDetail.run.candidate_stage_status, "verified");
    assert.ok(
      typeof runDetail.run.dataset_snapshot_digest === "string" &&
        runDetail.run.dataset_snapshot_digest.length === 64,
      "Missing 64-hex dataset_snapshot_digest",
    );
    assert.ok(runDetail.run.foundry_receipt_id, "Missing foundry_receipt_id");
    assert.ok(
      typeof runDetail.run.foundry_receipt_digest === "string" &&
        runDetail.run.foundry_receipt_digest.length === 64,
      "Missing 64-hex foundry_receipt_digest",
    );
    assert.ok(runDetail.run.baseline_eval_run_id, "Missing baseline_eval_run_id");
    assert.ok(runDetail.run.candidate_eval_run_id, "Missing candidate_eval_run_id");
    assert.notEqual(runDetail.run.baseline_eval_run_id, runDetail.run.candidate_eval_run_id);

    // Verify persisted #140 EvalRuns + eval_run_case_trials via API!
    for (const [label, evalRunId] of [
      ["baseline", runDetail.run.baseline_eval_run_id],
      ["candidate", runDetail.run.candidate_eval_run_id],
    ]) {
      const er = await agents.req("GET", `/api/eval/runs/${evalRunId}`);
      assert.equal(er.status, 200, `GET ${label} eval run ${evalRunId}: ${er.raw}`);
      assert.equal(er.json.target_kind, "foundry_workflow_revision");
      const tracesRes = await agents.req("GET", `/api/eval/runs/${evalRunId}/traces`);
      assert.equal(tracesRes.status, 200, `GET ${label} eval traces: ${tracesRes.raw}`);
    }

    // Verify Agent Graph: orchestrator + 6 specialists, each specialist has real child Session,
    // agent_version_id, child session_events, and child Artifacts!
    const graphRes = await agents.req("GET", `/api/evolve/runs/${evolveRunId}/graph`);
    assert.equal(graphRes.status, 200, `GET evolve graph: ${graphRes.raw}`);
    const nodes = graphRes.json.nodes || [];
    const rolesSeen = new Set(nodes.map((n) => n.role));
    for (const r of [
      "orchestrator",
      "analysis",
      "test_creation",
      "model_swapping",
      "prompt_engineering",
      "evaluation",
      "proposal_writing",
    ]) {
      assert.ok(rolesSeen.has(r), `Agent Graph missing role '${r}'`);
    }
    const specialistNodes = nodes.filter((n) => n.role !== "orchestrator");
    assert.ok(specialistNodes.length >= 6);
    for (const node of specialistNodes) {
      assert.ok(node.specialist_session_id, `Node ${node.role} missing specialist_session_id`);
      const childSessRes = await agents.req("GET", `/api/sessions/${node.specialist_session_id}`);
      assert.equal(childSessRes.status, 200, `GET child session ${node.specialist_session_id}: ${childSessRes.raw}`);
      assert.ok(
        childSessRes.json.agent_version_id,
        `Child session for ${node.role} missing agent_version_id`,
      );
      const childEventsRes = await agents.req("GET", `/api/sessions/${node.specialist_session_id}/events`);
      assert.equal(childEventsRes.status, 200, `GET child events: ${childEventsRes.raw}`);
      const evTypes = (childEventsRes.json || []).map((e) => e.event_type);
      assert.ok(
        evTypes.includes("evolve_fleet.specialist_turn_started") &&
          evTypes.includes("evolve_fleet.specialist_turn_completed"),
        `Child session ${node.role} missing specialist turn events: ${evTypes.join(", ")}`,
      );
      const childArtRes = await agents.req("GET", `/api/sessions/${node.specialist_session_id}/artifacts`);
      assert.equal(childArtRes.status, 200, `GET child artifacts: ${childArtRes.raw}`);
      assert.ok(
        (childArtRes.json || []).length >= 1,
        `Child session ${node.role} missing persisted Artifact`,
      );
    }

    // Verify FDE proposal & staged Foundry candidate revision (human draft rev 2 MUST stay untouched!)
    const proposal = runDetail.proposal;
    assert.ok(proposal, "Expected emitted workflow_revision FdeProposal");
    assert.equal(proposal.mode, "evolve");
    assert.equal(proposal.status, "awaiting_human_approval");
    assert.equal(proposal.artifact.kind, "workflow_revision");
    assert.equal(proposal.artifact.workflowId, foundry.workflowId);
    assert.equal(Number(proposal.artifact.baseRevision), foundry.baseRevision);
    const stagedCandRev = Number(proposal.artifact.candidateRevision);
    assert.ok(stagedCandRev >= 4, `Expected staged candidateRevision >= 4, got ${stagedCandRev}`);
    assert.equal(proposal.artifact_digest.length, 64);

    const inspectBeforeApprove = (
      await foundry.callService("inspect_workflow_revisions", {
        workflowId: foundry.workflowId,
        revision: stagedCandRev,
      })
    ).data;
    assert.equal(inspectBeforeApprove.publishedRevision, foundry.baseRevision);
    assert.equal(inspectBeforeApprove.draftRevision, foundry.humanDraftRevision);
    assert.equal(inspectBeforeApprove.snapshot.source, "evolve_candidate");
    await foundry.checkZeroLiveMutationsAndScenarios();

    recordCheck(
      "A05_A06_A09_A13",
      "Real Evolve Fleet executed 6 real child specialist Sessions (with events+Artifacts), linked persisted #140 EvalRuns, verified Foundry JCS receipt, and staged immutable candidateRevision without touching human draft",
      {
        evolve_run_id: evolveRunId,
        specialist_sessions_verified: specialistNodes.length,
        baseline_eval_run_id: runDetail.run.baseline_eval_run_id,
        candidate_eval_run_id: runDetail.run.candidate_eval_run_id,
        foundry_receipt_id: runDetail.run.foundry_receipt_id,
        staged_candidate_revision: stagedCandRev,
        proposal_id: proposal.id,
      },
    );

    // ========================================================================
    // CHECK A14: Four-eyes approval (self-approve 403; independent approver 200;
    // real Foundry publishedRevision STILL unchanged!)
    // ========================================================================
    const selfApproveRes = await agents.req(
      "POST",
      `/api/fde/proposals/${proposal.id}/approve`,
      { comment: "self approve attempt" },
      { subject: "alice-requester", roles: "admin" },
    );
    assert.equal(
      selfApproveRes.status,
      403,
      `A14 FAILED: requester self-approval must return 403, got ${selfApproveRes.status}: ${selfApproveRes.raw}`,
    );

    const indApproveRes = await agents.req(
      "POST",
      `/api/fde/proposals/${proposal.id}/approve`,
      { comment: "Independent four-eyes approval after cost/quality audit" },
      { subject: "bob-approver", roles: "approver" },
    );
    assert.equal(indApproveRes.status, 200, `A14 independent approve: ${indApproveRes.raw}`);
    assert.equal(indApproveRes.json.status, "approved");
    assert.equal(indApproveRes.json.approved_by, "bob-approver");

    const inspectAfterApprove = (
      await foundry.callService("inspect_workflow_revisions", { workflowId: foundry.workflowId })
    ).data;
    assert.equal(
      inspectAfterApprove.publishedRevision,
      foundry.baseRevision,
      "A14 FAILED: approval MUST NOT mutate Foundry publishedRevision",
    );

    recordCheck("A14", "Four-eyes approval enforced (requester self-approve 403, independent approver 200, Foundry publishedRevision unchanged)", {
      proposal_id: proposal.id,
      approved_by: indApproveRes.json.approved_by,
      foundry_published_revision_still: inspectAfterApprove.publishedRevision,
    });

    // ========================================================================
    // CHECK A16: Generic POST /api/fde/proposals/{id}/continue on workflow_revision -> 409
    // ========================================================================
    const contRes = await agents.req(
      "POST",
      `/api/fde/proposals/${proposal.id}/continue`,
      { expected_artifact_digest: proposal.artifact_digest },
    );
    assert.equal(
      contRes.status,
      409,
      `A16 FAILED: generic /continue on workflow_revision must return 409, got ${contRes.status}: ${contRes.raw}`,
    );
    recordCheck("A16", "Generic POST /api/fde/proposals/{id}/continue rejected with HTTP 409 on workflow_revision", {
      http_status: contRes.status,
    });

    // ========================================================================
    // CHECK A15: Premature apply-receipt stays awaiting_verification; real Foundry
    // manage_definition publish -> verify-apply -> applied (verified_by_readback: true)!
    // ========================================================================
    const prematureRes = await agents.req(
      "POST",
      `/api/fde/proposals/${proposal.id}/apply-receipt`,
      {
        expected_artifact_digest: proposal.artifact_digest,
        outcome: "applied",
        workflow_id: foundry.workflowId,
        base_revision: foundry.baseRevision,
        candidate_revision: stagedCandRev,
        published_revision: stagedCandRev,
      },
    );
    assert.equal(prematureRes.status, 200, `premature apply-receipt: ${prematureRes.raw}`);
    assert.equal(
      prematureRes.json.status,
      "awaiting_verification",
      `A15 FAILED: premature apply-receipt before real Foundry publish must stay awaiting_verification, got ${prematureRes.json.status}`,
    );
    assert.equal(prematureRes.json.execution_receipt?.verified_by_readback, false);

    const runBeforePublish = await agents.req("GET", `/api/evolve/runs/${evolveRunId}`);
    assert.equal(runBeforePublish.json.run.status, "proposal_ready");

    // Now perform governed manage_definition publish on real MDN-Foundry!
    const pubRes = (
      await foundry.callService("publish_workflow_candidate", {
        workflowId: foundry.workflowId,
        baseRevision: foundry.baseRevision,
        candidateRevision: stagedCandRev,
        expectedBodyDigest: proposal.artifact.candidateBodyDigest,
        expectedConfigDigest: proposal.artifact.candidateConfigDigest,
        sourceRef: `proposal:${proposal.id}`,
      })
    ).data;
    assert.equal(pubRes.publishedRevision, stagedCandRev);

    // Now invoke real server-side readback verification in MDN-Agents!
    const verifyApplyRes = await agents.req(
      "POST",
      `/api/fde/proposals/${proposal.id}/verify-apply`,
      { expected_artifact_digest: proposal.artifact_digest },
    );
    assert.equal(verifyApplyRes.status, 200, `A15 verify-apply: ${verifyApplyRes.raw}`);
    assert.equal(
      verifyApplyRes.json.status,
      "applied",
      `A15 FAILED: expected applied after real Foundry publish + verify-apply, got ${verifyApplyRes.raw}`,
    );
    assert.equal(verifyApplyRes.json.execution_receipt?.verified_by_readback, true);
    assert.equal(verifyApplyRes.json.execution_receipt?.verification_status, "verified");
    assert.equal(String(verifyApplyRes.json.execution_receipt?.verified_published_revision), String(stagedCandRev));

    const runAfterVerify = await agents.req("GET", `/api/evolve/runs/${evolveRunId}`);
    assert.equal(runAfterVerify.json.run.status, "applied");

    const inspectAfterPublish = (
      await foundry.callService("inspect_workflow_revisions", { workflowId: foundry.workflowId })
    ).data;
    assert.equal(inspectAfterPublish.publishedRevision, stagedCandRev);
    assert.equal(
      inspectAfterPublish.draftRevision,
      foundry.humanDraftRevision,
      "Human draft revision 2 MUST remain untouched after candidate publication",
    );

    recordCheck(
      "A15",
      "Premature apply-receipt held at awaiting_verification; governed Foundry publish_workflow_candidate + MDN-Agents verify-apply readback promoted proposal & run to applied (verified_by_readback: true)",
      {
        published_revision: stagedCandRev,
        human_draft_preserved: inspectAfterPublish.draftRevision,
        verified_published_digest: verifyApplyRes.json.execution_receipt?.verified_published_digest,
      },
    );

    // ========================================================================
    // NEGATIVE (a) — A13 Missing staging tool -> staging_failed, refuses approval
    // ========================================================================
    const noStageMcpRes = await agents.req("POST", `/api/teams/${teamId}/mcp-servers`, {
      name: "foundry-no-stage-e2e",
      transport: "streamable_http",
      config: {
        endpoint: foundry.mcpUrl,
        health_url: foundry.healthUrl,
        auth_secret_ref: `vault:${vaultSecretPath}#bearer_token`,
        timeout_seconds: 30,
        discovery_mode: "all",
        pinned_ontology: foundry.ontologyId,
      },
      tool_allowlist: [
        "ontology_inspect_workflow_revisions",
        "ontology_check_model_clearance",
        "ontology_list_cleared_models",
        "ontology_trial_workflow_step",
        "ontology_get_trial_workflow_receipt",
        "ontology_list_trial_workflow_receipts",
        // Deliberately omit ontology_create_workflow_candidate_revision!
      ],
    });
    assert.equal(noStageMcpRes.status, 200, `create no-stage MCP server: ${noStageMcpRes.raw}`);
    const noStageMcpId = noStageMcpRes.json.id;

    // Publish baselineModel again at current rev so candidateModel still improves cost for negative tests.
    const baselineReset = (
      await foundry.callService("create_workflow_candidate_revision", {
        workflowId: foundry.workflowId,
        baseRevision: stagedCandRev,
        candidateStepConfig: {
          stepId: "ProposeConsultationEdit",
          llm: {
            model: BASELINE_MODEL,
            systemPrompt: "Baseline reset prompt for negative E2E tests.",
          },
        },
        sourceRef: "reset-to-baseline-for-negatives",
      })
    ).data;
    await foundry.callService("publish_workflow_candidate", {
      workflowId: foundry.workflowId,
      baseRevision: stagedCandRev,
      candidateRevision: baselineReset.candidateRevision,
      sourceRef: "reset-to-baseline-for-negatives",
    });
    const resetBaseRev = baselineReset.candidateRevision;

    const noStageCreateRes = await agents.req("POST", "/api/evolve/runs", {
      title: "Negative A13 Missing Staging Tool",
      target: {
        mcp_server_id: noStageMcpId,
        workflow_id: foundry.workflowId,
        base_revision: resetBaseRev,
      },
      goal: { kind: "reduce_cost", text: "Test fail-closed staging without create_workflow_candidate_revision" },
      validation: { kind: "suite", dataset_id: datasetId, count: 2 },
      limits: {
        allowed_models: [CANDIDATE_MODEL],
        allowed_prompt_fields: ["systemPrompt"],
        max_iterations: 1,
        max_cases: 5,
        max_spend_usd: 5.0,
      },
    });
    assert.equal(noStageCreateRes.status, 200, `create no-stage run: ${noStageCreateRes.raw}`);
    const noStageExecRes = await agents.req(
      "POST",
      `/api/evolve/runs/${noStageCreateRes.json.id}/execute`,
      {},
    );
    assert.equal(noStageExecRes.status, 200, `execute no-stage run: ${noStageExecRes.raw}`);
    assert.equal(noStageExecRes.json.run.candidate_stage_status, "staging_failed");
    assert.equal(noStageExecRes.json.proposal ?? null, null, "A13 FAILED: staging_failed MUST NOT emit proposal");
    assert.notEqual(noStageExecRes.json.run.status, "proposal_ready");
    assert.ok(
      (noStageExecRes.json.run.evidence_summary?.blocking_reasons || []).includes(
        "staging_tool_not_allowlisted",
      ),
      `Expected staging_tool_not_allowlisted in blocking_reasons: ${JSON.stringify(noStageExecRes.json.run.evidence_summary)}`,
    );

    recordCheck("A13_NEG", "Missing staging tool failed closed with candidate_stage_status=staging_failed and zero proposal emitted", {
      run_id: noStageCreateRes.json.id,
      run_status: noStageExecRes.json.run.status,
      blocking_reasons: noStageExecRes.json.run.evidence_summary?.blocking_reasons,
    });

    // ========================================================================
    // NEGATIVE (b) — A17 stale_base on real Foundry (concurrent publish before apply)
    // ========================================================================
    const staleCreateRes = await agents.req("POST", "/api/evolve/runs", {
      title: "Negative A17 Stale Base Run",
      target: {
        mcp_server_id: mcpServerId,
        workflow_id: foundry.workflowId,
        base_revision: resetBaseRev,
      },
      goal: { kind: "reduce_cost", text: "Test stale_base when Foundry advances publishedRevision" },
      validation: { kind: "suite", dataset_id: datasetId, count: 2 },
      limits: {
        allowed_models: [CANDIDATE_MODEL],
        allowed_prompt_fields: ["systemPrompt"],
        max_iterations: 1,
        max_cases: 5,
        max_spend_usd: 5.0,
      },
    });
    assert.equal(staleCreateRes.status, 200, `create stale run: ${staleCreateRes.raw}`);
    const staleRunId = staleCreateRes.json.id;
    const staleExecRes = await agents.req("POST", `/api/evolve/runs/${staleRunId}/execute`, {});
    assert.equal(staleExecRes.status, 200, `execute stale run: ${staleExecRes.raw}`);
    assert.equal(staleExecRes.json.run.status, "proposal_ready");
    const staleProp = staleExecRes.json.proposal;
    const staleCandRev = Number(staleProp.artifact.candidateRevision);

    // Approve staleProp via independent approver
    const staleAppRes = await agents.req(
      "POST",
      `/api/fde/proposals/${staleProp.id}/approve`,
      { comment: "Approve prior to concurrent external publish" },
      { subject: "bob-approver", roles: "approver" },
    );
    assert.equal(staleAppRes.status, 200);

    // Simulate concurrent external publish on real MDN-Foundry advancing publishedRevision past resetBaseRev!
    const competingCand = (
      await foundry.callService("create_workflow_candidate_revision", {
        workflowId: foundry.workflowId,
        baseRevision: resetBaseRev,
        candidateStepConfig: {
          stepId: "ProposeConsultationEdit",
          llm: {
            model: BASELINE_MODEL,
            systemPrompt: "Competing production hotfix published before Evolve apply.",
          },
        },
        sourceRef: "competing-hotfix",
      })
    ).data;
    await foundry.callService("publish_workflow_candidate", {
      workflowId: foundry.workflowId,
      baseRevision: resetBaseRev,
      candidateRevision: competingCand.candidateRevision,
      sourceRef: "competing-hotfix",
    });

    // Now attempting to publish staleCandRev with old baseRevision MUST fail closed with 409 stale_base!
    const stalePubRes = await foundry.callService(
      "publish_workflow_candidate",
      {
        workflowId: foundry.workflowId,
        baseRevision: resetBaseRev,
        candidateRevision: staleCandRev,
        sourceRef: `proposal:${staleProp.id}`,
      },
      409,
    );
    assert.ok(
      JSON.stringify(stalePubRes.data).includes("stale_base"),
      `A17 FAILED: expected stale_base on Foundry 409, got ${stalePubRes.raw}`,
    );

    // Verify MDN-Agents verify-apply also fails closed with HTTP 409 stale_base and persists stale_base/rebase_recommended!
    const staleVerifyRes = await agents.req(
      "POST",
      `/api/fde/proposals/${staleProp.id}/verify-apply`,
      { expected_artifact_digest: staleProp.artifact_digest },
    );
    assert.equal(staleVerifyRes.status, 409, `stale verify-apply expected 409: ${staleVerifyRes.raw}`);
    assert.ok(
      String(staleVerifyRes.json?.error || "").includes("stale_base"),
      `Expected stale_base error from verify-apply: ${staleVerifyRes.raw}`,
    );
    const stalePropAfter = await agents.req("GET", `/api/fde/proposals/${staleProp.id}`);
    assert.equal(stalePropAfter.status, 200);
    assert.notEqual(stalePropAfter.json.status, "applied");
    assert.equal(stalePropAfter.json.execution_receipt?.stale_base, true);
    assert.equal(stalePropAfter.json.execution_receipt?.rebase_recommended, true);
    assert.equal(stalePropAfter.json.execution_receipt?.verified_by_readback, false);

    recordCheck("A17_NEG", "Concurrent Foundry publish caused 409 stale_base on real Foundry and 409 stale_base + persisted rebase_recommended on MDN-Agents verify-apply", {
      foundry_status: stalePubRes.status,
      mdn_agents_verify_apply_status: staleVerifyRes.status,
      competing_published_revision: competingCand.candidateRevision,
      mdn_agents_proposal_status: stalePropAfter.json.status,
      stale_base: stalePropAfter.json.execution_receipt?.stale_base,
    });

    // ========================================================================
    // NEGATIVE (c) A18 Double-execute CAS (409) & (d) A20 Cancel-while-running propagation
    // ========================================================================
    const currentPublishedRev = competingCand.candidateRevision;
    const casCreateRes = await agents.req("POST", "/api/evolve/runs", {
      title: "Negative A18/A20 Double-Execute CAS & Cancel-While-Running",
      target: {
        mcp_server_id: mcpServerId,
        workflow_id: foundry.workflowId,
        base_revision: currentPublishedRev,
      },
      goal: { kind: "reduce_cost", text: "Exercise concurrent execute CAS 409 and cancel propagation" },
      validation: { kind: "suite", dataset_id: datasetId, count: 2 },
      limits: {
        allowed_models: [CANDIDATE_MODEL],
        allowed_prompt_fields: ["systemPrompt"],
        max_iterations: 2,
        max_cases: 5,
        max_spend_usd: 5.0,
      },
    });
    assert.equal(casCreateRes.status, 200, `create CAS/cancel run: ${casCreateRes.raw}`);
    const casRunId = casCreateRes.json.id;

    // Gate the first Foundry trial LLM call on a deferred promise so /execute is guaranteed
    // to be in-flight (`status == "running"`) while we fire BOTH double-execute (A18) and cancel (A20)!
    let resolveInFlightEntered;
    const inFlightEntered = new Promise((r) => {
      resolveInFlightEntered = r;
    });
    let releaseInFlight;
    const inFlightGate = new Promise((r) => {
      releaseInFlight = r;
    });
    let hookedOnce = false;
    modelServer.state.onCallHook = async () => {
      if (!hookedOnce) {
        hookedOnce = true;
        resolveInFlightEntered();
        await inFlightGate;
      }
    };

    const firstExecPromise = agents.req("POST", `/api/evolve/runs/${casRunId}/execute`, {});
    await Promise.race([
      inFlightEntered,
      delay(15_000).then(() => {
        throw new Error("Timed out waiting for in-flight /execute to reach Foundry trial model call");
      }),
    ]);

    // Verify run is currently "running"
    const midRun = await agents.req("GET", `/api/evolve/runs/${casRunId}`);
    assert.equal(midRun.status, 200);
    assert.equal(midRun.json.run.status, "running", `Expected running mid-flight, got ${midRun.raw}`);

    // (c) A18: Concurrent second /execute MUST fail closed with HTTP 409 run_already_running!
    const secondExecRes = await agents.req("POST", `/api/evolve/runs/${casRunId}/execute`, {});
    assert.equal(
      secondExecRes.status,
      409,
      `A18 FAILED: concurrent double /execute must return 409, got ${secondExecRes.status}: ${secondExecRes.raw}`,
    );

    // (d) A20: Cancel while running MUST succeed (200 cancelled), and late /execute unwind MUST NOT overwrite cancelled!
    const cancelRes = await agents.req("POST", `/api/evolve/runs/${casRunId}/cancel`, {
      reason: "Operator cancelled active Evolve run during closed-loop gate",
    });
    assert.equal(cancelRes.status, 200, `A20 cancel while running: ${cancelRes.raw}`);
    assert.equal(cancelRes.json.status, "cancelled");

    // Release the held Foundry trial call and wait for firstExecPromise to settle cleanly.
    modelServer.state.onCallHook = null;
    releaseInFlight();
    const firstExecSettled = await firstExecPromise;
    assert.ok(
      [200, 409].includes(firstExecSettled.status),
      `Unexpected status from cancelled in-flight execute: ${firstExecSettled.status}: ${firstExecSettled.raw}`,
    );

    const afterCancelRun = await agents.req("GET", `/api/evolve/runs/${casRunId}`);
    assert.equal(afterCancelRun.status, 200);
    assert.equal(
      afterCancelRun.json.run.status,
      "cancelled",
      `A20 FAILED: late write overwrote cancelled status -> ${afterCancelRun.json.run.status}`,
    );
    await foundry.checkZeroLiveMutationsAndScenarios();

    recordCheck("A18_NEG", "Concurrent double POST /api/evolve/runs/{id}/execute rejected via CAS with HTTP 409", {
      run_id: casRunId,
      second_execute_status: secondExecRes.status,
      error: secondExecRes.json?.error,
    });
    recordCheck("A20_NEG", "Cancel while running transitioned to cancelled and late in-flight execute NEVER overwrote cancelled", {
      run_id: casRunId,
      cancel_status: cancelRes.status,
      in_flight_settled_status: firstExecSettled.status,
      final_persisted_status: afterCancelRun.json.run.status,
    });

    const summary = {
      status: "PASS",
      evidence_class: "local_live_two_repo_closed_loop_e2e",
      customer_grade: false,
      started_at: startedAt,
      finished_at: new Date().toISOString(),
      repositories: {
        mdn_agents: {
          root: AGENTS_ROOT,
          branch: gitBranchSafe(AGENTS_ROOT),
          sha: gitShaSafe(AGENTS_ROOT),
        },
        mdn_foundry: {
          root: FOUNDRY_DIR,
          branch: gitBranchSafe(FOUNDRY_DIR),
          sha: gitShaSafe(FOUNDRY_DIR),
        },
      },
      infrastructure: {
        postgres_image: POSTGRES_IMAGE,
        zero_mock_foundry: true,
        foundry_driver_invocations: foundry.driverCalls.length,
        loopback_model_server_calls: modelServer.state.calls.length,
      },
      check_count: Object.keys(checks).length,
      checks,
    };

    if (REPORT_PATH) {
      await writeFile(REPORT_PATH, JSON.stringify(summary, null, 2) + "\n", "utf8");
    }
    console.log(JSON.stringify(summary, null, 2));
  } finally {
    await cleanupAll();
  }
}

main().catch((err) => {
  console.error("verify-aip-closed-loop-e2e FAILED:", err instanceof Error ? err.stack || err.message : err);
  process.exit(1);
});
