#!/usr/bin/env node
/**
 * Real MDN-Foundry multi-process runtime harness for the zero-skip 3-repo live gate.
 *
 * Loads the REAL compiled `MDN-Foundry/dist/engine` modules against an isolated disposable
 * loopback PostgreSQL 17 database (password MUST be "synthetic-only"), starts the REAL
 * Foundry Gateway HTTP + Streamable HTTP MCP server (`createHostApp`), and exposes a
 * strictly loopback-only control API for triggering real Foundry `ChangeSubscriptions`,
 * real Ontology mutations, and real `MdnAgentsSessionBridge` / `Worker` deliveries into
 * a live Rust `mdn-agents-api` process.
 */

import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { rename, writeFile } from "node:fs/promises";
import http from "node:http";
import { dirname, join, resolve } from "node:path";
import { pathToFileURL } from "node:url";

function requireFlagValue(argv, index, flag) {
  const next = argv[index + 1];
  if (next === undefined || next === "" || next.startsWith("--")) {
    throw new Error(`Missing value for ${flag}`);
  }
  return next;
}

function parseArgs(argv) {
  const opts = {
    engineDir: process.env.MDN_FOUNDRY_ENGINE_DIR ? resolve(process.env.MDN_FOUNDRY_ENGINE_DIR) : "",
    databaseUrl: process.env.MDN_GATE_FOUNDRY_DATABASE_URL || "",
    readyFile: "",
    foundryToken: process.env.MDN_GATE_FOUNDRY_TOKEN || "",
    controlToken: process.env.MDN_GATE_CONTROL_TOKEN || "",
    bridgeSubject: process.env.MDN_GATE_BRIDGE_SUBJECT || "foundry-change-bridge",
  };
  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    if (arg === "--engine-dir") {
      opts.engineDir = resolve(requireFlagValue(argv, i, arg));
      i += 1;
    } else if (arg === "--database-url") {
      opts.databaseUrl = requireFlagValue(argv, i, arg);
      i += 1;
    } else if (arg === "--ready-file") {
      opts.readyFile = resolve(requireFlagValue(argv, i, arg));
      i += 1;
    } else if (arg === "--bridge-subject") {
      opts.bridgeSubject = requireFlagValue(argv, i, arg);
      i += 1;
    } else {
      throw new Error(`Unknown argument: ${arg}`);
    }
  }
  if (!opts.engineDir) throw new Error("Missing --engine-dir");
  if (!opts.databaseUrl) throw new Error("Missing --database-url");
  if (!opts.readyFile) throw new Error("Missing --ready-file");
  if (!opts.foundryToken || opts.foundryToken.length < 24) {
    throw new Error("Missing or too-short MDN_GATE_FOUNDRY_TOKEN");
  }
  if (!opts.controlToken || opts.controlToken.length < 24) {
    throw new Error("Missing or too-short MDN_GATE_CONTROL_TOKEN");
  }
  const parsedDb = new URL(opts.databaseUrl);
  if (
    parsedDb.protocol !== "postgres:"
    || !["127.0.0.1", "localhost"].includes(parsedDb.hostname)
    || parsedDb.password !== "synthetic-only"
  ) {
    throw new Error(
      'Safety guard: three-repo-live-gate-foundry-runtime only connects to loopback Postgres with password "synthetic-only"',
    );
  }
  return opts;
}

function makeGateOntology() {
  return {
    id: "ThreeRepoGateOntology",
    version: "1.0.0",
    interfaceTypes: [],
    objectTypes: [
      {
        apiName: "Order",
        displayName: "Order",
        description: "Tracked order governed across MDN-Foundry and MDN-Agents",
        primaryKey: "id",
        titleProperty: "title",
        properties: {
          id: { description: "Order ID", schema: { type: "string" }, required: true },
          title: { description: "Order title", schema: { type: "string" }, required: true },
          status: {
            description: "Lifecycle status",
            schema: { type: "string", enum: ["open", "in_review", "approved", "closed"] },
            required: true,
          },
          notes: { description: "Operational notes", schema: { type: "string" }, required: false },
        },
        interfaces: {},
      },
    ],
    linkTypes: [],
    actionTypes: [
      {
        apiName: "CreateOrder",
        description: "Create a tracked order",
        parameters: {
          type: "object",
          properties: {
            id: { type: "string" },
            title: { type: "string" },
            status: { type: "string", enum: ["open", "in_review", "approved", "closed"] },
            notes: { type: "string" },
          },
          required: ["id", "title", "status"],
          additionalProperties: false,
        },
        objectParameters: {},
        submissionCriteria: [],
        rules: [
          {
            op: "createObject",
            object: { type: "Order", id: { parameter: "id" } },
            properties: {
              id: { parameter: "id" },
              title: { parameter: "title" },
              status: { parameter: "status" },
              notes: { parameter: "notes" },
            },
          },
        ],
        result: { type: "Order", id: { parameter: "id" } },
      },
      {
        apiName: "UpdateOrderNote",
        description: "Update order notes and status to trigger a change subscription wake",
        parameters: {
          type: "object",
          properties: {
            order: {
              type: "object",
              properties: { type: { const: "Order" }, id: { type: "string" } },
              required: ["type", "id"],
              additionalProperties: false,
            },
            expectedRevision: { type: "integer", minimum: 1 },
            status: { type: "string", enum: ["open", "in_review", "approved", "closed"] },
            notes: { type: "string" },
          },
          required: ["order", "expectedRevision", "status", "notes"],
          additionalProperties: false,
        },
        objectParameters: { order: "Order" },
        submissionCriteria: [],
        rules: [
          {
            op: "editObject",
            object: { parameter: "order" },
            expectedRevision: { parameter: "expectedRevision" },
            properties: {
              status: { parameter: "status" },
              notes: { parameter: "notes" },
            },
          },
        ],
        result: { type: "Order", id: { parameter: "order", path: ["id"] } },
      },
      {
        apiName: "ApproveOrder",
        description: "Approve an order with optimistic revision check",
        parameters: {
          type: "object",
          properties: {
            order: {
              type: "object",
              properties: { type: { const: "Order" }, id: { type: "string" } },
              required: ["type", "id"],
              additionalProperties: false,
            },
            expectedRevision: { type: "integer", minimum: 1 },
            notes: { type: "string" },
          },
          required: ["order", "expectedRevision", "notes"],
          additionalProperties: false,
        },
        objectParameters: { order: "Order" },
        submissionCriteria: [],
        rules: [
          {
            op: "editObject",
            object: { parameter: "order" },
            expectedRevision: { parameter: "expectedRevision" },
            properties: {
              status: { literal: "approved" },
              notes: { parameter: "notes" },
            },
          },
        ],
        result: { type: "Order", id: { parameter: "order", path: ["id"] } },
      },
    ],
    functionTypes: [],
    dataSources: [],
  };
}

function readJsonBody(req) {
  return new Promise((resolveBody, rejectBody) => {
    const chunks = [];
    let total = 0;
    req.on("data", (chunk) => {
      total += chunk.length;
      if (total > 1024 * 1024) {
        rejectBody(new Error("Request body exceeded 1 MiB"));
        return;
      }
      chunks.push(chunk);
    });
    req.on("error", rejectBody);
    req.on("end", () => {
      const raw = Buffer.concat(chunks).toString("utf8").trim();
      if (!raw) return resolveBody({});
      try {
        resolveBody(JSON.parse(raw));
      } catch (err) {
        rejectBody(err);
      }
    });
  });
}

function sendJson(res, status, payload) {
  const body = JSON.stringify(payload);
  res.writeHead(status, {
    "content-type": "application/json",
    "content-length": Buffer.byteLength(body),
  });
  res.end(body);
}

const opts = parseArgs(process.argv.slice(2));
const fromEngine = (rel) => import(pathToFileURL(resolve(opts.engineDir, rel)).href);

const [
  { Database },
  { Metadata },
  { Access, businessGrants, setGrants },
  { assembleRuntime },
  { Objects },
  { Tasks },
  { ChangeSubscriptions },
  { createHostApp },
  { Worker },
  {
    MdnAgentsSessionBridge,
    PermanentDeliveryError,
    deriveFoundryWakeIdempotencyKey,
    deriveMdnAgentsWakeEventId,
  },
  { readConfig },
] = await Promise.all([
  fromEngine("packages/runtime/database.js"),
  fromEngine("packages/runtime/metadata.js"),
  fromEngine("packages/runtime/access.js"),
  fromEngine("packages/runtime/assembly.js"),
  fromEngine("packages/runtime/objects.js"),
  fromEngine("packages/runtime/tasks.js"),
  fromEngine("packages/runtime/change-subscriptions.js"),
  fromEngine("apps/gateway/host.js"),
  fromEngine("apps/worker/worker.js"),
  fromEngine("packages/runtime/agents-session-bridge.js"),
  fromEngine("packages/core/config.js"),
]);

const schema = "eigos_3repo_gate_" + randomUUID().replaceAll("-", "").slice(0, 12);
let db = null;
let gatewayServer = null;
let controlServer = null;
let shuttingDown = false;

async function shutdown(code = 0) {
  if (shuttingDown) return;
  shuttingDown = true;
  const failsafe = setTimeout(() => process.exit(code), 3_000);
  failsafe.unref?.();
  for (const srv of [controlServer, gatewayServer]) {
    try {
      if (srv) {
        srv.closeAllConnections?.();
        await Promise.race([
          new Promise((r) => srv.close(() => r())),
          new Promise((r) => setTimeout(r, 1_500)),
        ]);
      }
    } catch {}
  }
  try {
    if (db) {
      await db.query(`DROP SCHEMA IF EXISTS ${schema} CASCADE`).catch(() => {});
      await db.close();
    }
  } catch {}
  process.exit(code);
}

process.on("SIGTERM", () => void shutdown(0));
process.on("SIGINT", () => void shutdown(0));

try {
  const owner = "three-repo-gate-owner";
  const principal = {
    owner,
    scopes: ["ontology:read", "ontology:write", "tasks:read", "tasks:write"],
    clientId: "three-repo-live-gate",
  };

  const doc = makeGateOntology();
  db = new Database(opts.databaseUrl, schema);
  await db.initialize();
  const capabilities = assembleRuntime(db, doc.functionTypes, new Map(), new Map());
  const metadata = new Metadata(db, doc.id);
  await setGrants(db, owner, [{ resource: doc.id, permission: "manage_definition" }]);
  const publisherAccess = await Access.load(db, principal);
  const model = await metadata.publish(doc, capabilities, publisherAccess);
  await setGrants(db, owner, [
    ...businessGrants(model, true),
    { resource: doc.id, permission: "view_definition" },
    { resource: doc.id, permission: "edit_definition" },
    { resource: doc.id, permission: "manage_definition" },
  ]);
  const access = await Access.load(db, principal);

  const config = readConfig({
    DATABASE_URL: opts.databaseUrl,
    EIGOS_AUTH_MODE: "development",
    EIGOS_DEV_TOKEN: opts.foundryToken,
    PUBLIC_URL: "http://127.0.0.1",
  });
  const runtime = { ...capabilities, projectTaskResult: (result) => result };
  const { app } = createHostApp(config, db, runtime, doc.id, async (supplied) => {
    if (supplied === opts.foundryToken) return principal;
    throw new Error("Unauthorized");
  });

  gatewayServer = app.listen(0, "127.0.0.1");
  await once(gatewayServer, "listening");
  const gatewayPort = gatewayServer.address().port;
  const gatewayBaseUrl = `http://127.0.0.1:${gatewayPort}`;

  const graph = new Objects(db, model, access);
  const tasks = new Tasks(db, metadata);
  const subs = new ChangeSubscriptions(db, tasks, undefined, metadata);

  let lastDeliveredTask = null;
  let lastBridgeConfig = null;

  controlServer = http.createServer(async (req, res) => {
    try {
      if (req.headers.authorization !== `Bearer ${opts.controlToken}`) {
        sendJson(res, 401, { error: "unauthorized" });
        return;
      }
      const url = new URL(req.url || "/", "http://127.0.0.1");

      if (req.method === "POST" && url.pathname === "/control/verify-private-egress-policy") {
        // Prove MDN-Foundry #51 installation-level private-network allowlist policy on real MdnAgentsSessionBridge.
        const dummyTask = {
          id: randomUUID(),
          owner,
          conversation_id: randomUUID(),
          request_id: `subscription:${randomUUID()}:1`,
          task_kind: "foundry_change_wake",
          state: "running",
          attempts: 1,
          max_attempts: 3,
          input: {
            message: JSON.stringify({
              event: "ontology_changes",
              subscription: randomUUID(),
              commits: { after: "1", through: "2" },
              types: ["Order"],
              links: [],
            }),
          },
          created_at: new Date().toISOString(),
          updated_at: new Date().toISOString(),
        };

        const checkDenied = async (label, bridgeOpts) => {
          try {
            const bridge = new MdnAgentsSessionBridge({
              allowDirectUuid: true,
              db,
              ...bridgeOpts,
            });
            await bridge.deliverTask(dummyTask, new AbortController().signal);
            throw new Error(`Expected ${label} to fail closed, but it succeeded`);
          } catch (err) {
            if (err instanceof PermanentDeliveryError) {
              assert.equal(
                err.code,
                "egress_denied",
                `${label}: expected PermanentDeliveryError(egress_denied), got ${err.code}: ${err.message}`,
              );
              return { check: label, denied: true, stage: "deliver", code: err.code };
            }
            const msg = err instanceof Error ? err.message : String(err);
            assert.match(
              msg,
              /cannot target|must use https|private|metadata|restricted|not permitted|allowlist|disallowed/i,
              `${label}: unexpected error message: ${msg}`,
            );
            return { check: label, denied: true, stage: "constructor", message: msg };
          }
        };

        const checks = [];
        checks.push(
          await checkDenied("unallowlisted_private_ip_denied", {
            baseUrl: "https://10.96.1.10:8443",
          }),
        );
        checks.push(
          await checkDenied("cloud_metadata_ip_always_denied", {
            baseUrl: "http://169.254.169.254",
            allowedPrivateCidrs: ["169.254.0.0/16"],
            allowPrivateHttp: true,
          }),
        );
        checks.push(
          await checkDenied("cloud_metadata_host_always_denied", {
            baseUrl: "https://metadata.google.internal",
            allowedPrivateHosts: ["*.google.internal", "metadata.google.internal"],
          }),
        );
        checks.push(
          await checkDenied("mapped_ipv4_public_http_denied", {
            baseUrl: "http://[::ffff:93.184.216.34]:8787",
            allowedPrivateCidrs: ["10.96.0.0/12", "::ffff:0:0/96"],
            allowPrivateHttp: true,
          }),
        );
        checks.push(
          await checkDenied("private_http_without_opt_in_denied", {
            baseUrl: "http://10.96.1.10:8787",
            allowedPrivateCidrs: ["10.96.0.0/12"],
            allowPrivateHttp: false,
          }),
        );
        // Also verify explicitly allowlisted private CIDR + allowPrivateHttp constructs cleanly.
        const allowedPrivateBridge = new MdnAgentsSessionBridge({
          baseUrl: "http://10.96.1.10:8787",
          allowedPrivateCidrs: ["10.96.0.0/12"],
          allowPrivateHttp: true,
          allowDirectUuid: true,
          db,
        });
        assert.ok(allowedPrivateBridge);
        checks.push({ check: "allowlisted_private_cidr_http_permitted", allowed: true });

        sendJson(res, 200, { ok: true, checks });
        return;
      }

      if (req.method === "POST" && url.pathname === "/control/setup-order-and-subscribe") {
        const body = await readJsonBody(req);
        const orderId = body.orderId || "ord-live-001";
        const sessionId = body.sessionId;
        assert.ok(sessionId, "sessionId is required");

        await graph.create(
          { type: "Order", id: orderId },
          {
            id: orderId,
            title: body.title || "Enterprise Three-Repo Order",
            status: "open",
            notes: "Initial order created before subscription",
          },
        );
        const created = await graph.read({ type: "Order", id: orderId });
        assert.ok(created, `Created order ${orderId} not found`);
        const subscription = await subs.subscribe(access, model, {
          requestId: `gate-sub-${orderId}`,
          conversationId: sessionId,
          types: ["Order"],
        });

        sendJson(res, 200, {
          ok: true,
          order: {
            id: created.ref.id,
            revision: created.revision,
            status: created.properties.status,
            notes: created.properties.notes,
          },
          subscription: {
            id: subscription.id,
            conversationId: sessionId,
          },
        });
        return;
      }

      if (req.method === "POST" && url.pathname === "/control/mutate-and-deliver") {
        const body = await readJsonBody(req);
        const orderId = body.orderId || "ord-live-001";
        const agentsBaseUrl = body.agentsBaseUrl;
        const sessionId = body.sessionId;
        assert.ok(agentsBaseUrl && sessionId, "agentsBaseUrl and sessionId are required");

        const current = await graph.read({ type: "Order", id: orderId });
        assert.ok(current, `Order ${orderId} not found`);

        await graph.edit(
          { type: "Order", id: orderId },
          current.revision,
          {
            status: "in_review",
            notes: body.notes || "Escalated by Foundry mutation — requires governed approval",
          },
        );
        const updated = await graph.read({ type: "Order", id: orderId });
        assert.ok(updated, `Updated order ${orderId} not found`);

        const scanned = await subs.scanOne(true);
        assert.equal(scanned, true, "Expected ChangeSubscriptions.scanOne(true) to enqueue a wake task");

        await db.query(
          `UPDATE ${schema}.tasks SET available_at = now() - interval '1 second' WHERE state = 'submitted'`,
        );

        // Configure real MdnAgentsSessionBridge with explicit owner-scoped sessionMap,
        // dedicated service subject, and explicit private-network allowlist policy.
        lastBridgeConfig = {
          baseUrl: agentsBaseUrl,
          subject: opts.bridgeSubject,
          headers: { "x-mdn-agents-roles": "operator" },
          sessionMap: { [owner]: { [sessionId]: sessionId } },
          allowedPrivateCidrs: ["10.96.0.0/12"],
          allowedPrivateHosts: ["agents.gate.internal"],
          allowPrivateHttp: true,
          db,
          maxAttempts: 3,
          initialRetryDelayMs: 50,
        };
        const bridge = new MdnAgentsSessionBridge(lastBridgeConfig);
        const worker = new Worker(tasks, bridge);
        const ran = await worker.runOne();
        assert.equal(ran, true, "Expected real Foundry Worker to run the queued wake task");

        const taskRows = await db.query(
          `SELECT * FROM ${schema}.tasks WHERE owner = $1 AND conversation_id = $2 ORDER BY created_at DESC LIMIT 1`,
          [owner, sessionId],
        );
        const taskRow = taskRows.rows[0];
        assert.ok(taskRow, "Expected Foundry wake task row in Postgres");
        assert.equal(
          taskRow.state,
          "completed",
          `Expected Foundry wake task to complete, got state=${taskRow.state} error=${taskRow.error}`,
        );
        lastDeliveredTask = taskRow;

        const delivery = taskRow.result?.deliveries?.[0];
        assert.ok(delivery, `Expected delivery receipt in task result: ${JSON.stringify(taskRow.result)}`);

        const expectedKey = deriveFoundryWakeIdempotencyKey({
          subscription: delivery.subscription,
          commits: delivery.commits,
          requestId: delivery.requestId,
        });
        const expectedEventId = deriveMdnAgentsWakeEventId(sessionId, expectedKey);
        assert.equal(delivery.idempotencyKey, expectedKey);
        assert.equal(delivery.deterministicEventId, expectedEventId);
        assert.equal(delivery.remoteEventId, expectedEventId);

        sendJson(res, 200, {
          ok: true,
          order: {
            id: updated.ref.id,
            revision: updated.revision,
            status: updated.properties.status,
            notes: updated.properties.notes,
          },
          task: {
            id: taskRow.id,
            state: taskRow.state,
            task_kind: taskRow.task_kind,
            request_id: taskRow.request_id,
            attempts: taskRow.attempts,
          },
          receipt: taskRow.result,
        });
        return;
      }

      if (req.method === "POST" && url.pathname === "/control/replay-dropped-response") {
        assert.ok(lastDeliveredTask && lastBridgeConfig, "No prior delivered wake task to replay");
        const bridge = new MdnAgentsSessionBridge(lastBridgeConfig);
        const replayReceipt = await bridge.deliverTask(lastDeliveredTask, new AbortController().signal);
        sendJson(res, 200, { ok: true, receipt: replayReceipt });
        return;
      }

      if (req.method === "POST" && url.pathname === "/control/derive-wake-key") {
        const body = await readJsonBody(req);
        const idempotencyKey = deriveFoundryWakeIdempotencyKey({
          subscription: body.subscription,
          commits: body.commits,
          requestId: body.requestId,
        });
        const eventId = deriveMdnAgentsWakeEventId(body.sessionId, idempotencyKey);
        sendJson(res, 200, { ok: true, idempotencyKey, eventId });
        return;
      }

      if (req.method === "GET" && url.pathname.startsWith("/control/order/")) {
        const orderId = decodeURIComponent(url.pathname.slice("/control/order/".length));
        const current = await graph.read({ type: "Order", id: orderId });
        if (!current) {
          sendJson(res, 404, { error: "order not found" });
          return;
        }
        sendJson(res, 200, {
          ok: true,
          order: {
            id: current.ref.id,
            revision: current.revision,
            title: current.properties.title,
            status: current.properties.status,
            notes: current.properties.notes,
          },
        });
        return;
      }

      sendJson(res, 404, { error: "control route not found" });
    } catch (error) {
      const message = error instanceof Error ? (error.stack || error.message) : String(error);
      sendJson(res, 500, { error: message });
    }
  });

  controlServer.listen(0, "127.0.0.1");
  await once(controlServer, "listening");
  const controlPort = controlServer.address().port;
  const controlBaseUrl = `http://127.0.0.1:${controlPort}`;

  const readyPayload = {
    ontologyId: doc.id,
    ontologyRelease: model.release,
    schema,
    owner,
    gatewayBaseUrl,
    mcpUrl: `${gatewayBaseUrl}/mcp`,
    healthUrl: `${gatewayBaseUrl}/health`,
    controlBaseUrl,
    pid: process.pid,
  };
  const tmpReady = join(dirname(opts.readyFile), `.foundry-gate-ready-${randomUUID()}.tmp`);
  await writeFile(tmpReady, JSON.stringify(readyPayload, null, 2), { encoding: "utf8", mode: 0o600 });
  await rename(tmpReady, opts.readyFile);
  console.log(JSON.stringify({ event: "foundry_runtime_ready", ...readyPayload }));

  await new Promise(() => {});
} catch (error) {
  console.error("three-repo-live-gate-foundry-runtime failed:", error);
  await shutdown(1);
}
