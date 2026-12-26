/** Candidate Foundry event-page contract, separate from the pinned release exercises. */
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { resolve } from "node:path";
import { pathToFileURL } from "node:url";

const LIST_CHANGES = "ontology_list_change_subscriptions";
const LIST_RECEIPTS = "ontology_inbound_listener_deliveries";

function eventOntology(addProcessLogs) {
  const text = { type: "string" };
  const property = (description, schema = text) => ({ description, schema, required: true });
  const states = ["open", "approved"];
  const doc = {
    id: "EventPageGate", version: "1", interfaceTypes: [], linkTypes: [],
    objectTypes: [
      {
        apiName: "Order", displayName: "Order", description: "Watched order", primaryKey: "id",
        titleProperty: "title", interfaces: {},
        properties: {
          id: property("ID"), title: property("Title"), status: property("State", { type: "string", enum: states }),
        },
      },
      {
        apiName: "Item", displayName: "Item", description: "Incoming item", primaryKey: "id",
        titleProperty: "name", interfaces: {}, properties: { id: property("ID"), name: property("Name") },
      },
    ],
    actionTypes: [{
      apiName: "ApproveOrder", description: "Approve a test order",
      parameters: {
        type: "object", required: ["order", "expectedRevision"], additionalProperties: false,
        properties: {
          order: {
            type: "object", required: ["type", "id"], additionalProperties: false,
            properties: { type: { const: "Order" }, id: text },
          },
          expectedRevision: { type: "integer", minimum: 1 },
        },
      },
      objectParameters: { order: "Order" }, submissionCriteria: [],
      rules: [{
        op: "editObject", object: { parameter: "order" }, expectedRevision: { parameter: "expectedRevision" },
        properties: { status: { literal: "approved" } },
      }],
      result: { type: "Order", id: { parameter: "order", path: ["id"] } },
    }],
    functionTypes: [{
      apiName: "ReadItems", description: "Synthetic items", parameters: { type: "object" },
      returns: { type: "object" }, source: "Items",
    }],
    dataSources: [{ apiName: "Items", objectType: "Item", function: "ReadItems", properties: { id: "id", name: "name" } }],
  };
  addProcessLogs(doc, [{ type: "Order", property: "status" }]);
  doc.objectTypes.find((o) => o.apiName === "OrderStatusLog").machinery = {
    states: states.map((name) => ({ name })),
    transitions: [{ from: "open", to: "approved", action: "ApproveOrder", execution: { subject: "order" } }],
  };
  return doc;
}

export async function withFoundryEventPages({ foundryDir, databaseUrl, foundryToken }, openSession, verify) {
  const url = new URL(databaseUrl);
  if (url.protocol !== "postgres:" || !["127.0.0.1", "localhost"].includes(url.hostname) || url.password !== "synthetic-only") {
    throw new Error("Event-page fixtures require disposable loopback Postgres with synthetic credentials");
  }
  const load = (module) => import(pathToFileURL(resolve(foundryDir, "dist/engine", module + ".js")).href);
  const { Database } = await load("packages/runtime/database");
  const { Metadata } = await load("packages/runtime/metadata");
  const { assembleRuntime } = await load("packages/runtime/assembly");
  const { Access, setGrants, businessGrants } = await load("packages/runtime/access");
  const { addProcessLogs } = await load("packages/ontology/process-definition");
  const { Objects } = await load("packages/runtime/objects");
  const { Tasks } = await load("packages/runtime/tasks");
  const { MachineryExecution } = await load("packages/runtime/machinery-execution");
  const { MachineryWatchPlanner } = await load("packages/runtime/machinery-watch");
  const { ChangeSubscriptions } = await load("packages/runtime/change-subscriptions");
  const { InboundListeners } = await load("packages/runtime/inbound-listeners");
  const { MdnAgentsSessionBridge } = await load("packages/runtime/agents-session-bridge");
  const { readConfig } = await load("packages/core/config");
  const { createHostApp } = await load("apps/gateway/host");

  const db = new Database(databaseUrl, "eigos_event_gate_" + randomUUID().replaceAll("-", ""));
  let server;
  try {
    await db.initialize();
    const principal = {
      owner: "event-gate-owner", clientId: "event-gate-client",
      scopes: ["ontology:read", "ontology:write", "tasks:read", "tasks:write"],
    };
    const doc = eventOntology(addProcessLogs);
    const metadata = new Metadata(db, doc.id);
    const runtime = assembleRuntime(db, doc.functionTypes, new Map([["ReadItems", async () => ({})]]),
      new Map([["Items", { async assertCurrent() {}, async apply() { throw new Error("Unexpected projection"); } }]]));
    await setGrants(db, principal.owner, [{ resource: doc.id, permission: "manage_definition" }]);
    const model = await metadata.publish(doc, runtime, await Access.load(db, principal));
    await setGrants(db, principal.owner, [
      ...businessGrants(model, true),
      { resource: doc.id + "/datasource/Items", permission: "ingest_source" },
      { resource: doc.id + "/listener/Items", permission: "ingest_listener" },
    ]);
    const config = readConfig({
      DATABASE_URL: databaseUrl, EIGOS_AUTH_MODE: "development",
      EIGOS_DEV_TOKEN: foundryToken, PUBLIC_URL: "http://127.0.0.1",
    });
    const { app } = createHostApp(config, db, { ...runtime, projectTaskResult: (result) => result }, doc.id, async (token) => {
      if (token !== foundryToken) throw new Error("Unauthorized");
      return { ...principal, scopes: ["ontology:read", "tasks:read"] };
    });
    server = app.listen(0, "127.0.0.1");
    await once(server, "listening");
    const url = "http://127.0.0.1:" + server.address().port;
    const { sessionId, serverId } = await openSession(url, doc.id);

    const access = await Access.load(db, principal);
    const graph = new Objects(db, model, access);
    // Both IDs fit the Foundry string bounds but exceed 256 UTF-8 bytes.
    const conversationId = "会".repeat(86);
    const object = { type: "Order", id: "订".repeat(86) };
    await graph.create(object, { id: object.id, title: "Test order", status: "open" });
    const planner = new MachineryWatchPlanner(db, metadata, new MachineryExecution(db, runtime.actions));
    const subs = new ChangeSubscriptions(db, new Tasks(db, metadata), planner, metadata);
    const changes = await subs.subscribe(access, model, { conversationId, requestId: "changes", types: ["Item", "Order"] });
    const watch = await subs.watchMachinery(access, model, { conversationId, requestId: "process", object });
    const changeOrder = async (status) => {
      await graph.edit(object, (await graph.read(object)).revision, { status });
      assert.equal(await subs.scanOne(true), true);
      assert.equal(await subs.scanOne(true), true);
    };
    await changeOrder("approved");
    const nextWindow = async () => {
      await graph.create({ type: "Item", id: "extra" }, { id: "extra", name: "Another item" });
      await changeOrder("open");
    };

    const listeners = new InboundListeners(db, metadata, runtime.functions);
    const listener = await listeners.create(access, model, {
      datasource: "Items", stream: "gate", authKind: "bearer_token", rateLimit: { perMinute: 600, burst: 20 },
      expiresAt: new Date(Date.now() + 3_600_000).toISOString(),
    });
    const deliver = (id, body) => listeners.deliver(listener.id, {
      authorization: "Bearer " + listener.secret, "x-foundry-delivery-id": id,
    }, Buffer.from(JSON.stringify(body)));
    assert.equal((await deliver("valid", { rows: [{ id: "item-1", name: "Test item" }] })).status, 202);
    assert.equal((await deliver("invalid", { invalid: true })).status, 422);

    const push = async (apiBaseUrl, bridgeSubject) => {
      const bridge = new MdnAgentsSessionBridge({
        db, baseUrl: apiBaseUrl, subject: bridgeSubject, headers: { "x-mdn-agents-roles": "operator" },
        sessionMap: { [principal.owner]: { [conversationId]: sessionId } }, allowPrivateHttp: true,
      });
      const { rows } = await db.query(
        "SELECT * FROM " + db.schema + ".tasks WHERE owner=$1 AND conversation_id=$2 AND task_kind='foundry_change_wake'",
        [principal.owner, conversationId],
      );
      const deliveries = [];
      for (const task of rows) {
        const receipt = await bridge.deliverTask(task, AbortSignal.timeout(15_000));
        deliveries.push(...receipt.deliveries);
      }
      return deliveries;
    };
    return await verify({
      url, sessionId, serverId, conversationId, object, nextWindow,
      ontology: doc.id,
      streams: {
        subscribe_changes: changes.id,
        watch_machinery_process: watch.id,
        inbound_listeners: listener.id,
      },
      push,
    });
  } finally {
    if (server) {
      server.closeAllConnections();
      await new Promise((done) => server.close(done));
    }
    try { await db.query("DROP SCHEMA IF EXISTS " + db.schema + " CASCADE"); } finally { await db.close(); }
  }
}

export async function verifyNativeEventPages({ apiReq, apiBaseUrl, teamId, vaultSecretPath, bridgeSubject, ...fixture }) {
  const request = async (method, path, body, identity) => {
    const res = await apiReq(method, path, body, identity);
    assert.equal(res.status, 200, method + " " + path + " failed: " + (res.json?.error?.message ?? res.status));
    return res.json;
  };
  const openSession = async (url, ontology) => {
    const path = "/api/teams/" + teamId + "/mcp-servers";
    const tools = [LIST_CHANGES, LIST_RECEIPTS];
    const server = await request("POST", path, {
      name: "foundry-event-pages", transport: "streamable_http", tool_allowlist: tools,
      config: {
        endpoint: url + "/mcp/admin", health_url: url + "/health", pinned_ontology: ontology,
        auth_secret_ref: "vault:" + vaultSecretPath + "#bearer_token", timeout_seconds: 15, discovery_mode: "read_only",
      },
    });
    const serverPath = path + "/" + server.id;
    const discovered = await request("POST", serverPath + "/discover", {});
    for (const name of tools) assert.ok(discovered.tool_allowlist.includes(name), "Missing read-only tool " + name);
    await request("PATCH", serverPath, { tool_allowlist: tools });
    const agent = await request("POST", "/api/agents", {
      name: "Event page reader", team_id: teamId, kind: "worker", provider: "openai-gate-stub",
      model: "gpt-5.5-mini", tools: ["mcp.call"], mcp_server_ids: [server.id],
      system_prompt: "Read the synthetic event feed.",
    });
    const session = await request("POST", "/api/sessions", {
      agent_id: agent.id, title: "Native Foundry event pages", mcp_server_id: server.id, target_ontology: ontology,
    });
    return { sessionId: session.id, serverId: server.id };
  };

  return withFoundryEventPages(fixture, openSession, async ({
    streams, sessionId, serverId, conversationId, object, push, nextWindow,
  }) => {
    const identity = { subject: bridgeSubject, roles: "admin" };
    const ingest = "/api/foundry/bridge/ingest";
    const cursorPath = "/api/foundry/bridge/cursors?mcp_server_id=" + serverId;
    const readEvents = async () => (await request("GET", "/api/sessions/" + sessionId + "/events"))
      .filter((e) => e.event_type.startsWith("foundry."));
    const source = { mcp_server_id: serverId, session_id: sessionId, limit: 1 };
    // The first wake already exists at the source. An unsupported policy must
    // reject the poll before appending the event or advancing its cursor.
    const rejected = await apiReq("POST", ingest, {
      ...source, stream_kind: "subscribe_changes", stream_key: streams.subscribe_changes,
      triage_policy: { required_changed_fields: ["status"] },
    }, identity);
    assert.equal(rejected.status, 400);
    assert.deepEqual(await request("GET", cursorPath), []);
    assert.deepEqual(await readEvents(), []);

    // Push A before producing B. Polling A again must not start the cooldown
    // that would suppress B on the same subscription and watched object.
    const firstPush = await push(apiBaseUrl, bridgeSubject);
    assert.equal(firstPush.length, 2);
    assert.deepEqual((await readEvents()).map((e) => e.id).sort(), firstPush.map((d) => d.remoteEventId).sort());
    await nextWindow();
    const records = [];
    const cursors = {};
    for (const [kind, key] of Object.entries(streams)) {
      const wake = kind !== "inbound_listeners";
      const triage = wake ? { allowed_object_types: ["Order"], cooldown_secs: 60 } : {};
      let cursor = "";
      for (const expected of [1, 1, 0]) {
        const replay = wake && !cursor;
        const page = await request("POST", ingest, {
          ...source, stream_kind: kind, stream_key: key, triage_policy: triage,
        }, identity);
        assert.equal(page.degraded_read, false);
        assert.equal(page.fetched_count, expected);
        assert.equal(page.dropped_count, replay ? 1 : 0);
        assert.equal(page.dispatched_count, replay ? 0 : expected);
        assert.equal(page.dispatched_event_ids.length, page.dispatched_count);
        assert.equal(page.outcomes.length, expected);
        assert.equal(page.cursor_before, cursor);
        assert.equal(page.cursor_advanced, expected > 0);
        assert.equal(page.llm_calls_made, 0);
        assert.equal(page.budget_reservations_made, 0);
        if (expected === 0) {
          assert.equal(page.cursor_after, cursor);
          break;
        }
        assert.notEqual(page.cursor_after, cursor);
        cursor = page.cursor_after;
        assert.ok(cursor.startsWith("v1:" + kind + ":" + key + ":"));
        const [outcome] = page.outcomes;
        assert.equal(outcome.cursor, cursor);
        assert.equal(outcome.verdict, replay ? "dropped_duplicate" : "dispatch");
        const previous = firstPush.find((d) => d.subscription === key && d.idempotencyKey === outcome.event_id);
        assert.equal(Boolean(previous), replay);
        const id = previous?.remoteEventId ?? page.dispatched_event_ids[0];
        records.push({ kind, key, id, externalId: outcome.event_id, cursor, replay });
      }
      cursors[kind] = cursor;
    }
    const saved = await request("GET", cursorPath);
    assert.equal(saved.length, 3);
    for (const [kind, key] of Object.entries(streams)) {
      const row = saved.find((r) => r.stream_kind === kind && r.session_id === sessionId && r.stream_key === key);
      assert.equal(row?.cursor_value, cursors[kind]);
      assert.equal(row.dispatched_count, kind === "inbound_listeners" ? 2 : 1);
      assert.equal(row.dropped_count, kind === "inbound_listeners" ? 0 : 1);
      assert.equal(row.last_triage_verdict, "dispatch");
      assert.equal(row.revision, 2);
    }

    // Read back before the final push so it cannot hide a missing pull dispatch.
    const expectedIds = records.map((r) => r.id).sort();
    assert.equal(new Set(expectedIds).size, 6);
    assert.deepEqual((await readEvents()).map((e) => e.id).sort(), expectedIds);

    // Replay the actual scanner tasks by push after pulling them. No extra session event may result.
    const pushedIds = (await push(apiBaseUrl, bridgeSubject)).map((d) => d.remoteEventId);
    const wakes = records.filter((r) => r.kind !== "inbound_listeners");
    assert.deepEqual(pushedIds.sort(), wakes.map((r) => r.id).sort());
    const events = await readEvents();
    assert.equal(events.length, 6);
    assert.deepEqual(events.map((e) => e.id).sort(), expectedIds);
    for (const record of records) {
      const { event_type, payload } = events.find((e) => e.id === record.id);
      if (record.kind === "inbound_listeners") {
        assert.equal(event_type, "foundry.bridge.event");
        assert.equal(payload.cursor, record.cursor);
        assert.equal(payload.payload.listenerId, record.key);
        assert.equal(payload.payload.deliveryId, record.externalId);
        assert.equal(payload.payload.state, record.externalId === "valid" ? "enqueued" : "dead_letter");
      } else {
        assert.equal(event_type, record.kind === "subscribe_changes" ? "foundry.ontology_changes" : "foundry.machinery_replanned");
        assert.equal(payload.conversation_id, conversationId);
        if (record.kind === "subscribe_changes") {
          assert.deepEqual(payload.types, record.replay ? ["Order"] : ["Item", "Order"]);
        } else {
          assert.deepEqual(payload.object, object);
        }
        assert.equal(payload.subscription, record.key);
        assert.equal(payload.idempotency_key, record.externalId);
        assert.equal(payload.source_subject, bridgeSubject);
      }
    }
    assert.deepEqual(records.filter((r) => r.kind === "inbound_listeners").map((r) => r.externalId), ["valid", "invalid"]);
    return {
      sessionId, cursors, sessionEvents: events.length, replayedWakes: pushedIds.length,
      pushFirstDuplicates: records.filter((r) => r.replay).length,
      dispatchedAfterReplay: wakes.filter((r) => !r.replay).length,
      unsupportedPolicyStatus: rejected.status,
    };
  });
}
