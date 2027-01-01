/** A candidate Foundry process rule starts a workflow through authenticated Agents ingress. */
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { createServer } from "node:http";
import { withFoundryOrders } from "./three-repo-live-gate-foundry-pages.mjs";

const starter = "gate-rule-starter";
const runsPath = "/api/workflow-runs";

// The caller's bearer authenticates only to this loopback ingress. Build fresh
// upstream headers so no caller-supplied identity, roles or tenant can pass through.
export async function startStarterIngress({ starterApi, ingressToken, bearer }) {
  const attempts = [];
  let dropNext = false;
  const server = createServer(async (req, res) => {
    if (req.headersDistinct.authorization?.length !== 1 || req.headers.authorization !== "Bearer " + bearer) {
      return res.writeHead(401).end();
    }
    const post = req.method === "POST" && req.url === runsPath;
    if (!post && !(req.method === "GET" && req.url === "/api/sessions")) return res.writeHead(404).end();
    try {
      const headers = { authorization: "Bearer " + ingressToken, "x-mdn-agents-subject": starter };
      const key = req.headers["idempotency-key"];
      if (key) headers["idempotency-key"] = key;
      if (req.headers["content-type"]) headers["content-type"] = req.headers["content-type"];
      const chunks = [];
      for await (const chunk of req) chunks.push(chunk);
      const body = post ? Buffer.concat(chunks) : undefined;
      const attempt = { key, body };
      if (post) attempts.push(attempt);
      const upstream = await fetch(starterApi + req.url, {
        method: req.method, headers, body, redirect: "error", signal: AbortSignal.timeout(10_000),
      });
      const bytes = Buffer.from(await upstream.arrayBuffer());
      if (post) {
        attempt.status = upstream.status;
        // A refusal can lack a JSON code. Preserve the original status and bytes.
        let reply;
        try { reply = JSON.parse(bytes); } catch {}
        attempt.id = reply?.id;
        attempt.code = reply?.code;
        // Only sever the downstream connection after receiving the full Agents reply.
        if (dropNext) {
          dropNext = false;
          return res.destroy();
        }
      }
      const type = upstream.headers.get("content-type");
      res.writeHead(upstream.status, type ? { "content-type": type } : {}).end(bytes);
    } catch {
      res.writeHead(502).end();
    }
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  return {
    origin: "http://127.0.0.1:" + server.address().port,
    attempts,
    dropNextReply() { dropNext = true; },
    async close() {
      server.closeAllConnections();
      await new Promise(done => server.close(done));
    },
  };
}

export async function verifyFoundryRuleRuns({ apiReq, orgId, teamId, agentId, starterApi, ingressToken, pg, ...fixture }) {
  const admin = async (method, path, body) => {
    const result = await apiReq(method, path, body);
    assert.equal(result.status, 200, method + " " + path + " failed: " + result.raw);
    return result.json;
  };
  await admin("POST", `/api/organizations/${orgId}/memberships`, {
    user_id: starter, team_id: teamId, role: "run_starter",
  });
  const definition = await admin("POST", "/api/workflow-definitions", {
    name: "Review approved orders", entrypoint: "gate-rule-review", default_agent_id: agentId,
    trigger_type: "api", release_state: "released",
  });
  const bearer = randomUUID();
  const ingress = await startStarterIngress({ starterApi, ingressToken, bearer });
  try {
    return await withFoundryOrders(fixture, orders => exerciseRule(orders, {
      ingress, bearer, pg, definitionId: definition.id,
      withdraw: () => admin("PATCH", "/api/workflow-definitions/" + definition.id, { release_state: "draft" }),
    }));
  } finally {
    await ingress.close();
  }
}

async function exerciseRule(orders, { ingress, bearer, pg, definitionId, withdraw }) {
  const { load, db, principal, doc, metadata, runtime, model, Access, Objects, businessGrants, setGrants } = orders;
  const { Automation } = await load("packages/runtime/automation");
  const { ProcessNotifications } = await load("packages/runtime/process-notifications");
  const { NotificationEgressDispatcher } = await load("packages/runtime/notification-egress");
  const { ontologyServices } = await load("packages/runtime/services");
  await setGrants(db, principal.owner, [...businessGrants(model, true), { resource: doc.id, permission: "edit_definition" }]);
  const access = await Access.load(db, principal);
  const graph = new Objects(db, model, access);
  const automation = new Automation(db, metadata, runtime.actions);
  const inbox = new ProcessNotifications(db, metadata);
  const target = "review-order";
  const secret = "rule-starter";
  // Only the configured Agents origin may use loopback HTTP. Do not inherit a
  // generic local HTTP override or credentials from the caller's environment.
  const dispatcher = new NotificationEgressDispatcher(db, {
    env: {
      FOUNDRY_AGENTS_API_URL: ingress.origin,
      FOUNDRY_NOTIFICATION_EGRESS_SECRET_ALLOWLIST: [principal.owner, doc.id, target, secret].join(":"),
    },
    secrets: { async get(name) { assert.equal(name, secret); return bearer; } },
  });
  await dispatcher.registerTarget(access, model, {
    name: target, egressType: "agent_run", workflow: definitionId, url: ingress.origin + runsPath,
    bearerTokenSecretRef: secret, dailyDeliveryLimit: 10,
  });
  const services = ontologyServices(db, metadata, { ...runtime, projectTaskResult: result => result },
    runtime.functions, runtime.effects, runtime.actions);
  const processType = "OrderStatusLog";
  const rule = await services.get("save_rule").invoke(principal, {
    name: "Review on approval", enabled: true, process: { type: processType, from: "open", to: "approved" },
    notify: { message: "Only the inbox may see this message", egressType: "agent_run", egressTarget: target },
    cooldownSeconds: 0, dailyRunLimit: 10,
  });

  const counts = async () => (await pg.query(`SELECT
    (SELECT count(*)::int FROM workflow_runs) AS runs,
    (SELECT count(*)::int FROM sessions) AS sessions`)).rows[0];
  const after = async (before, added) => {
    const actual = await counts();
    assert.deepEqual(actual, { runs: before.runs + added, sessions: before.sessions + added });
    return actual;
  };
  const sweep = minutes => dispatcher.sweepPendingDeliveriesForWorker(metadata, {
    now: new Date(Date.now() + minutes * 60_000),
  });
  const notification = async object => {
    const { items } = await inbox.list(access, { egressTarget: target });
    const matches = items.filter(item => item.object.id === object.id);
    assert.equal(matches.length, 1, "Expected one notification for " + object.id);
    return matches[0];
  };
  const change = async id => {
    const object = { type: "Order", id };
    await graph.create(object, { id, title: "Private order title", status: "open" });
    await graph.edit(object, 1, { status: "approved" });
    assert.equal(await automation.scanProcessRules(true), true);
    assert.equal(await inbox.deliverOne(), true);
    assert.equal(await inbox.deliverOne(), false, "Unexpected second inbox delivery");
    return object;
  };
  const checkRun = async (object, item, attempt) => {
    assert.equal(attempt.status, 200);
    assert.ok(attempt.id);
    assert.equal(attempt.key, item.deliveryId);
    const input = {
      source: "mdn-foundry", ontology: doc.id, object, rule: { id: rule.id, revision: rule.revision },
      process: { type: processType }, sequence: item.sequence,
    };
    assert.deepEqual(JSON.parse(attempt.body), {
      workflow_definition_id: definitionId, title: "Foundry rule " + rule.id, input_payload: input,
    });
    const { rows } = await pg.query(`
      SELECT r.workflow_definition_id, r.idempotency_subject, r.idempotency_key, r.input_payload,
             s.acts_for, s.acts_for_session_id
      FROM workflow_runs r JOIN sessions s ON s.id = r.primary_session_id AND s.tenant_id = r.tenant_id
      WHERE r.id = $1`, [attempt.id]);
    assert.deepEqual(rows, [{
      workflow_definition_id: definitionId, idempotency_subject: starter, idempotency_key: item.deliveryId,
      input_payload: input, acts_for: null, acts_for_session_id: null,
    }]);
  };

  const { attempts } = ingress;
  const delivered = { before: await counts() };
  const first = await change("first");
  assert.equal((await sweep(0)).delivered, 1);
  const receipt = await notification(first);
  assert.equal(receipt.deliveryState, "delivered");
  assert.equal(attempts.length, 1);
  await checkRun(first, receipt, attempts[0]);
  assert.equal(receipt.deliveryReceiptId, attempts[0].id);
  Object.assign(delivered, {
    after: await after(delivered.before, 1), state: receipt.deliveryState, runId: receipt.deliveryReceiptId, requests: attempts.length,
  });

  const lostReply = { before: await counts() };
  const second = await change("lost-reply");
  ingress.dropNextReply();
  assert.equal((await sweep(0)).deliveryUnknown, 1, "Expected the starter reply to be lost");
  const unknown = await notification(second);
  assert.equal(unknown.deliveryState, "delivery_unknown");
  assert.equal(unknown.deliveryReceiptId, null);
  assert.equal(attempts.length, 2);
  await checkRun(second, unknown, attempts[1]);
  lostReply.afterLoss = await after(lostReply.before, 1);
  assert.equal((await sweep(0)).swept, 0, "Retry must respect backoff");
  assert.equal((await sweep(2)).delivered, 1);
  const recovered = await notification(second);
  assert.equal(recovered.deliveryState, "delivered");
  assert.equal(attempts.length, 3);
  assert.deepEqual(attempts[2], attempts[1], "Retry must reuse the key, payload and run ID");
  assert.equal(recovered.deliveryReceiptId, attempts[2].id);
  Object.assign(lostReply, {
    after: await after(lostReply.afterLoss, 0), initialState: unknown.deliveryState, state: recovered.deliveryState,
    firstRunId: attempts[1].id, retryRunId: recovered.deliveryReceiptId, requests: attempts.length - delivered.requests,
  });

  const refused = { before: await counts() };
  assert.equal((await withdraw()).release_state, "draft");
  const third = await change("withdrawn");
  assert.equal((await sweep(0)).rejected, 1);
  assert.equal((await sweep(60)).swept, 0, "A permanent refusal must not retry");
  const rejection = await notification(third);
  assert.equal(rejection.deliveryState, "rejected");
  assert.equal(attempts.length, 4);
  const { status, code, key } = attempts[3];
  assert.equal(key, rejection.deliveryId);
  assert.equal(status, 400);
  assert.equal(rejection.lastHttpStatus, status);
  assert.equal(rejection.lastBusinessCode, code ?? "HTTP_" + status);
  Object.assign(refused, {
    after: await after(refused.before, 0), state: rejection.deliveryState, status, code, businessCode: rejection.lastBusinessCode,
    requests: attempts.length - delivered.requests - lostReply.requests,
  });

  const sessions = { before: await counts() };
  const response = await fetch(ingress.origin + "/api/sessions", {
    headers: { authorization: "Bearer " + bearer, "x-mdn-agents-subject": "gate-admin", "x-mdn-agents-roles": "admin" },
  });
  assert.equal(response.status, 403);
  await response.arrayBuffer();
  Object.assign(sessions, { status: response.status, after: await after(sessions.before, 0) });
  return { delivered, lostReply, refused, sessions };
}
