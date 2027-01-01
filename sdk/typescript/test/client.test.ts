import assert from "node:assert/strict";
import { describe, it } from "node:test";
import {
  MdnAgentClient,
  MdnAgentError,
  MdnBridgePolicyError,
  MdnValidationError,
  createLocalMockServer,
  defineAgent,
} from "../src/index.ts";

describe("MdnAgentClient end-to-end against loopback MDN Agents mock server", () => {
  it("runs different and identical bridge calls with fresh request IDs", async () => {
    const server = await createLocalMockServer({ approvalRequiredBridgeTools: [] });
    try {
      const client = new MdnAgentClient({ baseUrl: server.baseUrl, bridgeToken: server.bridgeToken });
      const read = () => client.invokeDelegatedTool("forge_tool_file_read", { path: "a" });
      const calls = [
        await read(),
        await client.invokeDelegatedTool("forge_tool_file_write", { path: "a", content: "x" }),
        await read(),
        await read(),
      ];
      assert.deepEqual(calls.map((call) => call.tool), [
        "forge_tool_file_read", "forge_tool_file_write", "forge_tool_file_read", "forge_tool_file_read",
      ]);
      assert.ok(calls.every((call) => call.tool_call_id && !call.idempotent_replay));
      assert.equal(new Set(calls.map((call) => call.tool_call_id)).size, calls.length);
      const ids = server.requests.map((req) => (req.body as { id: unknown }).id);
      assert.ok(ids.every((id) => typeof id === "string"));
      assert.equal(new Set(ids).size, calls.length);
    } finally {
      await server.close();
    }
  });

  it("scopes a supplied RPC ID to the token, tool and canonical arguments", async () => {
    const server = await createLocalMockServer();
    try {
      const client = new MdnAgentClient({ baseUrl: server.baseUrl, bridgeToken: server.bridgeToken });
      const read = "forge_tool_file_read";
      const args = { path: "a", options: { z: 1, a: "é" } };
      const first = await client.invokeDelegatedTool(read, args, { rpcId: 0 });
      const replay = await client.invokeDelegatedTool(
        read, { options: { a: "é", z: 1 }, path: "a" }, { rpcId: 0 },
      );
      assert.equal(replay.idempotent_replay, true);
      assert.equal(replay.tool_call_id, first.tool_call_id);
      const other = await client.invokeDelegatedTool(read, { path: "b" }, { rpcId: 0 });
      assert.notEqual(other.tool_call_id, first.tool_call_id);
      const stringId = await client.invokeDelegatedTool(read, args, { rpcId: "0" });
      assert.notEqual(stringId.tool_call_id, first.tool_call_id);
      const { bridge_token: child } = await client.requestSubgrant({ objective: "Read" });
      const childRead = await client.invokeDelegatedTool(read, args, { rpcId: 0, bridgeToken: child.token });
      assert.notEqual(childRead.tool_call_id, first.tool_call_id);
      assert.ok(childRead.idempotency_key && childRead.idempotency_key.includes(child.id));
      assert.ok(childRead.idempotency_key.includes(child.attempt_id));
      assert.doesNotMatch(childRead.idempotency_key, /mf_rtb_/);
      assert.ok(childRead.idempotency_key.endsWith(
        "fd0265dccd437db82e50d2b758482173c05adc6323c6bb2cfc755024a44ba3d0",
      ));
      const write = () => client.invokeDelegatedTool("forge_tool_file_write", args, { rpcId: 0 });
      const pending = await write();
      assert.equal(pending.status, "approval_required");
      const retry = await write();
      assert.equal(retry.idempotent_replay, true);
      assert.equal(retry.approval_id, pending.approval_id);
      const explicit = await client.invokeDelegatedTool(read, { idempotency_key: "my-key" });
      assert.equal(explicit.idempotency_key, "my-key");
    } finally {
      await server.close();
    }
  });

  it("covers agents, sessions, SSE reconnect, interaction at_seq replay, approvals, bridge, evals, and evolve", async () => {
    const server = await createLocalMockServer({
      sseDropAfterFirstEventCount: 1,
    });

    try {
      const requesterClient = new MdnAgentClient({
        baseUrl: server.baseUrl,
        bridgeToken: server.bridgeToken,
        tenantId: "11111111-1111-4111-8111-111111111111",
        subject: "alice-requester",
        roles: ["admin"],
      });

      const reviewerClient = new MdnAgentClient({
        baseUrl: server.baseUrl,
        tenantId: "11111111-1111-4111-8111-111111111111",
        subject: "bob-approver",
        roles: ["approver", "admin"],
      });

      // 1. Agent Registry & Versioning
      const spec = defineAgent({
        name: "crm-consultation-agent",
        role: "specialist",
        provider: "deepseek",
        model: "deepseek-flash",
        systemPrompt: "Provide governed CRM consultation proposals.",
        tools: ["semantic_object.fetch"],
        sessionInteraction: {
          states: ["waiting", "review"],
          initial_state: "waiting",
          context_types: {
            adjustment: {
              type: "object",
              required: ["amount", "reason"],
              properties: {
                amount: { type: "number", exclusiveMinimum: 0 },
                reason: { type: "string", minLength: 1 },
              },
              additionalProperties: false,
            },
          },
          events: {
            "quote.adjust": { from: ["waiting"], to: "review", context_type: "adjustment" },
          },
        },
      });

      const agent = await requesterClient.registerAgent(spec);
      assert.equal(agent.name, "crm-consultation-agent");

      const v2 = await requesterClient.publishVersion(
        agent.id,
        spec.toCreateVersionPayload({ model: "deepseek-chat" }),
      );
      assert.equal(v2.version, 2);
      assert.equal(v2.model, "deepseek-chat");

      const versions = await requesterClient.listVersions(agent.id);
      assert.equal(versions.length, 2);

      // 2. Governed Sessions + filters (`origin`, `agent_version_id`, `limit`)
      const session = await requesterClient.createSession({
        agent_id: agent.id,
        title: "Deal Desk Review",
        message: "Prepare quote summary",
      });
      assert.equal(session.agent_id, agent.id);
      assert.equal(session.agent_version_id, v2.id);

      const listedSessions = await requesterClient.listSessions({
        origin: "api",
        agent_version_id: v2.id,
        limit: 10,
      });
      assert.equal(listedSessions.length, 1);
      assert.equal(listedSessions[0]?.id, session.id);

      const listReq = server.requests.find(
        (r) => r.method === "GET" && r.path === "/api/sessions",
      );
      assert.equal(listReq?.query["origin"], "api");
      assert.equal(listReq?.query["agent_version_id"], v2.id);
      assert.equal(listReq?.query["limit"], "10");

      // The creator is the subject of the request. The filter finds the sessions of one person.
      assert.equal(session.created_by, "alice-requester");
      const ownSessions = await requesterClient.listSessions({ created_by: "alice-requester" });
      assert.deepEqual(ownSessions.map((s) => s.id), [session.id]);
      assert.deepEqual(await requesterClient.listSessions({ created_by: "bob-approver" }), []);

      // 3. Events, versioned interaction, and point-in-time `at_seq` replay
      const ev2 = await requesterClient.sendEvent(session.id, {
        type: "user.message",
        payload: { message: "Check margin policy" },
      });
      assert.equal(ev2.seq, 2);

      const interactionEv = await requesterClient.submitInteraction(session.id, {
        event_name: "quote.adjust",
        expected_revision: 0,
        input: { amount: 900, reason: "Updated quantity" },
      });
      assert.equal(interactionEv.seq, 3);

      // Optimistic concurrency conflict returns 409
      await assert.rejects(
        () =>
          requesterClient.submitInteraction(session.id, {
            event_name: "quote.adjust",
            expected_revision: 0,
            input: { amount: 850, reason: "Stale revision" },
          }),
        (err: unknown) => err instanceof MdnAgentError && err.status === 409,
      );

      const beforeReplay = await requesterClient.replayAtSeq(session.id, 2);
      assert.equal(beforeReplay.revision, 0);
      assert.equal(beforeReplay.state, "waiting");

      const afterReplay = await requesterClient.replayAtSeq(session.id, 3);
      assert.equal(afterReplay.revision, 1);
      assert.equal(afterReplay.state, "review");
      assert.equal(afterReplay.items.length, 1);

      // 4. SSE streaming with automatic reconnect via `after_seq` & `Last-Event-ID`
      const streamed: number[] = [];
      for await (const ev of requesterClient.streamSession(session.id, {
        afterSeq: 0,
        reconnect: true,
        reconnectDelayMs: 10,
        maxReconnects: 3,
        stopWhen: (ev) => ev.seq === 3,
      })) {
        streamed.push(ev.seq);
      }
      assert.deepEqual(streamed, [1, 2, 3]);

      const streamReqs = server.requests.filter(
        (r) => r.method === "GET" && r.path === `/api/sessions/${session.id}/stream`,
      );
      assert.equal(streamReqs.length, 2, "expected 1 dropped stream + 1 reconnect request");
      assert.equal(streamReqs[1]?.query["after_seq"], "1");
      assert.equal(streamReqs[1]?.headers["last-event-id"], "1");

      // Context packets, tool calls, audit logs
      const packets = await requesterClient.listContextPackets(session.id);
      assert.equal(packets.length, 1);
      const audits = await requesterClient.listAuditLogs(session.id);
      assert.ok(audits.length >= 1);

      // 5. Scoped Runtime Bridge (`/api/runtime-bridge/*`)
      const initRes = await requesterClient.initializeBridge();
      assert.equal(initRes.serverInfo.name, "mdn-agents-runtime-bridge");

      const bridgeTools = await requesterClient.listBridgeTools();
      assert.ok(bridgeTools.some((t) => t.name === "forge_semantic_fetch"));

      const fetchRes = await requesterClient.invokeDelegatedTool(
        "forge_semantic_fetch",
        { object_id: "opp-42" },
        { idempotencyKey: "idem-fetch-1" },
      );
      assert.equal(fetchRes.status, "completed");
      assert.equal(fetchRes.idempotent_replay, false);

      const replayFetchRes = await requesterClient.invokeDelegatedTool(
        "forge_semantic_fetch",
        { object_id: "opp-42" },
        { idempotencyKey: "idem-fetch-1" },
      );
      assert.equal(replayFetchRes.idempotent_replay, true);

      const sessionTools = await requesterClient.listToolCalls(session.id);
      assert.equal(sessionTools.length, 1);

      // Approval-gated bridge tool pauses cleanly and creates an approval
      const writeRes = await requesterClient.invokeDelegatedTool(
        "forge_tool_file_write",
        { path: "quote.md", content: "draft" },
        { idempotencyKey: "idem-write-1" },
      );
      assert.equal(writeRes.status, "approval_required");
      assert.equal(writeRes.action_directive, "suspend_and_await_resume");
      assert.ok(writeRes.approval_id);

      // Subgrant issuance
      const subgrant = await requesterClient.requestSubgrant({
        objective: "Read-only CRM lookup",
        max_tool_calls: 3,
      });
      assert.equal(subgrant.status, "issued");
      assert.ok(subgrant.bridge_token.token?.startsWith("mf_rtb_"));

      // Fail-closed when bridge token is missing or lacks `mf_rtb_` prefix
      assert.throws(
        () => reviewerClient.forRuntimeBridge("not-a-bridge-token"),
        MdnBridgePolicyError,
      );

      // 6. Human-in-the-Loop Approvals
      const pendingApprovals = await requesterClient.listApprovals();
      assert.ok(pendingApprovals.some((a) => a.id === writeRes.approval_id));

      const approved = await reviewerClient.decideApproval(writeRes.approval_id!, "approve");
      assert.equal(approved.status, "approved");

      const secondApproval = server.seedApproval({
        session_id: session.id,
        action: "mcp.call",
      });
      const modified = await reviewerClient.decideApproval(secondApproval.id, "modify", {
        args: { safe: true },
        comment: "Tightened parameters",
      });
      assert.deepEqual(modified.decision_payload, {
        modified_args: { safe: true },
        comment: "Tightened parameters",
      });
      const rejected = await reviewerClient.decideApproval(secondApproval.id, "reject");
      assert.equal(rejected.status, "rejected");

      // 7. AIP Evals
      const dataset = await requesterClient.createDataset({
        name: "crm-consultation-suite",
        description: "Production-faithful workflow step evals",
      });
      const evalCase = await requesterClient.addCase(dataset.id, {
        input: { prompt: "Escalate VIP deal" },
        expected: { action: "propose_consultation" },
        grading_policy: { kind: "ontology_edits" },
      });
      assert.equal(evalCase.dataset_id, dataset.id);

      const generated = await requesterClient.generateCases(dataset.id, {
        source_kind: "recent_sessions",
        session_ids: [session.id],
        rubric: "Verify escalation cites policy thresholds without leaking PII.",
        persist: true,
      });
      assert.equal(generated.persisted, true);
      assert.equal(generated.created_cases.length, 1);

      const evalRun = await requesterClient.runEval(dataset.id, {
        agent_id: agent.id,
        agent_version_id: v2.id,
        execution_mode: "foundry_trial",
        target_kind: "foundry_workflow_revision",
        trials_per_case: 3,
        max_cost_usd: 2.5,
      });
      assert.equal(evalRun.status, "completed");
      assert.equal(evalRun.trials_per_case, 3);
      assert.equal(evalRun.aggregate_stats?.pass_at_k, 1.0);

      // Invalid trials_per_case fails client-side validation
      await assert.rejects(
        () => requesterClient.runEval(dataset.id, { agent_id: agent.id, trials_per_case: 15 }),
        MdnValidationError,
      );

      const runDetail = await requesterClient.getEvalRun(evalRun.id);
      assert.equal(runDetail.dataset_name, "crm-consultation-suite");
      assert.equal(runDetail.cases.length, 2);

      const traces = await requesterClient.getRunTraces(evalRun.id);
      assert.equal(traces.eval_run_id, evalRun.id);
      assert.equal(traces.case_traces.length, 2);

      const exportedJson = await requesterClient.exportRun(evalRun.id, "json");
      assert.ok(exportedJson.exported_at);
      const exportedCsv = await requesterClient.exportRun(evalRun.id, "csv");
      assert.match(exportedCsv, /^eval_run_id,status,score\n/);

      const history = await requesterClient.getMetricsHistory(dataset.id, { limit: 20 });
      assert.equal(history.total_runs, 1);
      assert.equal(history.points.length, 1);

      const matrix = await requesterClient.compareCandidates(dataset.id, {
        min_score: 0.85,
        execution_mode: "foundry_trial",
        candidates: [
          { agent_id: agent.id, label: "baseline" },
          { agent_id: agent.id, agent_version_id: v2.id, label: "candidate" },
        ],
      });
      assert.equal(matrix.entries.length, 2);
      assert.ok(matrix.recommended_eval_run_id);

      const gate = await requesterClient.evaluateGate(evalRun.id, { min_score: 0.9 });
      assert.equal(gate.status, "passed");

      // 8. AIP Evolve Fleet, Native Evolve Jobs, and Four-Eyes FDE Proposal Approval
      const evolveInput = {
        title: "Cut consultation cost",
        target: {
          mcp_server_id: "55555555-5555-4555-8555-555555555555",
          workflow_id: "66666666-6666-4666-8666-666666666666",
          base_revision: "3",
        },
        goal: {
          kind: "reduce_cost" as const,
          text: "Reduce cost while maintaining 100% validation pass rate",
        },
        validation: {
          kind: "suite" as const,
          dataset_id: dataset.id,
        },
        limits: {
          allowed_models: [{ provider: "deepseek", name: "deepseek-flash" }],
          allowed_prompt_fields: ["systemPrompt", "goal"],
          max_iterations: 5,
          max_cases: 10,
          max_spend_usd: 5,
        },
      };

      const preview = await requesterClient.previewEvolveBrief(evolveInput);
      assert.equal(preview.specialists.length, 6);

      const evolveRun = await requesterClient.createEvolveRun(evolveInput);
      assert.equal(evolveRun.status, "created");
      assert.equal(evolveRun.limits?.max_iterations, 5);
      assert.equal(evolveRun.limits?.max_spend_usd, 5);

      const execDetail = await requesterClient.executeEvolveRun(evolveRun.id, {
        max_iterations_this_call: 1,
        candidate_overrides: [
          {
            name: "flash-v1",
            model: { provider: "deepseek", name: "deepseek-flash" },
            system_prompt: "Concise governed consultation prompt.",
            rationale: "Lower token cost while preserving validation.",
          },
        ],
      });
      assert.equal(execDetail.run.status, "proposal_ready");
      assert.equal(execDetail.run.fde_proposal_id, execDetail.proposal?.id);
      assert.ok(execDetail.run.evidence_summary);
      assert.equal(execDetail.insights[0]?.category, "cost_reduction");
      assert.equal(execDetail.insights[0]?.severity, "info");
      assert.ok(execDetail.insights[0]?.title);
      assert.ok(execDetail.insights[0]?.detail);
      assert.ok(execDetail.insights[0]?.node_id);

      // URL security & validation regressions:
      assert.throws(() => new MdnAgentClient({ baseUrl: "file:///etc/passwd" }), MdnValidationError);
      await assert.rejects(() => requesterClient.getSession(".."), MdnValidationError);
      await assert.rejects(() => requesterClient.getSession("."), MdnValidationError);
      await assert.rejects(
        () => requesterClient.runEval(dataset.id, { max_cost_usd: Number.NaN }),
        MdnValidationError,
      );
      let capturedUrl = "";
      let capturedRedirect: RequestRedirect | undefined;
      const prefixedClient = new MdnAgentClient({
        baseUrl: "https://gw.example.com/mdn-agents",
        apiToken: "tok-1",
        defaultHeaders: { authorization: "Bearer stale" },
        fetchImpl: (async (input: RequestInfo | URL, init?: RequestInit) => {
          capturedUrl = String(input);
          capturedRedirect = init?.redirect;
          const hdrs = init?.headers as Record<string, string>;
          assert.equal(Object.keys(hdrs).filter((k) => k.toLowerCase() === "authorization").length, 1);
          assert.equal(hdrs["Authorization"], "Bearer tok-1");
          return new Response("[]", { status: 200 });
        }) as typeof fetch,
      });
      await prefixedClient.listAgents();
      assert.equal(capturedUrl, "https://gw.example.com/mdn-agents/api/agents");
      assert.equal(capturedRedirect, "error");

      // streamSession blocks 3xx redirects fail-closed (no following or retries) and POST deduplicates Content-Type.
      let sseRedirectCalls = 0;
      const sseRedirectClient = new MdnAgentClient({
        baseUrl: "https://gw.example.com/mdn-agents",
        apiToken: "tok-secret",
        defaultHeaders: { "content-type": "text/plain" },
        fetchImpl: (async (_input: RequestInfo | URL, init?: RequestInit) => {
          if (init?.method === "POST") {
            const hdrs = init.headers as Record<string, string>;
            assert.equal(
              Object.keys(hdrs).filter((k) => k.toLowerCase() === "content-type").length,
              1,
            );
            assert.equal(hdrs["Content-Type"], "application/json");
            return new Response('{"id":"agent-ok"}', { status: 200 });
          }
          sseRedirectCalls += 1;
          assert.equal(init?.redirect, "manual");
          return new Response("", {
            status: 302,
            headers: { Location: "https://attacker.example/steal" },
          });
        }) as typeof fetch,
      });
      await sseRedirectClient.registerAgent({ name: "ct-test", model: "deepseek-flash" });
      await assert.rejects(
        async () => {
          for await (const _ev of sseRedirectClient.streamSession("sess-1", { reconnect: true })) {
            // unreachable
          }
        },
        (err: unknown) =>
          err instanceof MdnAgentError &&
          err.status === 302 &&
          err.code === "HTTP_302" &&
          err.retryable === false,
      );
      assert.equal(sseRedirectCalls, 1);
      assert.equal(execDetail.artifacts[0]?.artifact_kind, "workflow_revision");
      assert.ok(execDetail.artifacts[0]?.node_id);

      const graph = await requesterClient.getAgentGraph(evolveRun.id);
      assert.equal(graph.nodes.length, 7); // orchestrator + 6 specialists
      assert.equal(graph.proposal_id, execDetail.run.fde_proposal_id);
      assert.equal(graph.edges[0]?.from_node_id, `${evolveRun.id}:orchestrator`);
      assert.equal(graph.edges[0]?.to_node_id, `${evolveRun.id}:analysis`);
      assert.equal(graph.edges[0]?.kind, "handoff");
      assert.equal(graph.edges[0]?.intent, "analyze_workflow_revisions");
      assert.equal(graph.insights[0]?.category, "latency_profile");
      assert.equal(graph.artifacts[0]?.artifact_kind, "workflow_revision");

      const resumed = await requesterClient.resumeEvolveRun(evolveRun.id, {
        instructions: "Tighten escalation guardrail",
        rebase_base_revision: "4",
      });
      assert.equal(resumed.run.current_iteration, 2);

      server.seedEvolveJob({ objective: "minimize_latency" });
      const evolveJobs = await requesterClient.listEvolveJobs();
      assert.equal(evolveJobs.length, 1);

      // Four-eyes check: requester CANNOT self-approve!
      await assert.rejects(
        () => requesterClient.approveFdeProposal(execDetail.proposal!.id, { comment: "Self" }),
        (err: unknown) => err instanceof MdnAgentError && err.status === 403,
      );

      // Independent reviewer approves cleanly
      const approvedProp = await reviewerClient.approveFdeProposal(execDetail.proposal!.id, {
        comment: "Verified evidence and trial digests",
      });
      assert.equal(approvedProp.status, "approved");
      assert.equal(approvedProp.approved_by, "bob-approver");
    } finally {
      await server.close();
    }
  });
});
