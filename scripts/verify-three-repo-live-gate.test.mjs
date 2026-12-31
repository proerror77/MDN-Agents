import assert from "node:assert/strict";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { runApolloTests } from "./verify-three-repo-live-gate.mjs";

test("both Apollo suites receive the gate database over an inherited URL", async (t) => {
  const apolloDir = mkdtempSync(join(tmpdir(), "apollo-gate-"));
  t.after(() => rmSync(apolloDir, { recursive: true, force: true }));
  const apolloDbUrl = "postgres:///mdn_apollo_gate_abc123";
  const originalEnv = process.env;
  t.after(() => { process.env = originalEnv; });
  process.env = { ...originalEnv, APOLLO_TEST_DATABASE_URL: "postgres:///unrelated" };
  // Each fixture launches its own Node test runner.
  delete process.env.NODE_TEST_CONTEXT;

  mkdirSync(join(apolloDir, "tests"));
  for (const file of ["apollo-v08-real-agents-artifacts", "apollo-v08-step1-correctness"]) {
    writeFileSync(join(apolloDir, "tests", file + ".test.mjs"), `
      import assert from "node:assert/strict";
      import { test } from "node:test";
      test("gate database", () => {
        assert.equal(process.env.APOLLO_TEST_DATABASE_URL, ${JSON.stringify(apolloDbUrl)});
      });
    `);
  }
  const scenarios = [];
  await runApolloTests({
    apolloDir, apolloDbUrl,
    async runScenario(name, run) {
      assert.equal((await run()).counts.pass, 1);
      scenarios.push(name);
    },
  });
  assert.deepEqual(scenarios, [
    "2.2_apollo_real_agents_artifacts_vm_and_k8s_zero_skip",
    "2.3_apollo_step1_correctness_suite_zero_skip",
  ]);
});

test("delegated reads require both grants and a confirmation after restoring them", async () => {
  const { checkDelegatedReads } = await import("./lib/three-repo-live-gate-foundry-pages.mjs");
  const allowed = { status: 200, json: { result: { items: [{ properties: { title: "shared order" } }] } } };
  const denied = { status: 403, json: { code: "FORBIDDEN" } };
  const check = async (override) => {
    const grants = new Set(["reader", "service"]);
    const read = async (who) => {
      if (override?.(who, grants)) return allowed;
      return grants.has(who) && grants.has("service") ? allowed : denied;
    };
    await checkDelegatedReads(read, async (yes) => {
      if (yes) grants.add("service");
      else grants.delete("service");
    });
    assert.ok(grants.has("service"));
  };
  await check();
  await assert.rejects(check((who) => who !== "reader"));
  await assert.rejects(check((_, grants) => !grants.has("service")));
  await assert.rejects(checkDelegatedReads(async () => ({ status: 500 }), async () => {}));
});
