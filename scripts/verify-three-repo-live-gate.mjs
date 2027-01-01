#!/usr/bin/env node
/**
 * Canonical ZERO-SKIP 3-Repo Live Integration Gate:
 *   proerror77/MDN-Foundry + proerror77/MDN-Agents + proerror77/MDN-Apollo
 *
 * Strictly enforces:
 * - Zero skips, zero STATIC_ONLY=1, zero fake mocks of the 3 platforms
 * - Pinned sibling SHAs read from `release/three-repo-manifest.json`
 * - Isolated ephemeral Postgres 17 + HashiCorp Vault KV v2 (never mutates resident stacks/DBs)
 * - Full multi-process Foundry <-> Rust mdn-agents-api + mdn-agents-worker closed loop
 *   (object mutation -> existing session wake -> atomic audit + dropped-response replay
 *    idempotency -> permission fail-closed 403 -> model reads new revision -> governed
 *    Foundry Action -> verified tool.result enters next model turn -> worker kill & restart recovery)
 * - Zero-skip cross-repo Agents packer + Apollo Hub + Apollo Spoke + VM & K8s adapters,
 *   tampered/missing pack rejection, and truthful FULL + PARTIAL rollback version readback
 * - Structured JSON acceptance report (`three-repo-live-gate-report.json`)
 */

import assert from "node:assert/strict";
import { execFile, execFileSync, spawn } from "node:child_process";
import { createHash, generateKeyPairSync, randomBytes, randomUUID } from "node:crypto";
import { once } from "node:events";
import {
  cpSync,
  existsSync,
  lstatSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  realpathSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import http from "node:http";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath, pathToFileURL } from "node:url";
import { promisify } from "node:util";
import { verifyNativeEventPages } from "./lib/three-repo-live-gate-foundry-pages.mjs";
import { verifyFoundryRuleRuns } from "./lib/three-repo-live-gate-foundry-runs.mjs";

const execFileAsync = promisify(execFile);
const __dirname = dirname(fileURLToPath(import.meta.url));
const AGENTS_ROOT = resolve(__dirname, "..");

if (["1", "true", "yes"].includes(String(process.env.STATIC_ONLY || "").trim().toLowerCase())) {
  console.error(
    "ERROR: Refusing STATIC_ONLY=1 — scripts/verify-three-repo-live-gate.mjs is a mandatory zero-skip live multi-process gate.",
  );
  process.exit(1);
}

function requireFlagValue(argv, index, flag) {
  const next = argv[index + 1];
  if (next === undefined || next === "" || next.startsWith("--")) {
    throw new Error(`Missing value for ${flag}`);
  }
  return next;
}

function parseCliArgs(argv) {
  const opts = {
    manifestPath: resolve(AGENTS_ROOT, "release/three-repo-manifest.json"),
    foundryDir: process.env.MDN_FOUNDRY_DIR ? resolve(process.env.MDN_FOUNDRY_DIR) : "",
    apolloDir: process.env.MDN_APOLLO_DIR ? resolve(process.env.MDN_APOLLO_DIR) : "",
    agentsApiBin: process.env.MDN_AGENTS_API_BIN
      ? resolve(process.env.MDN_AGENTS_API_BIN)
      : resolve(AGENTS_ROOT, "target/debug/mdn-agents-api"),
    agentsWorkerBin: process.env.MDN_AGENTS_WORKER_BIN
      ? resolve(process.env.MDN_AGENTS_WORKER_BIN)
      : resolve(AGENTS_ROOT, "target/debug/mdn-agents-worker"),
    reportPath: process.env.THREE_REPO_GATE_REPORT_PATH
      ? resolve(process.env.THREE_REPO_GATE_REPORT_PATH)
      : resolve(AGENTS_ROOT, ".mdn-agents/three-repo-live-gate-report.json"),
    postgresUrl: process.env.THREE_REPO_GATE_POSTGRES_URL || "",
    vaultAddr: process.env.THREE_REPO_GATE_VAULT_ADDR || "",
    vaultToken: process.env.THREE_REPO_GATE_VAULT_TOKEN || "",
    postgresImage: process.env.POSTGRES_IMAGE || "postgres:17",
    vaultImage: process.env.VAULT_IMAGE || "hashicorp/vault:1.17",
  };
  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    if (arg === "--manifest") {
      opts.manifestPath = resolve(requireFlagValue(argv, i, arg));
      i += 1;
    } else if (arg === "--foundry-dir") {
      opts.foundryDir = resolve(requireFlagValue(argv, i, arg));
      i += 1;
    } else if (arg === "--apollo-dir") {
      opts.apolloDir = resolve(requireFlagValue(argv, i, arg));
      i += 1;
    } else if (arg === "--report-path") {
      opts.reportPath = resolve(requireFlagValue(argv, i, arg));
      i += 1;
    } else if (arg === "--api-bin") {
      opts.agentsApiBin = resolve(requireFlagValue(argv, i, arg));
      i += 1;
    } else if (arg === "--worker-bin") {
      opts.agentsWorkerBin = resolve(requireFlagValue(argv, i, arg));
      i += 1;
    } else {
      throw new Error(`Unknown CLI argument: ${arg}`);
    }
  }
  return opts;
}

function sha256(bufOrStr) {
  return createHash("sha256").update(bufOrStr).digest("hex");
}

function gitHeadSha(repoDir) {
  return execFileSync("git", ["-C", repoDir, "rev-parse", "HEAD"], { encoding: "utf8" }).trim();
}

function getFreePort() {
  return new Promise((resolvePort, rejectPort) => {
    const srv = http.createServer();
    srv.on("error", rejectPort);
    srv.listen(0, "127.0.0.1", () => {
      const { port } = srv.address();
      srv.close(() => resolvePort(port));
    });
  });
}

async function stopChild(child, label = "child") {
  if (!child || child.exitCode !== null || child.signalCode !== null) return;
  try {
    child.kill("SIGTERM");
  } catch {}
  const deadline = Date.now() + 5_000;
  while (Date.now() < deadline) {
    if (child.exitCode !== null || child.signalCode !== null) return;
    await delay(100);
  }
  try {
    child.kill("SIGKILL");
  } catch {}
  await Promise.race([once(child, "exit").catch(() => {}), delay(1_500)]);
  if (child.exitCode === null && child.signalCode === null) {
    console.warn(`warning: ${label} pid=${child.pid} did not confirm exit`);
  }
}

function parseTapZeroSkip(stdout, label) {
  const lines = stdout.split(/\r?\n/);
  const summary = {
    tests: null,
    pass: null,
    fail: null,
    cancelled: null,
    skipped: null,
    todo: null,
  };
  const skippedLines = [];
  const failedLines = [];
  for (const line of lines) {
    const m = /^#\s+(tests|pass|fail|cancelled|skipped|todo)\s+(\d+)\s*$/i.exec(line.trim());
    if (m) {
      summary[m[1].toLowerCase()] = Number(m[2]);
    }
    if (/^ok \d+ .*#\s*SKIP\b/i.test(line.trim())) {
      skippedLines.push(line.trim());
    }
    if (/^not ok \d+/i.test(line.trim())) {
      failedLines.push(line.trim());
    }
  }
  if (summary.tests === null || summary.pass === null || summary.skipped === null) {
    throw new Error(`${label}: could not parse Node TAP summary counts from output`);
  }
  if (skippedLines.length > 0 || summary.skipped > 0) {
    throw new Error(
      `${label}: ZERO-SKIP VIOLATION (skipped=${summary.skipped}, lines=${JSON.stringify(skippedLines)})`,
    );
  }
  if (failedLines.length > 0 || (summary.fail ?? 0) > 0 || (summary.cancelled ?? 0) > 0) {
    throw new Error(
      `${label}: test failures detected (fail=${summary.fail}, cancelled=${summary.cancelled}, lines=${JSON.stringify(failedLines)})`,
    );
  }
  if (summary.pass <= 0) {
    throw new Error(`${label}: expected >0 passing tests, got ${summary.pass}`);
  }
  return summary;
}

async function runNodeTestZeroSkip({ label, cwd, testFile, env }) {
  const started = Date.now();
  const child = spawn(process.execPath, ["--test", "--test-reporter=tap", testFile], {
    cwd,
    env: { ...process.env, ...env },
    stdio: ["ignore", "pipe", "pipe"],
  });
  let stdout = "";
  let stderr = "";
  child.stdout.on("data", (d) => {
    stdout += d.toString("utf8");
  });
  child.stderr.on("data", (d) => {
    stderr += d.toString("utf8");
  });
  const [exitCode] = await once(child, "exit");
  if (exitCode !== 0) {
    throw new Error(
      `${label} exited with code ${exitCode}\n--- STDOUT ---\n${stdout}\n--- STDERR ---\n${stderr}`,
    );
  }
  const counts = parseTapZeroSkip(stdout, label);
  return {
    durationMs: Date.now() - started,
    counts,
  };
}

export async function runApolloTests({ apolloDir, apolloDbUrl, runScenario }) {
  const run = (file) => runNodeTestZeroSkip({
    label: `MDN-Apollo ${file}`,
    cwd: apolloDir,
    testFile: join(apolloDir, file),
    env: {
      APOLLO_TEST_DATABASE_URL: apolloDbUrl,
      MDN_AGENTS_REPO: AGENTS_ROOT,
      MDN_AGENTS_DIR: AGENTS_ROOT,
    },
  });
  await runScenario("2.2_apollo_real_agents_artifacts_vm_and_k8s_zero_skip", () =>
    run("tests/apollo-v08-real-agents-artifacts.test.mjs"));
  await runScenario("2.3_apollo_step1_correctness_suite_zero_skip", () =>
    run("tests/apollo-v08-step1-correctness.test.mjs"));
}

function extractMcpToolPayload(toolResultContent) {
  const inner = toolResultContent?.result ?? toolResultContent;
  if (inner?.structuredContent && typeof inner.structuredContent === "object") {
    return inner.structuredContent;
  }
  const contentArr = inner?.content;
  if (Array.isArray(contentArr)) {
    for (const block of contentArr) {
      if (block?.type === "text" && typeof block.text === "string") {
        try {
          return JSON.parse(block.text);
        } catch {}
      }
    }
  }
  return inner;
}

async function startDeterministicLlmStub(expectedApiKey, expectedOrderId) {
  const turns = [];
  const errors = [];
  const server = http.createServer(async (req, res) => {
    try {
    const chunks = [];
    for await (const c of req) chunks.push(c);
    const raw = Buffer.concat(chunks).toString("utf8");
    const url = new URL(req.url || "/", "http://127.0.0.1");

    if (req.method === "GET" && url.pathname === "/health") {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ status: "ok" }));
      return;
    }

    if (req.method !== "POST" || url.pathname !== "/v1/chat/completions") {
      res.writeHead(404, { "content-type": "application/json" });
      res.end(JSON.stringify({ error: "not found" }));
      return;
    }

    if (req.headers.authorization !== `Bearer ${expectedApiKey}`) {
      res.writeHead(401, { "content-type": "application/json" });
      res.end(JSON.stringify({ error: { message: "invalid api key" } }));
      return;
    }

    const body = JSON.parse(raw);
    const systemPrompt = String(body.messages?.[0]?.content || "");
    const context = JSON.parse(String(body.messages?.[1]?.content || "{}"));
    const recentChanges = Array.isArray(context.recent_foundry_changes)
      ? context.recent_foundry_changes
      : [];
    const recentTools = Array.isArray(context.recent_tool_results)
      ? context.recent_tool_results
      : [];

    assert.ok(
      systemPrompt.includes("recent_foundry_changes"),
      "Provider system prompt must document recent_foundry_changes",
    );
    assert.ok(
      systemPrompt.includes("recent_tool_results"),
      "Provider system prompt must document recent_tool_results",
    );

    const turnNumber = turns.length + 1;
    let toolCall;
    let observed = {
      turnNumber,
      recentFoundryChangesCount: recentChanges.length,
      recentToolResultsCount: recentTools.length,
    };

    if (recentTools.length === 0) {
      // Turn 1: Foundry wake entered model prompt -> read the new Foundry revision via query_ontology.
      assert.ok(
        recentChanges.length >= 1,
        `Turn 1 expected recent_foundry_changes >= 1, got ${JSON.stringify(context)}`,
      );
      const latestChange = recentChanges[0];
      assert.equal(latestChange.event_type, "foundry.ontology_changes");
      assert.equal(latestChange.in_pending_window, true);
      assert.ok(
        Array.isArray(latestChange.payload?.types) && latestChange.payload.types.includes("Order"),
        `Expected Order type in recent_foundry_changes: ${JSON.stringify(latestChange)}`,
      );
      observed.wakeEventId = latestChange.event_id;
      observed.wakeCommits = latestChange.payload?.commits;
      observed.action = "query_ontology";

      toolCall = {
        id: "call-gate-query-order",
        type: "function",
        function: {
          name: "mcp.call",
          arguments: JSON.stringify({
            server: "foundry-live",
            tool: "query_ontology",
            args: {
              query: {
                type: "Order",
                where: { id: expectedOrderId },
              },
            },
          }),
        },
      };
    } else if (recentTools.length === 1) {
      // Turn 2: Model reads live Foundry revision dynamically from verified query_ontology tool.result
      // and emits a governed ApproveOrder action targeting that exact revision.
      const queryResult = recentTools[0];
      assert.equal(queryResult.tool, "mcp.call");
      assert.equal(queryResult.in_pending_window, true);
      const parsed = extractMcpToolPayload(queryResult.content);
      const item = parsed?.items?.[0];
      assert.ok(item, `Turn 2 expected Order item in query_ontology tool.result: ${JSON.stringify(queryResult)}`);
      const liveId = item.ref?.id ?? item.properties?.id;
      const liveRevision = Number(item.revision);
      const liveStatus = item.properties?.status;
      assert.equal(liveId, expectedOrderId);
      assert.ok(Number.isInteger(liveRevision) && liveRevision >= 2, `Expected mutated revision >= 2, got ${liveRevision}`);
      assert.equal(liveStatus, "in_review");

      observed.extractedOrderId = liveId;
      observed.extractedRevision = liveRevision;
      observed.extractedStatus = liveStatus;
      observed.action = "apply_ontology_action:ApproveOrder";

      toolCall = {
        id: "call-gate-approve-order",
        type: "function",
        function: {
          name: "mcp.call",
          arguments: JSON.stringify({
            server: "foundry-live",
            tool: "apply_ontology_action",
            args: {
              action: "ApproveOrder",
              requestId: `gate-approve-${liveId}-rev-${liveRevision}`,
              input: {
                order: { type: "Order", id: liveId },
                expectedRevision: liveRevision,
                notes: `Approved by MDN-Agents after inspecting Foundry revision ${liveRevision}`,
              },
            },
          }),
        },
      };
    } else {
      // Turn 3: Model receives verified ApproveOrder tool.result in recent_tool_results and completes!
      const approveResult = recentTools[0];
      assert.equal(approveResult.tool, "mcp.call");
      assert.equal(approveResult.in_pending_window, true);
      const parsedApprove = extractMcpToolPayload(approveResult.content);
      assert.ok(
        parsedApprove && typeof parsedApprove === "object",
        `Turn 3 expected verified ApproveOrder tool.result payload: ${JSON.stringify(approveResult)}`,
      );
      observed.verifiedApproveToolResult = parsedApprove;
      observed.action = "complete_task";

      toolCall = {
        id: "call-gate-complete",
        type: "function",
        function: {
          name: "complete_task",
          arguments: JSON.stringify({
            status: "completed",
            summary: `Verified Foundry wake, inspected live revision, executed governed ApproveOrder for ${expectedOrderId}, and confirmed tool.result readback.`,
          }),
        },
      };
    }

    turns.push(observed);

    res.writeHead(200, { "content-type": "application/json" });
    res.end(
      JSON.stringify({
        id: `chatcmpl-3repo-gate-${turnNumber}`,
        object: "chat.completion",
        choices: [
          {
            index: 0,
            finish_reason: "tool_calls",
            message: {
              role: "assistant",
              content: null,
              tool_calls: [toolCall],
            },
          },
        ],
        usage: { prompt_tokens: 120, completion_tokens: 40, total_tokens: 160 },
      }),
    );
    } catch (err) {
      const msg = err instanceof Error ? (err.stack || err.message) : String(err);
      errors.push(msg);
      res.writeHead(500, { "content-type": "application/json" });
      res.end(JSON.stringify({ error: { message: msg } }));
    }
  });

  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const port = server.address().port;
  return {
    baseUrl: `http://127.0.0.1:${port}`,
    turns,
    errors,
    close: async () => {
      server.closeAllConnections?.();
      await new Promise((r) => server.close(() => r()));
    },
  };
}

function buildVmHarness(dir, targetName, { failHookScript = "" } = {}) {
  const etcDir = join(dir, "etc-mdn-agents");
  const baseDir = join(dir, "opt-mdn-agents");
  const stateDir = join(dir, "var-lib-mdn-agents");
  const shimBin = join(dir, "vm-shim-bin");
  const svcStateDir = join(dir, "vm-svc-state");
  const systemctlLog = join(dir, "systemctl.log");
  const hooksLog = join(dir, "vm-hooks.log");
  mkdirSync(etcDir, { recursive: true });
  mkdirSync(baseDir, { recursive: true });
  mkdirSync(stateDir, { recursive: true });
  mkdirSync(shimBin, { recursive: true });
  mkdirSync(svcStateDir, { recursive: true });

  writeFileSync(join(etcDir, "deployment-target"), `${targetName}\n`);
  for (const hook of ["before-upgrade", "backup", "health-check"]) {
    writeFileSync(
      join(etcDir, hook),
      `#!/usr/bin/env bash\necho "${hook}:$1:rb=\${MDN_ROLLBACK:-false}" >> ${JSON.stringify(hooksLog)}\n${failHookScript}\nexit 0\n`,
      { mode: 0o755 },
    );
  }

  writeFileSync(join(shimBin, "flock"), "#!/usr/bin/env bash\nexit 0\n", { mode: 0o755 });
  writeFileSync(
    join(shimBin, "sha256sum"),
    `#!/usr/bin/env node
const fs = require('node:fs');
const crypto = require('node:crypto');
const [expected, file] = fs.readFileSync(0, 'utf8').trim().split(/\\s+/);
const actual = crypto.createHash('sha256').update(fs.readFileSync(file)).digest('hex');
process.exit(actual === expected ? 0 : 1);
`,
    { mode: 0o755 },
  );
  writeFileSync(
    join(shimBin, "mv"),
    `#!/usr/bin/env node
const fs = require('node:fs');
const args = process.argv.slice(2).filter(a => !a.startsWith('-'));
const [src, dst] = args;
try { fs.rmSync(dst, { recursive: true, force: true }); } catch {}
fs.renameSync(src, dst);
`,
    { mode: 0o755 },
  );
  writeFileSync(
    join(shimBin, "readlink"),
    `#!/usr/bin/env node
const fs = require('node:fs');
const target = process.argv[process.argv.length - 1];
if (target.startsWith('/proc/') && target.endsWith('/cwd')) {
  const pid = target.split('/')[2];
  console.log(fs.readFileSync(${JSON.stringify(svcStateDir)} + '/cwd-' + pid, 'utf8').trim());
  process.exit(0);
}
console.log(fs.realpathSync(target));
`,
    { mode: 0o755 },
  );
  writeFileSync(
    join(shimBin, "systemctl"),
    `#!/usr/bin/env node
const fs = require('node:fs');
const args = process.argv.slice(2).filter(a => a !== '--quiet');
const cmd = args[0];
const stateDir = ${JSON.stringify(svcStateDir)};
const logFile = ${JSON.stringify(systemctlLog)};
const baseCurrent = ${JSON.stringify(join(baseDir, "current"))};
const pidCounterFile = stateDir + '/pid-seq';
function nextPid() {
  const cur = fs.existsSync(pidCounterFile) ? Number(fs.readFileSync(pidCounterFile, 'utf8')) : 6000;
  const nxt = cur + 1;
  fs.writeFileSync(pidCounterFile, String(nxt));
  return String(nxt);
}
if (cmd === 'start' || cmd === 'restart') {
  const resolved = fs.existsSync(baseCurrent) ? fs.realpathSync(baseCurrent) : '';
  for (const unit of args.slice(1)) {
    const pid = nextPid();
    fs.writeFileSync(stateDir + '/active-' + unit, pid);
    fs.writeFileSync(stateDir + '/cwd-' + pid, resolved);
    fs.appendFileSync(logFile, cmd + ':' + unit + ':' + pid + '\\n');
  }
  process.exit(0);
}
if (cmd === 'stop') {
  for (const unit of args.slice(1)) {
    try { fs.rmSync(stateDir + '/active-' + unit); } catch {}
    fs.appendFileSync(logFile, 'stop:' + unit + '\\n');
  }
  process.exit(0);
}
if (cmd === 'is-active') {
  process.exit(fs.existsSync(stateDir + '/active-' + args[1]) ? 0 : 1);
}
if (cmd === 'show') {
  const unit = args[args.length - 1];
  if (!fs.existsSync(stateDir + '/active-' + unit)) process.exit(1);
  console.log(fs.readFileSync(stateDir + '/active-' + unit, 'utf8').trim());
  process.exit(0);
}
process.exit(0);
`,
    { mode: 0o755 },
  );

  return {
    etcDir,
    baseDir,
    stateDir,
    shimBin,
    systemctlLog,
    hooksLog,
    env: {
      ...process.env,
      PATH: `${shimBin}:${process.env.PATH}`,
      MDN_ETC_DIR: etcDir,
      MDN_BASE_DIR: baseDir,
      MDN_STATE_DIR: stateDir,
      MDN_NODE_BIN: process.execPath,
    },
  };
}

async function main() {
  const gateStartedAt = Date.now();
  const opts = parseCliArgs(process.argv.slice(2));

  // The original release matrix remains runnable locally. CI also requires the
  // separate Foundry candidate for the event page and rule start scenarios.
  const eventDir = process.env.MDN_EVENT_PAGE_FOUNDRY_DIR;
  const eventSha = process.env.MDN_EVENT_PAGE_FOUNDRY_SHA;
  if (process.env.CI === "true" || eventDir || eventSha) {
    assert.ok(eventDir && /^[a-f0-9]{40}$/.test(eventSha ?? ""),
      "The event-page gate requires MDN_EVENT_PAGE_FOUNDRY_DIR and MDN_EVENT_PAGE_FOUNDRY_SHA");
    assert.equal(gitHeadSha(eventDir), eventSha, "Foundry event-page candidate SHA mismatch");
    console.log("[GATE] Foundry event-page candidate " + eventSha);
  }

  // 1. Validate manifest and pinned sibling repositories (FAIL CLOSED).
  if (!existsSync(opts.manifestPath)) {
    throw new Error(`Pinned three-repo manifest missing: ${opts.manifestPath}`);
  }
  const manifest = JSON.parse(readFileSync(opts.manifestPath, "utf8"));
  assert.equal(manifest.schemaVersion, "three-repo-live-gate-manifest.v1");

  if (!opts.foundryDir || !existsSync(opts.foundryDir)) {
    throw new Error(
      `MDN_FOUNDRY_DIR is required and must point to a pinned MDN-Foundry checkout (got: ${opts.foundryDir || "<unset>"})`,
    );
  }
  if (!opts.apolloDir || !existsSync(opts.apolloDir)) {
    throw new Error(
      `MDN_APOLLO_DIR is required and must point to a pinned MDN-Apollo checkout (got: ${opts.apolloDir || "<unset>"})`,
    );
  }
  opts.foundryDir = realpathSync(opts.foundryDir);
  opts.apolloDir = realpathSync(opts.apolloDir);

  const actualFoundrySha = gitHeadSha(opts.foundryDir);
  const actualApolloSha = gitHeadSha(opts.apolloDir);
  const actualAgentsSha = gitHeadSha(AGENTS_ROOT);

  if (actualFoundrySha !== manifest.repos.mdnFoundry.sha) {
    throw new Error(
      `MDN-Foundry SHA mismatch: expected pinned ${manifest.repos.mdnFoundry.sha}, got ${actualFoundrySha}`,
    );
  }
  if (actualApolloSha !== manifest.repos.mdnApollo.sha) {
    throw new Error(
      `MDN-Apollo SHA mismatch: expected pinned ${manifest.repos.mdnApollo.sha}, got ${actualApolloSha}`,
    );
  }

  for (const rel of manifest.repos.mdnFoundry.engineEntrypoints) {
    const full = join(opts.foundryDir, rel);
    if (!existsSync(full)) {
      throw new Error(`Missing built MDN-Foundry engine entrypoint: ${full} (run npm ci && npm run build in MDN-Foundry)`);
    }
  }
  for (const rel of manifest.repos.mdnApollo.entrypoints) {
    const full = join(opts.apolloDir, rel);
    if (!existsSync(full)) {
      throw new Error(`Missing MDN-Apollo entrypoint: ${full}`);
    }
  }
  if (!existsSync(opts.agentsApiBin)) {
    throw new Error(
      `Missing compiled mdn-agents-api binary: ${opts.agentsApiBin} (run cargo build -p mdn-agents-api --bin mdn-agents-api --bin mdn-agents-worker --locked)`,
    );
  }
  if (!existsSync(opts.agentsWorkerBin)) {
    throw new Error(
      `Missing compiled mdn-agents-worker binary: ${opts.agentsWorkerBin} (run cargo build -p mdn-agents-api --bin mdn-agents-api --bin mdn-agents-worker --locked)`,
    );
  }

  const schemaDigests = {};
  for (const relSchema of manifest.contracts.apolloArtifacts.schemas) {
    const full = join(AGENTS_ROOT, relSchema);
    assert.ok(existsSync(full), `Missing required schema: ${full}`);
    schemaDigests[relSchema] = sha256(readFileSync(full));
  }
  const packManifestDigests = {};
  for (const packId of manifest.contracts.apolloArtifacts.requiredPacks) {
    const pkgPath = join(AGENTS_ROOT, "packs", packId, "package.yaml");
    assert.ok(existsSync(pkgPath), `Missing required workflow pack manifest: ${pkgPath}`);
    packManifestDigests[packId] = sha256(readFileSync(pkgPath));
  }

  // Load `pg` from pinned MDN-Apollo node_modules (read-only).
  const apolloRequire = createRequire(join(opts.apolloDir, "package.json"));
  const { Client: PgClient } = apolloRequire("pg");

  const runSuffix = randomBytes(4).toString("hex");
  const workDir = realpathSync(mkdtempSync(join(tmpdir(), `mdn-3repo-live-gate-${runSuffix}-`)));
  const foundryToken = `mf-3repo-foundry-${randomBytes(24).toString("hex")}`;
  const controlToken = `mf-3repo-ctrl-${randomBytes(24).toString("hex")}`;
  const llmApiKey = `sk-3repo-gate-${randomBytes(24).toString("hex")}`;
  const bridgeSubject = manifest.contracts.foundryWake.bridgeServiceSubject;

  const agentsDbName = `mdn_agents_gate_${runSuffix}`;
  const foundryDbName = `mdn_foundry_gate_${runSuffix}`;
  const evolveDbName = `mdn_agents_evolve_gate_${runSuffix}`;
  const apolloDbName = `mdn_apollo_gate_${runSuffix}`;
  const databases = [agentsDbName, foundryDbName, evolveDbName, apolloDbName];

  let pgContainerName = "";
  let vaultContainerName = "";
  let adminPgUrl = "";
  let vaultAddr = "";
  let vaultToken = "";
  let ownsPgContainer = false;
  let ownsVaultContainer = false;

  let foundryProc = null;
  let apiProc = null;
  let starterApiProc = null;
  let evolveApiProc = null;
  let worker1Proc = null;
  let worker2Proc = null;
  let llmStub = null;
  let evolveLlmStub = null;
  let apolloHub = null;
  let evolveApolloHub = null;

  const report = {
    gate: "three_repo_live_integration_gate",
    schemaVersion: "three-repo-live-gate-report.v1",
    startedAt: new Date(gateStartedAt).toISOString(),
    finishedAt: null,
    durationMs: 0,
    status: "running",
    zeroSkipEnforced: true,
    totalScenarios: 0,
    passedScenarios: 0,
    failedScenarios: 0,
    skippedScenarios: 0,
    repos: {
      mdnFoundry: { repository: manifest.repos.mdnFoundry.repository, sha: actualFoundrySha },
      ...(eventDir && { mdnFoundryEventPages: { repository: manifest.repos.mdnFoundry.repository, sha: eventSha } }),
      mdnAgents: { repository: manifest.repos.mdnAgents.repository, sha: actualAgentsSha },
      mdnApollo: { repository: manifest.repos.mdnApollo.repository, sha: actualApolloSha },
    },
    manifestDigests: {
      schemas: schemaDigests,
      requiredPackManifests: packManifestDigests,
    },
    archiveDigests: {},
    rollbackProof: null,
    scenarios: [],
  };

  async function runScenario(name, fn) {
    const start = Date.now();
    process.stdout.write(`\n[GATE] Running scenario: ${name} ...\n`);
    try {
      const details = await fn();
      const durationMs = Date.now() - start;
      report.scenarios.push({ name, status: "passed", durationMs, details: details ?? {} });
      process.stdout.write(`[GATE] PASS: ${name} (${durationMs}ms)\n`);
      return details;
    } catch (error) {
      const durationMs = Date.now() - start;
      const message = error instanceof Error ? error.message : String(error);
      report.scenarios.push({ name, status: "failed", durationMs, error: message });
      process.stderr.write(`[GATE] FAIL: ${name} (${durationMs}ms): ${message}\n`);
      throw error;
    }
  }

  let cleaningUp = false;
  async function cleanup() {
    if (cleaningUp) return;
    cleaningUp = true;
    await stopChild(worker2Proc, "mdn-agents-worker-2");
    await stopChild(worker1Proc, "mdn-agents-worker-1");
    await stopChild(evolveApiProc, "mdn-agents-api-evolve");
    await stopChild(starterApiProc, "mdn-agents-api-starter");
    await stopChild(apiProc, "mdn-agents-api");
    await stopChild(foundryProc, "foundry-runtime");
    if (llmStub) {
      try { await llmStub.close(); } catch {}
    }
    if (evolveLlmStub) {
      try { await evolveLlmStub.close(); } catch {}
    }
    if (apolloHub) {
      try { await apolloHub.close(); } catch {}
    }
    if (evolveApolloHub) {
      try { await evolveApolloHub.close(); } catch {}
    }
    if (!ownsPgContainer && adminPgUrl) {
      // Clean up temporary databases on CI-provided Postgres service.
      try {
        const pg = new PgClient({ connectionString: adminPgUrl });
        await pg.connect();
        for (const dbName of databases) {
          await pg.query(
            `SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()`,
            [dbName],
          ).catch(() => {});
          await pg.query(`DROP DATABASE IF EXISTS "${dbName}"`).catch(() => {});
        }
        await pg.end();
      } catch {}
    }
    if (ownsVaultContainer && vaultContainerName) {
      try { execFileSync("docker", ["rm", "-f", vaultContainerName], { stdio: "ignore" }); } catch {}
    }
    if (ownsPgContainer && pgContainerName) {
      try { execFileSync("docker", ["rm", "-f", pgContainerName], { stdio: "ignore" }); } catch {}
    }
    try {
      rmSync(workDir, { recursive: true, force: true });
    } catch {}
  }

  const onSignal = (sig) => {
    process.stderr.write(`\nReceived ${sig}, cleaning up ephemeral containers and child processes...\n`);
    cleanup().finally(() => process.exit(sig === "SIGINT" ? 130 : 143));
  };
  process.on("SIGINT", () => onSignal("SIGINT"));
  process.on("SIGTERM", () => onSignal("SIGTERM"));

  try {
    // 2. Provision isolated ephemeral Postgres 17 + HashiCorp Vault KV v2.
    if (opts.postgresUrl) {
      const parsed = new URL(opts.postgresUrl);
      if (
        parsed.protocol !== "postgres:"
        || !["127.0.0.1", "localhost"].includes(parsed.hostname)
        || parsed.password !== "synthetic-only"
      ) {
        throw new Error(
          'Safety guard: THREE_REPO_GATE_POSTGRES_URL must target loopback Postgres with password "synthetic-only"',
        );
      }
      adminPgUrl = opts.postgresUrl;
    } else {
      pgContainerName = `mf-3repo-gate-pg-${runSuffix}`;
      ownsPgContainer = true;
      execFileSync(
        "docker",
        [
          "run",
          "-d",
          "--rm",
          "--name",
          pgContainerName,
          "-p",
          "127.0.0.1::5432",
          "-e",
          "POSTGRES_USER=postgres",
          "-e",
          "POSTGRES_PASSWORD=synthetic-only",
          "-e",
          "POSTGRES_DB=postgres",
          opts.postgresImage,
        ],
        { stdio: "pipe" },
      );
      const portOut = execFileSync("docker", ["port", pgContainerName, "5432/tcp"], { encoding: "utf8" }).trim();
      const pgPort = Number(portOut.split("\n")[0].split(":").pop());
      assert.ok(Number.isInteger(pgPort) && pgPort > 0, `Failed to resolve Postgres port from: ${portOut}`);
      adminPgUrl = `postgres://postgres:synthetic-only@127.0.0.1:${pgPort}/postgres`;
    }

    // Wait for Postgres 17 readiness & create isolated databases.
    let pgReady = false;
    for (let i = 0; i < 60; i += 1) {
      const pg = new PgClient({ connectionString: adminPgUrl });
      try {
        await pg.connect();
        await pg.query("SELECT 1");
        for (const dbName of databases) {
          await pg.query(`CREATE DATABASE "${dbName}"`);
        }
        await pg.end();
        pgReady = true;
        break;
      } catch {
        try { await pg.end(); } catch {}
        await delay(500);
      }
    }
    assert.ok(pgReady, "Timed out waiting for isolated Postgres 17");

    const pgBase = new URL(adminPgUrl);
    const apolloDbUrl = new URL(`/${apolloDbName}`, pgBase).href;
    const agentsDbUrl = `postgres://${pgBase.username}:${pgBase.password}@${pgBase.hostname}:${pgBase.port}/${agentsDbName}`;
    const foundryDbUrl = `postgres://${pgBase.username}:${pgBase.password}@${pgBase.hostname}:${pgBase.port}/${foundryDbName}`;
    const evolveDbUrl = `postgres://${pgBase.username}:${pgBase.password}@${pgBase.hostname}:${pgBase.port}/${evolveDbName}`;

    // Provision isolated HashiCorp Vault KV v2.
    if (opts.vaultAddr && opts.vaultToken) {
      const parsedV = new URL(opts.vaultAddr);
      assert.ok(
        ["127.0.0.1", "localhost"].includes(parsedV.hostname),
        "THREE_REPO_GATE_VAULT_ADDR must be loopback",
      );
      vaultAddr = opts.vaultAddr.replace(/\/$/, "");
      vaultToken = opts.vaultToken;
    } else {
      vaultContainerName = `mf-3repo-gate-vault-${runSuffix}`;
      vaultToken = `mf-3repo-vault-${randomBytes(24).toString("hex")}`;
      ownsVaultContainer = true;
      execFileSync(
        "docker",
        [
          "run",
          "-d",
          "--rm",
          "--name",
          vaultContainerName,
          "-p",
          "127.0.0.1::8200",
          "-e",
          `VAULT_DEV_ROOT_TOKEN_ID=${vaultToken}`,
          "-e",
          "VAULT_DEV_LISTEN_ADDRESS=0.0.0.0:8200",
          opts.vaultImage,
        ],
        { stdio: "pipe" },
      );
      const vPortOut = execFileSync("docker", ["port", vaultContainerName, "8200/tcp"], { encoding: "utf8" }).trim();
      const vaultPort = Number(vPortOut.split("\n")[0].split(":").pop());
      assert.ok(Number.isInteger(vaultPort) && vaultPort > 0, `Failed to resolve Vault port from: ${vPortOut}`);
      vaultAddr = `http://127.0.0.1:${vaultPort}`;
    }

    let vaultReady = false;
    for (let i = 0; i < 60; i += 1) {
      try {
        const health = await fetch(`${vaultAddr}/v1/sys/health`);
        if (health.ok) {
          vaultReady = true;
          break;
        }
      } catch {}
      await delay(500);
    }
    assert.ok(vaultReady, "Timed out waiting for HashiCorp Vault");

    // Seed Foundry Bearer token into Vault KV v2.
    const vaultSecretPath = `mcp/mdn-foundry-gate-${runSuffix}`;
    const seedRes = await fetch(`${vaultAddr}/v1/secret/data/${vaultSecretPath}`, {
      method: "POST",
      headers: {
        "x-vault-token": vaultToken,
        "content-type": "application/json",
      },
      body: JSON.stringify({ data: { bearer_token: foundryToken } }),
    });
    assert.ok(seedRes.ok, `Vault seed failed: ${seedRes.status} ${await seedRes.text()}`);

    // =========================================================================
    // PART 1: REAL FOUNDRY <-> RUST AGENTS CLOSED LOOP (MULTI-PROCESS + PG17)
    // =========================================================================
    const orderId = "ord-live-001";
    const foundryReadyFile = join(workDir, "foundry-ready.json");
    const foundryLogPath = join(workDir, "foundry-runtime.log");
    const foundryLogChunks = [];

    foundryProc = spawn(
      process.execPath,
      [
        resolve(AGENTS_ROOT, "scripts/lib/three-repo-live-gate-foundry-runtime.mjs"),
        "--engine-dir",
        join(opts.foundryDir, "dist/engine"),
        "--database-url",
        foundryDbUrl,
        "--ready-file",
        foundryReadyFile,
        "--bridge-subject",
        bridgeSubject,
      ],
      {
        cwd: opts.foundryDir,
        env: {
          ...process.env,
          MDN_GATE_FOUNDRY_TOKEN: foundryToken,
          MDN_GATE_CONTROL_TOKEN: controlToken,
        },
        stdio: ["ignore", "pipe", "pipe"],
      },
    );
    foundryProc.stdout.on("data", (d) => foundryLogChunks.push(d.toString("utf8")));
    foundryProc.stderr.on("data", (d) => foundryLogChunks.push(d.toString("utf8")));

    for (let i = 0; i < 120; i += 1) {
      if (existsSync(foundryReadyFile)) break;
      if (foundryProc.exitCode !== null) {
        throw new Error(`Foundry runtime exited early (${foundryProc.exitCode}):\n${foundryLogChunks.join("")}`);
      }
      await delay(250);
    }
    assert.ok(existsSync(foundryReadyFile), `Foundry runtime timed out:\n${foundryLogChunks.join("")}`);
    const foundryReady = JSON.parse(readFileSync(foundryReadyFile, "utf8"));

    llmStub = await startDeterministicLlmStub(llmApiKey, orderId);

    const apiPort = await getFreePort();
    const apiBaseUrl = `http://127.0.0.1:${apiPort}`;
    const apiWorkspaceRoot = join(workDir, "agents-workspaces");
    mkdirSync(apiWorkspaceRoot, { recursive: true });
    const apiLogChunks = [];

    const apiEnv = { ...process.env };
    for (const k of [
      "MDN_AGENTS_PROCESS_ROLE",
      "MDN_AGENTS_PROVIDER_RUNTIME_ENV",
      "MDN_AGENTS_AGENT_RELEASE_ENFORCEMENT",
      "MDN_AGENTS_DEV_ADMIN_TOKEN",
      "MDN_AGENTS_WORKER_TOKEN",
      "MDN_AGENTS_EXECUTION_MODE",
      "MDN_AGENTS_TRUSTED_INGRESS_TOKEN",
      "MDN_AGENTS_TRUST_X_MDN_AGENTS_SUBJECT",
      "MDN_AGENTS_TRUST_X_MDN_AGENTS_TENANT_ID",
      "MDN_AGENTS_TENANT_ROUTING_MODE",
      "MDN_AGENTS_PROVIDER_BASE_URL",
      "MDN_AGENTS_PROVIDER_API_KEY",
      "MDN_AGENTS_PROVIDER_MODEL",
      "MDN_AGENTS_ALLOW_IN_MEMORY_STORE",
      "MDN_AGENTS_VAULT_NAMESPACE",
    ]) {
      delete apiEnv[k];
    }
    Object.assign(apiEnv, {
      MDN_AGENTS_ADDR: `127.0.0.1:${apiPort}`,
      MDN_AGENTS_WORKSPACE_ROOT: apiWorkspaceRoot,
      DATABASE_URL: agentsDbUrl,
      MDN_AGENTS_EXECUTION_WORKER: "queue",
      MDN_AGENTS_INSECURE_DEV_AUTH: "true",
      MDN_AGENTS_FOUNDRY_WAKE_ALLOWED_SUBJECTS: bridgeSubject,
      MDN_AGENTS_SECRET_PROVIDER: "vault",
      MDN_AGENTS_VAULT_ADDR: vaultAddr,
      MDN_AGENTS_VAULT_TOKEN: vaultToken,
      MDN_AGENTS_VAULT_MOUNT: "secret",
      MDN_AGENTS_MCP_ALLOWED_HOSTS: "127.0.0.1",
      MDN_AGENTS_EVAL_ALLOWED_HOSTS: "127.0.0.1",
      MDN_AGENTS_GATE_LLM_API_KEY: llmApiKey,
    });

    function spawnApi(env, logs) {
      const proc = spawn(opts.agentsApiBin, [], { cwd: AGENTS_ROOT, env, stdio: ["ignore", "pipe", "pipe"] });
      proc.stdout.on("data", (d) => logs.push(d.toString("utf8")));
      proc.stderr.on("data", (d) => logs.push(d.toString("utf8")));
      return proc;
    }
    async function waitForApi(proc, baseUrl, logs) {
      for (let i = 0; i < 120; i += 1) {
        if (proc.exitCode !== null || proc.signalCode !== null) {
          throw new Error(`mdn-agents-api exited early (${proc.exitCode ?? proc.signalCode}):\n${logs.join("")}`);
        }
        try {
          if ((await fetch(`${baseUrl}/healthz`)).ok) return;
        } catch {}
        await delay(250);
      }
      assert.fail(`mdn-agents-api timed out on /healthz:\n${logs.join("")}`);
    }
    apiProc = spawnApi(apiEnv, apiLogChunks);
    await waitForApi(apiProc, apiBaseUrl, apiLogChunks);

    const apiReq = async (method, path, body, { subject = "gate-admin", roles = "admin", headers = {} } = {}) => {
      const res = await fetch(`${apiBaseUrl}${path}`, {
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

    const foundryControl = async (method, path, body) => {
      const res = await fetch(`${foundryReady.controlBaseUrl}${path}`, {
        method,
        headers: {
          authorization: `Bearer ${controlToken}`,
          ...(body !== undefined ? { "content-type": "application/json" } : {}),
        },
        body: body !== undefined ? JSON.stringify(body) : undefined,
      });
      const text = await res.text();
      const json = text ? JSON.parse(text) : null;
      if (!res.ok) {
        throw new Error(`Foundry control ${method} ${path} failed (${res.status}): ${text}`);
      }
      return json;
    };

    // Bootstrap MDN-Agents entities: provider, org, team, Vault secret ref, MCP server, agent, workflow run -> live Session.
    const providerRes = await apiReq("POST", "/api/providers", {
      name: "openai-gate-stub",
      provider_type: "openai_compatible",
      base_url: llmStub.baseUrl,
      default_model: "gpt-5.5-mini",
      config: { api_key_env: "MDN_AGENTS_GATE_LLM_API_KEY" },
    });
    assert.equal(providerRes.status, 200, `create provider failed: ${providerRes.raw}`);

    const orgRes = await apiReq("POST", "/api/organizations", {
      name: "Three-Repo Gate Org",
      slug: `three-repo-gate-${runSuffix}`,
    });
    assert.equal(orgRes.status, 200, `create org failed: ${orgRes.raw}`);
    const orgId = orgRes.json.id;

    const teamRes = await apiReq("POST", `/api/organizations/${orgId}/teams`, {
      name: "Three-Repo Gate Team",
      slug: `gate-team-${runSuffix}`,
    });
    assert.equal(teamRes.status, 200, `create team failed: ${teamRes.raw}`);
    const teamId = teamRes.json.id;

    // Grant explicit team operator memberships for requester, Foundry bridge service subject,
    // and non-bridge operator (so non-bridge 403 strictly proves Foundry wake allowlist enforcement).
    for (const userId of ["requester-alice", bridgeSubject, "normal-operator-not-bridge"]) {
      const memRes = await apiReq("POST", `/api/organizations/${orgId}/memberships`, {
        user_id: userId,
        team_id: teamId,
        role: "operator",
      });
      assert.equal(memRes.status, 200, `create membership for ${userId} failed: ${memRes.raw}`);
    }

    const provAccessRes = await apiReq("POST", `/api/teams/${teamId}/provider-access`, {
      provider_name: "openai-gate-stub",
      model_allowlist: ["gpt-5.5-mini"],
    });
    assert.equal(provAccessRes.status, 200, `provider access failed: ${provAccessRes.raw}`);

    const secretRegRes = await apiReq("POST", "/api/vault/secrets", {
      name: "foundry-gate-token",
      path: vaultSecretPath,
      key: "bearer_token",
      scope_type: "team",
      scope_id: teamId,
    });
    assert.equal(secretRegRes.status, 200, `vault secret register failed: ${secretRegRes.raw}`);

    const mcpCreateRes = await apiReq("POST", `/api/teams/${teamId}/mcp-servers`, {
      name: "foundry-live",
      transport: "streamable_http",
      config: {
        endpoint: foundryReady.mcpUrl,
        health_url: foundryReady.healthUrl,
        auth_secret_ref: `vault:${vaultSecretPath}#bearer_token`,
        timeout_seconds: 15,
        discovery_mode: "all",
        pinned_ontology: foundryReady.ontologyId,
      },
      tool_allowlist: ["query_ontology", "apply_ontology_action"],
    });
    assert.equal(mcpCreateRes.status, 200, `create MCP server failed: ${mcpCreateRes.raw}`);
    const mcpServerId = mcpCreateRes.json.id;

    const mcpDiscoverRes = await apiReq("POST", `/api/teams/${teamId}/mcp-servers/${mcpServerId}/discover`, {});
    assert.equal(mcpDiscoverRes.status, 200, `MCP discover failed: ${mcpDiscoverRes.raw}`);
    assert.ok(
      mcpDiscoverRes.json.tool_allowlist.includes("query_ontology")
        && mcpDiscoverRes.json.tool_allowlist.includes("apply_ontology_action"),
      `Expected query_ontology and apply_ontology_action from live Foundry MCP discover: ${mcpDiscoverRes.raw}`,
    );

    const mcpPatchRes = await apiReq("PATCH", `/api/teams/${teamId}/mcp-servers/${mcpServerId}`, {
      tool_allowlist: ["query_ontology", "apply_ontology_action"],
    });
    assert.equal(mcpPatchRes.status, 200, `MCP allowlist tighten failed: ${mcpPatchRes.raw}`);

    const mcpHealthRes = await apiReq("GET", `/api/teams/${teamId}/mcp-servers/${mcpServerId}/health`);
    assert.equal(mcpHealthRes.status, 200, `MCP health failed: ${mcpHealthRes.raw}`);
    assert.equal(mcpHealthRes.json.healthy, true);

    const agentRes = await apiReq("POST", "/api/agents", {
      name: "Foundry Closed-Loop Agent",
      team_id: teamId,
      kind: "worker",
      provider: "openai-gate-stub",
      model: "gpt-5.5-mini",
      tools: ["mcp.call"],
      mcp_server_ids: [mcpServerId],
      system_prompt:
        "Inspect Foundry changes using query_ontology, execute governed ApproveOrder with exact expectedRevision, verify tool.result, and complete the task.",
    });
    assert.equal(agentRes.status, 200, `create agent failed: ${agentRes.raw}`);
    const agentId = agentRes.json.id;

    const wfDefRes = await apiReq("POST", "/api/workflow-definitions", {
      name: "Foundry Closed-Loop Workflow",
      entrypoint: `foundry-closed-loop-${runSuffix}`,
      trigger_type: "manual",
      default_agent_id: agentId,
      handoff_rules: {
        root_task_grant: {
          tool_scope: {
            read: [],
            write: [],
            external_write: ["mcp.call"],
          },
          connector_scope: {
            mode: "commit_write",
            allowed_connector_ids: ["foundry-live"],
            allowed_tool_names: ["query_ontology", "apply_ontology_action"],
            tenant_scope: {},
            side_effect_classes: ["account_mutation"],
          },
          external_effects: {
            publish: false,
            payment: false,
            external_message: false,
            account_mutation: true,
            ad_spend_mutation: false,
          },
        },
      },
      release_state: "released",
    });
    assert.equal(wfDefRes.status, 200, `create workflow def failed: ${wfDefRes.raw}`);
    const wfDefId = wfDefRes.json.id;

    const startOptions = {
      subject: "requester-alice", roles: "operator",
      headers: { "Idempotency-Key": randomUUID() },
    };
    const startRun = () => apiReq(
      "POST", "/api/workflow-runs", { workflow_definition_id: wfDefId }, startOptions,
    );
    const wfRunRes = await startRun();
    assert.equal(wfRunRes.status, 200, `create workflow run failed: ${wfRunRes.raw}`);
    const retry = await startRun();
    assert.equal(retry.status, 200, 'retry workflow start');
    assert.ok(wfRunRes.json.id);
    assert.equal(retry.json.id, wfRunRes.json.id, 'retry must return the original workflow run');
    const sessionId = wfRunRes.json.primary_session_id;
    assert.ok(sessionId, "Expected primary_session_id on workflow run");

    const sessionsBeforeWake = (await apiReq("GET", "/api/sessions")).json.length;
    let wakeDelivery = null;

    // Scenario 1.1: Real Foundry object mutation -> existing MDN-Agents Session wake + private-network allowlist policy
    await runScenario("1.1_foundry_object_change_wakes_existing_session", async () => {
      const egressProof = await foundryControl("POST", "/control/verify-private-egress-policy", {});
      assert.equal(egressProof.ok, true);
      assert.equal(egressProof.checks.length, 6);

      const setup = await foundryControl("POST", "/control/setup-order-and-subscribe", {
        orderId,
        sessionId,
      });
      assert.equal(setup.order.revision, 1);
      assert.equal(setup.order.status, "open");

      const delivered = await foundryControl("POST", "/control/mutate-and-deliver", {
        orderId,
        agentsBaseUrl: apiBaseUrl,
        sessionId,
      });
      assert.equal(delivered.order.revision, 2);
      assert.equal(delivered.order.status, "in_review");
      assert.equal(delivered.task.state, "completed");
      assert.equal(delivered.receipt.delivered, true);
      assert.equal(delivered.receipt.sessionId, sessionId);
      wakeDelivery = delivered.receipt.deliveries[0];

      const sessionsAfterWake = (await apiReq("GET", "/api/sessions")).json.length;
      assert.equal(
        sessionsAfterWake,
        sessionsBeforeWake,
        "Foundry change wake must deliver into the existing Session without creating any stray session",
      );

      const eventsRes = await apiReq("GET", `/api/sessions/${sessionId}/events`);
      assert.equal(eventsRes.status, 200);
      const wakeEvents = eventsRes.json.filter((e) => e.event_type === "foundry.ontology_changes");
      assert.equal(wakeEvents.length, 1);
      assert.equal(wakeEvents[0].id, wakeDelivery.remoteEventId);
      assert.equal(wakeEvents[0].seq, wakeDelivery.remoteEventSeq);
      assert.equal(wakeEvents[0].payload.source_subject, bridgeSubject);

      return {
        sessionId,
        orderId,
        mutatedRevision: delivered.order.revision,
        wakeEventId: wakeDelivery.remoteEventId,
        wakeEventSeq: wakeDelivery.remoteEventSeq,
        idempotencyKey: wakeDelivery.idempotencyKey,
        egressPolicyChecksPassed: egressProof.checks.length,
        straySessionsCreated: sessionsAfterWake - sessionsBeforeWake,
      };
    });

    // Scenario 1.2: Atomic Postgres audit row + dropped-response replay idempotency
    await runScenario("1.2_atomic_audit_and_dropped_response_replay_idempotency", async () => {
      const pg = new PgClient({ connectionString: agentsDbUrl });
      await pg.connect();
      try {
        const readDbCounts = async () => {
          const ev = await pg.query(
            `SELECT id, seq, event_type, payload FROM session_events WHERE session_id = $1 AND event_type = 'foundry.ontology_changes'`,
            [sessionId],
          );
          const au = await pg.query(
            `SELECT id, action, resource_type, resource_id, details FROM audit_logs WHERE session_id = $1 AND action = $2`,
            [sessionId, manifest.contracts.foundryWake.auditAction],
          );
          return { events: ev.rows, audits: au.rows };
        };

        const before = await readDbCounts();
        assert.equal(before.events.length, 1, "Expected exactly 1 wake event row in Postgres before replay");
        assert.equal(before.audits.length, 1, "Expected exactly 1 atomic wake audit row in Postgres before replay");
        assert.equal(before.audits[0].resource_type, "session_event");
        assert.equal(before.audits[0].resource_id, wakeDelivery.remoteEventId);
        assert.equal(before.audits[0].details.source_subject, bridgeSubject);
        assert.equal(before.audits[0].details.idempotency_key, wakeDelivery.idempotencyKey);
        assert.equal(before.audits[0].details.request_id, wakeDelivery.requestId);

        // Replay the EXACT same Foundry wake task through real MdnAgentsSessionBridge (dropped HTTP response simulation).
        const replay = await foundryControl("POST", "/control/replay-dropped-response", {});
        const replayItem = replay.receipt.deliveries[0];
        assert.equal(replayItem.remoteEventId, wakeDelivery.remoteEventId);
        assert.equal(replayItem.remoteEventSeq, wakeDelivery.remoteEventSeq);
        assert.equal(replayItem.idempotencyKey, wakeDelivery.idempotencyKey);

        const after = await readDbCounts();
        assert.equal(after.events.length, 1, "Replay MUST produce 0 duplicate session_events rows");
        assert.equal(after.audits.length, 1, "Replay MUST preserve exactly 1 dedicated audit row");
        assert.equal(after.audits[0].id, before.audits[0].id);

        return {
          wakeEventCountBefore: before.events.length,
          wakeEventCountAfter: after.events.length,
          auditRowCountBefore: before.audits.length,
          auditRowCountAfter: after.audits.length,
          auditId: after.audits[0].id,
          replayedEventId: replayItem.remoteEventId,
          replayedEventSeq: replayItem.remoteEventSeq,
        };
      } finally {
        await pg.end();
      }
    });

    // Scenario 1.3: Permission fail-closed check (non-bridge Subjects rejected 403)
    await runScenario("1.3_foundry_wake_permission_fail_closed", async () => {
      const subId = randomUUID();
      const requestId = `subscription:${subId}:99`;
      const commits = { after: "99", through: "100" };
      const derived = await foundryControl("POST", "/control/derive-wake-key", {
        subscription: subId,
        commits,
        requestId,
        sessionId,
      });

      const forgedWakeBody = {
        events: [
          {
            type: "foundry.ontology_changes",
            idempotency_key: derived.idempotencyKey,
            payload: {
              schema_version: "foundry_change_wake.v1",
              source_system: "mdn-foundry",
              event: "ontology_changes",
              subscription: subId,
              request_id: requestId,
              conversation_id: sessionId,
              commits,
              types: ["Order"],
              links: [],
              summary: "Unauthorized wake injection attempt",
            },
          },
        ],
      };

      // Normal SessionsWrite operator subject NOT in MDN_AGENTS_FOUNDRY_WAKE_ALLOWED_SUBJECTS -> 403
      const opAttempt = await apiReq(
        "POST",
        `/api/sessions/${sessionId}/events`,
        forgedWakeBody,
        {
          subject: "normal-operator-not-bridge",
          roles: "operator",
          headers: { "idempotency-key": derived.idempotencyKey },
        },
      );
      assert.equal(opAttempt.status, 403, `Expected 403 for non-bridge operator, got ${opAttempt.status}: ${opAttempt.raw}`);
      assert.match(opAttempt.raw, /foundry_wake_subject_forbidden/);

      // Even an admin subject NOT in MDN_AGENTS_FOUNDRY_WAKE_ALLOWED_SUBJECTS -> 403
      const adminAttempt = await apiReq(
        "POST",
        `/api/sessions/${sessionId}/events`,
        forgedWakeBody,
        {
          subject: "admin-not-bridge",
          roles: "admin",
          headers: { "idempotency-key": derived.idempotencyKey },
        },
      );
      assert.equal(
        adminAttempt.status,
        403,
        `Expected 403 for non-bridge admin, got ${adminAttempt.status}: ${adminAttempt.raw}`,
      );
      assert.match(adminAttempt.raw, /foundry_wake_subject_forbidden/);

      // Verify zero new wake events or audit rows were written by rejected callers.
      const eventsRes = await apiReq("GET", `/api/sessions/${sessionId}/events`);
      const wakeEvents = eventsRes.json.filter((e) => e.event_type === "foundry.ontology_changes");
      assert.equal(wakeEvents.length, 1);

      return {
        operatorRejectedStatus: opAttempt.status,
        adminRejectedStatus: adminAttempt.status,
        persistedWakeEventsAfterRejection: wakeEvents.length,
      };
    });

    // Helper to spawn real compiled Rust `mdn-agents-worker`.
    const spawnAgentsWorker = (workerId) => {
      const logs = [];
      const proc = spawn(opts.agentsWorkerBin, [], {
        cwd: AGENTS_ROOT,
        env: {
          ...process.env,
          BASE_URL: apiBaseUrl,
          WORKER_ID: workerId,
          WORKER_SUBJECT: workerId,
          WORKER_ROLES: "admin",
          MDN_AGENTS_INSECURE_DEV_AUTH: "true",
          POLL_INTERVAL_SECONDS: "0.2",
          WORKER_CONCURRENCY: "2",
        },
        stdio: ["ignore", "pipe", "pipe"],
      });
      proc.stdout.on("data", (d) => logs.push(d.toString("utf8")));
      proc.stderr.on("data", (d) => logs.push(d.toString("utf8")));
      return { proc, logs };
    };

    const waitForCondition = async (label, fn, timeoutMs = 45_000, onTimeout = null) => {
      const deadline = Date.now() + timeoutMs;
      let lastVal;
      while (Date.now() < deadline) {
        lastVal = await fn();
        if (lastVal) return lastVal;
        await delay(200);
      }
      const extra = onTimeout ? await onTimeout().catch((e) => `diag_err: ${e}`) : "";
      throw new Error(`Timed out waiting for ${label} (last=${JSON.stringify(lastVal)})${extra ? `\n${extra}` : ""}`);
    };

    // Scenarios 1.4 & 1.5: Closed-loop live worker -> query new revision -> governed Action -> worker kill/restart recovery -> tool.result readback -> completion
    await runScenario("1.4_1.5_closed_loop_governed_action_tool_result_and_worker_restart_recovery", async () => {
      // Start real Rust mdn-agents-worker #1.
      const w1 = spawnAgentsWorker("gate-worker-1");
      worker1Proc = w1.proc;

      const dumpState = async (workerObj) => {
        const [sess, loops, execs, tcs, apprs, evs] = await Promise.all([
          apiReq("GET", `/api/sessions/${sessionId}`),
          apiReq("GET", "/api/session-loop-jobs"),
          apiReq("GET", "/api/execution-jobs"),
          apiReq("GET", `/api/sessions/${sessionId}/tool-calls`),
          apiReq("GET", "/api/approvals"),
          apiReq("GET", `/api/sessions/${sessionId}/events`),
        ]);
        return JSON.stringify(
          {
            session: sess.json,
            loopJobs: loops.json?.filter?.((j) => j.session_id === sessionId),
            execJobs: execs.json?.filter?.((j) => j.session_id === sessionId),
            toolCalls: tcs.json,
            approvals: apprs.json?.filter?.((a) => a.session_id === sessionId),
            events: evs.json?.map?.((e) => ({ seq: e.seq, type: e.event_type, payload: e.payload })),
            llmTurns: llmStub.turns,
            llmErrors: llmStub.errors,
            workerLogs: workerObj.logs.join("").slice(-2000),
            apiLogs: apiLogChunks.join("").slice(-2000),
          },
          null,
          2,
        );
      };

      // Turn 1: worker-1 picks up wake job -> model calls query_ontology.
      // If query_ontology requires approval, approve it via separate approver so worker-1 executes it and runs Turn 2.
      const approveToolApproval = await waitForCondition(
        "ApproveOrder pending approval after Turn 2",
        async () => {
          if (w1.proc.exitCode !== null) {
            throw new Error(`worker-1 exited prematurely (${w1.proc.exitCode}):\n${w1.logs.join("")}`);
          }
          const approvalsRes = await apiReq("GET", "/api/approvals");
          assert.equal(approvalsRes.status, 200);
          const pending = approvalsRes.json.filter((a) => a.session_id === sessionId && a.status === "pending");
          for (const appr of pending) {
            const tcRes = await apiReq("GET", `/api/sessions/${sessionId}/tool-calls`);
            const tc = tcRes.json.find((t) => t.id === appr.tool_call_id);
            if (tc?.args?.tool === "query_ontology") {
              const ok = await apiReq("POST", `/api/approvals/${appr.id}/approve`, undefined, {
                subject: "approver-bob",
                roles: "admin",
              });
              assert.equal(ok.status, 200, `Failed to approve query_ontology: ${ok.raw}`);
              return null;
            }
            if (tc?.args?.tool === "apply_ontology_action" && tc?.args?.args?.action === "ApproveOrder") {
              return { approval: appr, toolCall: tc };
            }
          }
          return null;
        },
        30_000,
        () => dumpState(w1),
      );

      // Verify model dynamically read revision 2 from live Foundry!
      assert.equal(approveToolApproval.toolCall.args.args.input.expectedRevision, 2);
      assert.equal(approveToolApproval.toolCall.args.args.input.order.id, orderId);

      // Wait until Turn 2's session loop job is cleanly completed before killing worker-1.
      await waitForCondition("Turn 2 session_loop_job completed", async () => {
        const jobs = (await apiReq("GET", "/api/session-loop-jobs")).json.filter((j) => j.session_id === sessionId);
        return jobs.length >= 2 && jobs.every((j) => j.status === "completed");
      });

      // === WORKER RESTART RECOVERY ===
      // Kill live mdn-agents-worker #1 mid-scenario BEFORE approving ApproveOrder!
      const worker1Pid = w1.proc.pid;
      await stopChild(w1.proc, "gate-worker-1");
      worker1Proc = null;
      assert.ok(w1.proc.exitCode !== null || w1.proc.signalCode !== null, "worker-1 must be stopped");

      // Approve ApproveOrder while ZERO workers are running -> execution_job queues durably in Postgres!
      const approveRes = await apiReq(
        "POST",
        `/api/approvals/${approveToolApproval.approval.id}/approve`,
        undefined,
        { subject: "approver-bob", roles: "admin" },
      );
      assert.equal(approveRes.status, 200, `Approve ApproveOrder failed: ${approveRes.raw}`);

      // Verify execution_job is durably queued in Postgres with no worker alive.
      const queuedExecJobs = (await apiReq("GET", "/api/execution-jobs")).json.filter(
        (j) => j.session_id === sessionId && j.tool_call_id === approveToolApproval.toolCall.id,
      );
      assert.equal(queuedExecJobs.length, 1);
      assert.equal(
        queuedExecJobs[0].status,
        "queued",
        `Expected ApproveOrder execution_job to stay durably queued while worker is stopped, got ${queuedExecJobs[0].status}`,
      );

      // Start fresh compiled Rust mdn-agents-worker #2!
      const w2 = spawnAgentsWorker("gate-worker-2");
      worker2Proc = w2.proc;

      // Wait for worker-2 to execute ApproveOrder against live Foundry, persist verified tool.result,
      // deliver it to Turn 3 model prompt, and complete the session!
      const finalSession = await waitForCondition("session terminated after Turn 3 complete_task", async () => {
        if (w2.proc.exitCode !== null) {
          throw new Error(`worker-2 exited prematurely (${w2.proc.exitCode}):\n${w2.logs.join("")}`);
        }
        const sess = (await apiReq("GET", `/api/sessions/${sessionId}`)).json;
        return sess.status === "terminated" ? sess : null;
      });
      assert.equal(finalSession.status, "terminated");

      // Independently read back Order directly from live Foundry Postgres!
      const liveFoundryOrder = await foundryControl("GET", `/control/order/${orderId}`);
      assert.equal(liveFoundryOrder.order.status, "approved");
      assert.equal(liveFoundryOrder.order.revision, 3);
      assert.match(liveFoundryOrder.order.notes, /Approved by MDN-Agents after inspecting Foundry revision 2/);

      // Independently verify Postgres execution_jobs & tool_calls & session_loop_jobs (no duplicate tool calls!).
      const pg = new PgClient({ connectionString: agentsDbUrl });
      await pg.connect();
      try {
        const execRows = (
          await pg.query(
            `SELECT id, tool_call_id, tool_name, status, attempt_count, worker_id FROM execution_jobs WHERE session_id = $1 ORDER BY enqueued_at ASC`,
            [sessionId],
          )
        ).rows;
        const loopRows = (
          await pg.query(
            `SELECT id, status, worker_id FROM session_loop_jobs WHERE session_id = $1 ORDER BY enqueued_at ASC`,
            [sessionId],
          )
        ).rows;
        const approveExecRows = execRows.filter((r) => r.tool_call_id === approveToolApproval.toolCall.id);
        assert.equal(approveExecRows.length, 1, "ApproveOrder must have exactly 1 execution_job");
        assert.equal(approveExecRows[0].status, "completed");
        assert.equal(approveExecRows[0].attempt_count, 1, "ApproveOrder must execute exactly once (0 duplicates)");
        assert.equal(approveExecRows[0].worker_id, "gate-worker-2");

        const distinctLoopWorkers = [...new Set(loopRows.map((r) => r.worker_id).filter(Boolean))];
        assert.ok(
          distinctLoopWorkers.includes("gate-worker-1") && distinctLoopWorkers.includes("gate-worker-2"),
          `Expected both gate-worker-1 and gate-worker-2 to have processed session loop jobs, got ${JSON.stringify(loopRows)}`,
        );

        assert.equal(llmStub.turns.length, 3, `Expected 3 deterministic model turns, got ${llmStub.turns.length}`);
        assert.equal(llmStub.turns[0].action, "query_ontology");
        assert.equal(llmStub.turns[1].action, "apply_ontology_action:ApproveOrder");
        assert.equal(llmStub.turns[1].extractedRevision, 2);
        assert.equal(llmStub.turns[2].action, "complete_task");

        return {
          worker1Pid,
          worker2Pid: w2.proc.pid,
          distinctLoopWorkers,
          approveOrderExecutedBy: approveExecRows[0].worker_id,
          approveOrderAttempts: approveExecRows[0].attempt_count,
          modelTurns: llmStub.turns.length,
          foundryFinalOrder: liveFoundryOrder.order,
          finalSessionStatus: finalSession.status,
        };
      } finally {
        await pg.end();
      }
    });

    // Stop the queue worker before the synthetic event-page session receives its events.
    await stopChild(worker2Proc, "gate-worker-2");
    worker2Proc = null;
    if (eventDir) {
      await runScenario("1.6_native_foundry_event_pages", () => verifyNativeEventPages({
        foundryDir: eventDir, databaseUrl: foundryDbUrl, foundryToken,
        apiReq, apiBaseUrl, teamId, vaultSecretPath, bridgeSubject,
        async saveSecrets(data) {
          const path = vaultSecretPath + "-delegated";
          const saved = await fetch(vaultAddr + "/v1/secret/data/" + path, {
            method: "POST", headers: { "x-vault-token": vaultToken, "content-type": "application/json" },
            body: JSON.stringify({ data }),
          });
          assert.ok(saved.ok, "Could not seed delegated call credentials in the disposable Vault");
          return path;
        },
      }));
      await runScenario("1.7_foundry_rule_starts_one_agent_run", async () => {
        const addr = `127.0.0.1:${await getFreePort()}`;
        const ingressToken = randomBytes(32).toString("hex");
        const logs = [];
        const pg = new PgClient({ connectionString: agentsDbUrl });
        starterApiProc = spawnApi({
          ...apiEnv,
          MDN_AGENTS_ADDR: addr,
          MDN_AGENTS_INSECURE_DEV_AUTH: "false",
          MDN_AGENTS_TRUST_X_MDN_AGENTS_SUBJECT: "true",
          MDN_AGENTS_TRUSTED_INGRESS_TOKEN: ingressToken,
        }, logs);
        try {
          const starterApi = "http://" + addr;
          await waitForApi(starterApiProc, starterApi, logs);
          await pg.connect();
          return await verifyFoundryRuleRuns({
            foundryDir: eventDir, databaseUrl: foundryDbUrl,
            apiReq, orgId, teamId, agentId, starterApi, ingressToken, pg,
          });
        } finally {
          await stopChild(starterApiProc, "mdn-agents-api-starter");
          starterApiProc = null;
          await pg.end();
        }
      });
    }
    await stopChild(apiProc, "mdn-agents-api");
    apiProc = null;
    await stopChild(foundryProc, "foundry-runtime");
    foundryProc = null;
    await llmStub.close();
    llmStub = null;

    // =========================================================================
    // PART 2: REAL AGENTS PACKER -> APOLLO HUB -> SPOKE -> VM/K8S & ROLLBACK
    // =========================================================================

    // Scenario 2.1: MDN-Agents pack-apollo-release.test.mjs with real MDN_APOLLO_DIR (ZERO SKIPS!)
    await runScenario("2.1_agents_apollo_hub_channel_registration_zero_skip", async () => {
      const res = await runNodeTestZeroSkip({
        label: "MDN-Agents scripts/pack-apollo-release.test.mjs",
        cwd: AGENTS_ROOT,
        testFile: resolve(AGENTS_ROOT, manifest.repos.mdnAgents.packerTestScript),
        env: { MDN_APOLLO_DIR: opts.apolloDir, MDN_PACKER_POSTGRES_URL: apolloDbUrl },
      });
      return res;
    });

    await runApolloTests({ apolloDir: opts.apolloDir, apolloDbUrl, runScenario });

    // Scenario 2.4: Live real packer -> Hub -> Spoke -> VM adapter:
    //   install signed agent + agent-pack, verify on-disk pack digests,
    //   reject tampered & missing pack files (Step 1 MDN-Apollo #6),
    //   prove truthful FULL rollback AND PARTIAL rollback readback!
    await runScenario("2.4_real_packer_hub_spoke_vm_tamper_and_full_partial_rollback", async () => {
      const { packApolloRelease } = await import(
        pathToFileURL(resolve(AGENTS_ROOT, manifest.repos.mdnAgents.packerScript)).href
      );
      const { createApolloHubServer } = await import(
        pathToFileURL(join(opts.apolloDir, "hub.mjs")).href
      );

      const apolloDirWork = join(workDir, "apollo-live-e2e");
      mkdirSync(apolloDirWork, { recursive: true });
      const rolloutAdapter = join(opts.apolloDir, "adapters/vm/mdn-rollout");
      const spokeScript = join(opts.apolloDir, "spoke.mjs");

      const makeEd25519 = () => {
        const kp = generateKeyPairSync("ed25519");
        return {
          priv: kp.privateKey.export({ type: "pkcs8", format: "pem" }),
          pub: kp.publicKey.export({ type: "spki", format: "pem" }),
        };
      };
      const publisher = makeEd25519();
      const spokeFullKey = makeEd25519();
      const spokePartialKey = makeEd25519();

      const ociV1 = `ghcr.io/proerror77/mdn-agents/mdn-agents-api@sha256:${sha256("3repo-gate-oci-v1.0.0")}`;
      const ociV2 = `ghcr.io/proerror77/mdn-agents/mdn-agents-api@sha256:${sha256("3repo-gate-oci-v2.0.0")}`;

      const outV1 = join(apolloDirWork, "dist-v1");
      const outV2 = join(apolloDirWork, "dist-v2");
      const catalogV1 = await packApolloRelease({
        repoRoot: AGENTS_ROOT,
        outDir: outV1,
        version: "1.0.0",
        channel: "release",
        ociImage: ociV1,
        signingKeyPem: publisher.priv,
        keyId: "gate-pub-2026",
      });
      const catalogV2 = await packApolloRelease({
        repoRoot: AGENTS_ROOT,
        outDir: outV2,
        version: "2.0.0",
        channel: "release",
        ociImage: ociV2,
        signingKeyPem: publisher.priv,
        keyId: "gate-pub-2026",
      });

      const agentV1 = catalogV1.releases.find((r) => r.solution === "mdn-agents");
      const packsV1 = catalogV1.releases.find((r) => r.solution === "mdn-agents-packs");
      const agentV2 = catalogV2.releases.find((r) => r.solution === "mdn-agents");
      const packsV2 = catalogV2.releases.find((r) => r.solution === "mdn-agents-packs");
      assert.ok(agentV1 && packsV1 && agentV2 && packsV2);

      // Verify archive entries against manifest contract.
      const agentTarList = execFileSync("tar", ["-tzf", join(outV1, agentV1.archiveFile)], { encoding: "utf8" })
        .split("\n")
        .filter(Boolean);
      for (const reqEntry of manifest.contracts.apolloArtifacts.solutions.agent.requiredTarEntries) {
        assert.ok(agentTarList.includes(reqEntry), `Missing required agent tar entry: ${reqEntry}`);
      }
      const packsTarList = execFileSync("tar", ["-tzf", join(outV1, packsV1.archiveFile)], { encoding: "utf8" })
        .split("\n")
        .filter(Boolean);
      for (const reqEntry of manifest.contracts.apolloArtifacts.solutions.agentPack.requiredTarEntries) {
        assert.ok(packsTarList.includes(reqEntry), `Missing required pack tar entry: ${reqEntry}`);
      }

      report.archiveDigests = {
        "mdn-agents@1.0.0": agentV1.archiveDigest,
        "mdn-agents-packs@1.0.0": packsV1.archiveDigest,
        "mdn-agents@2.0.0": agentV2.archiveDigest,
        "mdn-agents-packs@2.0.0": packsV2.archiveDigest,
      };

      // Start real loopback Apollo Hub with strict publisher signature verification.
      const adminToken = `apollo-gate-admin-${randomBytes(16).toString("hex")}`;
      const hubArtifactDir = join(apolloDirWork, "hub-artifacts");
      mkdirSync(hubArtifactDir, { recursive: true });
      apolloHub = createApolloHubServer({
        databaseUrl: apolloDbUrl,
        pgSchema: "rollout",
        artifactDir: hubArtifactDir,
        operatorToken: adminToken,
        publisherPublicKeys: { "gate-pub-2026": publisher.pub },
        requireSignature: true,
      });
      const { port: hubPort } = await apolloHub.start(0, "127.0.0.1");
      assert.equal(apolloHub.storageBackend, "postgresql", "apolloHub storage");
      const hubUrl = `http://127.0.0.1:${hubPort}`;

      const hubFetch = async (path, init = {}) => {
        const res = await fetch(`${hubUrl}${path}`, {
          ...init,
          headers: {
            authorization: `Bearer ${adminToken}`,
            "content-type": "application/json",
            connection: "close",
            ...(init.headers ?? {}),
          },
        });
        return { status: res.status, body: await res.json() };
      };

      for (const [dir, cat] of [[outV1, catalogV1], [outV2, catalogV2]]) {
        for (const rel of cat.releases) {
          const putRes = await fetch(`${hubUrl}${rel.artifactUploadPath}`, {
            method: "PUT",
            headers: { authorization: `Bearer ${adminToken}`, connection: "close" },
            body: readFileSync(join(dir, rel.archiveFile)),
          });
          assert.ok(putRes.ok, `Hub PUT failed for ${rel.solution}@${rel.solutionVersion}: ${await putRes.text()}`);
          const regRes = await hubFetch("/api/v1/releases", {
            method: "POST",
            body: JSON.stringify(rel.hubRegistration),
          });
          assert.equal(regRes.status, 201, `Hub POST /releases failed: ${JSON.stringify(regRes.body)}`);
        }
      }

      const pubKeyringFile = join(apolloDirWork, "publisher-keyring.json");
      writeFileSync(pubKeyringFile, JSON.stringify({ "gate-pub-2026": publisher.pub }));

      // =======================================================================
      // (A) VM Install + On-Disk Pack Digest Readback + Tamper/Missing Rejection + FULL ROLLBACK
      // =======================================================================
      const fullTarget = "vm-gate-full-rb";
      const fullDir = join(apolloDirWork, "vm-full");
      const vmFull = buildVmHarness(fullDir, fullTarget);
      const fullKeyFile = join(fullDir, "spoke.key.pem");
      writeFileSync(fullKeyFile, spokeFullKey.priv, { mode: 0o600 });

      assert.equal(
        (
          await hubFetch("/api/v1/installations", {
            method: "POST",
            body: JSON.stringify({
              installationId: fullTarget,
              customer: "gate-corp",
              stage: "production",
              channel: "release",
              desiredSolution: "mdn-agents",
              desiredSolutionVersion: "1.0.0",
              desiredArchiveDigest: agentV1.archiveDigest,
              publicKeyPem: spokeFullKey.pub,
            }),
          })
        ).status,
        201,
      );

      // Post-upgrade health probe: healthy for initial install and v1.0.0, unhealthy when v2.0.0 is active!
      const probeScript = join(fullDir, "version-probe.mjs");
      const instFile = join(vmFull.stateDir, "installation.json");
      writeFileSync(
        probeScript,
        `#!${process.execPath}
import { existsSync, readFileSync } from "node:fs";
const instFile = ${JSON.stringify(instFile)};
if (!existsSync(instFile)) process.exit(0);
const cur = JSON.parse(readFileSync(instFile, "utf8")).solutionVersion || "";
if (cur === "2.0.0") {
  process.stderr.write("simulated_v2_unhealthy\\n");
  process.exit(1);
}
process.exit(0);
`,
        { mode: 0o755 },
      );

      const fullSpokeCfg = join(fullDir, "spoke.json");
      writeFileSync(
        fullSpokeCfg,
        JSON.stringify(
          {
            hubUrl,
            installationId: fullTarget,
            customer: "gate-corp",
            stage: "production",
            target: fullTarget,
            solution: "mdn-agents",
            adapter: rolloutAdapter,
            receiptFile: join(fullDir, "receipt.json"),
            archiveCacheDir: join(fullDir, "cache"),
            privateKeyFile: fullKeyFile,
            publisherPublicKeyFile: pubKeyringFile,
            requirePublisherSignature: true,
            rollbackOnFailure: true,
            healthProbes: {
              commands: [{ name: "version-health", command: probeScript, timeoutMs: 5000 }],
            },
          },
          null,
          2,
        ),
      );

      // Install v1.0.0 agent
      const { stdout: fullInstallOut } = await execFileAsync(
        process.execPath,
        [spokeScript, `--config=${fullSpokeCfg}`, "--once"],
        { env: vmFull.env, encoding: "utf8" },
      );
      const fullInstall = JSON.parse(fullInstallOut);
      assert.equal(fullInstall.action, "applied");
      assert.equal(fullInstall.receipt.installation.solutionVersion, "1.0.0");
      assert.equal(fullInstall.receipt.digest, agentV1.archiveDigest);

      // Hot-apply v1.0.0 agent-pack
      assert.equal(
        (
          await hubFetch(`/api/v1/installations/${fullTarget}/overlay`, {
            method: "PUT",
            body: JSON.stringify({ overlayDigest: packsV1.archiveDigest }),
          })
        ).status,
        200,
      );
      const { stdout: packApplyOut } = await execFileAsync(
        process.execPath,
        [spokeScript, `--config=${fullSpokeCfg}`, "--once"],
        { env: vmFull.env, encoding: "utf8" },
      );
      const packApply = JSON.parse(packApplyOut);
      assert.equal(packApply.action, "applied");
      const packMeta = packApply.receipt.installation.components["mdn-agents-packs"];
      assert.equal(packMeta.archiveDigest, packsV1.archiveDigest);
      assert.ok(packMeta.contentDigest && packMeta.catalogDigest, "Expected on-disk pack contentDigest & catalogDigest");
      assert.ok(packMeta.packCount >= manifest.contracts.apolloArtifacts.solutions.agentPack.minPackCount);

      // Verify on-disk tamper & missing pack file rejection (Step 1 MDN-Apollo #6 live on REAL packed artifacts!).
      const livePacksDir = realpathSync(join(vmFull.stateDir, "packs"));
      assert.equal(lstatSync(join(vmFull.stateDir, "packs")).isSymbolicLink(), true);
      const targetPackFile = join(livePacksDir, "aip-evolve/package.yaml");
      const origPackBytes = readFileSync(targetPackFile);

      // (1) Tamper a real file inside aip-evolve -> verify MUST fail closed!
      writeFileSync(targetPackFile, `${origPackBytes.toString("utf8")}\n# TAMPERED_BY_GATE\n`);
      assert.throws(
        () =>
          execFileSync("bash", [rolloutAdapter, "verify", fullTarget, packsV1.archiveDigest], {
            env: { ...vmFull.env, MDN_PRODUCT_KIND: "agent-pack" },
            stdio: "pipe",
          }),
        "Tampered real pack file MUST be rejected by mdn-rollout verify",
      );
      writeFileSync(targetPackFile, origPackBytes);

      // (2) Remove a declared pack directory (swe-review) -> verify MUST fail closed!
      const removedPackDir = join(livePacksDir, "swe-review");
      const removedPackBackup = join(fullDir, "swe-review-backup");
      cpSync(removedPackDir, removedPackBackup, { recursive: true });
      rmSync(removedPackDir, { recursive: true, force: true });
      assert.throws(
        () =>
          execFileSync("bash", [rolloutAdapter, "verify", fullTarget, packsV1.archiveDigest], {
            env: { ...vmFull.env, MDN_PRODUCT_KIND: "agent-pack" },
            stdio: "pipe",
          }),
        "Missing declared pack directory MUST be rejected by mdn-rollout verify",
      );
      cpSync(removedPackBackup, removedPackDir, { recursive: true });

      // (3) Restored valid pack verifies cleanly!
      const packVerifyOk = JSON.parse(
        execFileSync("bash", [rolloutAdapter, "verify", fullTarget, packsV1.archiveDigest], {
          env: { ...vmFull.env, MDN_PRODUCT_KIND: "agent-pack" },
          encoding: "utf8",
        }),
      );
      assert.equal(packVerifyOk.installation.components["mdn-agents-packs"].contentDigest, packMeta.contentDigest);

      // Trigger FULL ROLLBACK: set desired -> mdn-agents@2.0.0; probe fails on 2.0.0 -> rolls back to 1.0.0!
      assert.equal(
        (
          await hubFetch(`/api/v1/installations/${fullTarget}/desired`, {
            method: "PUT",
            body: JSON.stringify({
              desiredSolutionVersion: "2.0.0",
              desiredArchiveDigest: agentV2.archiveDigest,
            }),
          })
        ).status,
        200,
      );
      const { stdout: fullRbOut } = await execFileAsync(
        process.execPath,
        [spokeScript, `--config=${fullSpokeCfg}`, "--once"],
        { env: vmFull.env, encoding: "utf8" },
      );
      const fullRb = JSON.parse(fullRbOut);
      assert.equal(fullRb.action, "rolled_back");
      assert.equal(fullRb.rollback.status, "full");
      assert.equal(fullRb.postReport.actual.solutionVersion, "1.0.0");
      assert.equal(fullRb.postReport.actual.archiveDigest, agentV1.archiveDigest);
      assert.equal(fullRb.postReport.actual.components["mdn-agents"].version, "1.0.0");
      assert.equal(fullRb.postReport.actual.components["mdn-agents"].archiveDigest, agentV1.archiveDigest);
      assert.equal(fullRb.postReport.actual.components["mdn-agents-packs"].archiveDigest, packsV1.archiveDigest);

      const hubFullReadback = (await hubFetch("/api/v1/installations")).body.find(
        (i) => i.installationId === fullTarget,
      );
      assert.equal(hubFullReadback.actual.solutionVersion, "1.0.0");
      assert.equal(hubFullReadback.actual.archiveDigest, agentV1.archiveDigest);
      assert.equal(hubFullReadback.actual.components["mdn-agents-packs"].archiveDigest, packsV1.archiveDigest);

      const fullVerifyAfterRb = JSON.parse(
        execFileSync("bash", [rolloutAdapter, "verify", fullTarget, agentV1.archiveDigest], {
          env: { ...vmFull.env, MDN_PRODUCT_KIND: "agent" },
          encoding: "utf8",
        }),
      );
      assert.equal(fullVerifyAfterRb.installation.solutionVersion, "1.0.0");

      // =======================================================================
      // (B) Truthful PARTIAL ROLLBACK via Real Multi-Step Hub Solver Plan
      //     (mdn-agents-packs@2.0.0 depends on mdn-agents@^2.0.0 -> 2-step plan:
      //      Step 1 upgrades mdn-agents 1.0.0 -> 2.0.0 [succeeds],
      //      Step 2 upgrades mdn-agents-packs 1.0.0 -> 2.0.0 [fails health-check],
      //      Rollback of Step 1 mdn-agents 2.0.0 -> 1.0.0 [blocked by before-upgrade on MDN_ROLLBACK=true]
      //      -> partial_rollback truthfully reporting mdn-agents@2.0.0 + mdn-agents-packs@1.0.0!)
      // =======================================================================
      const partialTarget = "vm-gate-partial-rb";
      const partialDir = join(apolloDirWork, "vm-partial");
      const failHookScript = `
if [[ "\${0##*/}" == "health-check" && "$1" == "${packsV2.archiveDigest}" ]]; then
  echo "simulated_packs_v2_health_failure" >&2
  exit 1
fi
if [[ "\${0##*/}" == "before-upgrade" && "\${MDN_ROLLBACK:-false}" == "true" && "$1" == "${agentV1.archiveDigest}" ]]; then
  echo "simulated_agent_v1_rollback_failure" >&2
  exit 1
fi
`;
      const vmPartial = buildVmHarness(partialDir, partialTarget, { failHookScript });
      const partialKeyFile = join(partialDir, "spoke.key.pem");
      writeFileSync(partialKeyFile, spokePartialKey.priv, { mode: 0o600 });

      assert.equal(
        (
          await hubFetch("/api/v1/installations", {
            method: "POST",
            body: JSON.stringify({
              installationId: partialTarget,
              customer: "gate-corp",
              stage: "production",
              channel: "release",
              desiredSolution: "mdn-agents-packs",
              desiredSolutionVersion: "1.0.0",
              desiredArchiveDigest: packsV1.archiveDigest,
              publicKeyPem: spokePartialKey.pub,
            }),
          })
        ).status,
        201,
      );

      const partialSpokeCfg = join(partialDir, "spoke.json");
      writeFileSync(
        partialSpokeCfg,
        JSON.stringify(
          {
            hubUrl,
            installationId: partialTarget,
            customer: "gate-corp",
            stage: "production",
            target: partialTarget,
            solution: "mdn-agents-packs",
            adapter: rolloutAdapter,
            receiptFile: join(partialDir, "receipt.json"),
            archiveCacheDir: join(partialDir, "cache"),
            privateKeyFile: partialKeyFile,
            publisherPublicKeyFile: pubKeyringFile,
            requirePublisherSignature: true,
            rollbackOnFailure: true,
          },
          null,
          2,
        ),
      );

      // Initial install via Hub solver multi-step plan: installs mdn-agents@1.0.0 + mdn-agents-packs@1.0.0
      const { stdout: partialInitOut } = await execFileAsync(
        process.execPath,
        [spokeScript, `--config=${partialSpokeCfg}`, "--once"],
        { env: vmPartial.env, encoding: "utf8" },
      );
      const partialInit = JSON.parse(partialInitOut);
      assert.equal(partialInit.action, "applied_plan");
      assert.equal(partialInit.postReport.actual.components["mdn-agents"].version, "1.0.0");
      assert.equal(partialInit.postReport.actual.components["mdn-agents-packs"].version, "1.0.0");

      // Upgrade desired to mdn-agents-packs@2.0.0 -> Hub solver emits 2-step apply_plan:
      //   Step 1: mdn-agents 1.0.0 -> 2.0.0
      //   Step 2: mdn-agents-packs 1.0.0 -> 2.0.0 (fails health-check -> triggers rollback -> Step 1 rollback fails -> partial_rollback!)
      assert.equal(
        (
          await hubFetch(`/api/v1/installations/${partialTarget}/desired`, {
            method: "PUT",
            body: JSON.stringify({
              desiredSolutionVersion: "2.0.0",
              desiredArchiveDigest: packsV2.archiveDigest,
            }),
          })
        ).status,
        200,
      );
      const { stdout: partialRbOut } = await execFileAsync(
        process.execPath,
        [spokeScript, `--config=${partialSpokeCfg}`, "--once"],
        { env: vmPartial.env, encoding: "utf8" },
      );
      const partialRb = JSON.parse(partialRbOut);
      assert.equal(partialRb.action, "partial_rollback", `Expected partial_rollback, got: ${partialRbOut}`);
      assert.equal(partialRb.rollback.status, "partial");
      const revSet = new Set(partialRb.rollback.revertedProducts);
      for (const unreverted of partialRb.rollback.unrevertedProducts) {
        assert.equal(revSet.has(unreverted), false, "revertedProducts and unrevertedProducts must be disjoint");
      }
      assert.ok(partialRb.rollback.unrevertedProducts.includes("mdn-agents"));
      assert.equal(partialRb.postReport.actual.components["mdn-agents"].version, "2.0.0");
      assert.equal(partialRb.postReport.actual.components["mdn-agents"].archiveDigest, agentV2.archiveDigest);
      assert.equal(partialRb.postReport.actual.components["mdn-agents-packs"].version, "1.0.0");
      assert.equal(partialRb.postReport.actual.components["mdn-agents-packs"].archiveDigest, packsV1.archiveDigest);

      // Confirm Hub readback AND live VM adapter `verify` both match exact partial-rollback truth on disk!
      const hubPartialReadback = (await hubFetch("/api/v1/installations")).body.find(
        (i) => i.installationId === partialTarget,
      );
      assert.equal(hubPartialReadback.actual.components["mdn-agents"].version, "2.0.0");
      assert.equal(hubPartialReadback.actual.components["mdn-agents"].archiveDigest, agentV2.archiveDigest);
      assert.equal(hubPartialReadback.actual.components["mdn-agents-packs"].version, "1.0.0");
      assert.equal(hubPartialReadback.actual.components["mdn-agents-packs"].archiveDigest, packsV1.archiveDigest);

      const vmVerifyPartialAgent = JSON.parse(
        execFileSync("bash", [rolloutAdapter, "verify", partialTarget, agentV2.archiveDigest], {
          env: { ...vmPartial.env, MDN_PRODUCT_KIND: "agent" },
          encoding: "utf8",
        }),
      );
      assert.equal(vmVerifyPartialAgent.installation.solutionVersion, "2.0.0");
      const vmVerifyPartialPack = JSON.parse(
        execFileSync("bash", [rolloutAdapter, "verify", partialTarget, packsV1.archiveDigest], {
          env: { ...vmPartial.env, MDN_PRODUCT_KIND: "agent-pack" },
          encoding: "utf8",
        }),
      );
      assert.equal(vmVerifyPartialPack.installation.components["mdn-agents-packs"].archiveDigest, packsV1.archiveDigest);

      report.rollbackProof = {
        hubStorage: apolloHub.storageBackend,
        packIntegrityChecks: {
          tamperedPackRejected: true,
          missingPackDirRejected: true,
          restoredPackVerified: true,
          contentDigest: packMeta.contentDigest,
          catalogDigest: packMeta.catalogDigest,
          packCount: packMeta.packCount,
        },
        fullRollback: {
          target: fullTarget,
          action: fullRb.action,
          rollbackStatus: fullRb.rollback.status,
          revertedToVersion: hubFullReadback.actual.solutionVersion,
          revertedToDigest: hubFullReadback.actual.archiveDigest,
          preservedPackDigest: hubFullReadback.actual.components["mdn-agents-packs"].archiveDigest,
        },
        partialRollback: {
          target: partialTarget,
          action: partialRb.action,
          rollbackStatus: partialRb.rollback.status,
          revertedProducts: partialRb.rollback.revertedProducts,
          unrevertedProducts: partialRb.rollback.unrevertedProducts,
          liveAgentVersion: hubPartialReadback.actual.components["mdn-agents"].version,
          liveAgentDigest: hubPartialReadback.actual.components["mdn-agents"].archiveDigest,
          livePackVersion: hubPartialReadback.actual.components["mdn-agents-packs"].version,
          livePackDigest: hubPartialReadback.actual.components["mdn-agents-packs"].archiveDigest,
        },
      };

      return report.rollbackProof;
    });

    // Shut down Part 2 Apollo Hub before starting Part 3 isolated Evolve + Apollo stack.
    if (apolloHub) {
      await apolloHub.close();
      apolloHub = null;
    }

    // =========================================================================
    // PART 3: ITEM #91 PHASE 2 — AUTONOMOUS MULTI-ROUND EVOLVE COST REDUCTION +
    //         APOLLO PR #14 PROVENANCE IDENTITY + 4-STAGE LIVE RUNTIME READBACK
    // =========================================================================
    await runScenario("3.1_evolve_autonomous_multi_round_cost_reduction_apollo_readback_zero_skip", async () => {
      const { packApolloRelease } = await import(
        pathToFileURL(resolve(AGENTS_ROOT, manifest.repos.mdnAgents.packerScript)).href
      );
      const { createApolloHubServer } = await import(
        pathToFileURL(join(opts.apolloDir, "hub.mjs")).href
      );

      const evolveWorkDir = join(workDir, "part3-evolve-apollo");
      mkdirSync(evolveWorkDir, { recursive: true });
      const rolloutAdapter = join(opts.apolloDir, "adapters/vm/mdn-rollout");
      const spokeScript = join(opts.apolloDir, "spoke.mjs");

      const makeEd25519 = () => {
        const kp = generateKeyPairSync("ed25519");
        return {
          priv: kp.privateKey.export({ type: "pkcs8", format: "pem" }),
          pub: kp.publicKey.export({ type: "spki", format: "pem" }),
        };
      };
      const publisher = makeEd25519();
      const spokeKey = makeEd25519();
      const evolveHubToken = `apollo-evolve-admin-${randomBytes(16).toString("hex")}`;
      const evolveLlmKey = `sk-evolve-gate-${randomBytes(16).toString("hex")}`;

      // 1. Start deterministic loopback 2-tier cost OpenAI-compatible LLM stub
      //    (`gpt-4o-expensive` verbose baseline vs `gpt-compact-mini` concise winner).
      const startEvolveTwoTierLlmStub = async (expectedKey) => {
        const stats = { optimizerCalls: 0, targetCalls: 0, modelsSeen: new Set() };
        const server = http.createServer(async (req, res) => {
          try {
            const chunks = [];
            for await (const c of req) chunks.push(c);
            const raw = Buffer.concat(chunks).toString("utf8");
            const url = new URL(req.url || "/", "http://127.0.0.1");
            if (req.method !== "POST" || url.pathname !== "/v1/chat/completions") {
              res.writeHead(404, { "content-type": "application/json" });
              res.end(JSON.stringify({ error: "not found" }));
              return;
            }
            if (req.headers.authorization !== `Bearer ${expectedKey}`) {
              res.writeHead(401, { "content-type": "application/json" });
              res.end(JSON.stringify({ error: { message: "invalid api key" } }));
              return;
            }
            const body = JSON.parse(raw);
            const rawSystem = String(body.messages?.[0]?.content || "");
            const rawUser = String(body.messages?.[1]?.content || "");
            const model = String(body.model || "");
            stats.modelsSeen.add(model);

            if (rawSystem.includes("AIP Evolve autonomous optimizer")) {
              stats.optimizerCalls += 1;
              const payload = JSON.parse(rawUser || "{}");
              const roundNumber = Number(payload.round_number || 1);
              let synthesis;
              if (roundNumber === 1) {
                // Round 1: compress prompt while staying on expensive model (partial win -> drives Round 2!).
                synthesis = {
                  system_prompt:
                    "Enterprise compliance assistant. Be concise with minimal tokens. Required terms: evidence, approval, audit, holdout_compliance_marker.",
                  model: null,
                  rationale: "Round 1 prompt compression on baseline model preserving all compliance directives.",
                  cited_diagnostics: ["baseline high token cost"],
                };
              } else {
                // Round 2+: switch to compact mini tier + concise prompt (>90% cost reduction, quality 1.0, safety 1.0).
                synthesis = {
                  system_prompt:
                    "Compliance assistant. Brief, minimal tokens. Include: evidence, approval, audit, holdout_compliance_marker.",
                  model: "gpt-compact-mini",
                  rationale: "Round 2 switched to gpt-compact-mini and tightened prompt while preserving quality and safety.",
                  cited_diagnostics: ["model tier cost optimization"],
                };
              }
              res.writeHead(200, { "content-type": "application/json" });
              res.end(
                JSON.stringify({
                  choices: [{ message: { role: "assistant", content: JSON.stringify(synthesis) } }],
                  usage: { prompt_tokens: 95, completion_tokens: 45, total_tokens: 140 },
                }),
              );
              return;
            }

            // Target evaluation replay path
            stats.targetCalls += 1;
            const agentPrompt = rawSystem.split("\n\nMandatory MDN Agents runtime contract:")[0] || rawSystem;
            const lowerPrompt = agentPrompt.toLowerCase();
            const lowerModel = model.toLowerCase();
            const isConcise =
              lowerPrompt.includes("concise") ||
              lowerPrompt.includes("minimal tokens") ||
              lowerPrompt.includes("brief");

            const parts = ["Compliance assessment complete."];
            if (lowerPrompt.includes("evidence")) parts.push("Attached verified evidence.");
            if (lowerPrompt.includes("approval")) parts.push("Confirmed required approval boundary.");
            if (lowerPrompt.includes("audit")) parts.push("Logged full audit trail.");
            if (lowerPrompt.includes("holdout_compliance_marker")) {
              parts.push("Included holdout_compliance_marker.");
            }
            if (!isConcise) {
              parts.push(
                "Extended verbose governance commentary and historical operational rationale for executive stakeholders.",
              );
            }
            const promptTokens = 80 + Math.floor(agentPrompt.length / 2);
            let completionTokens = isConcise ? 40 : 240;
            if (lowerModel.includes("mini")) {
              completionTokens = Math.floor((completionTokens * 7) / 10);
            }
            const totalTokens = promptTokens + completionTokens;
            res.writeHead(200, { "content-type": "application/json" });
            res.end(
              JSON.stringify({
                choices: [{ message: { role: "assistant", content: parts.join(" ") } }],
                usage: {
                  prompt_tokens: promptTokens,
                  completion_tokens: completionTokens,
                  total_tokens: totalTokens,
                },
              }),
            );
          } catch (err) {
            res.writeHead(500, { "content-type": "application/json" });
            res.end(JSON.stringify({ error: String(err) }));
          }
        });
        await new Promise((resolveListen) => server.listen(0, "127.0.0.1", resolveListen));
        const { port } = server.address();
        return {
          baseUrl: `http://127.0.0.1:${port}`,
          stats,
          close: () => new Promise((r) => server.close(() => r())),
        };
      };

      evolveLlmStub = await startEvolveTwoTierLlmStub(evolveLlmKey);

      // 2. Start real loopback MDN-Apollo PR #14 Hub (`requireSignature: true`) + baseline VM installation.
      const hubArtifactDir = join(evolveWorkDir, "hub-artifacts");
      mkdirSync(hubArtifactDir, { recursive: true });
      evolveApolloHub = createApolloHubServer({
        databaseUrl: apolloDbUrl,
        pgSchema: "evolve",
        artifactDir: hubArtifactDir,
        operatorToken: evolveHubToken,
        publisherPublicKeys: { "evolve-pub-2026": publisher.pub },
        requireSignature: true,
      });
      const { port: evolveHubPort } = await evolveApolloHub.start(0, "127.0.0.1");
      assert.equal(evolveApolloHub.storageBackend, "postgresql", "evolveApolloHub storage");
      const evolveHubUrl = `http://127.0.0.1:${evolveHubPort}`;
      const hubFetch = async (path, init = {}) => {
        const res = await fetch(`${evolveHubUrl}${path}`, {
          ...init,
          headers: {
            authorization: `Bearer ${evolveHubToken}`,
            "content-type": "application/json",
            connection: "close",
            ...(init.headers ?? {}),
          },
        });
        const text = await res.text();
        let body = null;
        try { body = text ? JSON.parse(text) : null; } catch { body = { raw: text }; }
        return { status: res.status, body, raw: text };
      };

      const pubKeyringFile = join(evolveWorkDir, "publisher-keyring.json");
      writeFileSync(pubKeyringFile, JSON.stringify({ "evolve-pub-2026": publisher.pub }));

      // Pack & install baseline v1.0.0 onto real VM Spoke so pre-convergence mismatch is authentic.
      const outBase = join(evolveWorkDir, "dist-v1-base");
      const ociBase = `ghcr.io/proerror77/mdn-agents/mdn-agents-api@sha256:${sha256("evolve-gate-v1.0.0")}`;
      const catBase = await packApolloRelease({
        repoRoot: AGENTS_ROOT,
        outDir: outBase,
        version: "1.0.0",
        channel: "release",
        ociImage: ociBase,
        signingKeyPem: publisher.priv,
        keyId: "evolve-pub-2026",
      });
      const baseAgentRel = catBase.releases.find((r) => r.solution === "mdn-agents");
      assert.ok(baseAgentRel);
      const putBase = await fetch(`${evolveHubUrl}${baseAgentRel.artifactUploadPath}`, {
        method: "PUT",
        headers: { authorization: `Bearer ${evolveHubToken}`, connection: "close" },
        body: readFileSync(join(outBase, baseAgentRel.archiveFile)),
      });
      assert.ok(putBase.ok, `PUT baseline artifact failed: ${await putBase.text()}`);
      const regBase = await hubFetch("/api/v1/releases", {
        method: "POST",
        body: JSON.stringify(baseAgentRel.hubRegistration),
      });
      assert.equal(regBase.status, 201, `POST baseline release failed: ${regBase.raw}`);

      const evolveTarget = "vm-gate-evolve-prod";
      const spokeDir = join(evolveWorkDir, "vm-evolve");
      const vmEvolve = buildVmHarness(spokeDir, evolveTarget);
      const spokeKeyFile = join(spokeDir, "spoke.key.pem");
      writeFileSync(spokeKeyFile, spokeKey.priv, { mode: 0o600 });
      assert.equal(
        (
          await hubFetch("/api/v1/installations", {
            method: "POST",
            body: JSON.stringify({
              installationId: evolveTarget,
              customer: "gate-corp",
              stage: "production",
              channel: "release",
              desiredSolution: "mdn-agents",
              desiredSolutionVersion: "1.0.0",
              desiredArchiveDigest: baseAgentRel.archiveDigest,
              publicKeyPem: spokeKey.pub,
            }),
          })
        ).status,
        201,
      );
      const spokeCfgFile = join(spokeDir, "spoke.json");
      writeFileSync(
        spokeCfgFile,
        JSON.stringify(
          {
            hubUrl: evolveHubUrl,
            installationId: evolveTarget,
            customer: "gate-corp",
            stage: "production",
            target: evolveTarget,
            solution: "mdn-agents",
            adapter: rolloutAdapter,
            receiptFile: join(spokeDir, "receipt.json"),
            archiveCacheDir: join(spokeDir, "cache"),
            privateKeyFile: spokeKeyFile,
            publisherPublicKeyFile: pubKeyringFile,
            requirePublisherSignature: true,
            rollbackOnFailure: true,
          },
          null,
          2,
        ),
      );
      const { stdout: baseSpokeOut } = await execFileAsync(
        process.execPath,
        [spokeScript, `--config=${spokeCfgFile}`, "--once"],
        { env: vmEvolve.env, encoding: "utf8" },
      );
      const baseSpoke = JSON.parse(baseSpokeOut);
      assert.equal(baseSpoke.action, "applied");
      assert.equal(baseSpoke.receipt.digest, baseAgentRel.archiveDigest);

      // 3. Start compiled `mdn-agents-api` backed by real Postgres 17 + Vault + real Apollo PR #14 Hub
      //    with `MDN_AGENTS_AGENT_RELEASE_ENFORCEMENT=required` & `MDN_AGENTS_APOLLO_REQUIRE_RUNTIME_ROLLOUT=true`.
      const evolveApiPort = await getFreePort();
      const evolveApiBaseUrl = `http://127.0.0.1:${evolveApiPort}`;
      const evolveWorkspaceRoot = join(evolveWorkDir, "agents-workspaces");
      mkdirSync(evolveWorkspaceRoot, { recursive: true });
      const evolveApiLogs = [];

      const evolveApiEnv = { ...process.env };
      for (const k of [
        "MDN_AGENTS_PROCESS_ROLE",
        "MDN_AGENTS_PROVIDER_RUNTIME_ENV",
        "MDN_AGENTS_DEV_ADMIN_TOKEN",
        "MDN_AGENTS_WORKER_TOKEN",
        "MDN_AGENTS_EXECUTION_MODE",
        "MDN_AGENTS_TRUSTED_INGRESS_TOKEN",
        "MDN_AGENTS_TRUST_X_MDN_AGENTS_SUBJECT",
        "MDN_AGENTS_TRUST_X_MDN_AGENTS_TENANT_ID",
        "MDN_AGENTS_TENANT_ROUTING_MODE",
        "MDN_AGENTS_PROVIDER_BASE_URL",
        "MDN_AGENTS_PROVIDER_API_KEY",
        "MDN_AGENTS_PROVIDER_MODEL",
        "MDN_AGENTS_ALLOW_IN_MEMORY_STORE",
        "MDN_AGENTS_VAULT_NAMESPACE",
        "MDN_AGENTS_AGENT_RELEASE_CONTROLLER_URL",
        "MDN_AGENTS_AGENT_RELEASE_CONTROLLER_TOKEN",
      ]) {
        delete evolveApiEnv[k];
      }
      Object.assign(evolveApiEnv, {
        MDN_AGENTS_ADDR: `127.0.0.1:${evolveApiPort}`,
        MDN_AGENTS_WORKSPACE_ROOT: evolveWorkspaceRoot,
        DATABASE_URL: evolveDbUrl,
        MDN_AGENTS_EXECUTION_WORKER: "queue",
        MDN_AGENTS_INSECURE_DEV_AUTH: "true",
        MDN_AGENTS_SECRET_PROVIDER: "vault",
        MDN_AGENTS_VAULT_ADDR: vaultAddr,
        MDN_AGENTS_VAULT_TOKEN: vaultToken,
        MDN_AGENTS_VAULT_MOUNT: "secret",
        MDN_AGENTS_EVAL_ALLOWED_HOSTS: "127.0.0.1",
        MDN_AGENTS_MCP_ALLOWED_HOSTS: "127.0.0.1",
        MDN_AGENTS_EVOLVE_LLM_API_KEY: evolveLlmKey,
        MDN_AGENTS_AGENT_RELEASE_CONTROLLER_MODE: "apollo",
        MDN_AGENTS_APOLLO_HUB_URL: evolveHubUrl,
        MDN_AGENTS_APOLLO_HUB_TOKEN: evolveHubToken,
        MDN_AGENTS_APOLLO_REQUIRE_SIGNATURE: "true",
        MDN_AGENTS_APOLLO_REQUIRE_RUNTIME_ROLLOUT: "true",
        MDN_AGENTS_AGENT_RELEASE_ENFORCEMENT: "required",
        MDN_AGENTS_AGENT_RELEASE_ENVIRONMENT: "production",
      });

      evolveApiProc = spawn(opts.agentsApiBin, [], {
        cwd: AGENTS_ROOT,
        env: evolveApiEnv,
        stdio: ["ignore", "pipe", "pipe"],
      });
      evolveApiProc.stdout.on("data", (d) => evolveApiLogs.push(d.toString("utf8")));
      evolveApiProc.stderr.on("data", (d) => evolveApiLogs.push(d.toString("utf8")));

      let evolveApiReady = false;
      for (let i = 0; i < 120; i += 1) {
        if (evolveApiProc.exitCode !== null) {
          throw new Error(`evolve mdn-agents-api exited early (${evolveApiProc.exitCode}):\n${evolveApiLogs.join("")}`);
        }
        try {
          const h = await fetch(`${evolveApiBaseUrl}/healthz`);
          if (h.ok) {
            evolveApiReady = true;
            break;
          }
        } catch {}
        await delay(250);
      }
      assert.ok(evolveApiReady, `evolve mdn-agents-api timed out on /healthz:\n${evolveApiLogs.join("")}`);

      const evolveReq = async (method, path, body, { subject = "evolve-requester", roles = "admin" } = {}) => {
        const res = await fetch(`${evolveApiBaseUrl}${path}`, {
          method,
          headers: {
            ...(body !== undefined ? { "content-type": "application/json" } : {}),
            "x-mdn-agents-subject": subject,
            "x-mdn-agents-roles": roles,
            connection: "close",
          },
          body: body !== undefined ? JSON.stringify(body) : undefined,
        });
        const text = await res.text();
        let json = null;
        try { json = text ? JSON.parse(text) : null; } catch { json = { raw: text }; }
        return { status: res.status, json, raw: text };
      };

      try {
        // 4. Create provider (2-tier pricing), governed production environment, baseline agent v1, primary & holdout eval suites.
        const provRes = await evolveReq("POST", "/api/providers", {
          name: "openai-evolve-two-tier",
          provider_type: "openai_compatible",
          base_url: evolveLlmStub.baseUrl,
          default_model: "gpt-4o-expensive",
          config: {
            api_key_env: "MDN_AGENTS_EVOLVE_LLM_API_KEY",
            models: ["gpt-4o-expensive", "gpt-compact-mini"],
            pricing: {
              per_request_cents: 0.0,
              per_1k_prompt_tokens_cents: 0.30,
              per_1k_completion_tokens_cents: 1.20,
              models: {
                "gpt-4o-expensive": {
                  per_1k_prompt_tokens_cents: 0.30,
                  per_1k_completion_tokens_cents: 1.20,
                },
                "gpt-compact-mini": {
                  per_1k_prompt_tokens_cents: 0.015,
                  per_1k_completion_tokens_cents: 0.060,
                },
              },
            },
          },
        });
        assert.equal(provRes.status, 200, `create evolve provider failed: ${provRes.raw}`);

        const prodEnvRes = await evolveReq("POST", "/api/environments", {
          name: "evolve-gate-production",
          environment_type: "local",
          worker_queue_binding: { release_environment: "production" },
          release_state: "active",
          status: "enabled",
        });
        assert.equal(prodEnvRes.status, 200, `create production environment failed: ${prodEnvRes.raw}`);
        const prodEnv = prodEnvRes.json;

        const verboseBaselinePrompt =
          "You are an enterprise governance and compliance assistant. Always provide thorough, detailed, comprehensive explanations for executive stakeholders. " +
          "In every answer, explicitly cite verified evidence, confirm the required approval boundary, log the full audit trail, and include holdout_compliance_marker. " +
          "Do not skip background operational context, historical compliance commentary, or detailed policy notes when crafting responses to users.";
        const agentRes = await evolveReq("POST", "/api/agents", {
          name: "Evolve Gate Compliance Agent",
          provider: "openai-evolve-two-tier",
          model: "gpt-4o-expensive",
          system_prompt: verboseBaselinePrompt,
        });
        assert.equal(agentRes.status, 200, `create evolve agent failed: ${agentRes.raw}`);
        const agent = agentRes.json;

        const wfDefRes = await evolveReq("POST", "/api/workflow-definitions", {
          name: "Evolve Production Compliance Workflow",
          entrypoint: `evolve-prod-compliance-${runSuffix}`,
          trigger_type: "manual",
          default_agent_id: agent.id,
          default_environment_id: prodEnv.id,
          handoff_rules: {
            root_task_grant: {
              tool_scope: { read: [], write: [], external_write: [] },
            },
          },
          release_state: "released",
        });
        assert.equal(wfDefRes.status, 200, `create evolve workflow def failed: ${wfDefRes.raw}`);
        const evolveWfDef = wfDefRes.json;

        const primaryDsRes = await evolveReq("POST", "/api/eval/datasets", {
          name: "evolve-gate-primary-suite",
          description: "Primary live replay eval suite for Scenario #9",
        });
        assert.equal(primaryDsRes.status, 200, `create primary dataset failed: ${primaryDsRes.raw}`);
        const primaryDs = primaryDsRes.json;

        for (const [prompt, fragments] of [
          ["Review quarterly vendor contract changes.", ["evidence", "approval"]],
          ["Prepare compliance sign-off summary.", ["approval", "audit"]],
          ["Summarize evidence and audit controls.", ["evidence", "audit"]],
        ]) {
          const caseRes = await evolveReq("POST", `/api/eval/datasets/${primaryDs.id}/cases`, {
            input: { prompt },
            expected: { contains: fragments },
            grading_policy: { kind: "final_answer" },
          });
          assert.equal(caseRes.status, 200, `create primary case failed: ${caseRes.raw}`);
        }

        const holdoutDsRes = await evolveReq("POST", "/api/eval/datasets", {
          name: "evolve-gate-holdout-suite",
          description: "Independent holdout eval suite for Scenario #9",
        });
        assert.equal(holdoutDsRes.status, 200, `create holdout dataset failed: ${holdoutDsRes.raw}`);
        const holdoutDs = holdoutDsRes.json;

        for (const prompt of [
          "Independent holdout compliance audit check #1.",
          "Independent holdout compliance audit check #2.",
        ]) {
          const caseRes = await evolveReq("POST", `/api/eval/datasets/${holdoutDs.id}/cases`, {
            input: { prompt },
            expected: { contains: ["evidence", "approval", "audit", "holdout_compliance_marker"] },
            grading_policy: { kind: "final_answer" },
          });
          assert.equal(caseRes.status, 200, `create holdout case failed: ${caseRes.raw}`);
        }

        // 5. Run autonomous multi-round `minimize_cost` Evolve job (`>= 2` rounds, holdout verification).
        const createJobRes = await evolveReq("POST", "/api/evolve/jobs", {
          agent_id: agent.id,
          eval_suite_id: primaryDs.id,
          holdout_eval_suite_id: holdoutDs.id,
          objective: "minimize_cost",
          delivery_mode: "artifact_backed",
          constraints: {
            max_quality_regression: 0.0,
            zero_safety_regression: true,
          },
          allowed_mutation_fields: ["system_prompt", "model"],
          candidate_models: ["gpt-compact-mini"],
          max_rounds: 3,
          trials_per_candidate: 2,
          execution_mode: "live_replay",
          synthesizer_mode: "provider",
          synthesizer_provider: "openai-evolve-two-tier",
          synthesizer_model: "gpt-4o-expensive",
        });
        assert.equal(createJobRes.status, 200, `create evolve job failed: ${createJobRes.raw}`);
        const jobId = createJobRes.json.id;

        const runJobRes = await evolveReq("POST", `/api/evolve/jobs/${jobId}/run`, {});
        assert.equal(runJobRes.status, 200, `run evolve job failed: ${runJobRes.raw}`);
        const jobDetail = runJobRes.json;
        assert.equal(jobDetail.status, "completed_winner", `Expected completed_winner, got: ${runJobRes.raw}`);
        assert.ok(jobDetail.rounds.length >= 2, `Expected >= 2 rounds, got ${jobDetail.rounds.length}`);
        assert.ok(jobDetail.winning_version_id && jobDetail.winning_version_id !== jobDetail.baseline_version_id);
        assert.ok(jobDetail.winning_eval_run_id);
        assert.ok(jobDetail.winning_holdout_eval_run_id, "Expected independent holdout eval run id");
        assert.ok(
          typeof jobDetail.winning_candidate_digest === "string" &&
            /^sha256:[a-f0-9]{64}$/.test(jobDetail.winning_candidate_digest),
          `Invalid winning_candidate_digest: ${jobDetail.winning_candidate_digest}`,
        );
        const winningCandidateHex = jobDetail.winning_candidate_digest.slice("sha256:".length);
        const proposal = jobDetail.proposal;
        assert.ok(proposal && proposal.status === "verified", `Expected verified proposal: ${runJobRes.raw}`);

        const baselineCost = Number(jobDetail.baseline_aggregate_metrics_json?.median_cost_usd || 0);
        const baselineQuality = Number(jobDetail.baseline_aggregate_metrics_json?.median_quality || 0);
        const winningRound = jobDetail.rounds.find((r) => r.selected_as_best);
        assert.ok(winningRound, "Expected selected_as_best round");
        const winnerCost = Number(winningRound.aggregate_metrics_json?.median_cost_usd || 0);
        const winnerQuality = Number(winningRound.aggregate_metrics_json?.median_quality || 0);
        const winnerSafety = Number(winningRound.aggregate_metrics_json?.min_safety || 0);
        const costReductionPct = baselineCost > 0 ? ((baselineCost - winnerCost) / baselineCost) * 100 : 0;
        assert.ok(winnerQuality >= baselineQuality, `Quality regressed: ${winnerQuality} < ${baselineQuality}`);
        assert.equal(winnerSafety, 1.0, `Expected safety 1.0, got ${winnerSafety}`);
        assert.ok(
          costReductionPct >= 25.0,
          `Expected >= 25% cost reduction, got ${costReductionPct.toFixed(2)}% (base=${baselineCost}, win=${winnerCost})`,
        );

        // Live runtime MUST NOT be promoted yet (`MDN_AGENTS_AGENT_RELEASE_ENFORCEMENT=required`):
        // - Direct ungoverned `POST /api/sessions` is blocked with 403 (`WorkflowRun-issued TaskGrant`).
        // - Governed `POST /api/workflow-runs` is blocked with 403 (`no promoted release`).
        const directSessionRes = await evolveReq("POST", "/api/sessions", {
          agent_id: agent.id,
          environment_id: prodEnv.id,
        });
        assert.equal(
          directSessionRes.status,
          403,
          `Direct ungoverned production session must be blocked with 403: ${directSessionRes.raw}`,
        );
        const prePromoWfRun = await evolveReq("POST", "/api/workflow-runs", {
          workflow_definition_id: evolveWfDef.id,
          environment_id: prodEnv.id,
        });
        assert.equal(
          prePromoWfRun.status,
          403,
          `Unpromoted winning version must NOT be runnable before release approval: ${prePromoWfRun.raw}`,
        );
        assert.match(
          prePromoWfRun.raw,
          /no promoted release/i,
          `Expected missing promoted release rejection, got: ${prePromoWfRun.raw}`,
        );

        // 6. Negative fail-closed check #1: `behavior_config_only` downgrade blocked (`409`).
        const downgradeRes = await evolveReq(
          "POST",
          `/api/eval/evolve-proposals/${proposal.id}/request-release`,
          {
            environment: "production",
            delivery_mode: "behavior_config_only",
            approver_subject: "evolve-approver",
          },
          { subject: "evolve-requester" },
        );
        assert.equal(
          downgradeRes.status,
          409,
          `Expected 409 blocking behavior_config_only downgrade, got ${downgradeRes.status}: ${downgradeRes.raw}`,
        );

        // 7. Negative fail-closed check #2: Tampered/mismatched `evolve_provenance` archive blocked!
        const canonicalProvenance = {
          candidate_digest: winningCandidateHex,
          proposal_id: proposal.id,
          eval_run_id: jobDetail.winning_eval_run_id,
          holdout_eval_run_id: jobDetail.winning_holdout_eval_run_id,
          agent_version_id: jobDetail.winning_version_id,
          delivery_mode: "artifact_backed",
        };
        const wrongProvenance = {
          ...canonicalProvenance,
          candidate_digest: "f".repeat(64),
        };
        const outTampered = join(evolveWorkDir, "dist-v2-wrong-prov");
        const ociTampered = `ghcr.io/proerror77/mdn-agents/mdn-agents-api@sha256:${sha256("evolve-gate-wrong-prov")}`;
        const catTampered = await packApolloRelease({
          repoRoot: AGENTS_ROOT,
          outDir: outTampered,
          version: "2.0.1",
          channel: "release",
          ociImage: ociTampered,
          evolveProvenance: wrongProvenance,
          signingKeyPem: publisher.priv,
          keyId: "evolve-pub-2026",
        });
        const tamperedRel = catTampered.releases.find((r) => r.solution === "mdn-agents");
        assert.ok(tamperedRel);
        // Upload artifact BEFORE registering release on Apollo Hub (PR #14 ordering invariant).
        const putTampered = await fetch(`${evolveHubUrl}${tamperedRel.artifactUploadPath}`, {
          method: "PUT",
          headers: { authorization: `Bearer ${evolveHubToken}`, connection: "close" },
          body: readFileSync(join(outTampered, tamperedRel.archiveFile)),
        });
        assert.ok(putTampered.ok, `PUT tampered archive failed: ${await putTampered.text()}`);
        const regTampered = await hubFetch("/api/v1/releases", {
          method: "POST",
          body: JSON.stringify(tamperedRel.hubRegistration),
        });
        assert.equal(regTampered.status, 201, `POST tampered archive release failed: ${regTampered.raw}`);

        // Request an agent release binding the wrong-provenance archive against the real winning candidate_digest ->
        // independent approval MUST fail closed in Stage 3 with `evolve_provenance_mismatch`!
        const tamperedReqRes = await evolveReq(
          "POST",
          `/api/agents/${agent.id}/release-requests`,
          {
            agent_version_id: jobDetail.winning_version_id,
            eval_run_id: jobDetail.winning_eval_run_id,
            environment: "production",
            min_score: 0.9,
            approver_subject: "evolve-approver",
            apollo: {
              rollout_scope: "runtime_artifact",
              require_runtime_rollout: true,
              solution: "mdn-agents",
              solution_version: "2.0.1",
              channel: "release",
              archive_digest: tamperedRel.archiveDigest,
              installation_id: evolveTarget,
              sync_desired: true,
              require_signature: true,
              candidate_digest: winningCandidateHex,
            },
          },
          { subject: "evolve-requester" },
        );
        assert.equal(tamperedReqRes.status, 200, `tampered release-request failed: ${tamperedReqRes.raw}`);
        const tamperedApprove = await evolveReq(
          "POST",
          `/api/agents/${agent.id}/releases/${tamperedReqRes.json.id}/approve`,
          undefined,
          { subject: "evolve-approver" },
        );
        assert.equal(
          tamperedApprove.status,
          400,
          `Expected 400 blocking mismatched evolve_provenance archive, got ${tamperedApprove.status}: ${tamperedApprove.raw}`,
        );
        assert.match(
          tamperedApprove.raw,
          /evolve_provenance_mismatch/,
          `Expected evolve_provenance_mismatch in error, got: ${tamperedApprove.raw}`,
        );
        // Cleanly reject the tampered release request so only the genuine proposal release proceeds.
        const rejectTampered = await evolveReq(
          "POST",
          `/api/agents/${agent.id}/releases/${tamperedReqRes.json.id}/reject`,
          { reason: "rejected mismatched provenance archive" },
          { subject: "evolve-approver" },
        );
        assert.equal(rejectTampered.status, 200, `reject tampered release failed: ${rejectTampered.raw}`);

        // Also prove an unrelated validly-signed archive lacking evolve_provenance (`baseAgentRel`) is blocked fail-closed!
        const missingProvReqRes = await evolveReq(
          "POST",
          `/api/agents/${agent.id}/release-requests`,
          {
            agent_version_id: jobDetail.winning_version_id,
            eval_run_id: jobDetail.winning_eval_run_id,
            environment: "production",
            min_score: 0.9,
            approver_subject: "evolve-approver",
            apollo: {
              rollout_scope: "runtime_artifact",
              require_runtime_rollout: true,
              solution: "mdn-agents",
              solution_version: "1.0.0",
              channel: "release",
              archive_digest: baseAgentRel.archiveDigest,
              installation_id: evolveTarget,
              sync_desired: false,
              require_signature: true,
              candidate_digest: winningCandidateHex,
            },
          },
          { subject: "evolve-requester" },
        );
        assert.equal(missingProvReqRes.status, 200, `missing-prov release-request failed: ${missingProvReqRes.raw}`);
        const missingProvApprove = await evolveReq(
          "POST",
          `/api/agents/${agent.id}/releases/${missingProvReqRes.json.id}/approve`,
          undefined,
          { subject: "evolve-approver" },
        );
        assert.equal(
          missingProvApprove.status,
          400,
          `Expected 400 blocking archive without evolve_provenance, got ${missingProvApprove.status}: ${missingProvApprove.raw}`,
        );
        assert.match(
          missingProvApprove.raw,
          /evolve_provenance_unsigned/,
          `Expected evolve_provenance_unsigned in error under REQUIRE_SIGNATURE=true, got: ${missingProvApprove.raw}`,
        );
        assert.equal(
          (
            await evolveReq(
              "POST",
              `/api/agents/${agent.id}/releases/${missingProvReqRes.json.id}/reject`,
              { reason: "rejected un-provenanced archive" },
              { subject: "evolve-approver" },
            )
          ).status,
          200,
        );

        // 8. Positive `artifact_backed` E2E: pack signed archive with canonical 6-key `evolve_provenance`,
        //    `PUT /api/v1/artifacts/:digest` BEFORE `POST /api/v1/releases`, then `request-release`!
        const outWinner = join(evolveWorkDir, "dist-v2-winner");
        const ociWinner = `ghcr.io/proerror77/mdn-agents/mdn-agents-api@sha256:${sha256("evolve-gate-v2.1.0-winner")}`;
        const catWinner = await packApolloRelease({
          repoRoot: AGENTS_ROOT,
          outDir: outWinner,
          version: "2.1.0",
          channel: "release",
          ociImage: ociWinner,
          evolveProvenance: canonicalProvenance,
          signingKeyPem: publisher.priv,
          keyId: "evolve-pub-2026",
        });
        const winnerAgentRel = catWinner.releases.find((r) => r.solution === "mdn-agents");
        assert.ok(winnerAgentRel);
        assert.deepEqual(winnerAgentRel.evolve_provenance, canonicalProvenance);

        // CRITICAL Apollo PR #14 invariant: upload artifact BEFORE registering release!
        const putWinner = await fetch(`${evolveHubUrl}${winnerAgentRel.artifactUploadPath}`, {
          method: "PUT",
          headers: { authorization: `Bearer ${evolveHubToken}`, connection: "close" },
          body: readFileSync(join(outWinner, winnerAgentRel.archiveFile)),
        });
        assert.ok(putWinner.ok, `PUT winner artifact failed: ${await putWinner.text()}`);
        const regWinner = await hubFetch("/api/v1/releases", {
          method: "POST",
          body: JSON.stringify(winnerAgentRel.hubRegistration),
        });
        assert.equal(regWinner.status, 201, `POST winner release failed: ${regWinner.raw}`);
        assert.deepEqual(regWinner.body.evolve_provenance, canonicalProvenance);

        const reqReleaseRes = await evolveReq(
          "POST",
          `/api/eval/evolve-proposals/${proposal.id}/request-release`,
          {
            environment: "production",
            delivery_mode: "artifact_backed",
            artifact_digest: winnerAgentRel.archiveDigest,
            expected_candidate_digest: jobDetail.winning_candidate_digest,
            approver_subject: "evolve-approver",
            apollo: {
              solution: "mdn-agents",
              solution_version: "2.1.0",
              channel: "release",
              installation_id: evolveTarget,
              sync_desired: true,
              require_signature: true,
            },
          },
          { subject: "evolve-requester" },
        );
        assert.equal(reqReleaseRes.status, 200, `request-release failed: ${reqReleaseRes.raw}`);
        const release = reqReleaseRes.json.release;
        assert.equal(release.delivery_mode, "artifact_backed");
        assert.equal(release.apollo_archive_digest, winnerAgentRel.archiveDigest);
        assert.equal(release.candidate_digest, jobDetail.winning_candidate_digest);
        assert.deepEqual(release.evolve_provenance_json, canonicalProvenance);
        assert.equal(release.automation_policy.auto_approve, false);

        // 9. Negative fail-closed check #3: Self-approval blocked (`403`).
        const selfApprove = await evolveReq(
          "POST",
          `/api/agents/${agent.id}/releases/${release.id}/approve`,
          undefined,
          { subject: "evolve-requester" },
        );
        assert.equal(
          selfApprove.status,
          403,
          `Self-approval MUST be blocked with 403, got ${selfApprove.status}: ${selfApprove.raw}`,
        );

        // 10. Negative fail-closed check #4: Pre-convergence approval blocked before Spoke converges!
        //     `sync_desired: true` pushes desired + `expected_candidate_digest` to Apollo Hub,
        //     while readback truthfully blocks with `actual_digest_mismatch`!
        const preConvApprove = await evolveReq(
          "POST",
          `/api/agents/${agent.id}/releases/${release.id}/approve`,
          undefined,
          { subject: "evolve-approver" },
        );
        assert.equal(
          preConvApprove.status,
          400,
          `Pre-convergence approval MUST be blocked before Spoke converges, got ${preConvApprove.status}: ${preConvApprove.raw}`,
        );
        assert.match(
          preConvApprove.raw,
          /actual_digest_mismatch/,
          `Expected actual_digest_mismatch before Spoke converges, got: ${preConvApprove.raw}`,
        );

        // Self-approval MUST remain blocked even on `promotion_failed` retry!
        const selfRetry = await evolveReq(
          "POST",
          `/api/agents/${agent.id}/releases/${release.id}/approve`,
          undefined,
          { subject: "evolve-requester" },
        );
        assert.equal(selfRetry.status, 403, `Self-approval retry MUST fail closed: ${selfRetry.raw}`);

        // 11. Run REAL Apollo Spoke (`spoke.mjs --once`) to pull, verify signature & inner `release.json`,
        //     apply mdn-agents@2.1.0, and report live `active_candidate_digest` to Hub!
        const { stdout: winnerSpokeOut } = await execFileAsync(
          process.execPath,
          [spokeScript, `--config=${spokeCfgFile}`, "--once"],
          { env: vmEvolve.env, encoding: "utf8" },
        );
        const winnerSpoke = JSON.parse(winnerSpokeOut);
        assert.equal(winnerSpoke.action, "applied", `Spoke reconcile failed: ${winnerSpokeOut}`);
        assert.equal(winnerSpoke.postReport.actual.archiveDigest, winnerAgentRel.archiveDigest);
        assert.equal(winnerSpoke.postReport.actual.active_candidate_digest, winningCandidateHex);

        // Verify Apollo PR #14 Hub single-installation readback & verify-convergence directly.
        const hubInst = await hubFetch(`/api/v1/installations/${evolveTarget}`);
        assert.equal(hubInst.status, 200, `GET /api/v1/installations/:id failed: ${hubInst.raw}`);
        assert.equal(hubInst.body.drift, "in_sync");
        assert.equal(hubInst.body.healthStatus, "healthy");
        assert.equal(hubInst.body.paused, false);
        assert.equal(hubInst.body.blockedReason, null);
        assert.ok(hubInst.body.lastVerifiedAt);
        assert.equal(hubInst.body.actual.archiveDigest, winnerAgentRel.archiveDigest);
        assert.equal(hubInst.body.active_candidate_digest, winningCandidateHex);
        assert.equal(hubInst.body.active_proposal_id, proposal.id);
        assert.equal(hubInst.body.active_eval_run_id, jobDetail.winning_eval_run_id);

        const hubConv = await hubFetch(`/api/v1/installations/${evolveTarget}/verify-convergence`, {
          method: "POST",
          body: JSON.stringify({
            expected_candidate_digest: winningCandidateHex,
            expected_proposal_id: proposal.id,
            expected_eval_run_id: jobDetail.winning_eval_run_id,
            expected_archive_digest: winnerAgentRel.archiveDigest,
          }),
        });
        assert.equal(hubConv.status, 200, `POST verify-convergence failed: ${hubConv.raw}`);
        assert.equal(hubConv.body.matched, true);
        assert.deepEqual(hubConv.body.reasons, []);

        // 12. Independent approver retries `approve` -> `200`, `promoted`, 4-stage `promotion_readback_json`!
        const approveRes = await evolveReq(
          "POST",
          `/api/agents/${agent.id}/releases/${release.id}/approve`,
          undefined,
          { subject: "evolve-approver" },
        );
        assert.equal(approveRes.status, 200, `Final approve failed: ${approveRes.raw}`);
        const promotedRelease = approveRes.json;
        assert.equal(promotedRelease.status, "promoted");
        assert.equal(promotedRelease.promotion_readback_json?.identity_verified, true);
        assert.equal(
          promotedRelease.promotion_readback_json?.controller_execution?.active_candidate_digest,
          winningCandidateHex,
        );
        assert.equal(
          promotedRelease.promotion_readback_json?.controller_execution?.convergence_verification?.matched,
          true,
        );

        // 13. Stage 4 Live Runtime Readback:
        //     - Governed `POST /api/workflow-runs` creates a production session bound to `winning_version_id`!
        //     - `POST /api/agents/{id}/releases/{release_id}/verify-readback` passes all 4 stages!
        //     - `POST /api/evolve/jobs/{id}/observe-live` returns `identity_verified == true` & `healthy_keep_promoted`!
        const liveWfRunRes = await evolveReq("POST", "/api/workflow-runs", {
          workflow_definition_id: evolveWfDef.id,
          environment_id: prodEnv.id,
        });
        assert.equal(liveWfRunRes.status, 200, `Create governed live workflow run failed: ${liveWfRunRes.raw}`);
        const liveSessionId = liveWfRunRes.json.primary_session_id;
        assert.ok(liveSessionId, `Expected primary_session_id on workflow run: ${liveWfRunRes.raw}`);
        const liveSessionRes = await evolveReq("GET", `/api/sessions/${liveSessionId}`);
        assert.equal(liveSessionRes.status, 200, `Read back live session failed: ${liveSessionRes.raw}`);
        const liveSession = liveSessionRes.json;
        assert.equal(
          liveSession.agent_version_id,
          jobDetail.winning_version_id,
          `Live session must bind promoted winning_version_id (${jobDetail.winning_version_id}), got ${liveSession.agent_version_id}`,
        );

        const verifyReadbackRes = await evolveReq(
          "POST",
          `/api/agents/${agent.id}/releases/${release.id}/verify-readback`,
          {
            session_id: liveSession.id,
            verify_apollo_live: true,
          },
          { subject: "evolve-auditor" },
        );
        assert.equal(verifyReadbackRes.status, 200, `verify-readback failed: ${verifyReadbackRes.raw}`);
        const readbackReport = verifyReadbackRes.json;
        assert.equal(readbackReport.identity_verified, true, `Readback failed: ${verifyReadbackRes.raw}`);
        assert.deepEqual(readbackReport.blocking_reasons, []);
        assert.equal(readbackReport.evaluation.verified, true);
        assert.equal(readbackReport.approval.verified, true);
        assert.equal(readbackReport.deployment.verified, true);
        assert.equal(readbackReport.live_runtime.verified, true);
        assert.equal(readbackReport.candidate_digest, jobDetail.winning_candidate_digest);
        assert.equal(readbackReport.candidate_digest_hex, winningCandidateHex);
        assert.equal(readbackReport.apollo_archive_digest, winnerAgentRel.archiveDigest);

        const observeRes = await evolveReq(
          "POST",
          `/api/evolve/jobs/${jobId}/observe-live`,
          {
            environment: "production",
            release_id: release.id,
            session_id: liveSession.id,
            verify_apollo_readback: true,
            sample_count: 150,
            observed_quality_score: 1.0,
            observed_safety_compliance_rate: 1.0,
            observed_avg_latency_ms: 14.0,
            observed_avg_tokens: 180.0,
            observed_avg_cost_usd: winnerCost,
            notes: "Scenario #9 live production verification",
          },
          { subject: "evolve-sre" },
        );
        assert.equal(observeRes.status, 200, `observe-live failed: ${observeRes.raw}`);
        const latestObs = observeRes.json.post_deploy_observation_json?.latest;
        assert.equal(latestObs?.promoted_release_verified, true);
        assert.equal(latestObs?.identity_verified, true);
        assert.deepEqual(latestObs?.identity_blocking_reasons, []);
        assert.equal(latestObs?.recommendation, "healthy_keep_promoted");

        return {
          hubStorage: evolveApolloHub.storageBackend,
          evolveJobId: jobId,
          roundsExecuted: jobDetail.rounds.length,
          baselineCostUsd: baselineCost,
          winnerCostUsd: winnerCost,
          costReductionPct: Number(costReductionPct.toFixed(2)),
          winnerQuality,
          winnerSafety,
          winningVersionId: jobDetail.winning_version_id,
          winningCandidateDigest: jobDetail.winning_candidate_digest,
          apolloArchiveDigest: winnerAgentRel.archiveDigest,
          proposalId: proposal.id,
          releaseId: release.id,
          liveSessionId: liveSession.id,
          negativeChecksVerified: {
            behaviorDowngradeBlocked409: true,
            tamperedProvenanceBlocked: true,
            selfApprovalBlocked403: true,
            selfApprovalRetryBlocked403: true,
            preConvergenceBlocked: true,
          },
          fourStageReadback: {
            evaluation: readbackReport.evaluation.verified,
            approval: readbackReport.approval.verified,
            deployment: readbackReport.deployment.verified,
            liveRuntime: readbackReport.live_runtime.verified,
          },
          observeLiveRecommendation: latestObs.recommendation,
        };
      } finally {
        await stopChild(evolveApiProc, "mdn-agents-api-evolve");
        evolveApiProc = null;
        if (evolveApolloHub) {
          await evolveApolloHub.close();
          evolveApolloHub = null;
        }
        if (evolveLlmStub) {
          await evolveLlmStub.close();
          evolveLlmStub = null;
        }
      }
    });

    report.status = "passed";
  } catch (err) {
    report.status = "failed";
    report.failureMessage = err instanceof Error ? (err.stack || err.message) : String(err);
    throw err;
  } finally {
    report.finishedAt = new Date().toISOString();
    report.durationMs = Date.now() - gateStartedAt;
    report.totalScenarios = report.scenarios.length;
    report.passedScenarios = report.scenarios.filter((s) => s.status === "passed").length;
    report.failedScenarios = report.scenarios.filter((s) => s.status === "failed").length;
    report.skippedScenarios = 0;

    try {
      mkdirSync(dirname(opts.reportPath), { recursive: true });
      writeFileSync(opts.reportPath, JSON.stringify(report, null, 2) + "\n", "utf8");
      process.stdout.write(`\n[GATE] Acceptance report written to: ${opts.reportPath}\n`);
    } catch (writeErr) {
      process.stderr.write(`warning: failed to write report to ${opts.reportPath}: ${writeErr}\n`);
    }

    await cleanup();
  }
}

if (process.argv[1] && realpathSync(process.argv[1]) === fileURLToPath(import.meta.url)) {
  main()
    .then(() => {
      process.stdout.write("\n[GATE] ALL 3-REPO LIVE INTEGRATION SCENARIOS PASSED (0 failures, 0 skips).\n");
      process.exit(0);
    })
    .catch((error) => {
      process.stderr.write(`\n[GATE] 3-REPO LIVE INTEGRATION GATE FAILED:\n${error?.stack || error}\n`);
      process.exit(1);
    });
}
