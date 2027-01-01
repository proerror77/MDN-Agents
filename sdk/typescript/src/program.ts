import { readFileSync } from "node:fs";
import { env, exit, stderr, stdout } from "node:process";
import { MdnRuntimeBridgeClient } from "./client.ts";
import type { JsonObject, RuntimeBridgeInitializeResult } from "./types.ts";

export interface GovernedProgramContext {
  task: string;
  step: RuntimeBridgeInitializeResult["bridgeContext"];
  bridge: MdnRuntimeBridgeClient;
  resume?: {
    externalRunRef?: string;
    cursor?: string;
    deltaEvents: JsonObject[];
    degradedRehydrate: boolean;
  };
  /** Set once, before making a call that might need approval. */
  setExternalRunRef(ref: string): void;
}

function required(key: string): string {
  const value = env[key];
  if (!value) throw new Error(`Missing ${key}`);
  return value;
}

function readInput(key: string): string {
  const file = env[key + "_FILE"];
  if (file === undefined) return required(key);
  try {
    return readFileSync(file, "utf8");
  } catch {
    throw new Error(`Cannot read ${key}_FILE`);
  }
}

function resumeInput(): GovernedProgramContext["resume"] {
  const key = "MDN_AGENTS_RESUME_DELTA_EVENTS";
  if (![key, key + "_FILE", "MDN_AGENTS_RESUME_EXTERNAL_REF", "MDN_AGENTS_RESUME_CURSOR",
    "MDN_AGENTS_RESUME_DEGRADED_REHYDRATE"].some(name => env[name] !== undefined)) return;
  const data = readInput(key);
  let events: unknown;
  try {
    events = JSON.parse(data);
  } catch {
    throw new Error(`Invalid JSON in ${key}`);
  }
  if (!Array.isArray(events) || events.some(e => !e || typeof e !== "object" || Array.isArray(e))) {
    throw new Error(`Expected an event array in ${key}`);
  }
  return {
    externalRunRef: env.MDN_AGENTS_RESUME_EXTERNAL_REF,
    cursor: env.MDN_AGENTS_RESUME_CURSOR,
    deltaEvents: events,
    degradedRehydrate: env.MDN_AGENTS_RESUME_DEGRADED_REHYDRATE === "1",
  };
}

// Flush JSONL before exiting, even when a vendor SDK keeps other handles open.
function finish(): Promise<never> {
  return new Promise(() => stdout.write("", () => exit(0)));
}

class ProgramBridge extends MdnRuntimeBridgeClient {
  override async invokeDelegatedTool(...args: Parameters<MdnRuntimeBridgeClient["invokeDelegatedTool"]>) {
    const result = await super.invokeDelegatedTool(...args);
    if (result.status === "approval_required" || result.action_directive === "suspend_and_await_resume") {
      if (result.idempotent_replay) {
        throw new Error("This call was already decided. Read the result from the resume events.");
      }
      return finish();
    }
    return result;
  }
}

/** Run one delegated worker attempt. A parked attempt exits before the tool returns. */
export async function runGovernedProgram(
  handler: (context: GovernedProgramContext) => string | Promise<string>,
): Promise<never> {
  const token = env.MDN_AGENTS_BRIDGE_TOKEN?.trim();
  const redact = (value: string) => (token ? value.replaceAll(token, "[REDACTED]") : value)
    .replace(/mf_rtb_[A-Za-z0-9_.-]+/g, "[REDACTED]");
  const emit = (event: JsonObject) => stdout.write(JSON.stringify(event) + "\n");
  try {
    const bridgeToken = required("MDN_AGENTS_BRIDGE_TOKEN");
    const url = required("MDN_AGENTS_BRIDGE_URL").replace(/\/+$/, "");
    const suffix = "/api/runtime-bridge";
    if (!url.endsWith(suffix)) throw new Error("Invalid MDN_AGENTS_BRIDGE_URL");
    const bridge = new ProgramBridge({ baseUrl: url.slice(0, -suffix.length), bridgeToken });
    const task = readInput("MDN_AGENTS_AGENT_TASK");
    const resume = resumeInput();
    const { bridgeContext: step } = await bridge.initialize();
    if (!step?.session_id || !step.workflow_step_run_id || !step.attempt_id) {
      throw new Error("Bridge initialize did not return a step identity");
    }
    if (env.MDN_AGENTS_BRIDGE_ATTEMPT_ID && step.attempt_id !== env.MDN_AGENTS_BRIDGE_ATTEMPT_ID) {
      throw new Error("Bridge attempt does not match MDN_AGENTS_BRIDGE_ATTEMPT_ID");
    }
    emit({ type: "turn.started" });
    let hasRef = false;
    const answer = await handler({
      task, step, bridge, resume,
      setExternalRunRef(ref) {
        if (hasRef || !ref.trim()) throw new Error("Set a non-empty external run reference once");
        emit({ type: "session.started", session_id: redact(ref) });
        hasRef = true;
      },
    });
    if (typeof answer !== "string" || !answer.trim()) throw new Error("Expected a non-empty final answer");
    emit({ type: "turn.completed", final_message: redact(answer) });
    return finish();
  } catch (error) {
    const message = error instanceof Error ? error.message : "SDK program failed";
    return new Promise(() => stderr.write(redact(message) + "\n", () => exit(1)));
  }
}
