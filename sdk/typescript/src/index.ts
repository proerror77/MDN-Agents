export { runGovernedProgram, type GovernedProgramContext } from "./program.ts";

export {
  MdnAgentError,
  MdnBridgePolicyError,
  MdnValidationError,
  type MdnErrorDetails,
} from "./errors.ts";

export {
  defineAgent,
  validateJsonSchema,
  type AgentDefinition,
  type ApprovalPolicyConfig,
  type ApprovalRule,
  type DefineAgentOptions,
} from "./primitives.ts";

export {
  MdnAgentClient,
  MdnRuntimeBridgeClient,
  type MdnAgentClientOptions,
  type MdnRuntimeBridgeClientOptions,
} from "./client.ts";

export {
  parseSessionEventFromFrame,
  parseSseStream,
  type SseFrame,
  type StreamSessionOptions,
} from "./sse.ts";

export {
  AUTHORITATIVE_OVERRIDE_KEYS,
  FORBIDDEN_BRIDGE_TOOLS,
  GovernedThirdPartyBridgeCore,
  sanitizeToolArgs,
  type GovernedApprovalSuspended,
  type GovernedBridgeAdapterConfig,
  type GovernedToolOutcome,
} from "./adapters/shared.ts";

export {
  createClaudeAgentSdkAdapter,
  type ClaudeAgentSdkAdapter,
  type ClaudeCanUseToolResult,
  type ClaudeStreamEvent,
  type ClaudeToolResultBlock,
  type ClaudeToolUseBlock,
} from "./adapters/claude-agent-sdk.ts";

export {
  createOpenAiAgentsSdkAdapter,
  type OpenAiAgentsSdkAdapter,
  type OpenAiFunctionToolSpec,
  type OpenAiRunHooks,
  type OpenAiToolCall,
  type OpenAiToolMetadata,
} from "./adapters/openai-agents-sdk.ts";

export {
  createGoogleAdkAdapter,
  type AdkCallbackSuite,
  type AdkGovernedTool,
  type AdkToolContext,
  type GoogleAdkAdapter,
} from "./adapters/google-adk.ts";

export {
  createLocalMockServer,
  AgentTestHarness,
  type HarnessToolInvocation,
  type LocalMockServer,
  type LocalMockServerOptions,
  type LocalTool,
  type RecordedHttpRequest,
} from "./testing/index.ts";

export * from "./types.ts";
export * from "./process-improvement.ts";
