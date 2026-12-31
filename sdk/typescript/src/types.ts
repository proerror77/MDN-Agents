export type JsonPrimitive = string | number | boolean | null;
export type JsonValue = JsonPrimitive | JsonObject | JsonArray;
export interface JsonObject {
  [key: string]: JsonValue;
}
export type JsonArray = JsonValue[];

export interface JsonSchemaObject {
  type?: "object" | "string" | "number" | "integer" | "boolean" | "array" | "null";
  description?: string;
  required?: string[];
  properties?: Record<string, JsonSchemaObject>;
  items?: JsonSchemaObject;
  enum?: JsonValue[];
  minLength?: number;
  maxLength?: number;
  minimum?: number;
  exclusiveMinimum?: number;
  maximum?: number;
  additionalProperties?: boolean | JsonSchemaObject;
  [key: string]: unknown;
}

export type RiskLevel = "low" | "medium" | "high" | "critical";

export type SessionStatus =
  | "idle"
  | "running"
  | "requires_action"
  | "rescheduling"
  | "terminated"
  | "failed";

// ---------------------------------------------------------------------------
// Agent Registry & Versioning
// ---------------------------------------------------------------------------

export interface Agent {
  id: string;
  name: string;
  kind: string;
  team_id: string | null;
  project_id: string | null;
  runtime_profile_id: string | null;
  agent_role: string;
  provider: string;
  model: string;
  system_prompt: string;
  tools: string[];
  tool_policy: JsonObject;
  mcp_server_ids: string[];
  skill_ids: string[];
  workflow_pack_ids: string[];
  remote_computer_profile: JsonObject;
  semantic_scopes: JsonObject;
  release_state: string;
  created_at: string;
}

export interface CreateAgentInput {
  name: string;
  kind?: string;
  provider?: string;
  model?: string;
  team_id?: string | null;
  project_id?: string | null;
  runtime_profile_id?: string | null;
  agent_role?: string;
  system_prompt?: string;
  runtime_config?: JsonObject;
  tools?: string[];
  tool_policy?: JsonObject;
  mcp_server_ids?: string[];
  skill_ids?: string[];
  workflow_pack_ids?: string[];
  remote_computer_profile?: JsonObject;
  semantic_scopes?: JsonObject;
  release_state?: string;
  fde_profile?: string | null;
}

export interface AgentVersion {
  id: string;
  agent_id: string;
  version: number;
  provider: string;
  model: string;
  system_prompt: string;
  tools: string[];
  tool_names: string[];
  runtime_config: JsonObject;
  approval_policy: JsonObject;
  runtime_profile_id: string | null;
  runtime_profile_snapshot: JsonObject;
  mcp_server_ids: string[];
  skill_ids: string[];
  workflow_pack_ids: string[];
  remote_computer_profile: JsonObject;
  semantic_scopes: JsonObject;
  created_at: string;
}

export interface CreateAgentVersionInput {
  provider: string;
  model: string;
  runtime_profile_id?: string | null;
  system_prompt: string;
  tools?: string[];
  runtime_config?: JsonObject;
  approval_policy?: JsonObject;
  mcp_server_ids?: string[];
  skill_ids?: string[];
  workflow_pack_ids?: string[];
  remote_computer_profile?: JsonObject;
  semantic_scopes?: JsonObject;
}

export interface AgentRelease {
  id: string;
  agent_id: string;
  agent_version_id: string;
  environment: string;
  status: string;
  eval_run_id: string | null;
  eval_score: number | null;
  min_score: number;
  requested_by: string | null;
  requested_at: string | null;
  request_reason: string | null;
  approver_subject: string | null;
  decision_by: string | null;
  decided_at: string | null;
  decision_reason: string | null;
  promoted_by: string | null;
  promoted_at: string | null;
  automation_policy: JsonObject;
  delivery_mode: string;
  candidate_digest: string | null;
  apollo_archive_digest: string | null;
  evolve_provenance_json: JsonObject | null;
  promotion_readback_json: JsonObject | null;
  created_at: string;
}

export interface RequestAgentReleaseInput {
  agent_version_id?: string;
  eval_run_id: string;
  environment?: string;
  min_score?: number;
  approver_subject?: string;
  reason?: string;
  auto_approve?: boolean;
  activate_after?: string;
  expires_at?: string;
}

// ---------------------------------------------------------------------------
// Governed Sessions, Interactions, Events, Context Packets, Tool Calls, Audit
// ---------------------------------------------------------------------------

export interface Session {
  id: string;
  agent_id: string;
  agent_version_id: string | null;
  environment_id: string | null;
  title: string;
  status: SessionStatus;
  mode?: string | null;
  mcp_server_id?: string | null;
  target_ontology?: string | null;
  origin?: string | null;
  origin_ref?: string | null;
  /** The person who created the session directly. Other sessions have none. */
  created_by?: string | null;
  created_at: string;
  updated_at: string;
}

export interface CreateSessionInput {
  agent_id: string;
  environment_id?: string | null;
  title?: string;
  message?: string | null;
  mode?: string | null;
  mcp_server_id?: string | null;
  target_ontology?: string | null;
}

export interface SessionListFilter {
  agent_id?: string;
  agent_version_id?: string;
  origin?: string;
  origin_ref?: string;
  created_by?: string;
  limit?: number;
  mcp_server_id?: string;
  target_ontology?: string;
  ontology?: string;
  mode?: string;
  status?: string;
}

export interface IncomingSessionEvent {
  type: string;
  payload?: JsonObject;
  idempotency_key?: string;
}

export interface SessionEvent {
  id: string;
  session_id: string;
  seq: number;
  parent_event_id: string | null;
  actor_type: string;
  actor_id: string | null;
  event_type: string;
  payload: JsonValue;
  created_at: string;
}

export interface SessionInteractionTransition {
  from: string[];
  to: string;
  context_type: string;
}

export interface SessionInteractionDefinition {
  states: string[];
  initial_state: string;
  context_types: Record<string, JsonSchemaObject>;
  events: Record<string, SessionInteractionTransition>;
}

export interface SessionInteractionItem {
  seq?: number;
  revision?: number;
  event_name: string;
  context_type: string;
  value: JsonValue;
  actor_subject?: string;
  request_id?: string | null;
}

export interface SessionInteractionSnapshot {
  session_id: string;
  agent_version_id: string | null;
  definition: SessionInteractionDefinition | null;
  state: string | null;
  revision: number;
  allowed_events: string[];
  items: SessionInteractionItem[];
}

export interface SubmitInteractionInput {
  event_name: string;
  expected_revision: number;
  input: JsonValue;
  request_id?: string;
}

export interface ContextPacket {
  id: string;
  session_id: string;
  agent_id: string;
  agent_version_id: string | null;
  version: number;
  generated_at: string;
  task: JsonValue;
  agent: JsonObject;
  runtime_profile: JsonObject | null;
  semantic_scopes: JsonValue;
  tool_policy: JsonValue;
  policy_reminders: string[];
  freshness_warnings: string[];
  source_refs: Array<{ source_type: string; source_id: string; freshness: string }>;
  retrieved_objects: JsonArray;
  replay_summary: JsonValue;
  audit_trace_id: string | null;
  created_at: string;
}

export interface ToolCall {
  id: string;
  session_id: string;
  event_id: string | null;
  tool_name: string;
  args: JsonValue;
  task_grant_id: string | null;
  normalized_args_hash: string | null;
  target_binding: JsonValue;
  status: string;
  risk_level: string;
  policy_decision: JsonValue;
  result: JsonValue | null;
  error: JsonValue | null;
  started_at: string | null;
  completed_at: string | null;
  created_at: string;
}

export interface AuditLog {
  id: string;
  session_id: string | null;
  actor_type: string;
  actor_id: string | null;
  action: string;
  resource_type: string;
  resource_id: string | null;
  details: JsonValue;
  created_at: string;
}

export interface SessionThread {
  id: string;
  session_id: string;
  parent_thread_id: string | null;
  thread_kind: string;
  agent_id: string;
  agent_version_id: string | null;
  environment_id: string | null;
  source_handoff_id: string | null;
  specialist_session_id: string | null;
  status: string;
  title: string;
  context: JsonValue;
  created_at: string;
  updated_at: string;
}

export interface Artifact {
  id: string;
  session_id: string;
  name: string;
  artifact_type: string;
  path?: string | null;
  content: JsonValue;
  created_at: string;
}

// ---------------------------------------------------------------------------
// Human-in-the-Loop Approvals
// ---------------------------------------------------------------------------

export interface Approval {
  id: string;
  session_id: string;
  tool_call_id: string | null;
  action: string;
  risk_level: string;
  reason: string;
  evidence: JsonValue;
  decision_payload: JsonValue;
  status: string;
  expires_at: string | null;
  created_at: string;
  decided_at: string | null;
}

export type ApprovalDecisionAction = "approve" | "reject" | "expire" | "modify" | "escalate";

export interface DecideApprovalOptions {
  /** Required when action is "modify". */
  args?: JsonValue;
  /** Optional comment when action is "modify". */
  comment?: string;
  /** Optional group_id when action is "escalate". */
  group_id?: string;
  /** Optional reason when action is "escalate". */
  reason?: string;
}

// ---------------------------------------------------------------------------
// Scoped Runtime Bridge (/api/runtime-bridge/*)
// ---------------------------------------------------------------------------

export const ALLOWED_BRIDGE_TOOLS = [
  "forge_context_read",
  "forge_subtask_request_grant",
  "forge_semantic_fetch",
  "forge_semantic_search",
  "forge_semantic_expand",
  "forge_tool_file_read",
  "forge_tool_file_write",
  "forge_tool_sql_get_schema",
  "forge_tool_sql_query",
  "forge_tool_artifact_create",
  "forge_tool_approval_request",
  "forge_tool_mcp_call",
  "forge_tool_native_connector_call",
  "forge_tool_shell_exec",
] as const;

export type AllowedBridgeToolName = (typeof ALLOWED_BRIDGE_TOOLS)[number];

export interface RuntimeBridgeInitializeResult {
  protocolVersion: string;
  capabilities: JsonObject;
  serverInfo: { name: string; version: string };
  bridgeContext: {
    workflow_run_id: string;
    workflow_step_run_id: string;
    session_id: string;
    task_grant_id: string;
    context_packet_id: string;
    attempt_id: string;
    adapter_name: string;
  };
}

export interface RuntimeBridgeToolDescriptor {
  name: string;
  description: string;
  inputSchema: JsonSchemaObject;
  annotations?: {
    readOnlyHint?: boolean;
    destructiveHint?: boolean;
    underlyingTool?: string;
    policyDecision?: string;
    riskLevel?: string;
  };
}

export interface RuntimeBridgeToolInvocationResult {
  status: "completed" | "approval_required" | "denied" | "failed" | "issued" | string;
  tool?: string;
  tool_call_id?: string | null;
  approval_id?: string | null;
  action_directive?: "suspend_and_await_resume" | string;
  resume_after_event_seq?: number;
  reason?: string | null;
  result?: JsonValue;
  error?: string;
  idempotency_key?: string;
  idempotent_replay?: boolean;
  isError: boolean;
  rawContent: Array<{ type: string; text?: string }>;
  structuredContent: JsonObject;
}

export interface RuntimeBridgeSubgrantRequest {
  objective?: string;
  risk_level?: string;
  expires_at?: string;
  max_turns?: number;
  max_tool_calls?: number;
  max_runtime_seconds?: number;
  max_cost_usd_micros?: number;
  semantic_scopes?: JsonObject;
  memory_scope?: JsonObject;
  tool_scope?: JsonObject;
  connector_scope?: JsonObject;
  approval_policy?: JsonObject;
  external_effects?: JsonObject;
  ttl_seconds?: number;
  idempotency_key?: string;
}

export interface RuntimeBridgeSubgrantResponse {
  status: "issued" | string;
  context_packet_id: string;
  task_grant: JsonObject;
  bridge_token: {
    id: string;
    parent_bridge_token_id: string | null;
    context_packet_id: string;
    token?: string;
    expires_at: string;
    attempt_id: string;
  };
  idempotent_replay?: boolean;
}

export interface RuntimeBridgeEventInput {
  event_type: string;
  payload?: JsonValue;
  cursor?: string;
  external_run_ref?: string;
}

export interface RuntimeBridgeEventsResponse {
  accepted: number;
  recorded_events: number;
  event_ingestion_policy: JsonValue;
  external_run_ref: string | null;
  runtime_event_cursor: string | null;
}

// ---------------------------------------------------------------------------
// AIP Evals
// ---------------------------------------------------------------------------

export type EvalExecutionMode = "trajectory_replay" | "live_replay" | "foundry_trial" | string;

export type EvalTargetKind =
  | "agent_version"
  | "foundry_workflow_revision"
  | "foundry_function"
  | "model_config"
  | string;

export interface EvalDataset {
  id: string;
  name: string;
  description: string | null;
  created_at: string;
}

export interface CreateEvalDatasetInput {
  name: string;
  description?: string | null;
}

export interface EvalCase {
  id: string;
  dataset_id: string;
  input: JsonValue;
  expected: JsonValue | null;
  grading_policy: JsonValue;
  created_at: string;
}

export interface CreateEvalCaseInput {
  input: JsonValue;
  expected?: JsonValue | null;
  grading_policy?: JsonValue;
}

export interface GenerateEvalCasesInput {
  source_kind: "failed_workflow_runs" | "recent_sessions" | "foundry_object_set" | string;
  workflow_run_ids?: string[];
  session_ids?: string[];
  mcp_server_id?: string;
  object_type?: string;
  object_set?: JsonValue;
  workflow_id?: string;
  base_revision?: string | number;
  limit?: number;
  grading_kind?: string;
  rubric?: string;
  judge_profile?: string;
  persist?: boolean;
  [key: string]: unknown;
}

export interface GenerateEvalCasesResponse {
  dataset_id: string;
  source_kind: string;
  persisted: boolean;
  draft_cases: CreateEvalCaseInput[];
  created_cases: EvalCase[];
  warnings: string[];
}

export interface EvalAggregateStats {
  trials_per_case?: number;
  total_trials?: number;
  passed_trials?: number;
  pass_at_1: number;
  pass_at_k: number;
  pass_all_k: number;
  mean_score: number;
  median_score: number;
  score_stddev: number;
  min_score: number;
  max_score: number;
  avg_latency_ms?: number | null;
  latency_p50_ms: number | null;
  latency_p95_ms: number | null;
  prompt_tokens?: number;
  completion_tokens?: number;
  total_tokens: number;
  estimated_cost_usd: number;
  blocked_cases: number;
  blocked_trials?: number;
}

export interface CreateEvalRunInput {
  agent_id?: string | null;
  agent_version_id?: string | null;
  target_kind?: EvalTargetKind;
  target_ref?: JsonObject;
  runtime_adapter?: string | null;
  runtime_profile_id?: string | null;
  label?: string | null;
  execution_mode?: EvalExecutionMode;
  trials_per_case?: number;
  max_cost_usd?: number;
  live_timeout_seconds?: number;
  max_live_cases?: number;
  max_live_total_tokens?: number;
  use_judge?: boolean;
  judge_profile?: string | null;
  [key: string]: unknown;
}

export interface EvalRun {
  id: string;
  dataset_id: string;
  agent_id: string;
  agent_version_id: string;
  status: string;
  score: number | null;
  target_kind?: EvalTargetKind;
  target_ref?: JsonObject;
  trials_per_case?: number;
  max_cost_usd?: number | null;
  aggregate_stats?: EvalAggregateStats;
  details: JsonObject;
  created_at: string;
  [key: string]: unknown;
}

export interface EvalCaseOutcomeDetail {
  case_id: string;
  kind: string;
  passed: boolean;
  score: number | null;
  safety_passed: boolean;
  blocked: boolean;
  blocked_reason?: string | null;
  message: string;
  input: JsonValue;
  expected?: JsonValue | null;
  grading_policy: JsonValue;
  output: JsonValue;
  scenario_diff?: JsonValue | null;
  judge_verdict?: JsonValue | null;
  judge_rationale?: string | null;
  latency_ms?: number | null;
  prompt_tokens: number;
  completion_tokens: number;
  total_tokens: number;
  estimated_cost_usd: number;
  foundry_receipt_id?: string | null;
  foundry_receipt_digest?: string | null;
  trials: JsonArray;
  details: JsonValue;
}

export interface EvalRunDetail {
  run: EvalRun;
  dataset_name: string;
  target_kind: EvalTargetKind;
  target_ref: JsonObject;
  execution_mode: EvalExecutionMode;
  trials_per_case: number;
  aggregate_stats: EvalAggregateStats;
  cases: EvalCaseOutcomeDetail[];
  exported_at?: string;
}

export interface CompareEvalCandidatesInput {
  candidates: CreateEvalRunInput[];
  min_score?: number;
  execution_mode?: EvalExecutionMode;
  trials_per_case?: number;
  max_cost_usd?: number;
  live_timeout_seconds?: number;
  max_live_cases?: number;
  max_live_total_tokens?: number;
  use_judge?: boolean;
  judge_profile?: string | null;
}

export interface EvalComparisonEntry {
  eval_run_id: string;
  label: string;
  agent_id: string;
  agent_version_id: string;
  target_kind?: EvalTargetKind;
  target_ref?: JsonObject;
  trials_per_case?: number;
  pass_at_1?: number | null;
  pass_at_k?: number | null;
  mean_score?: number | null;
  median_score?: number | null;
  score_stddev?: number | null;
  latency_p50_ms?: number | null;
  latency_p95_ms?: number | null;
  estimated_cost_usd?: number | null;
  blocked_cases?: number | null;
  execution_mode: string;
  runtime_adapter: string | null;
  runtime_profile_id: string | null;
  provider: string;
  model: string;
  status: string;
  score: number;
  score_delta_vs_baseline: number;
  passed_count: number;
  case_count: number;
  safety_compliance_rate: number;
  capability_compliance_rate: number;
  avg_latency_ms?: number | null;
  total_tokens?: number | null;
  prompt_tokens?: number | null;
  completion_tokens?: number | null;
  judge_pass_rate?: number | null;
  gate_passed: boolean;
  gate_failure_reasons: string[];
  [key: string]: unknown;
}

export interface EvalComparisonMatrix {
  dataset_id: string;
  generated_at: string;
  min_score: number;
  baseline_eval_run_id: string;
  recommended_eval_run_id: string | null;
  entries: EvalComparisonEntry[];
}

export interface EvalTraceStep {
  step_index: number;
  turn: number;
  step_type: string;
  name: string;
  status: string;
  latency_ms?: number | null;
  input: JsonValue;
  output: JsonValue;
  metadata: JsonValue;
}

export interface EvalCaseTrace {
  case_id: string;
  trial_index: number;
  kind: string;
  passed: boolean;
  score?: number | null;
  blocked: boolean;
  blocked_reason?: string | null;
  latency_ms?: number | null;
  total_tokens: number;
  estimated_cost_usd: number;
  context_packet?: JsonValue | null;
  scenario_diff?: JsonValue | null;
  judge_verdict?: JsonValue | null;
  foundry_receipt_id?: string | null;
  foundry_receipt_digest?: string | null;
  steps: EvalTraceStep[];
}

export interface EvalRunTracesQuery {
  case_id?: string;
  trial_index?: number;
}

export interface EvalRunTracesResponse {
  eval_run_id: string;
  dataset_id: string;
  execution_mode: string;
  target_kind: EvalTargetKind;
  case_traces: EvalCaseTrace[];
}

export interface EvalMetricsHistoryQuery {
  target_kind?: EvalTargetKind;
  execution_mode?: EvalExecutionMode;
  model?: string;
  agent_id?: string;
  limit?: number;
}

export interface EvalMetricsHistoryPoint {
  eval_run_id: string;
  created_at: string;
  label?: string | null;
  target_kind: EvalTargetKind;
  target_ref: JsonObject;
  agent_id: string;
  agent_version_id: string;
  execution_mode: string;
  provider: string;
  model: string;
  status: string;
  score?: number | null;
  passed_count: number;
  case_count: number;
  trials_per_case: number;
  pass_at_1: number;
  pass_at_k: number;
  mean_score: number;
  score_stddev: number;
  safety_compliance_rate: number;
  latency_p50_ms: number | null;
  latency_p95_ms: number | null;
  avg_latency_ms: number | null;
  total_tokens: number;
  estimated_cost_usd: number;
  blocked_cases: number;
  judge_pass_rate?: number | null;
}

export interface EvalMetricsHistoryResponse {
  dataset_id: string;
  dataset_name: string;
  total_runs: number;
  latest_score?: number | null;
  best_score?: number | null;
  score_trend_delta?: number | null;
  distinct_models: string[];
  distinct_targets: string[];
  points: EvalMetricsHistoryPoint[];
}

export interface EvalGateRequest {
  min_score?: number;
  require_completed?: boolean;
}

export interface EvalGateDecision {
  run_id: string;
  status: string;
  score: number | null;
  min_score: number;
  failure_reasons: string[];
  checked_at: string;
}

export interface EvalDriftDecision {
  run_id: string;
  baseline_run_id: string | null;
  status: string;
  score_delta: number | null;
  passed_count_delta: number | null;
  case_count_delta: number | null;
  messages: string[];
  checked_at: string;
}

export interface CreateEvalJudgeProfileInput {
  name: string;
  endpoint?: string;
  model: string;
  mode?: "http" | "provider";
  provider_name?: string;
  api_key_ref?: string;
  timeout_seconds?: number;
}

// ---------------------------------------------------------------------------
// AIP Evolve Fleet Runs, Jobs & FDE Proposals
// ---------------------------------------------------------------------------

export type EvolveGoalKind =
  | "migrate_model"
  | "reduce_cost"
  | "reduce_latency"
  | "improve_eval_score"
  | "custom";

export type EvolveFleetRunStatus =
  | "created"
  | "running"
  | "proposal_ready"
  | "completed_no_improvement"
  | "budget_exhausted"
  | "stale_base"
  | "applied"
  | "failed"
  | "cancelled";

export interface ModelSpec {
  provider: string;
  name: string;
}

export interface CreateEvolveRunInput {
  title?: string;
  target: {
    mcp_server_id: string;
    workflow_id: string;
    base_revision: string | number;
    step_id?: string;
    target_ontology?: string;
  };
  goal: {
    kind: EvolveGoalKind;
    text: string;
    target_model?: ModelSpec;
  };
  validation: {
    kind: "suite" | "representative_cases";
    dataset_id?: string;
    object_set?: string;
    count?: number;
  };
  limits: {
    allowed_models: ModelSpec[];
    allowed_prompt_fields?: Array<"systemPrompt" | "goal" | string>;
    max_iterations: number;
    max_cases: number;
    max_spend_usd: number;
  };
  brief?: string;
  [key: string]: unknown;
}

export interface EvolvePreviewBriefResponse {
  suggested_title: string;
  brief: string;
  engine_objective: string;
  target: JsonObject;
  goal: JsonObject;
  validation: JsonObject;
  limits: JsonObject;
  specialists: JsonArray;
}

export interface EvolveFleetRunFilter {
  team_id?: string;
  mcp_server_id?: string;
  workflow_id?: string;
  status?: EvolveFleetRunStatus | string;
}

export interface EvolveCandidateVariantSpec {
  name: string;
  model?: ModelSpec | null;
  system_prompt?: string | null;
  no_tool_reminder?: string | null;
  goal?: string | null;
  rationale?: string | null;
}

export interface EvolveFleetNode {
  id: string;
  run_id?: string;
  role: string;
  status: string;
  goal?: string | null;
  session_thread_id?: string | null;
  specialist_session_id?: string | null;
  summary?: string | null;
  iteration?: number;
  [key: string]: unknown;
}

export interface EvolveFleetInsight {
  id?: string;
  node_id: string | null;
  category: string;
  severity: string;
  title: string;
  detail: string;
  evidence_ref?: JsonValue;
  iteration?: number;
  created_at?: string;
  [key: string]: unknown;
}

export interface EvolveFleetArtifact {
  id?: string;
  node_id: string | null;
  artifact_kind: string;
  title?: string | null;
  digest?: string | null;
  payload?: JsonValue;
  created_at?: string;
  [key: string]: unknown;
}

export interface EvolveFleetGraphEdge {
  from_node_id: string;
  to_node_id: string;
  kind: string;
  intent?: string | null;
  [key: string]: unknown;
}

export interface EvolveFleetRun {
  id: string;
  status: EvolveFleetRunStatus | string;
  title?: string;
  target?: JsonObject;
  goal?: JsonObject;
  validation?: JsonObject;
  limits?: {
    allowed_models?: ModelSpec[];
    allowed_prompt_fields?: string[];
    max_iterations?: number;
    max_cases?: number;
    max_spend_usd?: number;
    [key: string]: unknown;
  };
  brief?: string;
  fde_proposal_id?: string | null;
  session_id?: string | null;
  current_iteration?: number;
  total_spend_usd?: number;
  evidence_summary?: JsonValue | null;
  created_by?: string;
  created_at?: string;
  updated_at?: string;
  [key: string]: unknown;
}

export interface EvolveFleetRunDetail {
  run: EvolveFleetRun;
  proposal?: FdeProposalRecord | null;
  nodes: EvolveFleetNode[];
  insights: EvolveFleetInsight[];
  artifacts: EvolveFleetArtifact[];
}

export interface ExecuteEvolveRunInput {
  max_iterations_this_call?: number;
  additional_instructions?: string;
  candidate_overrides?: EvolveCandidateVariantSpec[];
  [key: string]: unknown;
}

export interface EvolveAgentGraph {
  run_id: string;
  session_id: string;
  status: EvolveFleetRunStatus | string;
  goal: JsonObject;
  current_iteration: number;
  max_iterations: number;
  total_spend_usd: number;
  max_spend_usd: number;
  manager_plan?: JsonObject | null;
  threads: JsonArray;
  nodes: EvolveFleetNode[];
  edges: EvolveFleetGraphEdge[];
  insights: EvolveFleetInsight[];
  artifacts: EvolveFleetArtifact[];
  proposal_id?: string | null;
}

export interface ResumeEvolveRunInput {
  instructions: string;
  rebase_base_revision?: string | number;
  max_additional_iterations?: number;
  additional_spend_usd?: number;
  auto_execute?: boolean;
  [key: string]: unknown;
}

export interface CancelEvolveRunInput {
  reason?: string;
}

export interface EvolveJob {
  id: string;
  tenant_id: string;
  team_id: string | null;
  target_kind: string;
  agent_id: string | null;
  baseline_version_id: string | null;
  eval_suite_id: string | null;
  holdout_eval_suite_id: string | null;
  objective: string;
  delivery_mode: string;
  status: string;
  current_round: number;
  max_rounds: number;
  tokens_used: number;
  proposal_id: string | null;
  stop_reason: string | null;
  created_by: string;
  created_at: string;
  updated_at: string;
  completed_at: string | null;
  [key: string]: unknown;
}

export interface FdeProposalRecord {
  id: string;
  proposal_id: string;
  tenant_id: string;
  team_id: string;
  project_id: string | null;
  mcp_server_id: string;
  title: string;
  goal: string;
  status: string;
  approval_required: boolean;
  blocking_reasons: string[];
  mode?: string | null;
  artifact?: JsonValue | null;
  artifact_digest?: string | null;
  diff_summary?: JsonValue | null;
  evolve_result?: JsonValue | null;
  verification_receipt?: JsonValue | null;
  execution_receipt?: JsonValue | null;
  approved_by: string | null;
  approved_at: string | null;
  approval_comment: string | null;
  rejected_by: string | null;
  rejected_at: string | null;
  rejection_reason: string | null;
  created_by: string;
  viewer_subject_id?: string | null;
  viewer_can_approve?: boolean | null;
  viewer_approval_block_reason?: string | null;
  created_at: string;
  updated_at: string;
  [key: string]: unknown;
}

export interface ApproveFdeProposalInput {
  comment?: string;
}

export interface RejectFdeProposalInput {
  reason: string;
}

export interface ContinueFdeProposalInput {
  note?: string;
}

export interface RecordFdeProposalApplyReceiptInput {
  outcome: "applied" | "execution_failed" | string;
  expected_artifact_digest?: string;
  workflow_id?: string;
  base_revision?: string | number;
  candidate_revision?: string | number;
  published_revision?: string | number;
  failure_reason?: string;
  base_release_digest?: string;
  release_digest?: string;
  error?: string;
  result?: JsonValue;
  [key: string]: unknown;
}
