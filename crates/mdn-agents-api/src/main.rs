#[cfg(test)]
use std::path::Path as FsPath;
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    net::SocketAddr,
    path::PathBuf,
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, Result};
use async_trait::async_trait;
#[cfg(test)]
use axum::extract::Query;
#[cfg(test)]
use axum::http::header;
#[cfg(test)]
use axum::routing::{get, post};
use axum::{Json, Router, http::HeaderMap, middleware};
use chrono::{DateTime, Duration as ChronoDuration, Utc};
#[cfg(test)]
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
#[cfg(test)]
use sqlx::Executor;
use sqlx::{PgPool, postgres::PgPoolOptions};
#[cfg(test)]
use tokio::io::{AsyncBufReadExt, BufReader};
#[cfg(test)]
use tokio::sync::RwLock;
use tower_http::{compression::CompressionLayer, services::ServeDir, trace::TraceLayer};
use tracing::info;
use uuid::Uuid;
use worker_daemon::ProcessRole;

const DEFAULT_TENANT_ID: &str = "00000000-0000-4000-8000-000000000001";

pub(crate) fn deterministic_record_id(namespace_id: Uuid, kind: &str, parts: &[&str]) -> Uuid {
    let mut hasher = Sha256::new();
    hasher.update(b"mdn-agents-durable-record-v1");
    hasher.update(namespace_id.as_bytes());
    hasher.update(kind.as_bytes());
    for part in parts {
        hasher.update([0]);
        hasher.update(part.as_bytes());
    }
    let digest = hasher.finalize();
    let mut bytes = [0_u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    Uuid::from_bytes(bytes)
}

mod agent_definition;
mod agent_release_automation;
mod agent_runtime_profile_release;
mod approval_runtime;
mod artifact_files;
mod authorization;
mod budget_ledger_runtime;
mod canonical_json;
mod cli_input;
mod codex_app_server;
mod codex_app_server_ops;
mod context_packet_runtime;
mod db_bootstrap;
mod deployment_version;
mod enterprise_product_readiness;
mod enterprise_security_readiness;
mod error;
mod eval_foundry_trial;
mod eval_judge;
mod eval_live_replay;
mod eval_runtime;
mod evolve_compute_ml;
mod evolve_engine;
mod evolve_fleet;
mod execution;
mod execution_queue;
mod fde_modes;
mod foundry_bridge;
mod foundry_compute_ml;
mod foundry_error;
mod foundry_event_ingestion;
mod foundry_impact;
mod handlers;
mod http_shell;
mod mcp_circuit_breaker;
mod mcp_gateway;
mod mcp_identity;
mod model_clearance;
mod native_connectors;
mod oag_policy;
mod observability;
mod observability_runtime;
mod ontology_read_guard;
mod pi_rpc_adapter;
mod policy;
mod policy_rollout_runtime;
mod policy_runtime;
mod process_control;
mod provider;
mod provider_governance_runtime;
mod provider_mcp_runtime;
mod readonly_wake;
mod remote_computer_events;
mod remote_computer_execution_transport;
mod remote_computer_production;
mod remote_computer_readiness;
mod remote_computer_runner;
mod remote_computer_runtime;
mod remote_computer_sidecars;
mod remote_computer_state_sync;
mod remote_computer_supervision_runtime;
mod request_auth;
mod rid;
mod runtime_adapter;
mod runtime_config;
mod runtime_support;
mod sandbox_runtime_protocol;
mod scheduler_runtime;
mod secrets;
mod semantic_memory_governance;
mod semantic_synthesis_runtime;
mod semantic_synthesis_schedules;
mod session_handoff_runtime;
mod session_interaction;
mod session_interaction_view;
mod session_loop_runtime;
mod session_person;
mod shell_runner;
mod stage2_readiness;
mod state;
mod store_agent_handoffs;
mod store_approval_groups;
mod store_approval_notification_channels;
mod store_approvals;
mod store_artifacts;
mod store_audit;
mod store_backend;
mod store_budget_ledger;
mod store_codex_app_server;
mod store_context_packets;
mod store_cost_alert_routes;
mod store_entities;
mod store_environments;
mod store_eval;
mod store_events;
mod store_evolve_fleet;
mod store_evolve_jobs;
mod store_fde_proposals;
mod store_foundry_bridge_cursors;
mod store_foundry_dependencies;
mod store_github_bindings;
mod store_governance;
mod store_manager_plans;
mod store_memory_writeback;
mod store_policy_revisions;
mod store_releases;
mod store_remote_computers;
mod store_rows;
mod store_runtime_bridge;
mod store_runtime_profiles;
mod store_runtime_turns;
mod store_secret_records;
mod store_seed;
mod store_semantic_kernel;
mod store_session_interactions;
mod store_session_loop_jobs;
mod store_session_threads;
mod store_tool_calls;
mod store_turn_interrupts;
mod store_usage_rollups;
mod store_workflow_pack_lifecycle;
mod store_workflow_packs;
mod store_workflows;
mod telemetry_events;
mod tenant_isolation_runtime;
mod tenant_runtime_context;
mod types;
mod usage_finance_runtime;
mod usage_summary_runtime;
mod vault_kms_runtime;
mod vault_readiness_runtime;
mod worker_daemon;
mod worker_execution_runtime;
mod worker_fairshare;
mod worker_load_validation;
mod worker_readiness;
mod worker_scheduler;
mod workflow_graph_advancement;
mod workflow_graph_core;
mod workflow_output;
mod workflow_pack;
mod workflow_pack_runtime;
mod workflow_step_execution;
mod workflow_task_grants;

pub(crate) use agent_release_automation::*;
#[cfg(test)]
pub(crate) use agent_runtime_profile_release::validate_grok_cli_profile_contract;
pub(crate) use agent_runtime_profile_release::{
    evaluate_agent_runtime_profile_release_gate, grok_cli_launch_args,
};
pub(crate) use approval_runtime::*;
pub(crate) use artifact_files::{
    artifact_type_from_path, discover_artifact_files, normalize_codex_artifact_path,
    normalize_remote_computer_artifact_dir,
};
use authorization::{AuthorizationRequest, Permission, Principal, Role, RoleBasedAuthorizer};
use codex_app_server::{
    CodexAppServerClient, CodexAppServerConfig, CodexThreadRequest, CodexTurnRequest,
    HttpCodexAppServerClient, ReservedCodexAppServerClient, WsCodexAppServerClient,
};
#[cfg(test)]
use codex_app_server::{
    CodexCommandRequest, CodexCommandResponse, CodexInterruptResponse, CodexThreadResponse,
    CodexTurnResponse,
};
pub(crate) use codex_app_server_ops::*;
pub(crate) use context_packet_runtime::*;
#[cfg(test)]
pub(crate) use db_bootstrap::{migration_paths, run_migrations, run_migrations_from_paths};
pub(crate) use db_bootstrap::{
    run_startup_migrations, seed_demo_tenant, verify_migrations_applied,
};
#[cfg(test)]
pub(crate) use deployment_version::deployment_version_from_lookup;
pub(crate) use deployment_version::{
    deployment_expected_value_matches, deployment_version_from_env,
};
pub(crate) use enterprise_product_readiness::build_enterprise_product_completion_readiness;
pub(crate) use enterprise_security_readiness::build_enterprise_security_admin_readiness;
pub(crate) use error::AppError;
use eval_judge::{EvalJudgeClient, EvalJudgeConfig, HttpEvalJudgeClient};
#[cfg(test)]
use eval_judge::{EvalJudgeRequest, EvalJudgeResponse, ReservedEvalJudgeClient};
pub(crate) use eval_runtime::*;
pub(crate) use evolve_compute_ml::*;
pub(crate) use evolve_engine::*;
pub(crate) use evolve_fleet::*;
use execution::{
    AgentCliExecutionOptions, AgentCliRequest, AgentCliStreamingOutcome, ExecutionWorker,
    ExecutionWorkerOutcome, InlineExecutionWorker, QueueBackedExecutionWorker, claim_execution_job,
    run_agent_cli_streaming, run_claimed_execution_job, truncate_output,
};
#[cfg(test)]
use execution::{codex_jsonl_event_type, parse_codex_jsonl, run_agent_cli, run_execution_job};
#[cfg(test)]
use execution_queue::ExecutionJobRequest;
use execution_queue::{ExecutionJobStatus, ExecutionQueue};
pub(crate) use fde_modes::*;
pub(crate) use foundry_bridge::*;
pub(crate) use foundry_impact::*;
pub(crate) use http_shell::{api_cors_layer, security_headers_middleware};
use mcp_gateway::{
    HttpMcpGatewayClient, MCP_TRANSPORT_STREAMABLE_HTTP, McpCallRequest, McpGatewayClient,
    McpGatewayConfig, ReservedMcpGatewayClient, StreamableHttpMcpServerConfig,
    StreamableHttpMcpTraceContext, execute_prepared_streamable_http_mcp_call,
    is_streamable_http_transport, prepare_streamable_http_mcp_call,
    reject_plaintext_secret_keys_in_value, streamable_http_mcp_health_check,
};
use observability::{
    HttpTelemetryExporter, ObservabilityConfig, ReservedTelemetryExporter, TelemetryEvent,
    TelemetryExporter,
};
pub(crate) use observability_runtime::*;
#[cfg(test)]
use policy::ensure_read_only_sql;
use policy::{PolicyConfig, ensure_read_only_sql_with_policy, is_high_risk, load_policy_config};
pub(crate) use policy_rollout_runtime::*;
pub(crate) use policy_runtime::runtime_policy;
#[cfg(test)]
use provider::parse_openai_compatible_provider_response;
use provider::{
    HarnessContext, MockProviderClient, OpenAiCompatibleProviderClient, ProviderClient,
    ProviderResponse, ProviderToolCall, default_provider_tool_names,
};
pub(crate) use provider_governance_runtime::*;
pub(crate) use provider_mcp_runtime::*;
pub(crate) use remote_computer_events::{
    record_remote_computer_attachment_event, record_remote_computer_job_assignment_event,
    record_remote_computer_job_assignment_event_for_execution_claim,
    record_remote_computer_lease_event, record_remote_computer_sidecar_heartbeat_event,
    record_remote_computer_state_lock_event,
};
pub(crate) use remote_computer_execution_transport::build_remote_computer_execution_transport_readiness;
#[cfg(test)]
pub(crate) use remote_computer_execution_transport::remote_computer_execution_transport_state;
pub(crate) use remote_computer_production::build_remote_computer_production_path_payload;
pub(crate) use remote_computer_readiness::build_remote_computer_readiness;
use remote_computer_runner::{
    RemoteComputerRunnerConfig, RemoteComputerRunnerDryRunRequest,
    RemoteComputerRunnerDryRunResponse, RemoteComputerRunnerReadiness,
    remote_computer_runner_for_config,
};
pub(crate) use remote_computer_runtime::{
    RemoteComputerRuntimeIdentity, RemoteComputerSubstrate, build_remote_computer_runner_readiness,
    cleanup_remote_computer_lease_runtime, cleanup_remote_computer_session_runtimes,
    delete_remote_computer_runtime_resource, metadata_with_remote_computer_runtime_identity,
    remote_computer_runner_request_is_exec, remote_computer_runner_response_for_audit,
    remote_computer_runtime_identity, replay_remote_computer_lease_runtime_cleanup_evidence,
    required_remote_computer_runtime_identity,
};
pub(crate) use remote_computer_sidecars::{
    build_remote_computer_sidecar_recovery_readiness, build_remote_computer_sidecar_supervision,
    execute_remote_computer_sidecar_recovery, remote_computer_sidecar_recovery_targets,
};
#[cfg(test)]
pub(crate) use remote_computer_sidecars::{
    build_remote_computer_sidecar_recovery_readiness_with_lookup,
    execute_remote_computer_sidecar_validation_controller,
};
pub(crate) use remote_computer_state_sync::{
    build_remote_computer_production_state_sync_readiness,
    execute_remote_computer_state_sync_controller, remote_computer_state_sync_base_issues,
    remote_computer_state_sync_controller_configured,
    remote_computer_state_sync_controller_required,
};
pub(crate) use remote_computer_supervision_runtime::*;
pub(crate) use request_auth::*;
pub(crate) use rid::*;
pub(crate) use runtime_adapter::*;
#[cfg(test)]
pub(crate) use runtime_config::{
    ExecutionQueueBackendSelection, allow_in_memory_store_from_lookup,
    runtime_tenant_id_from_lookup, select_execution_queue_backend, tenant_runtime_mode_from_lookup,
};
pub(crate) use runtime_config::{
    allow_in_memory_store_from_env, approval_email_relay_url_from_env,
    approval_slack_webhook_url_from_env, approval_webhook_url_from_env,
    codex_app_server_client_from_env, codex_app_server_config_from_env,
    cost_alert_email_relay_url_from_env, cost_alert_smtp_config_from_env,
    cost_alert_webhook_url_from_env, eval_judge_client_from_env, eval_judge_config_from_env,
    execution_queue_from_env, execution_worker_from_env, mcp_gateway_client_from_env,
    mcp_gateway_config_from_env, runtime_tenant_id_from_env, telemetry_exporter_from_env,
    tenant_runtime_mode_from_env,
};
pub(crate) use runtime_support::*;
pub(crate) use sandbox_runtime_protocol::{
    SANDBOX_RUNTIME_EXECUTABLE, SANDBOX_RUNTIME_SUBCOMMAND, SandboxRuntimeOperation,
    SandboxRuntimeRequest, normalize_agent_cli_executable,
};
pub(crate) use scheduler_runtime::*;
use secrets::{
    SecretProvider, SecretProviderConfig, SecretProviderKind, SecretRef, SecretValue,
    VaultSecretProvider, secret_provider_from_env,
};
pub(crate) use semantic_memory_governance::*;
pub(crate) use semantic_synthesis_runtime::*;
pub(crate) use semantic_synthesis_schedules::*;
pub(crate) use session_handoff_runtime::*;
pub(crate) use session_loop_runtime::*;
#[cfg(test)]
use shell_runner::{docker_shell_args, shell_command};
use shell_runner::{run_shell_command, shell_runner};
pub(crate) use stage2_readiness::build_stage2_completion_readiness;
#[cfg(test)]
pub(crate) use stage2_readiness::parse_stage2_open_gaps;
pub(crate) use state::AppState;
#[cfg(test)]
use store_backend::MemoryStore;
use store_backend::StoreBackend;
pub(crate) use store_entities::{
    agent_release_enforcement_required, configured_agent_release_environment,
};
pub(crate) use store_fde_proposals::*;
pub(crate) use store_runtime_turns::{RuntimeTurn, RuntimeTurnListFilter};
pub(crate) use telemetry_events::telemetry_status_for_event;
pub(crate) use tenant_isolation_runtime::*;
pub(crate) use types::agent::{
    Agent, AgentRelease, AgentReleaseAttentionItem, AgentReleaseAutomationRun,
    AgentReleaseAutomationRunAttentionItem, AgentReleaseAutomationRunRecord,
    AgentReleaseAutomationRunSummary, AgentReleaseDeploymentReadiness,
    AgentReleaseDeploymentValidationRun, AgentReleaseLatestPromotion,
    AgentReleaseOrchestrationValidationRun, AgentReleaseProductionOpsReadiness,
    AgentReleaseProductionOrchestrationReadiness, AgentReleaseRolloutSummary, AgentRuntimeProfile,
    AgentRuntimeProfileReleaseGate, AgentVersion, ApolloReleasePolicyInput, CreateAgent,
    CreateAgentRelease, CreateAgentRuntimeProfile, CreateAgentVersion, CreateEnvironment,
    Environment, RejectAgentReleasePromotion, RequestAgentReleasePromotion,
    UpdateAgentRuntimeProfile, UpdateEnvironment,
};
pub(crate) use types::agent_handoff::{
    AgentHandoffAssignment, AgentHandoffCompletion, AgentHandoffEvent,
    AttachAgentHandoffRemoteComputerAssignment, CreateAgentHandoffAssignment,
    CreateAgentHandoffEvent, CreateManagerAgentPlan, EscalateAgentHandoffEvent, HandoffArtifact,
    ManagerAgentPlan, ReviewManagerAgentPlan, TransitionAgentHandoffEvent,
};
pub(crate) use types::approval::{
    Approval, ApprovalCommitBinding, ApprovalCommitToken, ApprovalEscalationDueRun,
    ApprovalEscalationRule, ApprovalGroup, ApprovalNotificationChannelDelivery,
    ApprovalNotificationChannelPolicy, ApprovalNotificationDelivery,
    ApprovalNotificationDeliveryFailure, ApprovalNotificationDeliveryRun,
    ApprovalNotificationDeliveryRunAttentionItem, ApprovalNotificationDeliveryRunRecord,
    ApprovalNotificationDeliveryRunSummary, ApprovalNotificationDeploymentReadiness,
    ApprovalNotificationDeploymentValidationRun, ApprovalNotificationOpsValidationRun,
    ApprovalNotificationProductionOpsReadiness, ApprovalNotificationRoutingAttention,
    ApprovalNotificationRoutingSummary, CreateApprovalEscalationRule, CreateApprovalGroup,
    CreateApprovalNotificationChannelPolicy, EscalateApproval, ModifyApproval,
};
pub(crate) use types::artifact::{
    Artifact, CodexArtifactSyncRequest, CodexArtifactSyncResponse,
    RemoteComputerArtifactDiscoverRequest, RemoteComputerArtifactSyncRequest,
    RemoteComputerArtifactSyncResponse,
};
pub(crate) use types::audit::AuditLog;
pub(crate) use types::budget_ledger::*;
pub(crate) use types::codex_app_server::{
    CodexAppServerControlPlaneAttentionItem, CodexAppServerControlPlaneSummary,
    CodexAppServerDeploymentReadiness, CodexAppServerOpsValidationRun, CodexAppServerPollRequest,
    CodexAppServerPollResponse, CodexAppServerProductionOpsReadiness, CodexAppServerRun,
    CodexAppServerStalePollRequest, CodexAppServerStalePollRun, CodexAppServerStatusPoint,
    CodexAppServerTraceDetail, CodexAppServerTraceSummary, CodexTraceArtifactLineage,
    CodexTraceDashboard, CodexTraceEvidence, CodexTurnTrace, default_codex_stale_after_seconds,
};
pub(crate) use types::collaboration::{
    AgentTeammate, CreateAgentTeammate, CreateSquad, CreateSquadMember, CreateWorkItem,
    CreateWorkItemAssignment, CreateWorkItemReview, Squad, SquadMember, WorkItem,
    WorkItemActivityEntry, WorkItemAssignment, WorkItemReview,
};
pub(crate) use types::context_packet::{
    ContextPacket, ContextPacketAgent, ContextPacketRuntimeProfile, ContextPacketSourceRef,
    RenderContextPacketRequest, RenderedContextBudget, RenderedContextOmissions,
    RenderedExecutionContext,
};
pub(crate) use types::defaults::*;
pub(crate) use types::deployment::{
    DeploymentVersion, EnterpriseEvidenceArchiveMetadata, EnterpriseProductCompletionLane,
    EnterpriseProductCompletionReadiness, EnterpriseSecurityAdminCheck,
    EnterpriseSecurityAdminReadiness, ProductionAutoDeployRequest,
    ProductionDeploymentVerifyRequest, Stage2CompletionReadiness, Stage2EvidenceRequirement,
};
pub(crate) use types::eval::{
    ApolloEvolveProvenance, BootstrapEvalSuite, CancelEvolveJob, CaptureWorkflowRunEvalCase,
    CompareEvalCandidates, CreateEvalCase, CreateEvalDataset, CreateEvalEvolveProposal,
    CreateEvalJudgeProfile, CreateEvalRun, CreateEvolveJob, DecideEvolveComputeReleaseRequest,
    DraftPolicyRevisionFromEvolveProposal, EvalCase, EvalComparisonEntry, EvalComparisonMatrix,
    EvalDataset, EvalDatasetMetricsHistory, EvalDatasetMetricsHistoryQuery,
    EvalDatasetMetricsPoint, EvalDriftDecision, EvalEvolvePolicyRevisionDraft, EvalEvolveProposal,
    EvalEvolveReleaseRequest, EvalGateDecision, EvalGateRequest, EvalRun, EvalRunAggregateStats,
    EvalRunCaseDetail, EvalRunCaseTrace, EvalRunCaseTrial, EvalRunDetail, EvalRunExportQuery,
    EvalRunTraceStep, EvalRunTracesQuery, EvalRunTracesResponse, EvalSuiteBootstrap,
    EvalTargetKind, EvaluationEvidence, EvolveAggregateMetrics, EvolveCaseDiagnostic,
    EvolveComputeRelease, EvolveConstraints, EvolveDeliveryMode, EvolveExecutionConfig, EvolveJob,
    EvolveJobDetail, EvolveJobRound, EvolveObjective, EvolveTargetKind, GenerateEvalCasesRequest,
    GenerateEvalCasesResponse, IngestMlFeedbackRequest, IngestMlFeedbackResponse,
    ObserveEvolveJobLiveRequest, RejectEvalEvolveProposal, ReleaseIdentityReadbackReport,
    ReleaseIdentityStageCheck, RequestEvolveComputeRelease, RequestReleaseFromEvolveProposal,
    RollbackEvolveComputeReleaseRequest, RunEvolveJobRequest, VerifyAgentReleaseReadbackRequest,
    VerifyEvalEvolveProposal, default_eval_target_kind_string, default_evolve_delivery_mode_string,
    default_evolve_round_state_string, default_evolve_target_kind_string,
};
pub(crate) use types::evolve_fleet::*;
pub(crate) use types::github::{ProjectGitHubBinding, UpsertProjectGitHubBinding};
pub(crate) use types::mcp::{
    CreateMcpServerRecord, McpServerChange, McpServerDeploymentReadiness,
    McpServerDeploymentValidationRun, McpServerHealth, McpServerHealthRun, McpServerLatestRollout,
    McpServerRecord, McpServerRolloutAttentionItem, McpServerRolloutDueRun,
    McpServerRolloutProductionOpsReadiness, McpServerRolloutProductionOrchestrationReadiness,
    McpServerRolloutResponse, McpServerRolloutRunAttentionItem, McpServerRolloutRunRecord,
    McpServerRolloutRunSummary, McpServerRolloutSummary, McpServerScheduledHealthRun,
    RequestMcpServerRollout, UpdateMcpServerRecord, UpdateMcpServerStatus,
};
pub(crate) use types::observability::{
    ObservabilityBackpressure, ObservabilityCollectorAttentionItem,
    ObservabilityCollectorClusterRolloutReadiness,
    ObservabilityCollectorClusterRolloutValidationRun, ObservabilityCollectorDeploymentReadiness,
    ObservabilityCollectorHealthCheck, ObservabilityCollectorProductionOpsReadiness,
    ObservabilityCollectorReadiness, ObservabilityCollectorSignalPath, ObservabilityErrorEvent,
    ObservabilityRemediationPlan, ObservabilityRemediationPlanAction, ObservabilityRemediationRun,
    ObservabilityRemediationSupervisionReadiness, ObservabilitySummary,
    ObservabilityTelemetryStatus,
};
pub(crate) use types::policy::{
    CreatePolicyRevision, PolicyActivationWindow, PolicyDiffChange, PolicyGateCaseInput,
    PolicyGateCaseResult, PolicyRevision, PolicyRevisionDiff, PolicyRevisionGate,
    PolicyRevisionGateRequest, PolicyRollbackResult, PolicyRolloutControllerBinding,
    PolicyRolloutOrchestrationReadiness, PolicyRolloutOrchestrationValidationRun, PolicyRuntime,
    PolicyRuntimeStatus, PolicyScheduledRolloutRun, PolicyScheduledRolloutScanDetail,
    PolicyTestResult, SimulatePolicy, StagedPolicyRuntime, TenantPolicyRuntimeState,
    TestPolicyRequest,
};
pub(crate) use types::provider::{
    CreateProviderAccess, CreateProviderRecord, DecideProviderStatusApproval, ProviderAccess,
    ProviderDeploymentReadiness, ProviderDeploymentValidationRun, ProviderGovernanceAttentionItem,
    ProviderGovernanceSummary, ProviderHealth, ProviderPolicyGateCheck,
    ProviderPolicyGateEnforcement, ProviderPolicyGateReport, ProviderPolicyGateRun,
    ProviderPolicyGateRunAttentionItem, ProviderPolicyGateRunResponse,
    ProviderPolicyGateRunSummary, ProviderProductionRollbackRun, ProviderProductionRolloutRun,
    ProviderRecord, ProviderRuntimeStatus, ProviderStatusApprovalResponse,
    RequestProviderStatusApproval, RotateProviderApiKeyRef, RunProviderProductionRollback,
    RunProviderProductionRollout, UpdateProviderAccess, UpdateProviderStatus,
};
pub(crate) use types::remote_computer::{
    CreateRemoteComputer, CreateRemoteComputerAttachment, CreateRemoteComputerJobAssignment,
    CreateRemoteComputerLease, CreateRemoteComputerSidecarHeartbeat, CreateRemoteComputerStateLock,
    REMOTE_COMPUTER_RUNTIME_CLEANUP_CLAIM_UNTIL_MARKER, REMOTE_COMPUTER_RUNTIME_CLEANUP_MARKER,
    REMOTE_COMPUTER_RUNTIME_CLEANUP_RETRY_MARKER, ReleaseRemoteComputerStateLock, RemoteComputer,
    RemoteComputerAgentSandboxLiveEvidenceReadiness, RemoteComputerAgentSandboxReadiness,
    RemoteComputerArtifactDiscoverySidecarConfigReadiness, RemoteComputerAttachment,
    RemoteComputerAttentionItem, RemoteComputerAutoscalingReadiness,
    RemoteComputerExecutionTransportReadiness, RemoteComputerJobAssignment, RemoteComputerLease,
    RemoteComputerManifestReadiness, RemoteComputerProductionStateSyncReadiness,
    RemoteComputerReadinessReport, RemoteComputerReclaimRun, RemoteComputerSidecarHeartbeat,
    RemoteComputerSidecarRecoveryReadiness, RemoteComputerSidecarRecoveryRun,
    RemoteComputerSidecarRecoveryTarget, RemoteComputerSidecarSupervisionReadiness,
    RemoteComputerSidecarSupervisionRun, RemoteComputerStateFilesystemReadiness,
    RemoteComputerStateLock, RemoteComputerStateSyncValidationRun, RemoteComputerWarmPoolReadiness,
    UpdateRemoteComputerAttachment, UpdateRemoteComputerLease,
};
pub(crate) use types::scheduler::{
    SchedulerAttentionItem, SchedulerDeploymentReadiness, SchedulerDeploymentValidationRun,
    SchedulerDuePlan, SchedulerDuePlanItem, SchedulerDueRun, SchedulerOrchestrationSummary,
    SchedulerRetryPolicy, SchedulerRunDueRequest, SchedulerRunHistoryItem, SchedulerTaskError,
};
pub(crate) use types::semantic::{
    ContextPacketSemanticObject, CreateMemoryWritebackCandidates, CreateSemanticIngestionBatch,
    CreateSemanticLink, CreateSemanticObject, CreateSemanticSource, CreateSemanticSynthesisRun,
    ExpandSemanticLinksRequest, ExpandSemanticLinksResponse, FetchSemanticObjectRequest,
    FetchSemanticObjectResponse, FetchableSemanticObject, MemoryGovernanceAttentionItem,
    MemoryGovernanceObjectRef, MemoryGovernancePartition, MemoryGovernancePartitionDetail,
    MemoryGovernancePartitionQuery, MemoryGovernanceSummary, MemoryGovernanceWritebackQuery,
    MemoryGovernanceWritebackQueue, MemoryGovernanceWritebackRef, MemoryGovernanceWritebackSummary,
    MemoryWritebackCandidate, RenderedSemanticObject, ResolveSemanticConflictRequest,
    ReviewMemoryWritebackCandidate, RunSemanticDreamingRequest, SearchSemanticObjectsRequest,
    SearchSemanticObjectsResponse, SemanticAgingPolicySweep, SemanticGovernanceRunRequest,
    SemanticGovernanceRunResult, SemanticGraphConflict, SemanticGraphEdge, SemanticGraphNode,
    SemanticGraphPartition, SemanticGraphSnapshot, SemanticIngestionBatchResult,
    SemanticIngestionObjectRef, SemanticLink, SemanticObject, SemanticProductQuery,
    SemanticRetrievalBackendRegistry, SemanticRetrievalBackendStatus, SemanticSearchResponse,
    SemanticSearchResult, SemanticSource, SemanticSynthesisMemoryCandidateInput,
    SemanticSynthesisRunResult, SemanticSynthesisScheduleSweep, SemanticSynthesisScheduledRun,
    UpdateSemanticLink, UpdateSemanticObject, UpdateSemanticSource,
};
pub(crate) use types::session::{
    AddMessage, CreateSession, CreateSessionRequest, IncomingSessionEvent, SendSessionEvents,
    Session, SessionEvent, SessionListFilter, SessionLoopJob, SessionLoopJobStatus, SessionStatus,
    SessionThread, StreamEventsQuery,
};
pub(crate) use types::tenant::{
    AcceptTenantInvitation, AcceptedTenantInvitation, BootstrapTenantProvisioning,
    CreateMembership, CreateOrganization, CreateProject, CreateTeam, CreateTenantInvitation,
    Membership, Organization, Project, Team, TenantInvitation, TenantIsolationAttentionItem,
    TenantIsolationReadinessReport, TenantIsolationRlsReadiness, TenantIsolationScopedCounts,
    TenantIsolationTableCoverage, TenantProductionRoutingReadiness, TenantProvisioningResult,
    TenantRuntimeMode, TransferOrganizationOwnership,
};
pub(crate) use types::tool_call::ToolCall;
use types::tools::{
    ApprovalRequestTool, ArtifactCreateTool, ExecuteTool, FileReadTool, McpCallTool,
    SemanticLinkExpandTool, SemanticObjectFetchTool, SemanticObjectSearchTool, ShellExecTool,
    SqlQueryTool, SqlSchemaTool, ToolDescriptor,
};
pub(crate) use types::usage::{
    AcknowledgeCostAlertRequest, CostAlert, CostAlertAcknowledgement, CostAlertDelivery,
    CostAlertRoute, CostAlertRouteDelivery, CostAlertSmtpConfig, CostAlertSummary,
    CreateCostAlertRoute, CreateUsageRollup, ProviderBudgetExhaustionForecast,
    ProviderBudgetStatus, ProviderUsageSummary, ToolUsageSummary, UsageBudgetPressure,
    UsageFinanceAttentionItem, UsageFinanceDashboardSummary, UsageFinanceExportDelivery,
    UsageFinanceOperationAudit, UsageFinanceOperationsRun, UsageFinanceOperationsSummary,
    UsageFinanceProductionCloseReadiness, UsageForecastHorizon, UsageForecastSummary, UsageRollup,
    UsageSummary, UsageTrendPeriod, UsageTrendProvider, UsageTrendSummary,
};
pub(crate) use types::vault::{
    CreateSecretRecord, RotateSecretRecord, SecretProviderHealth, SecretRecord, VaultKmsReadiness,
    VaultKmsRecoveryReadiness, VaultKmsRecoveryValidationRun, VaultKmsRotationDetail,
    VaultKmsRotationRun, VaultProductionRotationReadiness, VaultReadinessAttentionItem,
    VaultReadinessCheck, VaultReadinessReport,
};
pub(crate) use types::worker::{
    K8sAutoscalingManifest, WorkerAutoscalingReadiness, WorkerJobSummary, WorkerK8sReadiness,
    WorkerLeaseSummary, WorkerLoadValidationEvidence, WorkerLoadValidationRun, WorkerModeReadiness,
    WorkerProductionOpsReadiness, WorkerQueueBackendReadiness, WorkerReadinessAttentionItem,
    WorkerReadinessReport,
};
pub(crate) use types::workflow::{
    AgentInboxEntry, AgentInboxSnapshot, AuthenticatedRuntimeBridgeContext, CancelWorkflowRun,
    ClaimWorkflowStepRun, ClaimWorkflowStepRunResponse, CreateRuntimeBridgeTokenInput,
    CreateTaskGrant, CreateWorkflowDefinition, CreateWorkflowRun, CreateWorkflowStepRun,
    RunDueWorkflowSteps, RunWorkflowStepRun, RunWorkflowStepRunResponse, RuntimeBridgeToken,
    RuntimeDelegatedAction, SanitizedRuntimeBridgeTokenView, SessionRuntimeRefs, TaskBoardItem,
    TaskBoardSnapshot, TaskGrant, UpdateWorkflowDefinition, UpdateWorkflowStepRun,
    WorkflowDefinition, WorkflowDelegatedActionView, WorkflowDelegationStepView,
    WorkflowDelegationSummary, WorkflowGraphConditionEvaluation, WorkflowGraphConsoleEdge,
    WorkflowGraphConsoleNode, WorkflowGraphFanInReadiness, WorkflowGraphNumericComparator,
    WorkflowGraphReadyStep, WorkflowGraphRetryPolicy, WorkflowGraphTimeComparator, WorkflowRun,
    WorkflowRunDelegationReadback, WorkflowRunGraphConsole, WorkflowScheduledStepActivationRun,
    WorkflowScheduledStepActivationSweep, WorkflowStepRun, WorkflowTransition,
    WorkflowTransitionFilter, WorkflowTransitionQuery,
};
pub(crate) use types::workflow_pack::{
    InstallWorkflowPack, ValidateWorkflowPack, WorkflowPackActionProjection,
    WorkflowPackArchiveRequest, WorkflowPackBinding, WorkflowPackConfigWizardPlanRequest,
    WorkflowPackConnectorAssessment, WorkflowPackConnectorLaneImpact,
    WorkflowPackConnectorLaneRequirement, WorkflowPackConnectorOperationContract,
    WorkflowPackConnectorOperationStatus, WorkflowPackConnectorOperationStatusInput,
    WorkflowPackConnectorQualityAssessment, WorkflowPackConnectorQualityAssessmentRequest,
    WorkflowPackConnectorQualityResult, WorkflowPackConnectorSecretRefStatus,
    WorkflowPackConnectorTenantBindingInput, WorkflowPackInstallation,
    WorkflowPackOnboardingAssessment, WorkflowPackOnboardingAssessmentRequest,
    WorkflowPackOnboardingProfileInput, WorkflowPackProfileAsset,
    WorkflowPackProfileAssetSaveRequest, WorkflowPackReleaseRequest, WorkflowPackRollbackRequest,
    WorkflowPackRuntimeObject, WorkflowPackStageRequest, WorkflowPackUpdateRequest,
    WorkflowPackWorkflowBudget, WorkflowPackWorkflowFile,
};
pub(crate) use usage_finance_runtime::*;
pub(crate) use usage_summary_runtime::*;
pub(crate) use vault_kms_runtime::*;
pub(crate) use vault_readiness_runtime::*;
pub(crate) use worker_execution_runtime::*;
pub(crate) use worker_load_validation::{
    execute_worker_load_validation, worker_load_validation_evidence,
};
#[cfg(test)]
pub(crate) use worker_load_validation::{
    execute_worker_load_validation_controller, worker_load_validation_evidence_from_audit_logs,
};
pub(crate) use worker_readiness::{
    build_worker_readiness, worker_autoscaling_readiness_from_manifests,
    worker_isolated_pool_configured_from_manifests, worker_k8s_readiness_from_manifests,
    worker_queue_backend_readiness,
};
pub(crate) use workflow_graph_advancement::*;
pub(crate) use workflow_graph_core::*;
pub(crate) use workflow_pack_runtime::*;
pub(crate) use workflow_step_execution::*;
pub(crate) use workflow_task_grants::*;

#[async_trait]
trait ToolExecutor: Send + Sync {
    fn descriptor(&self) -> ToolDescriptor;

    async fn execute(
        &self,
        state: &AppState,
        input: &ExecuteTool,
        tool_call: &ToolCall,
    ) -> Result<Value, AppError>;
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    trusted_ingress_token().map_err(|err| anyhow::anyhow!(err.message))?;
    validate_foundry_change_wake_ingress_startup().map_err(|err| anyhow::anyhow!(err.message))?;
    let process_role = ProcessRole::from_env()?;
    let state = build_state(process_role).await?;
    if process_role == ProcessRole::Worker {
        return worker_daemon::run_worker_daemon(state).await;
    }

    let app = build_router(state);

    let addr: SocketAddr = std::env::var("MDN_AGENTS_ADDR")
        .unwrap_or_else(|_| "127.0.0.1:8787".to_string())
        .parse()
        .context("invalid MDN_AGENTS_ADDR")?;
    let listener = tokio::net::TcpListener::bind(addr).await?;
    info!(%addr, "mdn-agents api listening");
    axum::serve(listener, app).await?;
    Ok(())
}

pub(crate) fn db_acquire_timeout_from_lookup<F>(lookup: F) -> Duration
where
    F: Fn(&str) -> Option<String>,
{
    let secs = lookup("MDN_AGENTS_DB_ACQUIRE_TIMEOUT_SECONDS")
        .and_then(|v| v.trim().parse::<u64>().ok())
        .filter(|&secs| secs > 0)
        .unwrap_or(10);
    Duration::from_secs(secs)
}

async fn build_state(process_role: ProcessRole) -> Result<AppState> {
    let require_postgres = process_role == ProcessRole::Worker;

    let workspace_root = std::env::var("MDN_AGENTS_WORKSPACE_ROOT")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from(".mdn-agents/workspaces"));
    tokio::fs::create_dir_all(&workspace_root).await?;
    let policy = load_policy_config("config/policy.stage1.yaml").await?;

    let tenant_id = runtime_tenant_id_from_env()?;
    let tenant_runtime_mode = tenant_runtime_mode_from_env()?;
    let store = match std::env::var("DATABASE_URL") {
        Ok(database_url) if !database_url.trim().is_empty() => {
            let default_tenant_id = tenant_id;
            let pool = PgPoolOptions::new()
                .max_connections(
                    std::env::var("MDN_AGENTS_DB_MAX_CONNECTIONS")
                        .ok()
                        .and_then(|v| v.parse().ok())
                        .unwrap_or(20),
                )
                .acquire_timeout(db_acquire_timeout_from_lookup(|key| {
                    std::env::var(key).ok()
                }))
                .idle_timeout(Some(Duration::from_secs(300)))
                .max_lifetime(Some(Duration::from_secs(1800)))
                .after_connect(move |conn, _meta| {
                    Box::pin(async move {
                        let tenant_id = current_request_tenant_id(default_tenant_id);
                        sqlx::query(
                            "SELECT set_config('mandoforge.tenant_id', $1, false),
                                    set_config('mandoforge.platform_admin', 'false', false)",
                        )
                        .bind(tenant_id.to_string())
                        .execute(&mut *conn)
                        .await?;
                        Ok(())
                    })
                })
                .before_acquire(move |conn, _meta| {
                    Box::pin(async move {
                        let tenant_id = current_request_tenant_id(default_tenant_id);
                        sqlx::query(
                            "SELECT set_config('mandoforge.tenant_id', $1, false),
                                    set_config('mandoforge.platform_admin', 'false', false)",
                        )
                        .bind(tenant_id.to_string())
                        .execute(&mut *conn)
                        .await?;
                        Ok(true)
                    })
                })
                .connect(&database_url)
                .await
                .context("failed to connect to Postgres")?;
            if process_role == ProcessRole::Api {
                run_startup_migrations(&pool, &database_url, tenant_runtime_mode).await?;
            } else {
                verify_migrations_applied(&pool, tenant_runtime_mode).await?;
            }
            if process_role.seeds_demo_data() {
                seed_demo_tenant(&pool, tenant_id).await?;
            }
            StoreBackend::Postgres(pool)
        }
        _ if require_postgres => anyhow::bail!(
            "MDN_AGENTS_PROCESS_ROLE=worker requires DATABASE_URL-backed Postgres state"
        ),
        _ if allow_in_memory_store_from_env() => StoreBackend::memory(),
        _ => anyhow::bail!(
            "DATABASE_URL is required; set MDN_AGENTS_ALLOW_IN_MEMORY_STORE=1 only for local development"
        ),
    };

    let execution_queue = execution_queue_from_env(&store, tenant_id)?;

    let state = AppState {
        process_role,
        store,
        execution_queue,
        execution_worker: execution_worker_from_env(),
        authorizer: Arc::new(RoleBasedAuthorizer),
        observability_config: ObservabilityConfig::from_env()
            .map_err(|error| anyhow::anyhow!(error.message))?,
        telemetry_exporter: telemetry_exporter_from_env()?,
        mcp_gateway_config: mcp_gateway_config_from_env()?,
        mcp_gateway_client: mcp_gateway_client_from_env()?,
        codex_app_server_config: codex_app_server_config_from_env()?,
        codex_app_server_client: codex_app_server_client_from_env()?,
        eval_judge_config: eval_judge_config_from_env()?,
        eval_judge_client: eval_judge_client_from_env()?,
        evolve_synthesizer: None,
        cost_alert_webhook_url: cost_alert_webhook_url_from_env(),
        cost_alert_email_relay_url: cost_alert_email_relay_url_from_env(),
        cost_alert_smtp_config: cost_alert_smtp_config_from_env(),
        approval_webhook_url: approval_webhook_url_from_env(),
        workspace_root,
        tenant_id,
        tenant_runtime_mode,
        policy: runtime_policy(policy),
    };
    if process_role.seeds_demo_data() {
        state
            .seed_demo_agent()
            .await
            .map_err(|error| anyhow::anyhow!(error.message))?;
    }
    Ok(state)
}

#[inline(never)]
fn merge_handler_router(
    router: Router<AppState>,
    builder: fn() -> Router<AppState>,
) -> Router<AppState> {
    router.merge(builder())
}

pub(crate) fn build_router(state: AppState) -> Router {
    let tenant_context_state = state.clone();
    let builders: &[fn() -> Router<AppState>] = &[
        handlers::deployment::router,
        handlers::agents::router,
        handlers::agent_releases::router,
        handlers::agent_handoffs::router,
        handlers::semantic::router,
        handlers::memory_governance::router,
        handlers::sessions::router,
        handlers::manager_plans::router,
        handlers::workflows::router,
        handlers::tools::router,
        handlers::tenant::router,
        handlers::collaboration::router,
        handlers::providers::router,
        handlers::mcp::router,
        handlers::policy::router,
        handlers::vault::router,
        handlers::codex_app_server::router,
        handlers::packs::router,
        handlers::github::router,
        handlers::eval::router,
        handlers::evolve_fleet::router,
        handlers::foundry::router,
        handlers::budget_ledger::router,
        handlers::usage::router,
        handlers::scheduler::router,
        handlers::observability::router,
        handlers::approvals::router,
        handlers::approval_notifications::router,
        handlers::execution_jobs::router,
        handlers::remote_computers::router,
        handlers::runtime_bridge::router,
        handlers::audit_logs::router,
    ];
    let mut router = Router::new();
    for &builder in builders {
        router = merge_handler_router(router, builder);
    }
    router
        .fallback_service(static_web_service())
        .route_layer(middleware::from_fn_with_state(
            tenant_context_state,
            tenant_context_middleware,
        ))
        .layer(http_compression_layer())
        .layer(api_cors_layer())
        .layer(middleware::from_fn(security_headers_middleware))
        .layer(TraceLayer::new_for_http())
        .with_state(state)
}

fn static_web_service() -> ServeDir {
    ServeDir::new(project_file_path("web").unwrap_or_else(|| PathBuf::from("web")))
        .precompressed_br()
        .precompressed_gzip()
}

fn http_compression_layer() -> CompressionLayer {
    CompressionLayer::new()
}

#[cfg(test)]
#[path = "main_tests.rs"]
mod tests;

#[cfg(test)]
mod web_compression_tests {
    use super::*;
    use axum::{
        body::{Body, to_bytes},
        http::{Request, StatusCode},
    };
    use tower::ServiceExt;

    fn built_wasm_filename() -> String {
        let web_dir = project_file_path("web").expect("web directory");
        std::fs::read_dir(web_dir)
            .expect("read web directory")
            .filter_map(Result::ok)
            .map(|entry| entry.file_name().to_string_lossy().to_string())
            .find(|name| name.ends_with(".wasm"))
            .expect("built .wasm asset in web/")
    }

    #[tokio::test]
    async fn static_wasm_serves_brotli_and_gzip_under_550kb_and_leaves_sse_uncompressed() {
        let wasm_file = built_wasm_filename();
        let app = Router::new()
            .route(
                "/api/events/sse-probe",
                get(|| async {
                    (
                        [(header::CONTENT_TYPE, "text/event-stream")],
                        "data: ok\n\n",
                    )
                }),
            )
            .fallback_service(static_web_service())
            .layer(http_compression_layer())
            .layer(middleware::from_fn(security_headers_middleware));

        let br_res = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(format!("/{wasm_file}"))
                    .header(header::ACCEPT_ENCODING, "br, gzip")
                    .body(Body::empty())
                    .expect("br request"),
            )
            .await
            .expect("br response");
        assert_eq!(br_res.status(), StatusCode::OK);
        assert_eq!(
            br_res
                .headers()
                .get(header::CONTENT_ENCODING)
                .and_then(|v| v.to_str().ok()),
            Some("br")
        );
        let br_bytes = to_bytes(br_res.into_body(), 4 * 1024 * 1024)
            .await
            .expect("br body");
        assert!(
            br_bytes.len() < 512 * 1024,
            "expected Brotli WASM wire size < 500 KiB, got {} bytes",
            br_bytes.len()
        );

        let gz_res = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(format!("/{wasm_file}"))
                    .header(header::ACCEPT_ENCODING, "gzip")
                    .body(Body::empty())
                    .expect("gzip request"),
            )
            .await
            .expect("gzip response");
        assert_eq!(gz_res.status(), StatusCode::OK);
        assert_eq!(
            gz_res
                .headers()
                .get(header::CONTENT_ENCODING)
                .and_then(|v| v.to_str().ok()),
            Some("gzip")
        );
        let gz_bytes = to_bytes(gz_res.into_body(), 4 * 1024 * 1024)
            .await
            .expect("gzip body");
        assert!(
            gz_bytes.len() < 600 * 1024,
            "expected Gzip WASM wire size < 600 KiB, got {} bytes",
            gz_bytes.len()
        );

        let sse_res = app
            .oneshot(
                Request::builder()
                    .uri("/api/events/sse-probe")
                    .header(header::ACCEPT_ENCODING, "br, gzip")
                    .body(Body::empty())
                    .expect("sse request"),
            )
            .await
            .expect("sse response");
        assert_eq!(sse_res.status(), StatusCode::OK);
        assert!(
            sse_res.headers().get(header::CONTENT_ENCODING).is_none(),
            "SSE text/event-stream must not be compressed/buffered"
        );
    }
}
