use super::*;
use std::str::FromStr;

use sqlx::postgres::PgConnectOptions;

#[tokio::test]
async fn migration_paths_include_stage2_migrations_in_order() {
    let paths = migration_paths().await.expect("migration paths");
    let names: Vec<_> = paths
        .iter()
        .filter_map(|path| path.file_name().and_then(|name| name.to_str()))
        .collect();

    assert!(names.contains(&"0001_core.sql"));
    assert!(names.contains(&"0003_stage2_governance.sql"));
    assert!(names.contains(&"0004_usage_rollups.sql"));
    assert!(names.contains(&"0005_approval_expiry.sql"));
    assert!(names.contains(&"0006_agent_releases.sql"));
    assert!(names.contains(&"0007_secret_records.sql"));
    assert!(names.contains(&"0008_policy_revisions.sql"));
    assert!(names.contains(&"0009_policy_revision_gates.sql"));
    assert!(names.contains(&"0010_approval_groups.sql"));
    assert!(names.contains(&"0011_cost_alert_routes.sql"));
    assert!(names.contains(&"0012_codex_app_server_runs.sql"));
    assert!(names.contains(&"0013_execution_job_retries.sql"));
    assert!(names.contains(&"0014_tenant_lifecycle_archive.sql"));
    assert!(names.contains(&"0015_tenant_invitations.sql"));
    assert!(names.contains(&"0016_organization_owner.sql"));
    assert!(names.contains(&"0017_agent_release_workflows.sql"));
    assert!(names.contains(&"0018_agent_release_automation.sql"));
    assert!(names.contains(&"0019_remote_computers.sql"));
    assert!(names.contains(&"0020_remote_computer_attachments.sql"));
    assert!(names.contains(&"0021_remote_computer_job_assignments.sql"));
    assert!(names.contains(&"0022_approval_notification_channel_policies.sql"));
    assert!(names.contains(&"0023_approval_notification_retries.sql"));
    assert!(names.contains(&"0024_tenant_rls_policies.sql"));
    assert!(names.contains(&"0025_remote_computer_state_locks.sql"));
    assert!(names.contains(&"0026_remote_computer_sidecar_heartbeats.sql"));
    assert!(names.contains(&"0027_agent_handoff_events.sql"));
    assert!(names.contains(&"0028_workflow_pack_installations.sql"));
    assert!(names.contains(&"0029_workflow_pack_profile_assets.sql"));
    assert!(names.contains(&"0030_agent_runtime_profiles.sql"));
    assert!(names.contains(&"0031_managed_agent_registry_fields.sql"));
    assert!(names.contains(&"0032_manager_agent_plans.sql"));
    assert!(names.contains(&"0033_agent_handoff_assignment_fields.sql"));
    assert!(names.contains(&"0034_agent_handoff_assignments.sql"));
    assert!(names.contains(&"0035_semantic_kernel.sql"));
    assert!(names.contains(&"0036_context_packets.sql"));
    assert!(names.contains(&"0037_memory_writeback_candidates.sql"));
    assert!(names.contains(&"0038_environments.sql"));
    assert!(names.contains(&"0039_session_loop_jobs.sql"));
    assert!(names.contains(&"0040_session_threads.sql"));
    assert!(names.contains(&"0041_session_loop_event_cursor.sql"));
    assert!(names.contains(&"0042_session_managed_statuses.sql"));
    assert!(names.contains(&"0050_managed_workflows.sql"));
    assert!(names.contains(&"0051_task_grants.sql"));
    assert!(names.contains(&"0052_approval_commit_tokens.sql"));
    assert!(names.contains(&"0053_workflow_transitions.sql"));
    assert!(names.contains(&"0054_workflow_pack_bindings.sql"));
    assert!(names.contains(&"0055_workflow_step_run_schedule.sql"));
    assert!(names.contains(&"0056_workflow_pack_runtime_objects.sql"));
    assert!(names.contains(&"0058_delegated_runtime_workflow_envelope.sql"));
    assert!(names.contains(&"0061_ontology_releases.sql"));
    assert!(names.contains(&"0064_agent_version_snapshot_fields.sql"));
    assert!(names.contains(&"0065_ontology_onboarding_runs.sql"));
    assert!(names.contains(&"0066_workflow_schedules.sql"));
    assert!(names.contains(&"0067_task_grants_constraints.sql"));
    assert!(names.contains(&"0068_remote_computer_active_lease_unique.sql"));
    assert!(names.contains(&"0069_ontology_release_workflow_triggers.sql"));
    assert!(names.contains(&"0070_ontology_release_workflow_trigger_skipped_status.sql"));
    assert!(names.contains(&"0071_ontology_release_current_status_unique.sql"));
    assert!(names.contains(&"0072_agent_version_runtime_snapshot.sql"));
    assert!(names.contains(&"0073_task_grant_budget_usage.sql"));
    assert!(names.contains(&"0074_task_grant_root_unique.sql"));
    assert!(names.contains(&"0075_agent_release_promoted_unique.sql"));
    assert!(names.contains(&"0076_drop_dynamic_workflow_plans.sql"));
    assert!(names.contains(&"0077_session_event_loop_projection.sql"));
    assert!(names.contains(&"0078_execution_completion_projection.sql"));
    assert!(names.contains(&"0079_workflow_step_claim_owner_version.sql"));
    assert!(names.contains(&"0080_session_status_constraints.sql"));
    assert!(names.contains(&"0081_ontology_sdk_applications.sql"));
    assert!(names.contains(&"0082_ontology_onboarding_source_datasets.sql"));
    assert!(names.contains(&"0083_runtime_adapter_delegation_state.sql"));
    assert!(names.contains(&"0084_drop_legacy_ontology_engine.sql"));
    assert!(names.contains(&"0085_runtime_bridge_and_delegation_actions.sql"));
    assert!(names.contains(&"0086_eval_evolve_proposals.sql"));
    assert!(names.contains(&"0087_eval_evolve_proposal_links.sql"));
    assert!(names.contains(&"0088_tenant_policy_runtime_state.sql"));
    assert!(names.contains(&"0089_foundry_ontology_dependencies.sql"));
    assert!(names.contains(&"0090_fde_proposals.sql"));
    assert!(names.contains(&"0091_session_interaction_events.sql"));
    assert!(names.contains(&"0092_foundry_change_wake_projection.sql"));
    assert!(names.contains(&"0093_fde_modes_and_proposal_artifacts.sql"));
    assert!(names.contains(&"0094_fde_proposal_apply_receipts.sql"));
    assert!(names.contains(&"0095_aifde_blocked_loop_scoping_and_assistant.sql"));
    assert!(names.contains(&"0096_evolve_jobs.sql"));
    assert!(names.contains(&"0097_evolve_release_identity_and_readback.sql"));
    assert!(names.contains(&"0098_evolve_compute_ml_loop.sql"));
    assert!(names.contains(&"0099_execution_jobs_retry_backoff.sql"));
    assert!(names.contains(&"0100_unified_budget_ledger.sql"));
    assert!(names.contains(&"0101_agent_handoff_completion_and_assignment_digest.sql"));
    assert!(names.contains(&"0102_session_origin.sql"));
    assert!(names.contains(&"0103_aip_eval_platform.sql"));
    assert!(names.contains(&"0104_aip_evolve_fleet.sql"));
    assert!(names.contains(&"0105_runtime_turns_projection.sql"));
    assert!(names.contains(&"0106_evolve_fleet_closed_loop.sql"));
    assert!(names.contains(&"0107_foundry_dependency_link_type_object_set_query.sql"));
    assert!(names.contains(&"0108_foundry_bridge_cursors_and_worker_fairshare.sql"));
    assert!(names.contains(&"0109_audit_logs_and_tool_calls_hot_indexes.sql"));
    assert!(names.contains(&"0110_budget_bucket_stripes.sql"));
    assert!(names.contains(&"0111_session_created_by.sql"));
    assert!(names.contains(&"0112_workflow_run_idempotency.sql"));
    assert!(names.contains(&"0113_terminal_delegated_session.sql"));
    assert!(names.contains(&"0114_session_person.sql"));
    assert!(names.contains(&"0115_direct_session_run.sql"));
    assert!(names.contains(&"0116_mixed_delegated_step.sql"));
    assert!(names.contains(&"0117_parallel_delegated_steps.sql"));
    assert!(
        names.windows(2).all(|window| window[0] <= window[1]),
        "migrations should run lexicographically: {names:?}"
    );
}

#[test]
fn foundry_bridge_cursors_and_worker_fairshare_migration_enforces_rls_and_indexes() {
    let migration = include_str!(
        "../../../../db/migrations/0108_foundry_bridge_cursors_and_worker_fairshare.sql"
    );
    assert!(migration.contains("CREATE TABLE IF NOT EXISTS foundry_bridge_cursors"));
    assert!(migration.contains("revision BIGINT NOT NULL DEFAULT 0"));
    assert!(migration.contains("ALTER TABLE foundry_bridge_cursors ENABLE ROW LEVEL SECURITY"));
    assert!(migration.contains("ALTER TABLE foundry_bridge_cursors FORCE ROW LEVEL SECURITY"));
    assert!(migration.contains("CREATE POLICY tenant_isolation_foundry_bridge_cursors"));
    assert!(migration.contains("'inbound_listeners'"));
    assert!(migration.contains("'subscribe_changes'"));
    assert!(migration.contains("'watch_machinery_process'"));
    assert!(migration.contains("idx_execution_jobs_tenant_fairshare_queued"));
    assert!(migration.contains("idx_session_loop_jobs_tenant_fairshare_queued"));
    assert!(migration.contains("CREATE TABLE IF NOT EXISTS worker_global_inflight_slots"));
    assert!(migration.contains("mandoforge_global_inflight_count"));
    assert!(migration.contains("active_runner_token UUID NULL"));
}

#[test]
fn aip_eval_platform_migration_enforces_rls_and_constraints() {
    let migration = include_str!("../../../../db/migrations/0103_aip_eval_platform.sql");
    assert!(migration.contains("ALTER COLUMN agent_id DROP NOT NULL"));
    assert!(migration.contains("ALTER COLUMN agent_version_id DROP NOT NULL"));
    assert!(migration.contains("ADD COLUMN IF NOT EXISTS target_kind"));
    assert!(migration.contains("ADD COLUMN IF NOT EXISTS target_ref"));
    assert!(migration.contains("ADD COLUMN IF NOT EXISTS trials_per_case"));
    assert!(migration.contains("ADD COLUMN IF NOT EXISTS max_cost_usd"));
    assert!(migration.contains("ADD COLUMN IF NOT EXISTS aggregate_stats"));
    assert!(migration.contains("chk_eval_runs_target_kind"));
    assert!(migration.contains("'foundry_workflow_revision'"));
    assert!(migration.contains("'foundry_function'"));
    assert!(migration.contains("'model_config'"));
    assert!(migration.contains("chk_eval_runs_trials_per_case"));
    assert!(migration.contains("chk_eval_runs_max_cost_usd"));
    assert!(migration.contains("CREATE TABLE IF NOT EXISTS eval_run_case_trials"));
    assert!(migration.contains("ALTER TABLE eval_run_case_trials ENABLE ROW LEVEL SECURITY"));
    assert!(migration.contains("ALTER TABLE eval_run_case_trials FORCE ROW LEVEL SECURITY"));
    assert!(migration.contains("CREATE POLICY tenant_isolation_eval_run_case_trials"));
}

#[test]
fn migration_checksum_is_content_addressed() {
    assert_eq!(
        db_bootstrap::migration_checksum("SELECT 1;"),
        db_bootstrap::migration_checksum("SELECT 1;")
    );
    assert_ne!(
        db_bootstrap::migration_checksum("SELECT 1;"),
        db_bootstrap::migration_checksum("SELECT 2;")
    );
}

#[test]
fn session_status_constraint_migration_is_fail_closed() {
    let migration = include_str!("../../../../db/migrations/0080_session_status_constraints.sql");
    assert!(migration.contains("ALTER COLUMN status SET DEFAULT 'idle'"));
    assert!(migration.contains(
        "CHECK (status IN ('idle', 'running', 'requires_action', 'rescheduling', 'terminated', 'failed'))"
    ));
    assert!(migration.contains("CHECK (status IN ('queued', 'running', 'completed', 'failed'))"));
}

#[test]
fn runtime_adapter_delegation_state_migration_constrains_status_and_adds_step_columns() {
    let migration =
        include_str!("../../../../db/migrations/0083_runtime_adapter_delegation_state.sql");
    assert!(migration.contains("workflow_runs_delegation_status_check"));
    assert!(migration.contains("'cancel_requested'"));
    assert!(migration.contains("'outcome_unknown'"));
    assert!(migration.contains("ADD COLUMN IF NOT EXISTS external_run_ref TEXT"));
    assert!(migration.contains("ADD COLUMN IF NOT EXISTS runtime_event_cursor TEXT"));
    assert!(migration.contains("ADD COLUMN IF NOT EXISTS resume_after_event_seq BIGINT"));
    assert!(migration.contains("ADD COLUMN IF NOT EXISTS active_attempt_id UUID"));
}

#[test]
fn runtime_bridge_migration_creates_rls_and_delegated_wakeup_guard() {
    let migration =
        include_str!("../../../../db/migrations/0085_runtime_bridge_and_delegation_actions.sql");
    assert!(migration.contains("CREATE TABLE IF NOT EXISTS runtime_bridge_tokens"));
    assert!(migration.contains("CREATE TABLE IF NOT EXISTS runtime_delegated_actions"));
    assert!(migration.contains("UNIQUE (tenant_id, session_id, idempotency_key)"));
    assert!(migration.contains("CHECK (action_kind IN ('tool', 'subgrant'))"));
    assert!(migration.contains("tenant_isolation_runtime_bridge_tokens"));
    assert!(migration.contains("tenant_isolation_runtime_delegated_actions"));
    assert!(migration.contains("NEW.payload ->> 'origin' = 'delegated_bridge'"));
    assert!(migration.contains("delegation_status = 'resumable'"));
    assert!(migration.contains("status = 'outcome_unknown'"));
    assert!(migration.contains("AND claimed_by_worker IS NULL"));
    assert!(migration.contains("AND claim_owner_version = 0"));
}

#[test]
fn parallel_delegated_step_migration_preserves_run_before_step_lock_order() {
    let migration = include_str!("../../../../db/migrations/0117_parallel_delegated_steps.sql");
    let (owner, trigger) = migration
        .split_once("CREATE OR REPLACE FUNCTION project_session_event_to_loop_job")
        .unwrap();
    assert!(
        owner.contains("s.status NOT IN ('completed','failed','skipped')")
            && owner
                .contains("step_status IN ('running','requires_action','cancelled','canceled')")
    );
    assert!(owner.contains("NOT IN ('cancel_requested','cancelled','canceled','outcome_unknown')"));
    assert!(trigger.contains("step.status = 'queued' AND step.resume_after_event_seq IS NOT NULL"));
    assert!(!trigger.contains("run.delegation_status = 'resumable'"));
    assert!(
        trigger.find("FOR NO KEY UPDATE").unwrap()
            < trigger.find("UPDATE workflow_step_runs").unwrap()
    );
}

#[test]
fn evolve_release_identity_and_readback_migration_enforces_artifact_digest_check() {
    let migration =
        include_str!("../../../../db/migrations/0097_evolve_release_identity_and_readback.sql");
    assert!(migration.contains("ALTER TABLE evolve_jobs"));
    assert!(migration.contains("delivery_mode TEXT NOT NULL DEFAULT 'behavior_config_only'"));
    assert!(
        migration.contains("CHECK (delivery_mode IN ('behavior_config_only', 'artifact_backed'))")
    );
    assert!(migration.contains("ALTER TABLE agent_releases"));
    assert!(migration.contains("ADD COLUMN IF NOT EXISTS candidate_digest TEXT NULL"));
    assert!(migration.contains("ADD COLUMN IF NOT EXISTS apollo_archive_digest TEXT NULL"));
    assert!(migration.contains("ADD COLUMN IF NOT EXISTS evolve_provenance_json JSONB NULL"));
    assert!(migration.contains("ADD COLUMN IF NOT EXISTS promotion_readback_json JSONB NULL"));
    assert!(migration.contains("chk_agent_releases_artifact_backed_digest"));
    assert!(
        migration.contains(
            "(apollo_archive_digest IS NULL OR apollo_archive_digest ~ '^[0-9a-f]{64}$')"
        )
    );
    assert!(
        migration
            .contains("(delivery_mode <> 'artifact_backed' OR apollo_archive_digest IS NOT NULL)")
    );
    assert!(migration.contains("idx_agent_releases_tenant_candidate_digest"));
}

#[test]
fn evolve_compute_ml_loop_migration_enforces_polymorphic_checks_four_eyes_and_rls() {
    let migration = include_str!("../../../../db/migrations/0098_evolve_compute_ml_loop.sql");
    assert!(migration.contains("ALTER TABLE evolve_jobs"));
    assert!(migration.contains("ALTER COLUMN agent_id DROP NOT NULL"));
    assert!(migration.contains("chk_evolve_jobs_target_kind"));
    assert!(migration.contains("chk_evolve_jobs_polymorphic_target"));
    assert!(migration.contains("uq_evolve_jobs_active_retrain_child"));
    assert!(migration.contains("uq_evolve_compute_releases_active_per_job"));
    assert!(migration.contains("delivery_mode = 'artifact_backed'"));
    assert!(migration.contains("ALTER TABLE evolve_job_rounds"));
    assert!(migration.contains("ALTER COLUMN parent_version_id DROP NOT NULL"));
    assert!(migration.contains("trg_evolve_job_rounds_target_check"));
    assert!(migration.contains("CREATE TABLE IF NOT EXISTS evolve_compute_releases"));
    assert!(migration.contains(
        "model_artifact_digest TEXT NOT NULL CHECK (model_artifact_digest ~ '^[0-9a-f]{64}$')"
    ));
    assert!(migration.contains(
        "apollo_archive_digest TEXT NOT NULL CHECK (apollo_archive_digest ~ '^[0-9a-f]{64}$')"
    ));
    assert!(migration.contains("delivery_mode TEXT NOT NULL DEFAULT 'artifact_backed' CHECK (delivery_mode = 'artifact_backed')"));
    assert!(migration.contains("chk_evolve_compute_releases_four_eyes"));
    assert!(migration.contains("rollback_partial_manual_required"));
    assert!(migration.contains("ALTER TABLE evolve_compute_releases ENABLE ROW LEVEL SECURITY"));
    assert!(migration.contains("ALTER TABLE evolve_compute_releases FORCE ROW LEVEL SECURITY"));
    assert!(migration.contains("tenant_isolation_evolve_compute_releases"));
}

#[test]
fn unified_budget_ledger_migration_enforces_five_levels_conservative_hold_immutability_and_rls() {
    let migration = include_str!("../../../../db/migrations/0100_unified_budget_ledger.sql");
    for table in [
        "budget_policies",
        "budget_buckets",
        "budget_kill_switches",
        "budget_reservations",
        "budget_ledger_entries",
    ] {
        assert!(migration.contains(&format!("CREATE TABLE IF NOT EXISTS {table}")));
        assert!(migration.contains(&format!("ALTER TABLE {table} ENABLE ROW LEVEL SECURITY")));
        assert!(migration.contains(&format!("ALTER TABLE {table} FORCE ROW LEVEL SECURITY")));
        assert!(migration.contains(&format!("tenant_isolation_{table}")));
    }
    assert!(migration.contains("VALUES ('global', NULL, 0, 'global', 'global')"));
    assert!(migration.contains(
        "CHECK (status IN ('reserved', 'dispatched', 'held_unknown', 'expired_held_unknown', 'settled'))"
    ));
    assert!(migration.contains("CHECK (lease_ttl_seconds BETWEEN 10 AND 3600)"));
    assert!(migration.contains(
        "CONSTRAINT uq_budget_reservations_tenant_idempotency UNIQUE (tenant_id, idempotency_key)"
    ));
    assert!(migration.contains("trg_budget_ledger_entries_immutable"));
    assert!(migration.contains("budget_ledger_entries rows are immutable"));
    assert!(migration.contains("created_by_subject"));
    assert!(migration.contains("created_by_principal_kind"));
    assert!(migration.contains("provider_request_id_bound BOOLEAN NOT NULL DEFAULT FALSE"));
    assert!(migration.contains("chk_budget_reservations_provider_request_id_bound"));
    assert!(migration.contains("mandoforge_is_platform_admin"));
}

#[test]
fn budget_bucket_stripes_migration_0110_enforces_signed_stripes_fk_and_forced_rls() {
    let migration = include_str!("../../../../db/migrations/0110_budget_bucket_stripes.sql");
    assert!(migration.contains("CREATE TABLE IF NOT EXISTS budget_bucket_stripes"));
    assert!(migration.contains(
        "bucket_key TEXT NOT NULL REFERENCES budget_buckets(bucket_key) ON DELETE CASCADE"
    ));
    assert!(migration.contains("stripe_idx SMALLINT NOT NULL CHECK (stripe_idx BETWEEN 0 AND 15)"));
    assert!(migration.contains("tenant_id UUID NULL REFERENCES tenants(id) ON DELETE CASCADE"));
    assert!(
        migration.contains("ALTER COLUMN rate_window_started_at SET DEFAULT TIMESTAMPTZ 'epoch'")
    );
    assert!(migration.contains("reserved_tokens BIGINT NOT NULL DEFAULT 0,"));
    assert!(migration.contains("settled_tokens BIGINT NOT NULL DEFAULT 0,"));
    assert!(migration.contains("reserved_cost_microusd BIGINT NOT NULL DEFAULT 0,"));
    assert!(migration.contains("settled_cost_microusd BIGINT NOT NULL DEFAULT 0,"));
    assert!(
        migration.contains("window_started_at TIMESTAMPTZ NOT NULL DEFAULT TIMESTAMPTZ 'epoch',")
    );
    assert!(migration.contains("window_requests BIGINT NOT NULL DEFAULT 0,"));
    assert!(migration.contains("window_tokens BIGINT NOT NULL DEFAULT 0,"));
    assert!(
        !migration.contains("JSONB"),
        "stripe table must remain strictly fixed-size O(1) scalar columns without JSONB"
    );
    // Individual stripe rows intentionally omit `>= 0` checks so `Policy ON -> Reserve -> Policy OFF -> Settle`
    // can write negative reserved/window deltas to a stripe while `bucket + SUM(stripes) >= 0` holds.
    for line in migration.lines() {
        let trimmed = line.trim();
        if trimmed.starts_with("reserved_tokens ")
            || trimmed.starts_with("settled_tokens ")
            || trimmed.starts_with("reserved_cost_microusd ")
            || trimmed.starts_with("settled_cost_microusd ")
            || trimmed.starts_with("window_requests ")
            || trimmed.starts_with("window_tokens ")
        {
            assert!(
                !trimmed.contains(">= 0"),
                "stripe delta column must remain signed BIGINT without >= 0 check: {trimmed}"
            );
        }
    }
    assert!(migration.contains("PRIMARY KEY (bucket_key, stripe_idx)"));
    assert!(migration.contains("idx_budget_bucket_stripes_tenant"));
    assert!(migration.contains("ON budget_bucket_stripes (tenant_id, bucket_key)"));
    assert!(migration.contains("ALTER TABLE budget_bucket_stripes ENABLE ROW LEVEL SECURITY"));
    assert!(migration.contains("ALTER TABLE budget_bucket_stripes FORCE ROW LEVEL SECURITY"));
    assert!(migration.contains("CREATE POLICY tenant_isolation_budget_bucket_stripes_select"));
    assert!(migration.contains("CREATE POLICY tenant_isolation_budget_bucket_stripes_insert"));
    assert!(migration.contains("CREATE POLICY tenant_isolation_budget_bucket_stripes_update"));
    assert!(migration.contains("CREATE POLICY tenant_isolation_budget_bucket_stripes_delete"));
    assert!(migration.contains("mandoforge_current_tenant_id()"));
    assert!(migration.contains("mandoforge_is_platform_admin()"));
}

#[test]
fn eval_evolve_proposals_migration_enforces_rls_and_status_check() {
    let migration = include_str!("../../../../db/migrations/0086_eval_evolve_proposals.sql");
    assert!(migration.contains("CREATE TABLE IF NOT EXISTS eval_evolve_proposals"));
    assert!(migration.contains(
        "CHECK (\n        status IN ('draft', 'verified', 'rejected_by_gate', 'rejected')"
    ));
    assert!(migration.contains("tenant_isolation_eval_evolve_proposals"));
    assert!(migration.contains("FORCE ROW LEVEL SECURITY"));
}

#[test]
fn eval_evolve_proposal_links_migration_adds_nullable_governance_fks() {
    let migration = include_str!("../../../../db/migrations/0087_eval_evolve_proposal_links.sql");
    assert!(migration.contains("ALTER TABLE eval_evolve_proposals"));
    assert!(migration.contains(
        "ADD COLUMN IF NOT EXISTS policy_revision_id UUID NULL REFERENCES policy_revisions(id) ON DELETE SET NULL"
    ));
    assert!(migration.contains(
        "ADD COLUMN IF NOT EXISTS release_request_id UUID NULL REFERENCES agent_releases(id) ON DELETE SET NULL"
    ));
    assert!(migration.contains("uq_eval_evolve_proposals_policy_revision"));
    assert!(migration.contains("uq_eval_evolve_proposals_release_request"));
}

#[test]
fn evolve_jobs_migration_enforces_rls_constraints_and_unique_rounds() {
    let migration = include_str!("../../../../db/migrations/0096_evolve_jobs.sql");
    assert!(migration.contains("CREATE TABLE IF NOT EXISTS evolve_jobs"));
    assert!(migration.contains("CREATE TABLE IF NOT EXISTS evolve_job_rounds"));
    assert!(migration.contains(
        "objective IN ('minimize_cost', 'minimize_latency', 'maximize_quality', 'balanced')"
    ));
    assert!(migration.contains("'completed_winner'"));
    assert!(migration.contains("'completed_no_better_candidate'"));
    assert!(migration.contains("'budget_exhausted'"));
    assert!(
        migration
            .contains("CONSTRAINT uq_evolve_job_rounds_job_round UNIQUE (job_id, round_number)")
    );
    assert!(migration.contains("tenant_isolation_evolve_jobs"));
    assert!(migration.contains("tenant_isolation_evolve_job_rounds"));
    assert!(migration.contains("FORCE ROW LEVEL SECURITY"));
}

#[test]
fn tenant_policy_runtime_state_migration_enforces_rls_and_rollout_bounds() {
    let migration = include_str!("../../../../db/migrations/0088_tenant_policy_runtime_state.sql");
    assert!(migration.contains("CREATE TABLE IF NOT EXISTS tenant_policy_runtime_state"));
    assert!(migration.contains("REFERENCES policy_revisions(id) ON DELETE RESTRICT"));
    assert!(migration.contains("staged_rollout_percent >= 0 AND staged_rollout_percent <= 99"));
    assert!(
        migration
            .contains("CHECK ((staged_revision_id IS NULL) = (staged_rollout_percent IS NULL))")
    );
    assert!(migration.contains("tenant_isolation_tenant_policy_runtime_state"));
    assert!(migration.contains("FORCE ROW LEVEL SECURITY"));
}

#[test]
fn foundry_ontology_dependencies_migration_enforces_rls_and_constraints() {
    let migration =
        include_str!("../../../../db/migrations/0089_foundry_ontology_dependencies.sql");
    assert!(migration.contains("CREATE TABLE IF NOT EXISTS foundry_ontology_dependencies"));
    assert!(migration.contains("CHECK (target_kind IN ('workflow_definition', 'eval_dataset'))"));
    assert!(migration.contains("uq_foundry_ontology_dependencies_binding"));
    assert!(migration.contains("tenant_isolation_foundry_ontology_dependencies"));
    assert!(migration.contains("ENABLE ROW LEVEL SECURITY"));
    assert!(migration.contains("FORCE ROW LEVEL SECURITY"));
}

#[test]
fn workflow_step_claim_owner_migration_fails_legacy_running_claims_closed() {
    let migration =
        include_str!("../../../../db/migrations/0079_workflow_step_claim_owner_version.sql");
    assert!(migration.contains("SET status = CASE WHEN status = 'running' THEN 'failed'"));
    assert!(migration.contains("'status', 'outcome_unknown'"));
    assert!(migration.contains("'action', 'manual_reconciliation_required'"));
    assert!(migration.contains("SET status = 'requires_action'"));
    assert!(migration.contains("SET status = 'cancelled'"));
    assert!(migration.contains("step.workflow_run_id = task_grant.workflow_run_id"));
    assert!(!migration.contains("root_task_grant_id IS DISTINCT FROM task_grant.id"));
    assert!(!migration.contains("THEN 'queued'"));
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_migration_ledger_is_idempotent_and_rejects_checksum_drift() {
    let database_url = std::env::var("MDN_AGENTS_TEST_POSTGRES_URL")
        .expect("MDN_AGENTS_TEST_POSTGRES_URL is required");
    let pool = PgPoolOptions::new()
        .max_connections(2)
        .connect(&database_url)
        .await
        .expect("connect test postgres");
    run_migrations(&pool).await.expect("apply migrations");
    verify_migrations_applied(&pool, TenantRuntimeMode::SingleRuntimeTenant)
        .await
        .expect("runtime database must verify the exact migration ledger");
    let constraints: Vec<(String, bool)> = sqlx::query_as(
        "SELECT conname, convalidated
         FROM pg_constraint
         WHERE (conrelid = 'sessions'::regclass AND conname = 'sessions_status_check')
            OR (conrelid = 'session_loop_jobs'::regclass
                AND conname = 'session_loop_jobs_status_check')
         ORDER BY conname",
    )
    .fetch_all(&pool)
    .await
    .expect("read session status constraints");
    assert_eq!(
        constraints,
        vec![
            ("session_loop_jobs_status_check".to_string(), true),
            ("sessions_status_check".to_string(), true),
        ]
    );
    let session_status_default: Option<String> = sqlx::query_scalar(
        "SELECT column_default
         FROM information_schema.columns
         WHERE table_schema = current_schema()
           AND table_name = 'sessions'
           AND column_name = 'status'",
    )
    .fetch_one(&pool)
    .await
    .expect("read session status default");
    assert_eq!(session_status_default.as_deref(), Some("'idle'::text"));
    let suffix = Uuid::new_v4().simple().to_string();
    let table_name = format!("mdn_agents_migration_ledger_{suffix}");
    let filename = format!("9999_migration_ledger_{suffix}.sql");
    let directory = std::env::temp_dir().join(format!("mdn-agents-migrations-{suffix}"));
    fs::create_dir_all(&directory).expect("create temporary migration directory");
    let path = directory.join(&filename);
    fs::write(
        &path,
        format!("CREATE TABLE {table_name} (id INTEGER PRIMARY KEY);"),
    )
    .expect("write test migration");

    run_migrations_from_paths(&pool, vec![path.clone()])
        .await
        .expect("apply migration once");
    run_migrations_from_paths(&pool, vec![path.clone()])
        .await
        .expect("reapply unchanged migration");

    fs::write(
        &path,
        format!("ALTER TABLE {table_name} ADD COLUMN changed BOOLEAN;"),
    )
    .expect("mutate test migration");
    let error = run_migrations_from_paths(&pool, vec![path])
        .await
        .expect_err("changed migration must fail closed");
    assert!(error.to_string().contains("migration checksum mismatch"));

    sqlx::query(&format!("DROP TABLE IF EXISTS {table_name}"))
        .execute(&pool)
        .await
        .expect("drop test table");
    sqlx::query("DELETE FROM schema_migrations WHERE filename = $1")
        .bind(filename)
        .execute(&pool)
        .await
        .expect("remove test ledger row");
    fs::remove_dir_all(directory).expect("remove temporary migration directory");
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_migration_connection_must_target_runtime_database() -> Result<()> {
    let database_url = std::env::var("MDN_AGENTS_TEST_POSTGRES_URL")
        .expect("MDN_AGENTS_TEST_POSTGRES_URL is required");
    let runtime_pool = PgPoolOptions::new()
        .max_connections(1)
        .connect(&database_url)
        .await?;
    let migration_pool = PgPoolOptions::new()
        .max_connections(1)
        .connect(&database_url)
        .await?;

    db_bootstrap::verify_same_database(&runtime_pool, &migration_pool).await?;

    let runtime_database: String = sqlx::query_scalar("SELECT current_database()")
        .fetch_one(&runtime_pool)
        .await?;
    let other_database = if runtime_database == "postgres" {
        "template1"
    } else {
        "postgres"
    };
    let other_pool = PgPoolOptions::new()
        .max_connections(1)
        .connect_with(PgConnectOptions::from_str(&database_url)?.database(other_database))
        .await?;
    let error = db_bootstrap::verify_same_database(&runtime_pool, &other_pool)
        .await
        .expect_err("a migration connection to another database must fail closed");
    assert!(
        error
            .to_string()
            .contains("must target the same PostgreSQL database")
    );

    other_pool.close().await;
    migration_pool.close().await;
    runtime_pool.close().await;
    Ok(())
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_migration_runner_rejects_tenant_scoped_data_visibility() -> Result<()> {
    let database_url = std::env::var("MDN_AGENTS_TEST_POSTGRES_URL")
        .expect("MDN_AGENTS_TEST_POSTGRES_URL is required");
    let admin_pool = PgPoolOptions::new()
        .max_connections(2)
        .connect(&database_url)
        .await?;
    run_migrations(&admin_pool).await?;

    let suffix = Uuid::new_v4().simple().to_string();
    let role_name = format!("mdn_agents_scoped_migration_{}", &suffix[..16]);
    let table_name = format!("mdn_agents_scoped_migration_{suffix}");
    let policy_name = format!("tenant_isolation_{table_name}");
    let filename = format!("9998_scoped_migration_{suffix}.sql");
    let directory = std::env::temp_dir().join(format!("mdn-agents-migrations-{suffix}"));
    fs::create_dir_all(&directory)?;
    let path = directory.join(&filename);
    fs::write(&path, format!("UPDATE {table_name} SET migrated = TRUE;"))?;

    sqlx::raw_sql(&format!(
        "CREATE ROLE {role_name} NOLOGIN NOBYPASSRLS;
         CREATE TABLE {table_name} (tenant_id UUID NOT NULL, migrated BOOLEAN NOT NULL DEFAULT FALSE);
         ALTER TABLE {table_name} ENABLE ROW LEVEL SECURITY;
         ALTER TABLE {table_name} FORCE ROW LEVEL SECURITY;
         CREATE POLICY {policy_name} ON {table_name}
             USING (tenant_id = mandoforge_current_tenant_id())
             WITH CHECK (tenant_id = mandoforge_current_tenant_id());
         GRANT USAGE, CREATE ON SCHEMA public TO {role_name};
         GRANT SELECT, UPDATE ON {table_name} TO {role_name};
         GRANT SELECT, INSERT ON schema_migrations TO {role_name};"
    ))
    .execute(&admin_pool)
    .await?;
    let tenant_a = Uuid::new_v4();
    let tenant_b = Uuid::new_v4();
    sqlx::query(&format!(
        "INSERT INTO {table_name} (tenant_id) VALUES ($1), ($2)"
    ))
    .bind(tenant_a)
    .bind(tenant_b)
    .execute(&admin_pool)
    .await?;

    let role_setting = format!("SET ROLE {role_name}");
    let tenant_setting = format!("SET mandoforge.tenant_id = '{tenant_a}'");
    let scoped_pool = PgPoolOptions::new()
        .max_connections(1)
        .after_connect(move |connection, _| {
            let role_setting = role_setting.clone();
            let tenant_setting = tenant_setting.clone();
            Box::pin(async move {
                connection.execute(role_setting.as_str()).await?;
                connection.execute(tenant_setting.as_str()).await?;
                Ok(())
            })
        })
        .connect(&database_url)
        .await?;
    let error = run_migrations_from_paths(&scoped_pool, vec![path])
        .await
        .expect_err("global migration must not be recorded through one tenant's RLS view");
    let error_chain = format!("{error:#}");
    anyhow::ensure!(
        error_chain.contains("row-level security"),
        "unexpected migration failure: {error_chain}"
    );
    scoped_pool.close().await;

    let migrated_count: i64 =
        sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {table_name} WHERE migrated"))
            .fetch_one(&admin_pool)
            .await?;
    anyhow::ensure!(migrated_count == 0);
    let ledger_count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM schema_migrations WHERE filename = $1")
            .bind(&filename)
            .fetch_one(&admin_pool)
            .await?;
    anyhow::ensure!(ledger_count == 0);

    sqlx::raw_sql(&format!(
        "DROP OWNED BY {role_name};
         DROP ROLE {role_name};
         DROP TABLE {table_name};"
    ))
    .execute(&admin_pool)
    .await?;
    fs::remove_dir_all(directory)?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_session_event_trigger_and_explicit_projection_converge() -> Result<()> {
    let database_url = std::env::var("MDN_AGENTS_TEST_POSTGRES_URL")
        .expect("MDN_AGENTS_TEST_POSTGRES_URL is required");
    let bootstrap_pool = PgPoolOptions::new()
        .max_connections(2)
        .connect(&database_url)
        .await?;
    run_migrations(&bootstrap_pool).await?;
    drop(bootstrap_pool);

    let tenant_id = Uuid::new_v4();
    let agent_id = Uuid::new_v4();
    let session_id = Uuid::new_v4();
    let tenant_setting = format!("SET mandoforge.tenant_id = '{tenant_id}'");
    let pool = PgPoolOptions::new()
        .max_connections(2)
        .after_connect(move |connection, _| {
            let tenant_setting = tenant_setting.clone();
            Box::pin(async move {
                connection.execute(tenant_setting.as_str()).await?;
                Ok(())
            })
        })
        .connect(&database_url)
        .await?;

    let outcome: Result<()> = async {
        sqlx::query("INSERT INTO tenants (id, name, slug) VALUES ($1, $2, $3)")
            .bind(tenant_id)
            .bind("Session event projection test")
            .bind(format!("session-event-projection-{}", tenant_id.simple()))
            .execute(&pool)
            .await?;
        sqlx::query(
            "INSERT INTO agents (id, tenant_id, name, kind, provider, model, system_prompt)
             VALUES ($1, $2, $3, 'orchestrator', 'test', 'test', '')",
        )
        .bind(agent_id)
        .bind(tenant_id)
        .bind("Session event projection test agent")
        .execute(&pool)
        .await?;
        sqlx::query(
            "INSERT INTO sessions (id, tenant_id, agent_id, title, status)
             VALUES ($1, $2, $3, $4, 'idle')",
        )
        .bind(session_id)
        .bind(tenant_id)
        .bind(agent_id)
        .bind("Session event projection test session")
        .execute(&pool)
        .await?;

        let exporter = Arc::new(RecordingTelemetryExporter::default());
        let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
        state.store = StoreBackend::Postgres(pool.clone());
        state.execution_queue = ExecutionQueue::postgres(pool.clone(), tenant_id);
        state.tenant_id = tenant_id;
        state.observability_config.otlp_endpoint = Some("http://otel.test".to_string());
        state.telemetry_exporter = exporter.clone();

        state
            .append_event(
                "user",
                None,
                session_id,
                "user.message",
                json!({"message": "one"}),
            )
            .await
            .map_err(|error| anyhow::anyhow!(error.message))?;
        let second_event = state
            .append_event(
                "user",
                None,
                session_id,
                "user.message",
                json!({"message": "two"}),
            )
            .await
            .map_err(|error| anyhow::anyhow!(error.message))?;
        let explicit_job = project_session_event_to_loop(&state, &second_event)
            .await
            .map_err(|error| anyhow::anyhow!(error.message))?;
        anyhow::ensure!(
            explicit_job.is_none(),
            "database trigger projection should suppress explicit replay"
        );

        let jobs = state
            .list_session_loop_jobs()
            .await
            .map_err(|error| anyhow::anyhow!(error.message))?;
        anyhow::ensure!(
            jobs.len() == 1,
            "expected one converged queued job: {jobs:?}"
        );
        let first_job = &jobs[0];
        anyhow::ensure!(first_job.status == SessionLoopJobStatus::Queued);
        anyhow::ensure!(first_job.pending_event_seq_start == Some(1));
        anyhow::ensure!(first_job.pending_event_seq_end == Some(2));

        state
            .start_session_loop_job(first_job.id, "projection-test-worker")
            .await
            .map_err(|error| anyhow::anyhow!(error.message))?;
        let next_event = state
            .append_event(
                "user",
                None,
                session_id,
                "user.message",
                json!({"message": "three"}),
            )
            .await
            .map_err(|error| anyhow::anyhow!(error.message))?;

        let jobs = state
            .list_session_loop_jobs()
            .await
            .map_err(|error| anyhow::anyhow!(error.message))?;
        let running = jobs
            .iter()
            .filter(|job| job.status == SessionLoopJobStatus::Running)
            .collect::<Vec<_>>();
        let queued = jobs
            .iter()
            .filter(|job| job.status == SessionLoopJobStatus::Queued)
            .collect::<Vec<_>>();
        anyhow::ensure!(running.len() == 1, "expected one running job: {jobs:?}");
        anyhow::ensure!(queued.len() == 1, "expected one queued job: {jobs:?}");
        anyhow::ensure!(
            queued[0].pending_event_seq_start
                == running[0].pending_event_seq_end.map(|seq| seq + 1)
        );
        anyhow::ensure!(queued[0].pending_event_seq_end == Some(next_event.seq));

        let interleaved_session_id = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO sessions (id, tenant_id, agent_id, title, status)
             VALUES ($1, $2, $3, 'Interleaved execution projection', 'idle')",
        )
        .bind(interleaved_session_id)
        .bind(tenant_id)
        .bind(agent_id)
        .execute(&pool)
        .await?;
        let tool_call_ids = [Uuid::new_v4(), Uuid::new_v4()];
        let approval_ids = [Uuid::new_v4(), Uuid::new_v4()];
        for index in 0..2 {
            sqlx::query(
                "INSERT INTO tool_calls
                    (id, tenant_id, session_id, tool_name, args, status, risk_level, policy_decision)
                 VALUES ($1, $2, $3, 'shell.exec', '{}'::jsonb, 'running', 'medium', '{}'::jsonb)",
            )
            .bind(tool_call_ids[index])
            .bind(tenant_id)
            .bind(interleaved_session_id)
            .execute(&pool)
            .await?;
            sqlx::query(
                "INSERT INTO approvals
                    (id, tenant_id, session_id, tool_call_id, action, risk_level, reason, status)
                 VALUES ($1, $2, $3, $4, 'shell.exec', 'medium', 'interleaving test', 'approved')",
            )
            .bind(approval_ids[index])
            .bind(tenant_id)
            .bind(interleaved_session_id)
            .bind(tool_call_ids[index])
            .execute(&pool)
            .await?;
        }
        let mut executing_jobs = Vec::new();
        let mut result_events = Vec::new();
        for index in 0..2 {
            let job = state
                .execution_queue
                .enqueue(ExecutionJobRequest {
                    session_id: interleaved_session_id,
                    environment_id: None,
                    approval_id: approval_ids[index],
                    tool_call_id: tool_call_ids[index],
                    tool_name: "shell.exec".to_string(),
                    max_attempts: None,
                })
                .await
                .map_err(|error| anyhow::anyhow!(error.message))?;
            let running = state
                .execution_queue
                .start(job.id, "postgres-interleaving-worker")
                .await
                .map_err(|error| anyhow::anyhow!(error.message))?;
            let executing = state
                .execution_queue
                .begin_executing_started(
                    job.id,
                    "postgres-interleaving-worker",
                    running.claim_generation,
                )
                .await
                .map_err(|error| anyhow::anyhow!(error.message))?;
            let result = state
                .append_event_once_for_execution_claim(
                    &executing,
                    ExecutionJobStatus::Executing,
                    Uuid::new_v4(),
                    "tool",
                    Some(tool_call_ids[index]),
                    interleaved_session_id,
                    "tool.result",
                    json!({
                        "execution_job_id": executing.id,
                        "tool_call_id": tool_call_ids[index],
                        "tool": executing.tool_name,
                        "content": {"approval": "approved", "index": index},
                        "execution_outcome_known": true,
                        "attempt_count": executing.attempt_count,
                        "claim_generation": executing.claim_generation
                    }),
                )
                .await
                .map_err(|error| anyhow::anyhow!(error.message))?;
            executing_jobs.push(executing);
            result_events.push(result);
        }
        for (index, executing) in executing_jobs.iter().enumerate() {
            let finalizing = state
                .execution_queue
                .begin_finalizing_started(
                    executing.id,
                    "postgres-interleaving-worker",
                    executing.claim_generation,
                    None,
                    json!({"stage": "tool_execution"}),
                )
                .await
                .map_err(|error| anyhow::anyhow!(error.message))?;
            let finished = state
                .execution_queue
                .finish_finalizing_started(
                    executing.id,
                    "postgres-interleaving-worker",
                    finalizing.claim_generation,
                    false,
                )
                .await
                .map_err(|error| anyhow::anyhow!(error.message))?;
            execution::publish_execution_completion_tail(&state, &finished)
                .await
                .map_err(|error| anyhow::anyhow!(error.message))?;
            let interleaved_jobs = state
                .list_session_loop_jobs()
                .await
                .map_err(|error| anyhow::anyhow!(error.message))?
                .into_iter()
                .filter(|job| job.session_id == interleaved_session_id)
                .collect::<Vec<_>>();
            if index == 0 {
                anyhow::ensure!(
                    interleaved_jobs.is_empty(),
                    "first completion must stay blocked by the second result: {interleaved_jobs:?}"
                );
            } else {
                anyhow::ensure!(interleaved_jobs.len() == 1);
                let completion_seq = state
                    .list_events(interleaved_session_id)
                    .await
                    .map_err(|error| anyhow::anyhow!(error.message))?
                    .into_iter()
                    .filter(|event| event.event_type == "execution.completed")
                    .map(|event| event.seq)
                    .max()
                    .context("latest completion event")?;
                anyhow::ensure!(
                    interleaved_jobs[0].pending_event_seq_start == Some(result_events[0].seq)
                );
                anyhow::ensure!(
                    interleaved_jobs[0].pending_event_seq_end == Some(completion_seq)
                );
            }
        }
        let completion_telemetry_count = exporter
            .events
            .lock()
            .await
            .iter()
            .filter(|event| event.name == "execution.completed")
            .count();
        anyhow::ensure!(completion_telemetry_count == 2);

        let failure_session_id = Uuid::new_v4();
        let failure_tool_call_id = Uuid::new_v4();
        let failure_approval_id = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO sessions (id, tenant_id, agent_id, title, status)
             VALUES ($1, $2, $3, 'Failed execution projection', 'requires_action')",
        )
        .bind(failure_session_id)
        .bind(tenant_id)
        .bind(agent_id)
        .execute(&pool)
        .await?;
        sqlx::query(
            "INSERT INTO tool_calls
                (id, tenant_id, session_id, tool_name, args, status, risk_level, policy_decision)
             VALUES ($1, $2, $3, 'shell.exec', '{}'::jsonb, 'running', 'medium', '{}'::jsonb)",
        )
        .bind(failure_tool_call_id)
        .bind(tenant_id)
        .bind(failure_session_id)
        .execute(&pool)
        .await?;
        sqlx::query(
            "INSERT INTO approvals
                (id, tenant_id, session_id, tool_call_id, action, risk_level, reason, status)
             VALUES ($1, $2, $3, $4, 'shell.exec', 'medium', 'failure test', 'approved')",
        )
        .bind(failure_approval_id)
        .bind(tenant_id)
        .bind(failure_session_id)
        .bind(failure_tool_call_id)
        .execute(&pool)
        .await?;
        let failure_job = state
            .execution_queue
            .enqueue(ExecutionJobRequest {
                session_id: failure_session_id,
                environment_id: None,
                approval_id: failure_approval_id,
                tool_call_id: failure_tool_call_id,
                tool_name: "shell.exec".to_string(),
                max_attempts: None,
            })
            .await
            .map_err(|error| anyhow::anyhow!(error.message))?;
        let failure_running = state
            .execution_queue
            .start(failure_job.id, "postgres-failure-worker")
            .await
            .map_err(|error| anyhow::anyhow!(error.message))?;
        let failure_executing = state
            .execution_queue
            .begin_executing_started(
                failure_job.id,
                "postgres-failure-worker",
                failure_running.claim_generation,
            )
            .await
            .map_err(|error| anyhow::anyhow!(error.message))?;
        let failure_finalizing = state
            .execution_queue
            .begin_finalizing_started(
                failure_job.id,
                "postgres-failure-worker",
                failure_executing.claim_generation,
                Some("known failure"),
                json!({"stage": "tool_known_failure"}),
            )
            .await
            .map_err(|error| anyhow::anyhow!(error.message))?;
        let failed = state
            .execution_queue
            .finish_finalizing_started(
                failure_job.id,
                "postgres-failure-worker",
                failure_finalizing.claim_generation,
                false,
            )
            .await
            .map_err(|error| anyhow::anyhow!(error.message))?;
        anyhow::ensure!(failed.status == ExecutionJobStatus::Failed);
        let failure_event = state
            .list_events(failure_session_id)
            .await
            .map_err(|error| anyhow::anyhow!(error.message))?
            .into_iter()
            .find(|event| execution_failure_event_matches_job(event, &failed))
            .context("trusted execution failure event")?;
        let failure_jobs = state
            .list_session_loop_jobs()
            .await
            .map_err(|error| anyhow::anyhow!(error.message))?
            .into_iter()
            .filter(|job| job.session_id == failure_session_id)
            .collect::<Vec<_>>();
        anyhow::ensure!(failure_jobs.len() == 1, "expected one failure projection");
        anyhow::ensure!(failure_jobs[0].trigger_event_id == Some(failure_event.id));
        anyhow::ensure!(failure_jobs[0].reason == "approved execution failed");
        execution::publish_execution_failure_tail(&state, &failed)
            .await
            .map_err(|error| anyhow::anyhow!(error.message))?;
        let failure_telemetry_count = exporter
            .events
            .lock()
            .await
            .iter()
            .filter(|event| event.name == "execution.failed")
            .count();
        anyhow::ensure!(failure_telemetry_count == 1);
        Ok(())
    }
    .await;

    let cleanup: Result<()> = async {
        let mut transaction = pool.begin().await?;
        for table in [
            "session_loop_jobs",
            "execution_jobs",
            "approvals",
            "tool_calls",
            "session_events",
            "sessions",
            "agents",
        ] {
            sqlx::query(&format!("DELETE FROM {table} WHERE tenant_id = $1"))
                .bind(tenant_id)
                .execute(&mut *transaction)
                .await?;
        }
        sqlx::query("DELETE FROM tenants WHERE id = $1")
            .bind(tenant_id)
            .execute(&mut *transaction)
            .await?;
        transaction.commit().await?;
        Ok(())
    }
    .await;
    cleanup?;
    outcome
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_execution_completion_migration_backfills_safe_legacy_range() -> Result<()> {
    let database_url = std::env::var("MDN_AGENTS_TEST_POSTGRES_URL")
        .expect("MDN_AGENTS_TEST_POSTGRES_URL is required");
    let bootstrap_pool = PgPoolOptions::new()
        .max_connections(2)
        .connect(&database_url)
        .await?;
    run_migrations(&bootstrap_pool).await?;
    drop(bootstrap_pool);

    let tenant_id = Uuid::new_v4();
    let agent_id = Uuid::new_v4();
    let session_id = Uuid::new_v4();
    let tool_call_ids = [Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4()];
    let approval_ids = [Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4()];
    let execution_job_ids = [Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4()];
    let completion_event_ids = [Uuid::new_v4(), Uuid::new_v4()];
    let tenant_setting = format!("SET mandoforge.tenant_id = '{tenant_id}'");
    let pool = PgPoolOptions::new()
        .max_connections(2)
        .after_connect(move |connection, _| {
            let tenant_setting = tenant_setting.clone();
            Box::pin(async move {
                connection.execute(tenant_setting.as_str()).await?;
                Ok(())
            })
        })
        .connect(&database_url)
        .await?;

    // PostgreSQL rolls back the fixture data, the backfill, and the old trigger definitions together.
    let mut transaction = pool.begin().await?;
    let outcome: Result<()> = async {
        sqlx::query("INSERT INTO tenants (id, name, slug) VALUES ($1, $2, $3)")
            .bind(tenant_id)
            .bind("Legacy execution completion test")
            .bind(format!("legacy-execution-completion-{}", tenant_id.simple()))
            .execute(&mut *transaction)
            .await?;
        sqlx::query(
            "INSERT INTO agents (id, tenant_id, name, kind, provider, model, system_prompt)
             VALUES ($1, $2, $3, 'orchestrator', 'test', 'test', '')",
        )
        .bind(agent_id)
        .bind(tenant_id)
        .bind("Legacy execution completion test agent")
        .execute(&mut *transaction)
        .await?;
        sqlx::query(
            "INSERT INTO sessions (id, tenant_id, agent_id, title, status)
             VALUES ($1, $2, $3, $4, 'idle')",
        )
        .bind(session_id)
        .bind(tenant_id)
        .bind(agent_id)
        .bind("Legacy execution completion test session")
        .execute(&mut *transaction)
        .await?;
        for (index, tool_call_id) in tool_call_ids.iter().enumerate() {
            let status = if index < 2 { "completed" } else { "running" };
            sqlx::query(
                "INSERT INTO tool_calls
                    (id, tenant_id, session_id, tool_name, args, status, risk_level, policy_decision)
                 VALUES ($1, $2, $3, 'shell.exec', '{}'::jsonb, $4, 'medium', '{}'::jsonb)",
            )
            .bind(tool_call_id)
            .bind(tenant_id)
            .bind(session_id)
            .bind(status)
            .execute(&mut *transaction)
            .await?;
            sqlx::query(
                "INSERT INTO approvals
                    (id, tenant_id, session_id, tool_call_id, action, risk_level, reason, status)
                 VALUES ($1, $2, $3, $4, 'shell.exec', 'medium', 'legacy test', 'approved')",
            )
            .bind(approval_ids[index])
            .bind(tenant_id)
            .bind(session_id)
            .bind(tool_call_id)
            .execute(&mut *transaction)
            .await?;
        }
        for index in 0..2 {
            sqlx::query(
                "INSERT INTO execution_jobs
                    (id, tenant_id, session_id, approval_id, tool_call_id, tool_name, status,
                     completed_at, worker_id, claim_generation, finalization_details,
                     attempt_count, max_attempts)
                 VALUES ($1, $2, $3, $4, $5, 'shell.exec', 'completed', now(), 'legacy-worker',
                         $6, '{\"stage\":\"completion_published\"}'::jsonb, 1, 3)",
            )
            .bind(execution_job_ids[index])
            .bind(tenant_id)
            .bind(session_id)
            .bind(approval_ids[index])
            .bind(tool_call_ids[index])
            .bind(7_i64 + index as i64)
            .execute(&mut *transaction)
            .await?;
        }
        sqlx::query(
            "INSERT INTO execution_jobs
                (id, tenant_id, session_id, approval_id, tool_call_id, tool_name, status,
                 worker_id, claim_generation, finalization_details, attempt_count, max_attempts)
             VALUES ($1, $2, $3, $4, $5, 'shell.exec', 'executing', 'active-worker',
                     9, '{}'::jsonb, 1, 3)",
        )
        .bind(execution_job_ids[2])
        .bind(tenant_id)
        .bind(session_id)
        .bind(approval_ids[2])
        .bind(tool_call_ids[2])
        .execute(&mut *transaction)
        .await?;
        for index in 0..2 {
            let result_seq = 1_i64 + (index as i64 * 2);
            let completion_seq = result_seq + 1;
            sqlx::query(
                "INSERT INTO session_events
                    (id, tenant_id, session_id, seq, actor_type, actor_id, event_type, payload)
                 VALUES
                    ($1, $2, $3, $4, 'tool', $5, 'tool.result', $6),
                    ($7, $2, $3, $8, 'worker', $9, 'execution.completed', $10)",
            )
            .bind(Uuid::new_v4())
            .bind(tenant_id)
            .bind(session_id)
            .bind(result_seq)
            .bind(tool_call_ids[index])
            .bind(json!({
                "tool_call_id": tool_call_ids[index],
                "content": {"approval": "approved"}
            }))
            .bind(completion_event_ids[index])
            .bind(completion_seq)
            .bind(execution_job_ids[index])
            .bind(json!({
                "execution_job_id": execution_job_ids[index],
                "approval_id": approval_ids[index],
                "tool_call_id": tool_call_ids[index],
                "tool": "shell.exec",
                "status": "completed",
                "worker_id": "legacy-worker",
                "reason": "approved execution completed"
            }))
            .execute(&mut *transaction)
            .await?;
        }
        sqlx::query(
            "INSERT INTO session_events
                (id, tenant_id, session_id, seq, actor_type, actor_id, event_type, payload)
             VALUES ($1, $2, $3, 5, 'tool', $4, 'tool.result', $5)",
        )
        .bind(Uuid::new_v4())
        .bind(tenant_id)
        .bind(session_id)
        .bind(tool_call_ids[2])
        .bind(json!({
            "tool_call_id": tool_call_ids[2],
            "content": {"approval": "approved", "value": "still hidden"}
        }))
        .execute(&mut *transaction)
        .await?;

        let pre_migration_jobs = sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM session_loop_jobs WHERE tenant_id = $1 AND session_id = $2",
        )
        .bind(tenant_id)
        .bind(session_id)
        .fetch_one(&mut *transaction)
        .await?;
        anyhow::ensure!(pre_migration_jobs == 0);

        sqlx::raw_sql(include_str!(
            "../../../../db/migrations/0078_execution_completion_projection.sql"
        ))
        .execute(&mut *transaction)
        .await?;

        for (index, completion_event_id) in completion_event_ids.iter().enumerate() {
            let payload = sqlx::query_scalar::<_, Value>(
                "SELECT payload FROM session_events WHERE tenant_id = $1 AND id = $2",
            )
            .bind(tenant_id)
            .bind(completion_event_id)
            .fetch_one(&mut *transaction)
            .await?;
            anyhow::ensure!(payload["attempt_count"] == json!(1));
            anyhow::ensure!(payload["claim_generation"] == json!(7_i64 + index as i64));
        }

        let migrated_ranges = sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM session_loop_jobs
             WHERE tenant_id = $1 AND session_id = $2 AND status = 'queued'",
        )
        .bind(tenant_id)
        .bind(session_id)
        .fetch_one(&mut *transaction)
        .await?;
        anyhow::ensure!(migrated_ranges == 1);

        sqlx::query(
            "INSERT INTO session_events
                (id, tenant_id, session_id, seq, actor_type, event_type, payload)
             VALUES ($1, $2, $3, 6, 'user', 'user.message', jsonb_build_object('message', 'continue'))",
        )
        .bind(Uuid::new_v4())
        .bind(tenant_id)
        .bind(session_id)
        .execute(&mut *transaction)
        .await?;
        let range = sqlx::query_as::<_, (Option<i64>, Option<i64>)>(
            "SELECT pending_event_seq_start, pending_event_seq_end
             FROM session_loop_jobs
             WHERE tenant_id = $1 AND session_id = $2 AND status = 'queued'",
        )
        .bind(tenant_id)
        .bind(session_id)
        .fetch_one(&mut *transaction)
        .await?;
        anyhow::ensure!(range == (Some(1), Some(4)), "unexpected recovery range: {range:?}");
        Ok(())
    }
    .await;

    transaction.rollback().await?;
    outcome
}

#[test]
fn dynamic_workflow_cleanup_migration_is_restart_safe() {
    let migration = include_str!("../../../../db/migrations/0076_drop_dynamic_workflow_plans.sql");

    assert!(migration.contains("SET execution_strategy = 'native_steps'"));
    assert!(
        migration.contains("WHERE execution_strategy IN ('native_dynamic', 'dynamic_workflow')")
    );
    assert!(migration.contains("SET runtime_mode = 'normal'"));
    assert!(migration.contains("WHERE runtime_mode = 'dynamic_workflow'"));
    assert_eq!(migration.matches("UPDATE workflow_definitions").count(), 2);
    assert_eq!(migration.matches("UPDATE workflow_runs").count(), 2);
    assert!(migration.contains("DROP TABLE IF EXISTS dynamic_workflow_plans"));
}

#[test]
fn session_event_loop_projection_migration_is_restart_safe() {
    let migration =
        include_str!("../../../../db/migrations/0077_session_event_loop_projection.sql");

    assert!(migration.contains("CREATE OR REPLACE FUNCTION project_session_event_to_loop_job"));
    assert!(migration.contains("AFTER INSERT ON session_events"));
    assert!(migration.contains("ON CONFLICT (tenant_id, session_id)"));
    assert!(!migration.contains("NEW.event_type = 'approval.approved'"));
    assert!(migration.contains("NEW.event_type = 'approval.rejected'"));
    assert!(migration.contains("NEW.event_type = 'execution.completed'"));
    assert!(migration.contains("NEW.event_type = 'tool.result'"));
    assert!(migration.contains("FROM execution_jobs"));
    assert!(migration.contains("tool_call_id = NEW.actor_id"));
    assert!(migration.contains("status IN ('queued', 'running', 'cancel_requested')"));
}

#[test]
fn execution_completion_projection_migration_is_restart_safe() {
    let migration =
        include_str!("../../../../db/migrations/0078_execution_completion_projection.sql");

    assert!(migration.contains("CREATE OR REPLACE FUNCTION project_session_event_to_loop_job"));
    assert!(migration.contains("UPDATE remote_computer_job_assignments AS assignment"));
    assert!(migration.contains("ADD COLUMN IF NOT EXISTS claim_generation BIGINT"));
    assert!(migration.contains("ADD COLUMN IF NOT EXISTS finalization_details JSONB"));
    assert!(migration.contains("jsonb_typeof(assignment.metadata) = 'object'"));
    assert!(migration.contains("jsonb_build_object('legacy_metadata', assignment.metadata)"));
    assert!(migration.contains("UPDATE session_events AS event"));
    assert!(migration.contains("WITH backfilled_completion_events AS"));
    assert!(migration.contains("unresolved_boundaries AS"));
    assert!(migration.contains("backfilled_failure_events AS"));
    assert!(migration.contains("safe_outcome_events AS"));
    assert!(migration.contains("outcome_recovery_ranges AS"));
    assert!(migration.contains("SELECT DISTINCT ON (tenant_id, session_id)"));
    assert!(migration.contains("outcome_seq AS pending_end"));
    assert!(!migration.contains("tail.seq AS pending_end"));
    assert!(migration.contains("INSERT INTO session_loop_jobs"));
    assert!(migration.contains("GREATEST(tool_result_seq, high_watermark + 1)"));
    assert!(migration.contains("NOT event.payload ? 'attempt_count'"));
    assert!(migration.contains("NOT event.payload ? 'claim_generation'"));
    assert!(migration.contains("event.actor_id = job.id"));
    assert!(migration.contains("event.payload ->> 'execution_job_id' = job.id::text"));
    assert!(migration.contains("event.payload ->> 'tool_call_id' = job.tool_call_id::text"));
    assert!(migration.contains("'execution_attempt_count'"));
    assert!(migration.contains("'execution_claim_generation'"));
    assert!(migration.contains("NEW.event_type = 'tool.result'"));
    assert!(migration.contains("FROM execution_jobs"));
    assert!(migration.contains("tool_call_id = NEW.actor_id"));
    assert!(!migration.contains("AND status IN"));
    assert!(migration.contains("NEW.actor_type = 'worker'"));
    assert!(migration.contains("NEW.payload ->> 'status' = 'completed'"));
    assert!(migration.contains("NEW.payload ->> 'status' = 'failed'"));
    assert!(migration.contains("status = 'completed'"));
    assert!(migration.contains("claim_generation::text = NEW.payload ->> 'claim_generation'"));
    assert!(migration.contains("tool_call_id::text = NEW.payload ->> 'tool_call_id'"));
    assert!(migration.contains("seq > COALESCE(projected_high_watermark, 0)"));
    assert!(migration.contains("cursor_high_watermark := execution_tool_result_seq - 1"));
    assert!(migration.contains("SELECT MIN(result.seq)"));
    assert!(migration.contains("JOIN execution_jobs AS completed_job"));
    assert!(migration.contains("completed_job.id = NEW.actor_id"));
    assert!(migration.contains("hidden_result.seq <= NEW.seq"));
    assert!(migration.contains("hidden_job.status <> 'completed'"));
    assert!(migration.contains("completion.event_type = 'execution.completed'"));
    assert!(
        migration.contains(
            "completion.payload ->> 'claim_generation' = hidden_job.claim_generation::text"
        )
    );
    assert!(migration.contains("CREATE OR REPLACE FUNCTION record_terminal_execution_event"));
    assert!(migration.contains("pg_advisory_xact_lock"));
    assert!(migration.contains("INSERT INTO session_events"));
    assert!(migration.contains("'execution.completed'"));
    assert!(migration.contains("'execution.failed'"));
    assert!(migration.contains("'claim_generation', NEW.claim_generation"));
    assert!(migration.contains("AFTER UPDATE OF status ON execution_jobs"));
    assert!(migration.contains("EXECUTE FUNCTION record_terminal_execution_event()"));
    assert!(!migration.contains("IF completion_event_seq IS NULL"));
    assert!(!migration.contains("UPDATE sessions"));
    assert!(!migration.contains("UPDATE session_threads"));
}

#[test]
fn drop_legacy_ontology_engine_migration_is_idempotent_and_fk_safe() {
    let migration = include_str!("../../../../db/migrations/0084_drop_legacy_ontology_engine.sql");

    assert!(migration.contains(
        "DROP TRIGGER IF EXISTS trg_prevent_ontology_sdk_application_mutation ON ontology_sdk_applications"
    ));
    assert!(migration.contains(
        "DROP TRIGGER IF EXISTS trg_check_ontology_sdk_application_tenant ON ontology_sdk_applications"
    ));
    assert!(migration.contains("DROP TABLE IF EXISTS ontology_sdk_applications"));
    assert!(migration.contains(
        "DROP FUNCTION IF EXISTS mandoforge_prevent_ontology_sdk_application_mutation()"
    ));
    assert!(
        migration
            .contains("DROP FUNCTION IF EXISTS mandoforge_check_ontology_sdk_application_tenant()")
    );
    assert!(migration.contains("DROP INDEX IF EXISTS idx_workflow_runs_ontology_release_trigger"));
    assert!(migration.contains("DROP TABLE IF EXISTS ontology_release_workflow_triggers"));
    assert!(migration.contains("DROP TABLE IF EXISTS ontology_onboarding_runs"));
    assert!(migration.contains("DROP TABLE IF EXISTS ontology_releases"));
}

#[test]
fn promoted_agent_release_uniqueness_migration_is_restart_safe() {
    let migration =
        include_str!("../../../../db/migrations/0075_agent_release_promoted_unique.sql");

    assert!(migration.contains("row_number() OVER"));
    assert!(migration.contains("SET status = 'superseded'"));
    assert!(migration.contains("CREATE UNIQUE INDEX IF NOT EXISTS"));
    assert!(migration.contains("uq_agent_releases_promoted_target"));
    assert!(migration.contains("lower(environment)"));
    assert!(migration.contains("WHERE status = 'promoted'"));
    assert!(migration.contains("workflow_pack_installation_ids"));
    assert!(migration.contains("jsonb_build_array"));
    assert!(migration.contains("jsonb_array_elements_text"));
    assert!(migration.contains("WHEN automation_policy ->> 'source' = 'workflow_pack_release'"));
}

#[test]
fn project_github_bindings_migration_is_restart_safe() {
    let migration = include_str!("../../../../db/migrations/0062_project_github_bindings.sql");

    assert!(migration.contains("CREATE TABLE IF NOT EXISTS project_github_bindings"));
    assert!(migration.contains("CREATE INDEX IF NOT EXISTS ix_pgb_tenant"));
    assert!(migration.contains("CREATE INDEX IF NOT EXISTS ix_pgb_repo"));
}

#[test]
fn tenant_rls_migration_covers_tracked_tables() {
    let migration = [
        include_str!("../../../../db/migrations/0024_tenant_rls_policies.sql"),
        include_str!("../../../../db/migrations/0025_remote_computer_state_locks.sql"),
        include_str!("../../../../db/migrations/0026_remote_computer_sidecar_heartbeats.sql"),
        include_str!("../../../../db/migrations/0027_agent_handoff_events.sql"),
        include_str!("../../../../db/migrations/0028_workflow_pack_installations.sql"),
        include_str!("../../../../db/migrations/0029_workflow_pack_profile_assets.sql"),
        include_str!("../../../../db/migrations/0030_agent_runtime_profiles.sql"),
        include_str!("../../../../db/migrations/0032_manager_agent_plans.sql"),
        include_str!("../../../../db/migrations/0034_agent_handoff_assignments.sql"),
        include_str!("../../../../db/migrations/0035_semantic_kernel.sql"),
        include_str!("../../../../db/migrations/0036_context_packets.sql"),
        include_str!("../../../../db/migrations/0037_memory_writeback_candidates.sql"),
        include_str!("../../../../db/migrations/0038_environments.sql"),
        include_str!("../../../../db/migrations/0039_session_loop_jobs.sql"),
        include_str!("../../../../db/migrations/0040_session_threads.sql"),
        include_str!("../../../../db/migrations/0050_managed_workflows.sql"),
        include_str!("../../../../db/migrations/0051_task_grants.sql"),
        include_str!("../../../../db/migrations/0052_approval_commit_tokens.sql"),
        include_str!("../../../../db/migrations/0053_workflow_transitions.sql"),
        include_str!("../../../../db/migrations/0054_workflow_pack_bindings.sql"),
        include_str!("../../../../db/migrations/0056_workflow_pack_runtime_objects.sql"),
        include_str!("../../../../db/migrations/0066_workflow_schedules.sql"),
        include_str!("../../../../db/migrations/0085_runtime_bridge_and_delegation_actions.sql"),
        include_str!("../../../../db/migrations/0086_eval_evolve_proposals.sql"),
        include_str!("../../../../db/migrations/0088_tenant_policy_runtime_state.sql"),
        include_str!("../../../../db/migrations/0089_foundry_ontology_dependencies.sql"),
        include_str!("../../../../db/migrations/0090_fde_proposals.sql"),
        include_str!("../../../../db/migrations/0096_evolve_jobs.sql"),
        include_str!("../../../../db/migrations/0098_evolve_compute_ml_loop.sql"),
        include_str!("../../../../db/migrations/0100_unified_budget_ledger.sql"),
        include_str!("../../../../db/migrations/0103_aip_eval_platform.sql"),
        include_str!("../../../../db/migrations/0104_aip_evolve_fleet.sql"),
        include_str!("../../../../db/migrations/0105_runtime_turns_projection.sql"),
        include_str!(
            "../../../../db/migrations/0108_foundry_bridge_cursors_and_worker_fairshare.sql"
        ),
        include_str!("../../../../db/migrations/0110_budget_bucket_stripes.sql"),
        include_str!("../../../../db/migrations/0117_parallel_delegated_steps.sql"),
    ]
    .join("\n");
    assert!(migration.contains("mandoforge_current_tenant_id"));
    assert!(migration.contains("FORCE ROW LEVEL SECURITY"));
    for table in tenant_isolation_tracked_tables() {
        assert!(
            migration.contains(&format!("'{table}'"))
                || migration.contains(&format!("TABLE {table}"))
                || (table == "agent_versions"
                    && migration.contains("tenant_isolation_agent_versions")),
            "RLS migration should mention tracked tenant table {table}"
        );
    }
}

async fn check_session_interaction_commit(state: &AppState) {
    use crate::session_interaction::InteractionContract;
    let contract = InteractionContract::from_config(&json!({"session_interaction":{
        "states":["waiting","review","accepted"], "initial_state":"waiting",
        "context_types":{"adjustment":{"type":"object","properties":{"reason":{"type":"string"}},"required":["reason"]}},
        "events":{"quote.adjust":{"from":["waiting"],"to":"review","context_type":"adjustment"},
                  "quote.accept":{"from":["review"],"to":"accepted","context_type":"adjustment"}}
    }})).unwrap().unwrap();
    state.seed_demo_agent().await.unwrap();
    let agent = state
        .list_agents()
        .await
        .unwrap()
        .into_iter()
        .next()
        .unwrap();
    let session = state
        .create_session(CreateSession {
            agent_id: agent.id,
            environment_id: None,
            title: "Synthetic session interaction".into(),
            message: None,
        })
        .await
        .unwrap();
    let sid = session.id;
    let vid = session.agent_version_id.unwrap();
    let request = Uuid::new_v4();
    let input = json!({"reason":"synthetic change"});
    let submit = || {
        state.commit_interaction(
            sid,
            vid,
            request,
            0,
            "test-operator",
            "quote.adjust",
            &input,
            &contract,
        )
    };
    let (first, retry) = tokio::join!(submit(), submit());
    let first = first.unwrap();
    assert_eq!(first.id, retry.unwrap().id);
    assert_eq!(first.payload["state"], "review");
    assert_eq!(first.payload["context_type"], "adjustment");
    for conflict in [
        state
            .commit_interaction(
                sid,
                vid,
                request,
                0,
                "different-operator",
                "quote.adjust",
                &input,
                &contract,
            )
            .await,
        state
            .commit_interaction(
                sid,
                vid,
                request,
                0,
                "test-operator",
                "quote.adjust",
                &json!({"reason":"different"}),
                &contract,
            )
            .await,
        state
            .commit_interaction(
                sid,
                Uuid::new_v4(),
                Uuid::new_v4(),
                1,
                "test-operator",
                "quote.accept",
                &input,
                &contract,
            )
            .await,
    ] {
        assert_eq!(conflict.unwrap_err().status, StatusCode::CONFLICT);
    }
    let finish = || {
        state.commit_interaction(
            sid,
            vid,
            Uuid::new_v4(),
            1,
            "test-operator",
            "quote.accept",
            &input,
            &contract,
        )
    };
    let (left, right) = tokio::join!(finish(), finish());
    let (last, lost) = match (left, right) {
        (Ok(last), Err(lost)) | (Err(lost), Ok(last)) => (last, lost),
        _ => panic!("one interaction must win the revision"),
    };
    assert_eq!(lost.status, StatusCode::CONFLICT);
    assert_eq!(last.payload["revision"], 2);
    let events = state.interaction_events(sid, None, 10).await.unwrap();
    assert_eq!(
        events.iter().map(|e| e.id).collect::<Vec<_>>(),
        vec![first.id, last.id]
    );
    assert_eq!(
        state
            .interaction_events(sid, Some(first.seq), 1)
            .await
            .unwrap()[0]
            .id,
        first.id
    );
    assert_eq!(
        state.interaction_events(sid, None, 1).await.unwrap()[0].id,
        last.id
    );
    let jobs = state.list_session_loop_jobs_for_session(sid).await.unwrap();
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].pending_event_seq_start, Some(first.seq));
    assert_eq!(jobs[0].pending_event_seq_end, Some(last.seq));
    set_managed_session_status(
        state,
        sid,
        SessionStatus::Terminated,
        "synthetic terminal session",
    )
    .await
    .unwrap();
    assert_eq!(submit().await.unwrap().id, first.id);
    assert_eq!(
        state
            .commit_interaction(
                sid,
                vid,
                Uuid::new_v4(),
                2,
                "test-operator",
                "quote.accept",
                &input,
                &contract
            )
            .await
            .unwrap_err()
            .status,
        StatusCode::CONFLICT
    );
}

#[tokio::test]
async fn memory_serializes_session_interaction_revisions_and_retries() {
    let state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    check_session_interaction_commit(&state).await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_serializes_session_interaction_revisions_and_retries() {
    let database_url = std::env::var("MDN_AGENTS_TEST_POSTGRES_URL").unwrap();
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .connect(&database_url)
        .await
        .unwrap();
    run_migrations(&pool).await.unwrap();
    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    seed_demo_tenant(&pool, state.tenant_id).await.unwrap();
    state.execution_queue = ExecutionQueue::postgres(pool.clone(), state.tenant_id);
    state.store = StoreBackend::Postgres(pool);
    check_session_interaction_commit(&state).await;
}

#[test]
fn fde_modes_and_proposal_artifacts_migration_is_additive_and_idempotent() {
    let migration =
        include_str!("../../../../db/migrations/0093_fde_modes_and_proposal_artifacts.sql");
    assert!(migration.contains("ADD COLUMN IF NOT EXISTS fde_mode TEXT NULL"));
    assert!(migration.contains("ADD COLUMN IF NOT EXISTS mode TEXT NULL"));
    assert!(migration.contains("ADD COLUMN IF NOT EXISTS artifact JSONB NULL"));
    assert!(migration.contains("ADD COLUMN IF NOT EXISTS artifact_digest TEXT NULL"));
    assert!(migration.contains("ADD COLUMN IF NOT EXISTS diff_summary JSONB NULL"));
    assert!(migration.contains("ADD COLUMN IF NOT EXISTS verification_receipt JSONB NULL"));
    for mode in [
        "data_integration",
        "ontology_editing",
        "governance_triage",
        "exploration",
        "functions_editing",
        "workshop_builder",
    ] {
        assert!(
            migration.contains(&format!("'{mode}'")),
            "migration 0093 must allow original FDE mode {mode}"
        );
    }
    assert!(!migration.contains("DROP TABLE"));
    assert!(!migration.contains("DROP COLUMN"));
}

#[test]
fn migration_0095_blocked_loop_scoping_and_ontology_assistant_is_additive_and_idempotent() {
    let migration =
        include_str!("../../../../db/migrations/0095_aifde_blocked_loop_scoping_and_assistant.sql");
    assert!(migration.contains("ADD COLUMN IF NOT EXISTS mcp_server_id UUID NULL"));
    assert!(migration.contains("ADD COLUMN IF NOT EXISTS target_ontology TEXT NULL"));
    assert!(migration.contains("CREATE OR REPLACE FUNCTION project_session_event_to_loop_job()"));
    assert!(migration.contains("LOWER(COALESCE(NEW.payload ->> 'tool', '')) = 'complete_task'"));
    assert!(migration.contains("session_status = 'requires_action'"));
    assert!(!migration.contains("'session.goal.blocked'"));
    assert!(!migration.contains("'session.goal.completed'"));
    for mode in [
        "data_integration",
        "ontology_editing",
        "governance_triage",
        "exploration",
        "functions_editing",
        "workshop_builder",
        "ontology_assistant",
    ] {
        assert!(
            migration.contains(&format!("'{mode}'")),
            "migration 0095 must allow historical FDE mode {mode}"
        );
    }
    assert!(!migration.contains("DROP TABLE"));
    assert!(!migration.contains("DROP COLUMN"));
}

#[test]
fn migration_0104_aip_evolve_fleet_enforces_rls_constraints_and_canonical_fde_modes() {
    let migration = include_str!("../../../../db/migrations/0104_aip_evolve_fleet.sql");
    for mode in CANONICAL_FDE_MODE_IDS {
        assert!(
            migration.contains(&format!("'{mode}'")),
            "migration 0104 must allow canonical FDE mode {mode}"
        );
    }
    for table in [
        "evolve_fleet_runs",
        "evolve_fleet_nodes",
        "evolve_fleet_insights",
        "evolve_fleet_artifacts",
    ] {
        assert!(migration.contains(&format!("CREATE TABLE IF NOT EXISTS {table}")));
        assert!(migration.contains(&format!("ALTER TABLE {table} ENABLE ROW LEVEL SECURITY;")));
        assert!(migration.contains(&format!("ALTER TABLE {table} FORCE ROW LEVEL SECURITY;")));
        assert!(migration.contains(&format!(
            "CREATE POLICY tenant_isolation_{table} ON {table}"
        )));
    }
    assert!(!migration.contains("DROP TABLE"));
    assert!(!migration.contains("DROP COLUMN"));
}

#[test]
fn migration_0106_evolve_fleet_closed_loop_adds_cas_checkpoint_and_verification_state() {
    let migration = include_str!("../../../../db/migrations/0106_evolve_fleet_closed_loop.sql");
    for col in [
        "ADD COLUMN IF NOT EXISTS version BIGINT NOT NULL DEFAULT 1",
        "ADD COLUMN IF NOT EXISTS execution_lease_id TEXT NULL",
        "ADD COLUMN IF NOT EXISTS checkpoint_json JSONB NULL",
        "ADD COLUMN IF NOT EXISTS baseline_eval_run_id UUID NULL REFERENCES eval_runs(id)",
        "ADD COLUMN IF NOT EXISTS candidate_eval_run_id UUID NULL REFERENCES eval_runs(id)",
        "ADD COLUMN IF NOT EXISTS candidate_stage_status TEXT NOT NULL DEFAULT 'none'",
        "ADD COLUMN IF NOT EXISTS dataset_snapshot_digest TEXT NULL",
        "ADD COLUMN IF NOT EXISTS foundry_receipt_id TEXT NULL",
        "ADD COLUMN IF NOT EXISTS foundry_receipt_digest TEXT NULL",
    ] {
        assert!(
            migration.contains(col),
            "migration 0106 must declare `{col}`"
        );
    }
    for stage_status in EVOLVE_CANDIDATE_STAGE_STATUSES {
        assert!(
            migration.contains(&format!("'{stage_status}'")),
            "migration 0106 must allow candidate_stage_status '{stage_status}'"
        );
    }
    assert!(migration.contains("'awaiting_verification'"));
    assert!(migration.contains("fde_proposals_status_check"));
    assert!(!migration.contains("DROP TABLE"));
    assert!(!migration.contains("DROP COLUMN"));
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_persists_fde_session_modes_and_structured_proposal_artifacts_with_four_eyes() {
    let database_url = std::env::var("MDN_AGENTS_TEST_POSTGRES_URL").unwrap();
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .connect(&database_url)
        .await
        .unwrap();
    run_migrations(&pool).await.unwrap();
    // Re-running migrations must be strictly idempotent.
    run_migrations(&pool).await.unwrap();

    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    seed_demo_tenant(&pool, state.tenant_id).await.unwrap();
    state.execution_queue = ExecutionQueue::postgres(pool.clone(), state.tenant_id);
    state.store = StoreBackend::Postgres(pool.clone());
    let app = build_router(state.clone());

    // 1. Provision Foundry AI FDE Engineer agent via fde_profile preset
    let (ag_st, ag_val) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": format!("Postgres FDE Engineer {}", Uuid::new_v4()),
                "provider": "mock",
                "model": "mock-1",
                "fde_profile": "foundry_fde"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(ag_st, StatusCode::OK, "{ag_val}");
    let agent_id = Uuid::parse_str(ag_val["id"].as_str().unwrap()).unwrap();
    assert!(
        ag_val["system_prompt"]
            .as_str()
            .unwrap()
            .contains("Foundry AI Forward-Deployed Engineer")
    );

    // 2. Mode-aware session persistence + mode switch + backward-compatible legacy session
    let (s_st, s_val) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/sessions",
            json!({
                "agent_id": agent_id,
                "title": "PG Mode Session",
                "mode": "data_integration",
                "message": "Draft pipeline"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(s_st, StatusCode::OK, "{s_val}");
    assert_eq!(s_val["mode"], json!("data_integration"));
    let session_id = Uuid::parse_str(s_val["id"].as_str().unwrap()).unwrap();

    let reloaded = state.get_session(session_id).await.unwrap();
    assert_eq!(reloaded.mode.as_deref(), Some("data_integration"));

    let (msg_st, msg_val) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/sessions/{session_id}/messages"),
            json!({
                "message": "Switch to ontology branch review",
                "mode": "ontology_editing"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(msg_st, StatusCode::OK, "{msg_val}");
    assert_eq!(msg_val["payload"]["mode"], json!("ontology_editing"));
    assert_eq!(
        state.get_session(session_id).await.unwrap().mode.as_deref(),
        Some("ontology_editing")
    );

    let (legacy_st, legacy_val) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/sessions",
            json!({
                "agent_id": agent_id,
                "title": "PG Legacy Session"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(legacy_st, StatusCode::OK, "{legacy_val}");
    assert!(legacy_val.get("mode").is_none());

    // 3. Structured + legacy FDE proposal persistence in Postgres + four-eyes enforcement
    let org = state
        .create_organization(
            CreateOrganization {
                name: format!("PG FDE Org {}", Uuid::new_v4()),
                slug: format!("pg-fde-org-{}", Uuid::new_v4().simple()),
            },
            None,
        )
        .await
        .unwrap();
    let team = state
        .create_team(
            org.id,
            CreateTeam {
                name: "PG FDE Team".to_string(),
                slug: format!("pg-fde-team-{}", Uuid::new_v4().simple()),
            },
        )
        .await
        .unwrap();
    let server = state
        .create_mcp_server(
            team.id,
            CreateMcpServerRecord {
                name: format!("pg-fde-foundry-{}", Uuid::new_v4().simple()),
                transport: "streamable_http".to_string(),
                config: json!({
                    "endpoint": "http://127.0.0.1:1/mcp",
                    "pinned_ontology": "Orders"
                }),
                tool_allowlist: vec!["ontology_analyze_change_impact".to_string()],
            },
        )
        .await
        .unwrap();

    let artifact = json!({
        "kind": "pipeline_draft",
        "pipeline_id": "pipe-pg-1",
        "target_ontology": "Orders",
        "base_release_digest": "deadbeef",
        "spec": { "b": 2, "a": 1 }
    });
    let expected_digest = compute_artifact_digest(&artifact);
    let diff_summary = json!({
        "summary": "Normalize order currency",
        "added": [{"name": "normalize_currency"}],
        "modified": ["orders_stage"],
        "removed": []
    });
    let verification_receipt = json!({
        "status": "passed",
        "iterations": 3,
        "preview_metrics": {"rows": 250},
        "validation_errors": [],
        "checked_at": "2026-12-08T12:00:00Z"
    });
    let now = Utc::now();
    let structured_id = Uuid::new_v4();
    let persisted = state
        .create_fde_proposal(FdeProposalRecord {
            id: structured_id,
            proposal_id: structured_id,
            tenant_id: state.current_tenant_id(),
            team_id: team.id,
            project_id: None,
            mcp_server_id: server.id,
            work_item_id: None,
            approval_id: None,
            agent_release_id: None,
            title: "PG Structured Pipeline Draft".to_string(),
            goal: "Verify structured proposal persistence in Postgres".to_string(),
            status: "awaiting_human_approval".to_string(),
            approval_required: true,
            blocking_reasons: vec![],
            input_samples: json!({}),
            generated_changes: json!({}),
            catalog_resource_count: 1,
            impact_plan: json!({"impact_digest": "a".repeat(64), "matched_targets": []}),
            sample_diff_digest: None,
            sample_diff_response: None,
            unified_bundle: None,
            evolve_result: None,
            approved_by: None,
            approved_at: None,
            approval_comment: None,
            rejected_by: None,
            rejected_at: None,
            rejection_reason: None,
            cancelled_by: None,
            cancelled_at: None,
            cancel_reason: None,
            delivery_readback: None,
            applied_by: None,
            applied_at: None,
            execution_receipt: None,
            created_by: "pg-author-alice".to_string(),
            created_at: now,
            updated_at: now,
            mode: Some("data_integration".to_string()),
            artifact: Some(artifact.clone()),
            artifact_digest: Some(expected_digest.clone()),
            diff_summary: Some(diff_summary.clone()),
            verification_receipt: Some(verification_receipt.clone()),
            viewer_subject_id: None,
            viewer_can_approve: None,
            viewer_approval_block_reason: None,
            audit_history: vec![],
        })
        .await
        .unwrap();
    assert_eq!(persisted.mode.as_deref(), Some("data_integration"));
    assert_eq!(
        persisted.artifact_digest.as_deref(),
        Some(expected_digest.as_str())
    );

    // Legacy proposal with NULL structured fields remains valid
    let legacy_prop_id = Uuid::new_v4();
    let legacy_prop = state
        .create_fde_proposal(FdeProposalRecord {
            id: legacy_prop_id,
            proposal_id: legacy_prop_id,
            tenant_id: state.current_tenant_id(),
            team_id: team.id,
            project_id: None,
            mcp_server_id: server.id,
            work_item_id: None,
            approval_id: None,
            agent_release_id: None,
            title: "PG Legacy Proposal".to_string(),
            goal: "Legacy proposal without P0 artifact fields".to_string(),
            status: "awaiting_human_approval".to_string(),
            approval_required: true,
            blocking_reasons: vec![],
            input_samples: json!({}),
            generated_changes: json!({}),
            catalog_resource_count: 0,
            impact_plan: json!({"impact_digest": "b".repeat(64), "matched_targets": []}),
            sample_diff_digest: None,
            sample_diff_response: None,
            unified_bundle: None,
            evolve_result: None,
            approved_by: None,
            approved_at: None,
            approval_comment: None,
            rejected_by: None,
            rejected_at: None,
            rejection_reason: None,
            cancelled_by: None,
            cancelled_at: None,
            cancel_reason: None,
            delivery_readback: None,
            applied_by: None,
            applied_at: None,
            execution_receipt: None,
            created_by: "pg-author-alice".to_string(),
            created_at: now,
            updated_at: now,
            mode: None,
            artifact: None,
            artifact_digest: None,
            diff_summary: None,
            verification_receipt: None,
            viewer_subject_id: None,
            viewer_can_approve: None,
            viewer_approval_block_reason: None,
            audit_history: vec![],
        })
        .await
        .unwrap();
    assert!(legacy_prop.mode.is_none());
    assert!(legacy_prop.artifact_digest.is_none());

    // Reload via GET /api/fde/proposals?mode=data_integration and GET /api/fde/proposals/{id}
    let (list_st, list_val) = request_value(
        app.clone(),
        Request::builder()
            .method("GET")
            .uri(format!(
                "/api/fde/proposals?team_id={}&mode=data_integration",
                team.id
            ))
            .header("x-mdn-agents-roles", "admin")
            .header("x-mdn-agents-subject", "pg-reviewer-bob")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(list_st, StatusCode::OK, "{list_val}");
    let items = list_val.as_array().unwrap();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0]["id"], json!(structured_id));
    assert_eq!(items[0]["artifact_digest"], json!(expected_digest));
    assert_eq!(items[0]["diff_summary"], diff_summary);
    assert_eq!(items[0]["verification_receipt"], verification_receipt);

    // Four-eyes enforcement against Postgres: creator self-approve -> 403, distinct reviewer -> 200
    let (self_st, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{structured_id}/approve"),
            json!({ "comment": "self approve attempt" }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "pg-author-alice"),
            ],
        ),
    )
    .await;
    assert_eq!(self_st, StatusCode::FORBIDDEN);

    let (rev_st, rev_val) = request_value(
        app,
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{structured_id}/approve"),
            json!({ "comment": "verified digest and diff summary" }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "pg-reviewer-bob"),
            ],
        ),
    )
    .await;
    assert_eq!(rev_st, StatusCode::OK, "{rev_val}");
    assert_eq!(rev_val["status"], json!("approved"));
    assert_eq!(rev_val["artifact_digest"], json!(expected_digest));
}

#[test]
fn fde_proposal_apply_receipts_migration_is_additive_idempotent_and_rollback_safe() {
    let migration = include_str!("../../../../db/migrations/0094_fde_proposal_apply_receipts.sql");
    assert!(migration.contains("ADD COLUMN IF NOT EXISTS applied_by TEXT NULL"));
    assert!(migration.contains("ADD COLUMN IF NOT EXISTS applied_at TIMESTAMPTZ NULL"));
    assert!(migration.contains("ADD COLUMN IF NOT EXISTS execution_receipt JSONB NULL"));
    assert!(migration.contains("DROP CONSTRAINT IF EXISTS fde_proposals_status_check"));
    for status in [
        "draft",
        "blocked_by_gate",
        "gate_blocked",
        "awaiting_human_approval",
        "approved",
        "rejected",
        "continued",
        "completed",
        "cancelled",
        "applied",
        "execution_failed",
    ] {
        assert!(
            migration.contains(&format!("'{status}'")),
            "migration 0094 must allow status '{status}'"
        );
    }
    assert!(!migration.contains("DROP TABLE"));
    assert!(!migration.contains("DROP COLUMN"));
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_persists_fde_proposal_apply_receipts_anti_toctou_and_single_apply_guard() {
    let database_url = std::env::var("MDN_AGENTS_TEST_POSTGRES_URL").unwrap();
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .connect(&database_url)
        .await
        .unwrap();
    run_migrations(&pool).await.unwrap();
    // Re-running migrations including 0094 must remain idempotent.
    run_migrations(&pool).await.unwrap();

    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    seed_demo_tenant(&pool, state.tenant_id).await.unwrap();
    state.execution_queue = ExecutionQueue::postgres(pool.clone(), state.tenant_id);
    state.store = StoreBackend::Postgres(pool.clone());
    let app = build_router(state.clone());

    let org = state
        .create_organization(
            CreateOrganization {
                name: format!("PG Apply Org {}", Uuid::new_v4()),
                slug: format!("pg-apply-org-{}", Uuid::new_v4().simple()),
            },
            None,
        )
        .await
        .unwrap();
    let team = state
        .create_team(
            org.id,
            CreateTeam {
                name: "PG Apply Team".to_string(),
                slug: format!("pg-apply-team-{}", Uuid::new_v4().simple()),
            },
        )
        .await
        .unwrap();
    let server = state
        .create_mcp_server(
            team.id,
            CreateMcpServerRecord {
                name: format!("pg-apply-foundry-{}", Uuid::new_v4().simple()),
                transport: "streamable_http".to_string(),
                config: json!({
                    "endpoint": "http://127.0.0.1:1/mcp",
                    "pinned_ontology": "Logistics"
                }),
                tool_allowlist: vec!["ontology_analyze_change_impact".to_string()],
            },
        )
        .await
        .unwrap();

    let make_proposal = |title: &str,
                         artifact: Value,
                         digest: String,
                         status: &str,
                         approved_by: Option<String>| {
        let now = Utc::now();
        let pid = Uuid::new_v4();
        FdeProposalRecord {
            id: pid,
            proposal_id: pid,
            tenant_id: state.current_tenant_id(),
            team_id: team.id,
            project_id: None,
            mcp_server_id: server.id,
            work_item_id: None,
            approval_id: None,
            agent_release_id: None,
            title: title.to_string(),
            goal: "Verify P1 anti-TOCTOU apply receipt persistence in Postgres".to_string(),
            status: status.to_string(),
            approval_required: true,
            blocking_reasons: vec![],
            input_samples: json!({}),
            generated_changes: json!({}),
            catalog_resource_count: 1,
            impact_plan: json!({"impact_digest": "c".repeat(64), "matched_targets": []}),
            sample_diff_digest: None,
            sample_diff_response: None,
            unified_bundle: None,
            evolve_result: None,
            approved_by,
            approved_at: None,
            approval_comment: None,
            rejected_by: None,
            rejected_at: None,
            rejection_reason: None,
            cancelled_by: None,
            cancelled_at: None,
            cancel_reason: None,
            delivery_readback: None,
            applied_by: None,
            applied_at: None,
            execution_receipt: None,
            created_by: "pg-creator-alice".to_string(),
            created_at: now,
            updated_at: now,
            mode: Some("data_integration".to_string()),
            artifact: Some(artifact),
            artifact_digest: Some(digest),
            diff_summary: Some(json!({
                "summary": "Add warehouse ETL stage",
                "added": [{"name": "warehouse_etl"}],
                "modified": [],
                "removed": []
            })),
            verification_receipt: Some(json!({
                "status": "passed",
                "iterations": 1
            })),
            viewer_subject_id: None,
            viewer_can_approve: None,
            viewer_approval_block_reason: None,
            audit_history: vec![],
        }
    };

    // 1. Happy path: unapproved -> 409, approve -> 200, wrong digest -> 409, matching digest -> 200, replay -> 409
    let artifact = json!({
        "kind": "pipeline_draft",
        "pipeline_id": "pipe-pg-apply-1",
        "target_ontology": "Logistics",
        "base_release_digest": "base-rel-001",
        "spec": { "nodes": ["ingest", "clean"] }
    });
    let digest = compute_artifact_digest(&artifact);
    let prop = state
        .create_fde_proposal(make_proposal(
            "PG Apply Success Proposal",
            artifact.clone(),
            digest.clone(),
            "awaiting_human_approval",
            None,
        ))
        .await
        .unwrap();

    let (unapproved_st, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{}/apply-receipt", prop.id),
            json!({
                "expected_artifact_digest": digest,
                "outcome": "applied"
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "pg-executor-carol"),
            ],
        ),
    )
    .await;
    assert_eq!(unapproved_st, StatusCode::CONFLICT);

    let (approve_st, approve_val) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{}/approve", prop.id),
            json!({ "comment": "Four-eyes verified" }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "pg-reviewer-bob"),
            ],
        ),
    )
    .await;
    assert_eq!(approve_st, StatusCode::OK, "{approve_val}");
    assert_eq!(approve_val["approved_by"], json!("pg-reviewer-bob"));
    assert!(approve_val["approved_at"].as_str().is_some());

    let (mismatch_st, mismatch_val) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{}/apply-receipt", prop.id),
            json!({
                "expected_artifact_digest": "f".repeat(64),
                "outcome": "applied"
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "pg-executor-carol"),
            ],
        ),
    )
    .await;
    assert_eq!(mismatch_st, StatusCode::CONFLICT, "{mismatch_val}");
    assert!(
        mismatch_val["error"]
            .as_str()
            .unwrap_or_default()
            .contains("artifact_digest_mismatch"),
        "expected artifact_digest_mismatch, got {mismatch_val}"
    );

    let (apply_st, apply_val) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{}/apply-receipt", prop.id),
            json!({
                "expected_artifact_digest": digest,
                "outcome": "applied",
                "base_release_digest": "base-rel-001",
                "result": {
                    "pipeline_id": "pipe-pg-apply-1",
                    "release_digest": "rel-pg-apply-new-999"
                }
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "pg-executor-carol"),
            ],
        ),
    )
    .await;
    assert_eq!(apply_st, StatusCode::OK, "{apply_val}");
    assert_eq!(apply_val["status"], json!("applied"));
    assert_eq!(apply_val["created_by"], json!("pg-creator-alice"));
    assert_eq!(apply_val["approved_by"], json!("pg-reviewer-bob"));
    assert_eq!(apply_val["applied_by"], json!("pg-executor-carol"));
    assert!(apply_val["applied_at"].as_str().is_some());
    assert_eq!(
        apply_val["execution_receipt"]["release_digest"],
        json!("rel-pg-apply-new-999")
    );

    // Reload from Postgres via GET /api/fde/proposals/{id} and GET /api/fde/proposals
    let (get_st, get_val) = request_value(
        app.clone(),
        Request::builder()
            .method("GET")
            .uri(format!("/api/fde/proposals/{}", prop.id))
            .header("x-mdn-agents-roles", "admin")
            .header("x-mdn-agents-subject", "pg-reviewer-bob")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(get_st, StatusCode::OK, "{get_val}");
    assert_eq!(get_val["status"], json!("applied"));
    assert_eq!(get_val["applied_by"], json!("pg-executor-carol"));
    assert_eq!(
        get_val["execution_receipt"]["artifact_digest"],
        json!(digest)
    );
    assert_eq!(
        get_val["execution_receipt"]["pipeline_id"],
        json!("pipe-pg-apply-1")
    );
    assert_eq!(
        get_val["execution_receipt"]["release_digest"],
        json!("rel-pg-apply-new-999")
    );
    assert!(
        get_val["audit_history"]
            .as_array()
            .unwrap()
            .iter()
            .any(|entry| entry["action"] == json!("fde.proposal_applied"))
    );

    let (list_st, list_val) = request_value(
        app.clone(),
        Request::builder()
            .method("GET")
            .uri(format!(
                "/api/fde/proposals?team_id={}&status=applied",
                team.id
            ))
            .header("x-mdn-agents-roles", "admin")
            .header("x-mdn-agents-subject", "pg-reviewer-bob")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(list_st, StatusCode::OK, "{list_val}");
    let applied_rows = list_val.as_array().unwrap();
    assert_eq!(applied_rows.len(), 1);
    assert_eq!(applied_rows[0]["applied_by"], json!("pg-executor-carol"));
    assert_eq!(
        applied_rows[0]["execution_receipt"]["release_digest"],
        json!("rel-pg-apply-new-999")
    );

    // Replay apply-receipt -> 409 single-apply guard
    let (replay_st, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{}/apply-receipt", prop.id),
            json!({
                "expected_artifact_digest": digest,
                "outcome": "applied",
                "result": { "release_digest": "tampered-replay" }
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "pg-executor-carol"),
            ],
        ),
    )
    .await;
    assert_eq!(replay_st, StatusCode::CONFLICT);
    let reloaded = state.get_fde_proposal(prop.id).await.unwrap();
    assert_eq!(
        reloaded.execution_receipt.as_ref().unwrap()["release_digest"],
        json!("rel-pg-apply-new-999")
    );

    // 2. Execution failure path persists error receipt cleanly in Postgres
    let fail_prop = state
        .create_fde_proposal(make_proposal(
            "PG Apply Failed Proposal",
            artifact.clone(),
            digest.clone(),
            "awaiting_human_approval",
            None,
        ))
        .await
        .unwrap();
    let (app2_st, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{}/approve", fail_prop.id),
            json!({}),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "pg-reviewer-bob"),
            ],
        ),
    )
    .await;
    assert_eq!(app2_st, StatusCode::OK);

    let (fail_apply_st, fail_apply_val) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{}/apply-receipt", fail_prop.id),
            json!({
                "expected_artifact_digest": digest,
                "outcome": "execution_failed",
                "error": "Foundry branch merge conflict on Shipment.eta"
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "pg-executor-carol"),
            ],
        ),
    )
    .await;
    assert_eq!(fail_apply_st, StatusCode::OK, "{fail_apply_val}");
    assert_eq!(fail_apply_val["status"], json!("execution_failed"));
    assert_eq!(
        fail_apply_val["execution_receipt"]["error"],
        json!("Foundry branch merge conflict on Shipment.eta")
    );

    // 3. Four-eyes invariant violation on apply-receipt -> 403
    let bad_four_eyes_prop = state
        .create_fde_proposal(make_proposal(
            "PG Violated Four-Eyes Proposal",
            artifact,
            digest.clone(),
            "approved",
            Some("pg-creator-alice".to_string()),
        ))
        .await
        .unwrap();
    let (four_eyes_st, _) = request_value(
        app,
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{}/apply-receipt", bad_four_eyes_prop.id),
            json!({
                "expected_artifact_digest": digest,
                "outcome": "applied"
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "pg-executor-carol"),
            ],
        ),
    )
    .await;
    assert_eq!(four_eyes_st, StatusCode::FORBIDDEN);
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn fde_p2_functions_editing_and_workshop_builder_postgres_roundtrip_and_apply_receipts() {
    let database_url = std::env::var("MDN_AGENTS_TEST_POSTGRES_URL").unwrap();
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .connect(&database_url)
        .await
        .unwrap();
    run_migrations(&pool).await.unwrap();

    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    seed_demo_tenant(&pool, state.tenant_id).await.unwrap();
    state.execution_queue = ExecutionQueue::postgres(pool.clone(), state.tenant_id);
    state.store = StoreBackend::Postgres(pool.clone());
    let app = build_router(state.clone());

    let org = state
        .create_organization(
            CreateOrganization {
                name: format!("FDE P2 PG Org {}", Uuid::new_v4()),
                slug: format!("fde-p2-pg-org-{}", Uuid::new_v4().simple()),
            },
            None,
        )
        .await
        .unwrap();
    let team = state
        .create_team(
            org.id,
            CreateTeam {
                name: "FDE P2 PG Team".to_string(),
                slug: format!("fde-p2-pg-team-{}", Uuid::new_v4().simple()),
            },
        )
        .await
        .unwrap();
    let server = state
        .create_mcp_server(
            team.id,
            CreateMcpServerRecord {
                name: format!("fde-p2-pg-foundry-{}", Uuid::new_v4().simple()),
                transport: "streamable_http".to_string(),
                config: json!({
                    "endpoint": "http://127.0.0.1:1/mcp",
                    "pinned_ontology": "Logistics"
                }),
                tool_allowlist: vec!["ontology_analyze_change_impact".to_string()],
            },
        )
        .await
        .unwrap();

    let make_p2_proposal = |mode: &str, title: &str, artifact: Value| {
        let now = Utc::now();
        let id = Uuid::new_v4();
        FdeProposalRecord {
            id,
            proposal_id: id,
            tenant_id: state.current_tenant_id(),
            team_id: team.id,
            project_id: None,
            mcp_server_id: server.id,
            work_item_id: None,
            approval_id: None,
            agent_release_id: None,
            title: title.to_string(),
            goal: "Verify P2 Postgres persistence and apply receipt".to_string(),
            status: "awaiting_human_approval".to_string(),
            approval_required: true,
            blocking_reasons: vec![],
            input_samples: json!({}),
            generated_changes: json!({}),
            catalog_resource_count: 1,
            impact_plan: json!({"impact_digest": "e".repeat(64), "matched_targets": []}),
            sample_diff_digest: None,
            sample_diff_response: None,
            unified_bundle: None,
            evolve_result: None,
            approved_by: None,
            approved_at: None,
            approval_comment: None,
            rejected_by: None,
            rejected_at: None,
            rejection_reason: None,
            cancelled_by: None,
            cancelled_at: None,
            cancel_reason: None,
            delivery_readback: None,
            applied_by: None,
            applied_at: None,
            execution_receipt: None,
            created_by: "pg-p2-creator-alice".to_string(),
            created_at: now,
            updated_at: now,
            mode: Some(mode.to_string()),
            artifact: Some(artifact),
            artifact_digest: None,
            diff_summary: Some(json!({
                "summary": "P2 structured diff",
                "added": [{ "name": title }],
                "modified": [],
                "removed": []
            })),
            verification_receipt: Some(json!({
                "status": "passed",
                "iterations": 2,
                "preview_metrics": { "sandbox_tests_passed": 3 }
            })),
            viewer_subject_id: None,
            viewer_can_approve: None,
            viewer_approval_block_reason: None,
            audit_history: vec![],
        }
    };

    // Malformed wasm_function & workshop_view artifacts rejected at store layer too
    assert!(
        state
            .create_fde_proposal(make_p2_proposal(
                "functions_editing",
                "Invalid Function",
                json!({ "kind": "wasm_function", "name": "no_source" }),
            ))
            .await
            .is_err()
    );
    assert!(
        state
            .create_fde_proposal(make_p2_proposal(
                "workshop_builder",
                "Invalid Workshop",
                json!({ "kind": "workshop_view", "title": "No ObjectType" }),
            ))
            .await
            .is_err()
    );

    // 1. wasm_function round-trip + four-eyes + anti-TOCTOU apply receipt in Postgres
    let fn_artifact = json!({
        "kind": "wasm_function",
        "target_ontology": "Logistics",
        "spec": {
            "artifact_kind": "wasm_function",
            "name": "score_delay_risk",
            "kind": "row_transform",
            "language": "typescript",
            "source": "export function run(row: { delay_mins: number }) {\n  return { ...row, high_risk: row.delay_mins > 60 };\n}",
            "test_cases": [
                { "name": "low", "input": { "delay_mins": 10 }, "expected": { "delay_mins": 10, "high_risk": false } },
                { "name": "high", "input": { "delay_mins": 90 }, "expected": { "delay_mins": 90, "high_risk": true } }
            ]
        }
    });
    let expected_fn_digest = compute_artifact_digest(&fn_artifact);
    let fn_prop = state
        .create_fde_proposal(make_p2_proposal(
            "functions_editing",
            "Score Delay Risk Function",
            fn_artifact,
        ))
        .await
        .unwrap();
    assert_eq!(
        fn_prop.artifact_digest.as_deref(),
        Some(expected_fn_digest.as_str())
    );

    let (fn_self_st, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{}/approve", fn_prop.id),
            json!({}),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "pg-p2-creator-alice"),
            ],
        ),
    )
    .await;
    assert_eq!(fn_self_st, StatusCode::FORBIDDEN);

    let (fn_ok_st, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{}/approve", fn_prop.id),
            json!({ "comment": "Approved in PG test" }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "pg-p2-reviewer-bob"),
            ],
        ),
    )
    .await;
    assert_eq!(fn_ok_st, StatusCode::OK);

    let (fn_mismatch_st, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{}/apply-receipt", fn_prop.id),
            json!({
                "expected_artifact_digest": "a".repeat(64),
                "outcome": "applied"
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "pg-p2-executor-carol"),
            ],
        ),
    )
    .await;
    assert_eq!(fn_mismatch_st, StatusCode::CONFLICT);

    let (fn_apply_st, fn_applied) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{}/apply-receipt", fn_prop.id),
            json!({
                "expected_artifact_digest": expected_fn_digest,
                "outcome": "applied",
                "result": {
                    "function_name": "score_delay_risk",
                    "function_id": "fn-pg-delay-1",
                    "sandbox_tests_passed": 2,
                    "release_digest": "rel-pg-fn-001"
                }
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "pg-p2-executor-carol"),
            ],
        ),
    )
    .await;
    assert_eq!(fn_apply_st, StatusCode::OK, "{fn_applied}");
    assert_eq!(fn_applied["status"], json!("applied"));
    assert_eq!(
        fn_applied["execution_receipt"]["function_id"],
        json!("fn-pg-delay-1")
    );
    assert_eq!(
        fn_applied["execution_receipt"]["sandbox_tests_passed"],
        json!(2)
    );

    // Reload from Postgres & confirm replay fails with 409
    let fn_reloaded = state.get_fde_proposal(fn_prop.id).await.unwrap();
    assert_eq!(fn_reloaded.status, "applied");
    assert_eq!(
        fn_reloaded.execution_receipt.as_ref().unwrap()["function_name"],
        json!("score_delay_risk")
    );
    let (fn_replay_st, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{}/apply-receipt", fn_prop.id),
            json!({
                "expected_artifact_digest": expected_fn_digest,
                "outcome": "applied"
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "pg-p2-executor-carol"),
            ],
        ),
    )
    .await;
    assert_eq!(fn_replay_st, StatusCode::CONFLICT);

    // 2. workshop_view round-trip + four-eyes + anti-TOCTOU apply receipt in Postgres
    let ws_artifact = json!({
        "kind": "workshop_view",
        "target_ontology": "Logistics",
        "spec": {
            "artifact_kind": "workshop_view",
            "view_id": "logistics-control-tower",
            "title": "Logistics Control Tower",
            "object_type": "Shipment",
            "kpis": [{ "id": "delayed", "property": "delay_mins" }],
            "columns": [{ "property": "shipment_id" }, { "property": "delay_mins" }],
            "filters": [{ "property": "status" }],
            "actions": [{ "action_type": "RerouteShipment" }]
        }
    });
    let expected_ws_digest = compute_artifact_digest(&ws_artifact);
    let ws_prop = state
        .create_fde_proposal(make_p2_proposal(
            "workshop_builder",
            "Logistics Control Tower View",
            ws_artifact,
        ))
        .await
        .unwrap();
    assert_eq!(
        ws_prop.artifact_digest.as_deref(),
        Some(expected_ws_digest.as_str())
    );

    let (ws_ok_st, _) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{}/approve", ws_prop.id),
            json!({ "comment": "Grounded view approved" }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "pg-p2-reviewer-bob"),
            ],
        ),
    )
    .await;
    assert_eq!(ws_ok_st, StatusCode::OK);

    let (ws_apply_st, ws_applied) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/fde/proposals/{}/apply-receipt", ws_prop.id),
            json!({
                "expected_artifact_digest": expected_ws_digest,
                "outcome": "applied",
                "result": {
                    "view_id": "logistics-control-tower",
                    "installation_id": "inst-pg-tower-7",
                    "release_digest": "rel-pg-ws-007"
                }
            }),
            &[
                ("x-mdn-agents-roles", "admin"),
                ("x-mdn-agents-subject", "pg-p2-executor-carol"),
            ],
        ),
    )
    .await;
    assert_eq!(ws_apply_st, StatusCode::OK, "{ws_applied}");
    assert_eq!(ws_applied["status"], json!("applied"));
    assert_eq!(
        ws_applied["execution_receipt"]["view_id"],
        json!("logistics-control-tower")
    );
    assert_eq!(
        ws_applied["execution_receipt"]["installation_id"],
        json!("inst-pg-tower-7")
    );

    let (ws_filter_st, ws_filtered) = request_value(
        app,
        Request::builder()
            .method("GET")
            .uri(format!(
                "/api/fde/proposals?team_id={}&mode=workshop_builder",
                team.id
            ))
            .header("x-mdn-agents-roles", "admin")
            .header("x-mdn-agents-subject", "pg-p2-reviewer-bob")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(ws_filter_st, StatusCode::OK, "{ws_filtered}");
    let ws_rows = ws_filtered.as_array().unwrap();
    assert_eq!(ws_rows.len(), 1);
    assert_eq!(ws_rows[0]["id"], json!(ws_prop.id));
    assert_eq!(
        ws_rows[0]["execution_receipt"]["installation_id"],
        json!("inst-pg-tower-7")
    );
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_blocked_complete_task_has_zero_runaway_loops_and_isolates_scoped_lists() {
    let _env_guard = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _g_hosts = EnvVarGuard::set("MDN_AGENTS_MCP_ALLOWED_HOSTS", "127.0.0.1");
    let _api_key = EnvVarGuard::set("MDN_TEST_PG_BLOCKED_LOOP_KEY", "test-key");

    let database_url = std::env::var("MDN_AGENTS_TEST_POSTGRES_URL").unwrap();
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .connect(&database_url)
        .await
        .unwrap();
    run_migrations(&pool).await.unwrap();
    run_migrations(&pool).await.unwrap();

    let provider_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let provider_calls_srv = provider_calls.clone();
    let provider_app = Router::new().route(
        "/v1/chat/completions",
        axum::routing::post(move |_body: Json<Value>| {
            let calls = provider_calls_srv.clone();
            async move {
                let turn = calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
                let args = if turn == 1 {
                    json!({
                        "status": "blocked",
                        "summary": "无法在 data_integration 模式下执行，请切换到 ontology_assistant"
                    })
                } else {
                    json!({
                        "status": "completed",
                        "summary": "已在 ontology_assistant 模式完成处理"
                    })
                };
                Json(json!({
                    "choices": [{
                        "message": {
                            "role": "assistant",
                            "tool_calls": [{
                                "id": format!("pg_complete_{turn}"),
                                "type": "function",
                                "function": {
                                    "name": "complete_task",
                                    "arguments": args.to_string()
                                }
                            }]
                        }
                    }],
                    "usage": {"prompt_tokens": 10, "completion_tokens": 6, "total_tokens": 16}
                }))
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind pg blocked-loop mock provider");
    let provider_addr = listener.local_addr().expect("provider addr");
    let provider_handle = tokio::spawn(async move {
        let _ = axum::serve(listener, provider_app).await;
    });

    let mut state = test_state_with_worker(Arc::new(InlineExecutionWorker));
    seed_demo_tenant(&pool, state.tenant_id).await.unwrap();
    state.execution_queue = ExecutionQueue::postgres(pool.clone(), state.tenant_id);
    state.store = StoreBackend::Postgres(pool.clone());
    let app = build_router(state.clone());

    let (prov_st, prov_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/providers",
            json!({
                "name": format!("pg-blocked-loop-provider-{}", Uuid::new_v4().simple()),
                "provider_type": "openai_compatible",
                "base_url": format!("http://{provider_addr}"),
                "default_model": "mock-pg-blocked",
                "config": { "api_key_env": "MDN_TEST_PG_BLOCKED_LOOP_KEY" }
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(prov_st, StatusCode::OK, "{prov_body}");
    let provider_name = prov_body["name"].as_str().unwrap().to_string();

    let org: Organization = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/organizations",
            json!({
                "name": format!("PG Isolation Org {}", Uuid::new_v4().simple()),
                "slug": format!("pg-iso-org-{}", Uuid::new_v4().simple())
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let team: Team = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/organizations/{}/teams", org.id),
            json!({
                "name": "PG Isolation Team",
                "slug": format!("pg-iso-team-{}", Uuid::new_v4().simple())
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    for (prov, model) in [
        (provider_name.as_str(), "mock-pg-blocked"),
        ("mock", "mock-1"),
    ] {
        let (grant_st, grant_body) = request_value(
            app.clone(),
            json_request_with_headers(
                "POST",
                &format!("/api/teams/{}/provider-access", team.id),
                json!({ "provider_name": prov, "model_allowlist": [model] }),
                &[("x-mdn-agents-roles", "admin")],
            ),
        )
        .await;
        assert_eq!(grant_st, StatusCode::OK, "{grant_body}");
    }

    let personal_server: McpServerRecord = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/teams/{}/mcp-servers", team.id),
            json!({
                "name": "PG PersonalLife",
                "transport": "streamable_http",
                "config": {
                    "endpoint": "http://127.0.0.1:4781/mcp",
                    "pinned_ontology": "PersonalLife"
                },
                "tool_allowlist": ["describe_ontology", "query_ontology"]
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let company_server: McpServerRecord = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/teams/{}/mcp-servers", team.id),
            json!({
                "name": "PG MDNCompany",
                "transport": "streamable_http",
                "config": {
                    "endpoint": "http://127.0.0.1:4782/mcp",
                    "pinned_ontology": "MDNCompany"
                },
                "tool_allowlist": ["describe_ontology", "query_ontology"]
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    let personal_agent: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": format!("PG PersonalLife Agent {}", Uuid::new_v4().simple()),
                "team_id": team.id,
                "provider": provider_name,
                "model": "mock-pg-blocked",
                "mcp_server_ids": [personal_server.id],
                "fde_profile": "foundry_fde"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    let company_agent: Agent = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/agents",
            json!({
                "name": format!("PG MDNCompany Agent {}", Uuid::new_v4().simple()),
                "team_id": team.id,
                "provider": "mock",
                "model": "mock-1",
                "mcp_server_ids": [company_server.id],
                "fde_profile": "foundry_fde"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    // 1. Trigger real Postgres AFTER INSERT trigger path with complete_task(status="blocked")
    let personal_session: Session = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/sessions",
            json!({
                "agent_id": personal_agent.id,
                "title": "PG PersonalLife Blocked Loop Test",
                "mode": "data_integration",
                "mcp_server_id": personal_server.id,
                "message": "蔡詩穎 这是我妈"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(
        personal_session.target_ontology.as_deref(),
        Some("PersonalLife")
    );

    let turn1_job =
        run_next_session_loop_job(app.clone(), personal_session.id, "pg-blocked-worker-1").await;
    assert_eq!(turn1_job.status, SessionLoopJobStatus::Completed);
    assert_eq!(provider_calls.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(
        state.get_session(personal_session.id).await.unwrap().status,
        SessionStatus::RequiresAction
    );
    let pg_jobs = state
        .list_session_loop_jobs_for_session(personal_session.id)
        .await
        .unwrap();
    assert_eq!(
        pg_jobs.len(),
        1,
        "Postgres trigger must enqueue ZERO runaway jobs after complete_task(status=blocked): {pg_jobs:?}"
    );
    assert_eq!(pg_jobs[0].status, SessionLoopJobStatus::Completed);

    // 2. Sending a genuinely new user message with mode=ontology_assistant persists & resumes cleanly
    let (msg_st, msg_body) = request_value(
        app.clone(),
        json_request_with_headers(
            "POST",
            &format!("/api/sessions/{}/messages", personal_session.id),
            json!({
                "message": "切换为本体助手模式继续",
                "mode": "ontology_assistant"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;
    assert_eq!(msg_st, StatusCode::OK, "{msg_body}");
    assert_eq!(
        state
            .get_session(personal_session.id)
            .await
            .unwrap()
            .mode
            .as_deref(),
        Some("ontology_assistant")
    );
    let turn2_job =
        run_next_session_loop_job(app.clone(), personal_session.id, "pg-blocked-worker-2").await;
    assert_eq!(turn2_job.status, SessionLoopJobStatus::Completed);
    assert_eq!(provider_calls.load(std::sync::atomic::Ordering::SeqCst), 2);
    assert_eq!(
        state
            .list_session_loop_jobs_for_session(personal_session.id)
            .await
            .unwrap()
            .len(),
        2
    );

    // 3. Cross-ontology isolation in Postgres for GET /api/sessions & GET /api/fde/proposals
    let company_session: Session = request_json(
        app.clone(),
        json_request_with_headers(
            "POST",
            "/api/sessions",
            json!({
                "agent_id": company_agent.id,
                "title": "MDNCompany Machinery Exception-Wake Inbox (Standing)",
                "mode": "governance_triage"
            }),
            &[("x-mdn-agents-roles", "admin")],
        ),
    )
    .await;

    let (st, personal_sessions) = request_value(
        app.clone(),
        Request::builder()
            .method("GET")
            .uri(format!(
                "/api/sessions?mcp_server_id={}&target_ontology=PersonalLife",
                personal_server.id
            ))
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{personal_sessions}");
    let p_sess_arr = personal_sessions.as_array().unwrap();
    assert_eq!(p_sess_arr.len(), 1);
    assert_eq!(p_sess_arr[0]["id"], json!(personal_session.id));
    assert_ne!(p_sess_arr[0]["id"], json!(company_session.id));

    let now = Utc::now();
    let personal_prop_id = Uuid::new_v4();
    let company_prop_id = Uuid::new_v4();
    for (id, server_id, mode, ont) in [
        (
            personal_prop_id,
            personal_server.id,
            "ontology_assistant",
            "PersonalLife",
        ),
        (
            company_prop_id,
            company_server.id,
            "data_integration",
            "MDNCompany",
        ),
    ] {
        let artifact = json!({
            "kind": "read_only_analysis",
            "target_ontology": ont,
            "spec": { "ontology": ont }
        });
        let digest = compute_artifact_digest(&artifact);
        state
            .create_fde_proposal(FdeProposalRecord {
                id,
                proposal_id: id,
                tenant_id: state.tenant_id,
                team_id: team.id,
                project_id: None,
                mcp_server_id: server_id,
                work_item_id: None,
                approval_id: None,
                agent_release_id: None,
                title: format!("{ont} Proposal"),
                goal: format!("Scoped goal for {ont}"),
                status: "awaiting_human_approval".to_string(),
                approval_required: true,
                blocking_reasons: vec![],
                input_samples: json!({}),
                generated_changes: json!({}),
                catalog_resource_count: 0,
                impact_plan: json!({
                    "ontology": ont,
                    "impact_digest": "e".repeat(64),
                    "matched_targets": []
                }),
                sample_diff_digest: None,
                sample_diff_response: None,
                unified_bundle: None,
                evolve_result: None,
                approved_by: None,
                approved_at: None,
                approval_comment: None,
                rejected_by: None,
                rejected_at: None,
                rejection_reason: None,
                cancelled_by: None,
                cancelled_at: None,
                cancel_reason: None,
                delivery_readback: None,
                applied_by: None,
                applied_at: None,
                execution_receipt: None,
                created_by: "pg-author-alice".to_string(),
                created_at: now,
                updated_at: now,
                mode: Some(mode.to_string()),
                artifact: Some(artifact),
                artifact_digest: Some(digest),
                diff_summary: None,
                verification_receipt: None,
                viewer_subject_id: None,
                viewer_can_approve: None,
                viewer_approval_block_reason: None,
                audit_history: vec![],
            })
            .await
            .unwrap();
    }

    let (st, pg_personal_props) = request_value(
        app,
        Request::builder()
            .method("GET")
            .uri(format!(
                "/api/fde/proposals?mcp_server_id={}&target_ontology=PersonalLife",
                personal_server.id
            ))
            .header("x-mdn-agents-roles", "admin")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{pg_personal_props}");
    let prop_arr = pg_personal_props.as_array().unwrap();
    assert_eq!(prop_arr.len(), 1);
    assert_eq!(prop_arr[0]["id"], json!(personal_prop_id));

    provider_handle.abort();
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_migration_0099_to_0100_upgrade_and_empty_db_clean_apply() -> Result<()> {
    let database_url = std::env::var("MDN_AGENTS_TEST_POSTGRES_URL")
        .expect("MDN_AGENTS_TEST_POSTGRES_URL is required");
    let admin_pool = PgPoolOptions::new()
        .max_connections(2)
        .connect(&database_url)
        .await?;

    let suffix = Uuid::new_v4().simple().to_string();
    let empty_db = format!("mdn_mig_empty_{}", &suffix[..12]);
    let upgrade_db = format!("mdn_mig_0099_{}", &suffix[..12]);

    sqlx::query(&format!("CREATE DATABASE {empty_db}"))
        .execute(&admin_pool)
        .await?;
    sqlx::query(&format!("CREATE DATABASE {upgrade_db}"))
        .execute(&admin_pool)
        .await?;

    let expected_0100_checksum = db_bootstrap::migration_checksum(include_str!(
        "../../../../db/migrations/0100_unified_budget_ledger.sql"
    ));

    let outcome: Result<()> = async {
        // 1. Clean empty DB -> apply all migrations (0001..0100), verify idempotency & checksum.
        let empty_pool = PgPoolOptions::new()
            .max_connections(2)
            .connect_with(PgConnectOptions::from_str(&database_url)?.database(&empty_db))
            .await?;
        let empty_res: Result<()> = async {
            run_migrations(&empty_pool).await?;
            run_migrations(&empty_pool).await?;
            verify_migrations_applied(&empty_pool, TenantRuntimeMode::SingleRuntimeTenant).await?;

            let checksum: String = sqlx::query_scalar(
                "SELECT checksum FROM schema_migrations WHERE filename = '0100_unified_budget_ledger.sql'",
            )
            .fetch_one(&empty_pool)
            .await?;
            anyhow::ensure!(
                checksum == expected_0100_checksum,
                "empty DB 0100 checksum mismatch: {checksum} != {expected_0100_checksum}"
            );
            let col_exists: bool = sqlx::query_scalar(
                "SELECT EXISTS (
                    SELECT 1 FROM information_schema.columns
                    WHERE table_schema = 'public'
                      AND table_name = 'budget_reservations'
                      AND column_name = 'provider_request_id_bound'
                )",
            )
            .fetch_one(&empty_pool)
            .await?;
            anyhow::ensure!(col_exists, "provider_request_id_bound column missing on empty DB");
            Ok(())
        }
        .await;
        empty_pool.close().await;
        empty_res?;

        // 2. Existing DB at 0099 (#126 baseline) -> upgrade cleanly to 0100, verify idempotency & checksum.
        let upgrade_pool = PgPoolOptions::new()
            .max_connections(2)
            .connect_with(PgConnectOptions::from_str(&database_url)?.database(&upgrade_db))
            .await?;
        let upgrade_res: Result<()> = async {
            let all_paths = migration_paths().await?;
            let up_to_0099: Vec<_> = all_paths
                .iter()
                .filter(|p| {
                    p.file_name()
                        .and_then(|n| n.to_str())
                        .is_some_and(|name| name <= "0099_execution_jobs_retry_backoff.sql")
                })
                .cloned()
                .collect();
            anyhow::ensure!(
                up_to_0099
                    .last()
                    .and_then(|p| p.file_name())
                    .and_then(|n| n.to_str())
                    == Some("0099_execution_jobs_retry_backoff.sql"),
                "expected 0099 baseline as last pre-upgrade migration"
            );
            run_migrations_from_paths(&upgrade_pool, up_to_0099).await?;

            let has_0100_before: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE filename = '0100_unified_budget_ledger.sql')",
            )
            .fetch_one(&upgrade_pool)
            .await?;
            anyhow::ensure!(!has_0100_before);

            run_migrations(&upgrade_pool).await?;
            run_migrations(&upgrade_pool).await?;
            verify_migrations_applied(&upgrade_pool, TenantRuntimeMode::SingleRuntimeTenant)
                .await?;

            let checksum: String = sqlx::query_scalar(
                "SELECT checksum FROM schema_migrations WHERE filename = '0100_unified_budget_ledger.sql'",
            )
            .fetch_one(&upgrade_pool)
            .await?;
            anyhow::ensure!(checksum == expected_0100_checksum);

            let check_constraint_exists: bool = sqlx::query_scalar(
                "SELECT EXISTS (
                    SELECT 1 FROM pg_constraint
                    WHERE conrelid = 'budget_reservations'::regclass
                      AND conname = 'chk_budget_reservations_provider_request_id_bound'
                      AND convalidated = TRUE
                )",
            )
            .fetch_one(&upgrade_pool)
            .await?;
            anyhow::ensure!(
                check_constraint_exists,
                "chk_budget_reservations_provider_request_id_bound constraint missing after 0099->0100 upgrade"
            );
            Ok(())
        }
        .await;
        upgrade_pool.close().await;
        upgrade_res?;

        Ok(())
    }
    .await;

    let _ = sqlx::query(&format!("DROP DATABASE IF EXISTS {empty_db} WITH (FORCE)"))
        .execute(&admin_pool)
        .await;
    let _ = sqlx::query(&format!(
        "DROP DATABASE IF EXISTS {upgrade_db} WITH (FORCE)"
    ))
    .execute(&admin_pool)
    .await;
    admin_pool.close().await;
    outcome
}
