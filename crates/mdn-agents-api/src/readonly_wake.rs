//! Explicit opt-in for a short-lived, read-only Foundry subscription workflow.
//! Deployment bindings are independent of agent-authored configuration.
use crate::provider::{HarnessContext, ProviderResponse};
use crate::*;
use crate::types::session::SessionOriginKind;
use serde::Deserialize;

const ISSUER: &str = "system:foundry-readonly-v1";
const MODEL: &str = "deepseek-flash";

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Binding {
    tenant_id: Uuid,
    agent_version_id: Uuid,
    ontology: String,
    source_subject: String,
    subscriptions: Vec<Uuid>,
}

fn deny() -> AppError {
    AppError::forbidden("read-only Foundry wake policy rejected this operation")
}

pub(crate) fn configured(v: &AgentVersion) -> bool {
    v.runtime_config.get("readonly_wake").is_some()
}

fn select(raw: &str, tenant: Uuid, version: Uuid, domain: &str) -> Result<Binding, AppError> {
    let bindings: Vec<Binding> = serde_json::from_str(raw).map_err(|_| deny())?;
    let (mut sources, mut subscriptions, mut versions) =
        (HashSet::new(), HashSet::new(), HashSet::new());
    for b in &bindings {
        if b.source_subject.trim().is_empty() || b.source_subject.trim()!=b.source_subject
            || !matches!(b.ontology.as_str(),"MDNCompany"|"PersonalLife")
            || b.tenant_id.is_nil() || b.agent_version_id.is_nil() || b.subscriptions.iter().any(Uuid::is_nil)
            || b.subscriptions.is_empty()
            || !versions.insert(b.agent_version_id)
            || !sources.insert(&b.source_subject)
            || !b.subscriptions.iter().all(|s| subscriptions.insert(s))
        {
            return Err(deny());
        }
    }
    bindings
        .into_iter()
        .find(|b| b.tenant_id == tenant && b.agent_version_id == version && b.ontology == domain)
        .ok_or_else(deny)
}

pub(crate) fn binding(tenant: Uuid, v: &AgentVersion) -> Result<Binding, AppError> {
    let domain = v.runtime_config["readonly_wake"]
        .as_str()
        .ok_or_else(deny)?;
    if domain.trim().is_empty()
        || v.provider != "deepseek"
        || v.model != MODEL
        || !v.tools.is_empty()
        || !v.tool_names.is_empty()
        || !v.mcp_server_ids.is_empty()
        || !v.workflow_pack_ids.is_empty()
        || !v.skill_ids.is_empty()
        || v.runtime_profile_id.is_some()
    {
        return Err(deny());
    }
    select(
        &std::env::var("MDN_AGENTS_READONLY_WAKE_BINDINGS").map_err(|_| deny())?,
        tenant,
        v.id,
        domain,
    )
}

pub(crate) fn target(
    tenant: Uuid,
    v: &AgentVersion,
    origin: SessionOriginKind,
    target: Option<String>,
) -> Result<Option<String>, AppError> {
    if !configured(v) {
        return Ok(target);
    }
    let b = binding(tenant, v)?;
    if origin != SessionOriginKind::Workflow || target.as_ref().is_some_and(|t| *t != b.ontology) {
        return Err(deny());
    }
    Ok(Some(b.ontology))
}

pub(crate) fn approved_provider(provider:Option<&ProviderRecord>)->bool {
    provider.is_some_and(|p| p.name=="deepseek" && p.provider_type=="openai_compatible" && p.status=="active" && p.base_url.as_deref()==Some("https://api.deepseek.com"))
}

fn restricted(g: &TaskGrant) -> bool {
    g.parent_grant_id.is_none()
        && g.workflow_step_run_id.is_none()
        && g.session_id.is_some()
        && g.grantee_session_id == g.session_id
        && g.grantee_agent_id.is_some()
        && g.tool_scope == default_task_grant_tool_scope()
        && g.connector_scope == default_task_grant_connector_scope()
        && g.memory_scope == default_task_grant_memory_scope()
        && g.external_effects == default_task_grant_external_effects()
        && g.semantic_scopes == json!({})
}

pub(crate) fn is_timed_per_wake(g: &TaskGrant) -> bool {
    g.issuer_subject == ISSUER
        && restricted(g)
        && g.expires_at
            .is_some_and(|e| e <= g.created_at + ChronoDuration::hours(24))
}

pub(crate) async fn issue(
    state: &AppState,
    session: &Session,
    run: &WorkflowRun,
    g: &mut TaskGrant,
) -> Result<(), AppError> {
    let v = state.agent_version_for_session(session.id).await?;
    if !configured(&v) {
        return Ok(());
    }
    let b = binding(state.current_tenant_id(), &v)?;
    if !restricted(g)
        || run.primary_session_id != session.id
        || g.grantee_agent_id != Some(v.agent_id)
        || run.execution_strategy != "managed_graph"
        || run.runtime_adapter.is_some()
        || session.target_ontology.as_deref() != Some(b.ontology.as_str())
        || !state
            .agent_version_has_promoted_release(v.agent_id, v.id, "production")
            .await?
    {
        return Err(deny());
    }
    g.issuer_subject = ISSUER.to_owned();
    g.expires_at = Some(g.created_at + ChronoDuration::hours(24));
    Ok(())
}

pub(crate) async fn authorized(
    state: &AppState,
    id: Uuid,
    v: &AgentVersion,
) -> Result<(Binding, TaskGrant), AppError> {
    let b = binding(state.current_tenant_id(), v)?;
    let s = state.get_session(id).await?;
    let (r, g) = active_task_grant_for_session(state, id)
        .await?
        .ok_or_else(deny)?;
    if r.primary_session_id != id
        || r.root_task_grant_id != Some(g.id)
        || g.workflow_run_id != r.id
        || g.grantee_agent_id != Some(v.agent_id)
        || g.session_id != Some(id)
        || !is_timed_per_wake(&g)
        || s.origin != SessionOriginKind::Workflow
        || s.agent_version_id != Some(v.id)
        || s.agent_id != v.agent_id
        || r.execution_strategy != "managed_graph"
        || r.completed_at.is_some()
        || !matches!(r.status.as_str(), "running" | "queued" | "pending")
        || s.target_ontology.as_deref() != Some(b.ontology.as_str())
        || s.mode.is_some()
        || s.mcp_server_id.is_some()
        || !state
            .agent_version_has_promoted_release(v.agent_id, v.id, "production")
            .await?
    {
        return Err(deny());
    }
    Ok((b, g))
}

impl Binding {
    fn allows(&self, payload: &Value) -> bool {
        payload["subscription"]
            .as_str()
            .and_then(|s| Uuid::parse_str(s).ok())
            .is_some_and(|s| self.subscriptions.contains(&s))
    }
    pub(crate) fn ingress(&self, subject: &str, payload: &Value) -> Result<(), AppError> {
        if self.source_subject != subject || !self.allows(payload) {
            return Err(deny());
        }
        Ok(())
    }
}

pub(crate) async fn validate_context(
    state: &AppState,
    ctx: &HarnessContext,
    provider: &dyn provider::ProviderClient,
) -> Result<(), AppError> {
    let Some(binding) = ctx.readonly_wake.as_ref() else {
        return Ok(());
    };
    let v = state.agent_version_for_session(ctx.session_id).await?;
    let (_, g) = authorized(state, ctx.session_id, &v).await?;
    if ctx.task_grant_id != Some(g.id)
        || provider.name() != "openai-compatible-http"
        || provider.model() != Some(MODEL)
        || !ctx.provider_tool_names.is_empty()
        || ctx.handoff_result_schema.is_some()
        || ctx.step_output.is_some()
    {
        return Err(deny());
    }
    let (Some(start), Some(end)) = (ctx.pending_event_seq_start, ctx.pending_event_seq_end) else {
        return Err(deny());
    };
    let events = state.list_events(ctx.session_id).await?;
    for event in events
        .iter()
        .filter(|e| (start..=end).contains(&e.seq) && is_foundry_change_wake_event(&e.event_type))
    {
        if !binding.allows(&event.payload)
            || !ctx.recent_foundry_changes.iter().any(|e| {
                e["event_id"] == json!(event.id)
                    && e["seq"] == event.seq
                    && e["in_pending_window"] == true
                    && e["payload"] == event.payload
            })
        {
            return Err(deny());
        }
    }
    Ok(())
}

// The external campaign ledger is shared with non-Rust callers. Its stable lock file is
// never renamed. Reserve a worst-case charge before any dispatch, retain unknown charges.
const CAP_NANO_USD: u64 = 5_000_000_000;
const MAX_OUTPUT: u32 = 128;
const MAX_INPUT: u64 = 65_536;
const RESERVED: u64 = MAX_INPUT * 300 + MAX_OUTPUT as u64 * 1_200;

#[derive(Deserialize, serde::Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Ledger {
    campaign: String,
    #[serde(rename = "ceilingNanoUSD")]
    ceiling_nano_usd: u64,
    #[serde(rename = "openingNanoUSD")]
    opening_nano_usd: u64,
    entries: Vec<Value>,
}

fn reserve(dir: &std::path::Path, b: &Binding, wire: &[u8]) -> Result<(), AppError> {
    use std::fs::{self, File};
    use std::io::Write;
    if !dir.is_absolute()
        || dir.canonicalize().map_err(|_| deny())? != dir
        || wire.len() > 32 * 1024
    {
        return Err(deny());
    }
    let lock_path = dir.join("meter.lock");
    let path = dir.join("ledger.json");
    for p in [lock_path.as_path(), path.as_path()] {
        let meta = fs::symlink_metadata(p).map_err(|_| deny())?;
        if !meta.is_file() {
            return Err(deny());
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            if meta.mode() & 0o077 != 0
                || meta.nlink() != 1
                || fs::metadata(dir).map_err(|_| deny())?.mode() & 0o077 != 0
            {
                return Err(deny());
            }
        }
    }
    let lock = File::open(lock_path).map_err(|_| deny())?;
    lock.try_lock().map_err(|_| deny())?;
    let mut ledger: Ledger =
        serde_json::from_slice(&fs::read(&path).map_err(|_| deny())?).map_err(|_| deny())?;
    if ledger.ceiling_nano_usd != CAP_NANO_USD
        || ledger.campaign.is_empty()
        || dir
            .parent()
            .and_then(|d| d.file_name())
            .and_then(|s| s.to_str())
            != Some(ledger.campaign.as_str())
    {
        return Err(deny());
    }
    let mut total = ledger.opening_nano_usd;
    for entry in &ledger.entries {
        let n = entry["reservedNanoUSD"]
            .as_u64()
            .filter(|n| *n > 0)
            .ok_or_else(deny)?;
        if entry["batch"].as_str().is_none_or(str::is_empty) {
            return Err(deny());
        }
        total = total.checked_add(n).ok_or_else(deny)?;
    }
    if total > CAP_NANO_USD - RESERVED {
        return Err(deny());
    }
    ledger.entries.push(json!({
        "batch":format!("wake-{}",Uuid::new_v4()),"scope":b.ontology,
        "agentVersion":b.agent_version_id,"model":MODEL,"wireDigest":format!("{:x}",Sha256::digest(wire)),
        "reservedNanoUSD":RESERVED,"status":"reserved","reservedAt":Utc::now()
    }));
    let mut temp = tempfile::NamedTempFile::new_in(dir).map_err(|_| deny())?;
    temp.write_all(&serde_json::to_vec(&ledger)?)
        .map_err(|_| deny())?;
    temp.as_file().sync_all().map_err(|_| deny())?;
    temp.persist(&path).map_err(|_| deny())?;
    File::open(dir)
        .and_then(|d| d.sync_all())
        .map_err(|_| deny())?;
    Ok(())
}

fn response(value: &Value, limit: u32) -> Result<ProviderResponse, AppError> {
    let choices = value["choices"]
        .as_array()
        .filter(|v| v.len() == 1)
        .ok_or_else(deny)?;
    let c = &choices[0];
    if c["finish_reason"] != "stop"
        || c["message"]["role"] != "assistant"
        || !c["message"]["function_call"].is_null()
        || !c["message"]["tool_calls"].is_null() && c["message"]["tool_calls"] != json!([])
    {
        return Err(deny());
    }
    let output = provider::parse_openai_compatible_provider_response(value)?;
    let usage = output.usage.as_ref().ok_or_else(deny)?;
    if output.final_message.is_none()
        || !output.tool_calls.is_empty()
        || !(1..=MAX_INPUT as i64).contains(&usage.prompt_tokens)
        || !(1..=i64::from(limit)).contains(&usage.completion_tokens)
        || usage.total_tokens != usage.prompt_tokens + usage.completion_tokens
    {
        return Err(deny());
    }
    Ok(output)
}

pub(crate) async fn complete(
    client: &reqwest::Client,
    key: &str,
    endpoint: &str,
    model: &str,
    ctx: &HarnessContext,
    b: &Binding,
    limit: u32,
    max_bytes: usize,
) -> Result<ProviderResponse, AppError> {
    if endpoint != "https://api.deepseek.com/v1/chat/completions"
        || model != MODEL
        || ctx.agent_version_id != b.agent_version_id
        || !ctx.provider_tool_names.is_empty()
        || ctx.step_output.is_some()
        || ctx.handoff_result_schema.is_some()
    {
        return Err(deny());
    }
    let limit = limit.min(MAX_OUTPUT);
    let wire = serde_json::to_vec(
        &json!({"model":MODEL,"stream":false,"thinking":{"type":"disabled"},"max_tokens":limit,
        "messages":[{"role":"system","content":format!("{}\nReturn only a text answer. Do not call any tools.",ctx.system_prompt)},
        {"role":"user","content":serde_json::to_string(ctx)?}]}),
    )?;
    if wire.len() > max_bytes {
        return Err(deny());
    }
    let dir = std::env::var_os("MDN_AGENTS_READONLY_WAKE_LEDGER").ok_or_else(deny)?;
    reserve(std::path::Path::new(&dir), b, &wire)?;
    // One pinned HTTPS destination, one non-streaming POST, no fallback or SSE retry.
    let mut reply = client
        .post(endpoint)
        .version(reqwest::Version::HTTP_11)
        .bearer_auth(key)
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .body(wire)
        .send()
        .await?;
    if !reply.status().is_success() || reply.url().as_str() != endpoint {
        return Err(deny());
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = reply.chunk().await? {
        if bytes.len() + chunk.len() > 128 * 1024 {
            return Err(deny());
        }
        bytes.extend_from_slice(&chunk);
    }
    response(&serde_json::from_slice(&bytes)?, limit)
}
