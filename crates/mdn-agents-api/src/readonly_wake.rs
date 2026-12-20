//! Explicit opt-in for a short-lived, read-only Foundry subscription workflow.
//! Deployment bindings are independent of agent-authored configuration.
use crate::provider::{HarnessContext, ProviderResponse};
use crate::types::session::SessionOriginKind;
use crate::*;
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

fn parse_bindings(raw: &str) -> Result<Vec<Binding>, AppError> {
    let bindings: Vec<Binding> = serde_json::from_str(raw).map_err(|_| deny())?;
    let (mut sources, mut subscriptions, mut versions) =
        (HashSet::new(), HashSet::new(), HashSet::new());
    for b in &bindings {
        if b.source_subject.trim().is_empty()
            || b.source_subject.trim() != b.source_subject
            || !matches!(b.ontology.as_str(), "MDNCompany" | "PersonalLife")
            || b.tenant_id.is_nil()
            || b.agent_version_id.is_nil()
            || b.subscriptions.iter().any(Uuid::is_nil)
            || b.subscriptions.is_empty()
            || !versions.insert(b.agent_version_id)
            || !sources.insert(&b.source_subject)
            || !b.subscriptions.iter().all(|s| subscriptions.insert(s))
        {
            return Err(deny());
        }
    }
    Ok(bindings)
}

fn select(raw: &str, tenant: Uuid, version: Uuid, domain: &str) -> Result<Binding, AppError> {
    parse_bindings(raw)?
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
        || v.runtime_config.get("session_interaction").is_some()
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

// Deployment service identities are dedicated to a single read-only binding.
// Never let them submit ordinary user messages or wake an unrelated session.
pub(crate) fn ensure_not_bridge(subject: &str) -> Result<(), AppError> {
    match std::env::var("MDN_AGENTS_READONLY_WAKE_BINDINGS") {
        Ok(raw)
            if parse_bindings(&raw)?
                .iter()
                .any(|b| b.source_subject == subject) =>
        {
            Err(deny())
        }
        Err(std::env::VarError::NotUnicode(_)) => Err(deny()),
        _ => Ok(()),
    }
}

pub(crate) async fn ensure_ordinary_session(state: &AppState, id: Uuid) -> Result<(), AppError> {
    let s = state.get_session(id).await?;
    if s.origin == SessionOriginKind::Workflow
        && s.target_ontology.is_some()
        && configured(&state.agent_version_for_session(id).await?)
    {
        return Err(deny());
    }
    Ok(())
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

pub(crate) fn approved_provider(provider: Option<&ProviderRecord>) -> bool {
    provider.is_some_and(|p| {
        p.name == "deepseek"
            && p.provider_type == "openai_compatible"
            && p.status == "active"
            && p.base_url.as_deref() == Some("https://api.deepseek.com")
    })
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
        || run.execution_strategy != "native_steps"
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
        || r.execution_strategy != "native_steps"
        || r.runtime_adapter.is_some()
        || !matches!(
            s.status,
            SessionStatus::Idle | SessionStatus::Running | SessionStatus::Rescheduling
        )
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
    let events = state.list_events(ctx.session_id).await?;
    verify_window(binding, ctx, &events)
}

fn verify_window(
    binding: &Binding,
    ctx: &HarnessContext,
    events: &[SessionEvent],
) -> Result<(), AppError> {
    let (Some(start), Some(end)) = (ctx.pending_event_seq_start, ctx.pending_event_seq_end) else {
        return Err(deny());
    };
    let mut count = 0;
    for event in events
        .iter()
        .filter(|e| (start..=end).contains(&e.seq) && is_foundry_change_wake_event(&e.event_type))
    {
        count += 1;
        let key = event.payload["idempotency_key"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(deny)?;
        if event.session_id != ctx.session_id
            || event.id != derive_foundry_wake_event_id(ctx.session_id, key)
            || event.payload["source_subject"] != binding.source_subject
            || event.event_type != "foundry.ontology_changes"
            || !binding.allows(&event.payload)
            || !ctx.recent_foundry_changes.iter().any(|e| {
                e["event_id"] == json!(event.id)
                    && e["seq"] == event.seq
                    && e["event_type"] == event.event_type
                    && e["in_pending_window"] == true
                    && e["payload"] == event.payload
            })
        {
            return Err(deny());
        }
    }
    if count == 0
        || count
            != ctx
                .recent_foundry_changes
                .iter()
                .filter(|e| e["in_pending_window"] == true)
                .count()
    {
        return Err(deny());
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
    entries: Vec<LedgerEntry>,
}

// Typed fields also reject duplicate batch/charge keys. Preserve additional billing evidence.
#[derive(Deserialize, serde::Serialize)]
struct LedgerEntry {
    batch: String,
    #[serde(rename = "reservedNanoUSD")]
    reserved: u64,
    #[serde(flatten)]
    details: std::collections::BTreeMap<String, Value>,
}

fn reserve(
    dir: &std::path::Path,
    b: &Binding,
    wire: &[u8],
    events: &[String],
) -> Result<(), AppError> {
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
        if entry.batch.is_empty() || entry.reserved == 0 {
            return Err(deny());
        }
        // An unknown charge stays reserved. Redelivery or a coalesced overlapping
        // window must not send a second paid request for the same Foundry event.
        if let Some(previous) = entry.details.get("wakeEvents") {
            let prior = previous.as_array().ok_or_else(deny)?;
            if prior
                .iter()
                .any(|id| id.as_str().is_none_or(|s| events.iter().any(|e| e == s)))
            {
                return Err(deny());
            }
        }
        total = total.checked_add(entry.reserved).ok_or_else(deny)?;
    }
    if total > CAP_NANO_USD - RESERVED {
        return Err(deny());
    }
    ledger.entries.push(serde_json::from_value(json!({
        "batch":format!("wake-{}",Uuid::new_v4()),"scope":b.ontology,
        "agentVersion":b.agent_version_id,"model":MODEL,"wireDigest":format!("{:x}",Sha256::digest(wire)),
        "wakeEvents":events,"reservedNanoUSD":RESERVED,"status":"reserved","reservedAt":Utc::now()
    }))?);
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

fn flash_model(raw: &str) -> bool {
    let base = match raw.rsplit_once('-') {
        Some((name, date)) if date.len() == 4 && date.bytes().all(|b| b.is_ascii_digit()) => name,
        _ => raw,
    };
    matches!(base, MODEL | "deepseek-v4-flash" | "deepseek-v4.1-flash")
}

fn response(value: &Value, limit: u32) -> Result<ProviderResponse, AppError> {
    let choices = value["choices"]
        .as_array()
        .filter(|v| v.len() == 1)
        .ok_or_else(deny)?;
    let c = &choices[0];
    if !value["model"].as_str().is_some_and(flash_model)
        || c["finish_reason"] != "stop"
        || (!c["message"]["reasoning_content"].is_null() && c["message"]["reasoning_content"] != "")
        || c["message"]["role"] != "assistant"
        || !c["message"]["function_call"].is_null()
        || !c["message"]["tool_calls"].is_null() && c["message"]["tool_calls"] != json!([])
    {
        return Err(deny());
    }
    let output = provider::parse_openai_compatible_provider_response(value)?;
    let usage = output.usage.as_ref().ok_or_else(deny)?;
    if output.final_message.is_none()
        || value["usage"]["total_tokens"].as_i64() != Some(usage.total_tokens)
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
    limit: u32,
    max_bytes: usize,
) -> Result<ProviderResponse, AppError> {
    let b = ctx.readonly_wake.as_ref().ok_or_else(deny)?;
    if limit == 0
        || key.trim().is_empty()
        || endpoint != "https://api.deepseek.com/v1/chat/completions"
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
    let events = ctx
        .recent_foundry_changes
        .iter()
        .filter(|e| e["in_pending_window"] == true)
        .map(|e| {
            let key = e["payload"]["idempotency_key"]
                .as_str()
                .filter(|key| !key.is_empty())
                .ok_or_else(deny)?;
            Ok(format!("{:x}", Sha256::digest(key.as_bytes())))
        })
        .collect::<Result<Vec<_>, AppError>>()?;
    reserve(std::path::Path::new(&dir), b, &wire, &events)?;
    // One pinned HTTPS destination, one non-streaming POST, no fallback or SSE retry.
    let mut reply = client
        .post(endpoint)
        .version(reqwest::Version::HTTP_11)
        .bearer_auth(key)
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .body(wire)
        .send()
        .await?;
    if reply.status() != reqwest::StatusCode::OK || reply.url().as_str() != endpoint {
        return Err(deny());
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = reply.chunk().await? {
        if bytes.len() + chunk.len() > 128 * 1024 {
            return Err(deny());
        }
        bytes.extend_from_slice(&chunk);
    }
    if bytes.windows(key.len()).any(|w| w == key.as_bytes()) {
        return Err(deny());
    }
    response(&serde_json::from_slice(&bytes)?, limit)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn setup() -> (Value, AgentVersion, EvalCase) {
        let tenant = Uuid::new_v4();
        let version = AgentVersion {
            id: Uuid::new_v4(),
            agent_id: Uuid::new_v4(),
            version: 1,
            provider: "deepseek".into(),
            model: MODEL.into(),
            system_prompt: "Classify only".into(),
            tools: vec![],
            tool_names: vec![],
            runtime_config: json!({"readonly_wake":"MDNCompany"}),
            approval_policy: json!({}),
            runtime_profile_id: None,
            runtime_profile_snapshot: json!({}),
            mcp_server_ids: vec![],
            skill_ids: vec![],
            workflow_pack_ids: vec![],
            remote_computer_profile: json!({}),
            semantic_scopes: json!({}),
            created_at: Utc::now(),
        };
        let bindings = json!([
            {"tenant_id":tenant,"agent_version_id":version.id,"ontology":"MDNCompany","source_subject":"company","subscriptions":[Uuid::new_v4()]},
            {"tenant_id":tenant,"agent_version_id":Uuid::new_v4(),"ontology":"PersonalLife","source_subject":"personal","subscriptions":[Uuid::new_v4()]}
        ]);
        let case = EvalCase {
            id: Uuid::new_v4(),
            dataset_id: Uuid::new_v4(),
            input: json!({"prompt":"classify"}),
            expected: None,
            grading_policy: json!({}),
            created_at: Utc::now(),
        };
        (bindings, version, case)
    }

    #[test]
    fn readonly_wake_separates_tenant_version_subject_and_subscription() {
        let (mut raw, v, _) = setup();
        let b = parse_bindings(&raw.to_string()).unwrap().remove(0);
        let selected = select(&raw.to_string(), b.tenant_id, v.id, "MDNCompany").unwrap();
        let event = json!({"subscription":b.subscriptions[0],"conversation_id":"logical"});
        assert!(selected.ingress("company", &event).is_ok());
        assert!(selected.ingress("personal", &event).is_err());
        assert!(
            selected
                .ingress(
                    "company",
                    &json!({"subscription":raw[1]["subscriptions"][0]})
                )
                .is_err()
        );
        assert!(select(&raw.to_string(), Uuid::new_v4(), v.id, "MDNCompany").is_err());
        assert!(select(&raw.to_string(), b.tenant_id, v.id, "PersonalLife").is_err());
        assert!(select(&raw.to_string(), b.tenant_id, Uuid::new_v4(), "MDNCompany").is_err());
        raw[1]["subscriptions"] = raw[0]["subscriptions"].clone();
        assert!(parse_bindings(&raw.to_string()).is_err());
    }

    #[test]
    fn readonly_wake_suppresses_tools_for_runtime_and_eval_only_on_opt_in() {
        let (_, mut v, case) = setup();
        let runtime =
            |version: &AgentVersion| provider_tool_names_for_grant_and_agent_version(None, version);
        let eval = |version: &AgentVersion| {
            crate::eval_live_replay::build_live_eval_harness_context(&case, version)
                .provider_tool_names
        };
        assert!(runtime(&v).is_empty() && eval(&v).is_empty());
        v.runtime_config = json!({});
        assert!(runtime(&v).iter().any(|t| t == "complete_task"));
        assert!(eval(&v).iter().any(|t| t == "complete_task"));
    }

    #[test]
    fn readonly_wake_requires_every_pending_event_in_the_actual_context() {
        let (raw, v, case) = setup();
        let b = parse_bindings(&raw.to_string()).unwrap().remove(0);
        let mut ctx = crate::eval_live_replay::build_live_eval_harness_context(&case, &v);
        let event = SessionEvent {
            id: derive_foundry_wake_event_id(ctx.session_id, "window"),
            session_id: ctx.session_id,
            seq: 1,
            parent_event_id: None,
            actor_type: "service".into(),
            actor_id: None,
            event_type: "foundry.ontology_changes".into(),
            payload: json!({"subscription":b.subscriptions[0],"summary":"new","source_subject":"company","idempotency_key":"window"}),
            created_at: Utc::now(),
        };
        let events = std::slice::from_ref(&event);
        assert!(verify_window(&b, &ctx, events).is_err());
        ctx.recent_foundry_changes = vec![
            json!({"event_id":event.id,"seq":1,"event_type":event.event_type,"in_pending_window":true,"payload":event.payload}),
        ];
        assert!(verify_window(&b, &ctx, events).is_ok());
        let mut wrong = b.clone();
        wrong.source_subject = "personal".into();
        assert!(verify_window(&wrong, &ctx, events).is_err());
        assert!(verify_window(&b, &ctx, &[]).is_err());
        ctx.recent_foundry_changes[0]["payload"]["summary"] = json!("old");
        assert!(verify_window(&b, &ctx, events).is_err());
        ctx.recent_foundry_changes[0]["payload"] = event.payload.clone();
        ctx.recent_foundry_changes[0]["event_id"] = json!(Uuid::new_v4());
        assert!(verify_window(&b, &ctx, events).is_err());
    }

    #[test]
    fn readonly_wake_rejects_tool_calls_before_filtering_and_requires_metered_text() {
        let valid = json!({"model":"deepseek-v4-flash","choices":[{"finish_reason":"stop","message":{"role":"assistant","content":"review"}}],
            "usage":{"prompt_tokens":10,"completion_tokens":1,"total_tokens":11}});
        assert!(response(&valid, MAX_OUTPUT).is_ok());
        for (field, value) in [
            (
                "tool_calls",
                json!([{"function":{"name":"complete_task","arguments":"{}"}}]),
            ),
            ("tool_calls", json!([{}])),
            ("function_call", json!({"name":"send_message"})),
            ("content", json!(" ")),
        ] {
            let mut bad = valid.clone();
            bad["choices"][0]["message"][field] = value;
            assert!(response(&bad, MAX_OUTPUT).is_err());
        }
        let mut wrong_model = valid.clone();
        wrong_model["model"] = json!("other");
        assert!(response(&wrong_model, MAX_OUTPUT).is_err());
        for usage in [
            Value::Null,
            json!({"prompt_tokens":10,"completion_tokens":1,"total_tokens":10}),
            json!({"prompt_tokens":10,"completion_tokens":129,"total_tokens":139}),
        ] {
            let mut bad = valid.clone();
            bad["usage"] = usage;
            assert!(response(&bad, MAX_OUTPUT).is_err());
        }
    }

    #[cfg(unix)]
    #[test]
    fn readonly_wake_reservation_shares_cap_and_keeps_prior_entries() {
        use std::fs::{self, File, Permissions};
        use std::os::unix::fs::PermissionsExt;
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp
            .path()
            .canonicalize()
            .unwrap()
            .join("campaign")
            .join("campaign-budget");
        fs::create_dir_all(&dir).unwrap();
        fs::set_permissions(&dir, Permissions::from_mode(0o700)).unwrap();
        let ledger = dir.join("ledger.json");
        let lock = dir.join("meter.lock");
        let first = json!({"batch":"previous","reservedNanoUSD":123,"other":"preserved"});
        let initial = json!({"campaign":"campaign","ceilingNanoUSD":CAP_NANO_USD,
            "openingNanoUSD":CAP_NANO_USD-123-RESERVED,"entries":[first]});
        fs::write(&ledger, initial.to_string()).unwrap();
        fs::write(&lock, b"").unwrap();
        for path in [&ledger, &lock] {
            fs::set_permissions(path, Permissions::from_mode(0o600)).unwrap()
        }
        let (raw, _, _) = setup();
        let bindings = parse_bindings(&raw.to_string()).unwrap();
        let held = File::open(&lock).unwrap();
        held.try_lock().unwrap();
        assert!(reserve(&dir, &bindings[0], b"payload", &[]).is_err());
        drop(held);
        assert!(reserve(&dir, &bindings[0], &vec![0; 32769], &[]).is_err());
        assert!(reserve(&dir, &bindings[0], b"payload", &[]).is_ok());
        assert!(reserve(&dir, &bindings[1], b"payload", &[]).is_err());
        let readback: Value = serde_json::from_slice(&fs::read(&ledger).unwrap()).unwrap();
        assert_eq!(readback["entries"][0], first);
        assert_eq!(readback["entries"][1]["reservedNanoUSD"], RESERVED);
        assert_eq!(readback["entries"].as_array().unwrap().len(), 2);
        let mut remaining = initial.clone();
        remaining["openingNanoUSD"] = json!(0);
        fs::write(&ledger, remaining.to_string()).unwrap();
        let event = vec!["event-a".to_owned()];
        assert!(reserve(&dir, &bindings[0], b"wire", &event).is_ok());
        assert!(reserve(&dir, &bindings[0], b"retry", &event).is_err());
        assert!(
            reserve(
                &dir,
                &bindings[0],
                b"coalesced",
                &["event-b".into(), "event-a".into()]
            )
            .is_err()
        );
        let mut bad = initial;
        bad["entries"][0]["reservedNanoUSD"] = json!(-1);
        fs::write(&ledger, bad.to_string()).unwrap();
        assert!(reserve(&dir, &bindings[0], b"payload", &[]).is_err());
    }
}
