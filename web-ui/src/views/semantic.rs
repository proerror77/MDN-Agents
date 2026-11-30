use std::collections::BTreeMap;

use crate::api::{
    LoadStatus, McpServerHealthInfo, McpServerInfo, OrganizationInfo, RenderedExecutionContext,
    SemanticGraphSnapshot, SemanticObject, SemanticSourceInfo, SyncFoundryResultInfo, TeamInfo,
    api_get, api_patch, api_post, build_streamable_http_mcp_create_body, build_sync_foundry_body,
    parse_tool_allowlist_csv,
};
use crate::components::{FlowMeter, JsonPreview, KeyMetrics, Panel, Rows};
use crate::state::{ConsoleData, UiLang};
use crate::{
    compact_json, label_or, orbit_point, position_style, semantic_scope_summary, short_id,
    status_tone,
};
use serde_json::json;
use wasm_bindgen_futures::spawn_local;
use web_sys::{HtmlInputElement, HtmlSelectElement};
use yew::prelude::*;

type SemanticLang = UiLang;

#[derive(Properties, Clone, PartialEq)]
pub(crate) struct SemanticProps {
    pub(crate) data: ConsoleData,
    pub(crate) lang: UiLang,
    pub(crate) context_packet_id: String,
    pub(crate) rendered_context: Option<RenderedExecutionContext>,
    pub(crate) on_context_packet_id: Callback<InputEvent>,
    pub(crate) on_render_context: Callback<MouseEvent>,
}

#[component]
pub(crate) fn SemanticView(props: &SemanticProps) -> Html {
    let current_lang = props.lang;
    let graph = &props.data.semantic_graph.data;
    let objects = &props.data.semantic_objects.data;
    let links = &props.data.semantic_links.data;
    let reflection = &props.data.semantic_reflection_queue.data;

    html! {
        <div class="semantic-workbench">
            <section class="semantic-hero">
                <div class="semantic-hero-copy">
                    <span class="semantic-kicker">{ current_lang.text("Semantic & Memory Workbench", "语义与记忆工作台") }</span>
                    <h1>{ current_lang.text("Govern scoped semantic context, memory writebacks, and bounded prompt packets.", "治理受作用域约束的语义上下文、记忆写回与有界提示词上下文包。") }</h1>
                    <p>{ current_lang.text(
                        "Domain ontologies live in external customer systems connected via governed MCP and Tool adapters. MandoForge maintains the lightweight semantic memory kernel and replayable Context Packets.",
                        "领域本体归外部业务系统所有，通过受治理的 MCP 与 Tool 接入；MandoForge 维护轻量语义记忆内核与可回放上下文包。"
                    ) }</p>
                </div>
                <div class="semantic-hero-controls">
                    <div class="semantic-language-toggle" aria-label="Language">
                        <span>{ current_lang.text("Language: English / 中文可切换", "语言：中文 / English available") }</span>
                    </div>
                    <KeyMetrics values={vec![
                        (current_lang.text("Objects", "语义对象").to_string(), graph.node_count.to_string()),
                        (current_lang.text("Links", "关系").to_string(), graph.edge_count.to_string()),
                        (current_lang.text("Conflicts", "冲突").to_string(), graph.conflicts.len().to_string()),
                        (current_lang.text("Reflection queue", "反思队列").to_string(), reflection.queue.len().to_string()),
                    ]} />
                </div>
            </section>

            <div class="page-grid semantic-debug-grid">
                <Panel title={current_lang.text("Prompt compiler", "提示词上下文编译")}>
                    <div class="form-stack">
                        <input
                            id="context-packet-id"
                            name="context-packet-id"
                            value={props.context_packet_id.clone()}
                            placeholder={current_lang.text("Context packet ID (optional: auto-creates from latest session)", "上下文包 ID（留空则基于最新会话生成）")}
                            oninput={props.on_context_packet_id.clone()}
                        />
                        <button onclick={props.on_render_context.clone()}>{ current_lang.text("Render context", "渲染上下文") }</button>
                        <RenderedContextPreview lang={current_lang} rendered={props.rendered_context.clone()} />
                    </div>
                </Panel>

                <Panel title={current_lang.text("Semantic Graph Snapshot", "语义图快照")}>
                    <SemanticMap snapshot={graph.clone()} objects={objects.clone()} />
                </Panel>

                <Panel title={current_lang.text("Semantic Objects", "语义对象")}>
                    <Rows empty={current_lang.text("No semantic objects yet.", "还没有语义对象。")} rows={objects.iter().take(12).map(|object| {
                        (
                            object.status.clone(),
                            label_or(&object.title, &object.object_key).to_string(),
                            format!("{} / {} / {}", object.object_type, object.trust_level, semantic_scope_summary(&object.semantic_scopes))
                        )
                    }).collect::<Vec<_>>()} />
                </Panel>

                <Panel title={current_lang.text("Governance State", "治理状态")}>
                    <KeyMetrics values={vec![
                        (current_lang.text("Links", "关系数").to_string(), links.len().to_string()),
                        (current_lang.text("Writebacks", "待审写回").to_string(), compact_json(&props.data.memory_writebacks.data)),
                        (current_lang.text("Candidate writebacks", "候选写回").to_string(), compact_json(&props.data.memory_writeback_candidates.data)),
                        (current_lang.text("Reflection queue", "反思队列").to_string(), label_or(&reflection.status, "idle").to_string()),
                    ]} />
                    <details class="semantic-inline-details">
                        <summary>{ current_lang.text("Memory governance summary JSON", "记忆治理摘要 JSON") }</summary>
                        <JsonPreview value={props.data.memory_governance.data.clone()} />
                    </details>
                </Panel>

                <Panel title={current_lang.text("Semantic Workbench", "语义工作台快照")}>
                    <JsonPreview value={props.data.semantic_workbench.data.clone()} />
                </Panel>

                <Panel title={current_lang.text("Retrieval Backends & Search", "检索后端与搜索")}>
                    <JsonPreview value={props.data.semantic_retrieval_backends.data.clone()} />
                    <details class="semantic-inline-details">
                        <summary>{ current_lang.text("Semantic search snapshot", "语义搜索快照") }</summary>
                        <JsonPreview value={props.data.semantic_search.data.clone()} />
                    </details>
                </Panel>
            </div>
            <ExternalOntologyMcpPanel lang={current_lang} />
        </div>
    }
}

#[derive(Properties, Clone, PartialEq)]
struct ExternalOntologyMcpPanelProps {
    lang: UiLang,
}

fn is_auth_denied_error(error: Option<&str>) -> bool {
    error.is_some_and(|msg| msg.starts_with("401:") || msg.starts_with("403:"))
}

fn active_mcp_sources(sources: &[SemanticSourceInfo]) -> Vec<SemanticSourceInfo> {
    sources
        .iter()
        .filter(|s| s.source_type == "mcp_source" && s.status != "archived")
        .cloned()
        .collect()
}

fn resolve_sync_foundry_server_override(
    source: &SemanticSourceInfo,
    fallback_override: &str,
) -> (Option<String>, String) {
    let bound = source
        .metadata
        .get("mcp_server_id")
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(ToString::to_string);
    if bound.is_some() {
        (bound, String::new())
    } else {
        (None, fallback_override.trim().to_string())
    }
}

fn upsert_server_in_list(list: &[McpServerInfo], updated: McpServerInfo) -> Vec<McpServerInfo> {
    let mut next = list.to_vec();
    if let Some(existing) = next.iter_mut().find(|srv| srv.id == updated.id) {
        *existing = updated;
    } else {
        next.insert(0, updated);
    }
    next
}

fn upsert_source_in_list(
    list: &[SemanticSourceInfo],
    updated: SemanticSourceInfo,
) -> Vec<SemanticSourceInfo> {
    let mut next = list.to_vec();
    if let Some(existing) = next.iter_mut().find(|src| src.id == updated.id) {
        *existing = updated;
    } else {
        next.insert(0, updated);
    }
    next
}

#[component]
fn ExternalOntologyMcpPanel(props: &ExternalOntologyMcpPanelProps) -> Html {
    let lang = props.lang;
    let mcp_polling_enabled = use_state(|| true);
    let sources_polling_enabled = use_state(|| true);

    let orgs = crate::use_polling::<Vec<OrganizationInfo>>(
        "/api/organizations",
        20_000,
        *mcp_polling_enabled,
    );
    let semantic_sources = crate::use_polling::<Vec<SemanticSourceInfo>>(
        "/api/semantic-sources",
        12_000,
        *sources_polling_enabled,
    );

    let selected_org_id = use_state(String::new);
    let effective_org_id =
        if !selected_org_id.is_empty() && orgs.data.iter().any(|o| o.id == *selected_org_id) {
            (*selected_org_id).clone()
        } else {
            orgs.data.first().map(|o| o.id.clone()).unwrap_or_default()
        };

    let teams_path = if effective_org_id.is_empty() {
        String::new()
    } else {
        "/api/organizations/{id}/teams".replace("{id}", &effective_org_id)
    };
    let teams = crate::use_polling_dynamic::<Vec<TeamInfo>>(
        teams_path,
        20_000,
        *mcp_polling_enabled && !effective_org_id.is_empty(),
    );

    let selected_team_id = use_state(String::new);
    let effective_team_id =
        if !selected_team_id.is_empty() && teams.data.iter().any(|t| t.id == *selected_team_id) {
            (*selected_team_id).clone()
        } else {
            teams.data.first().map(|t| t.id.clone()).unwrap_or_default()
        };

    let servers_path = if effective_team_id.is_empty() {
        String::new()
    } else {
        "/api/teams/{id}/mcp-servers".replace("{id}", &effective_team_id)
    };
    let servers = crate::use_polling_dynamic::<Vec<McpServerInfo>>(
        servers_path,
        12_000,
        *mcp_polling_enabled && !effective_team_id.is_empty(),
    );

    // Timestamped authoritative readbacks populated ONLY after API confirmation and cleared on newer polls.
    let fresh_servers = use_state(|| None::<(f64, String, Vec<McpServerInfo>)>);
    let server_health_map = use_state(BTreeMap::<String, McpServerHealthInfo>::new);
    let allowlist_drafts = use_state(BTreeMap::<String, String>::new);
    let fresh_sources = use_state(|| None::<(f64, Vec<SemanticSourceInfo>)>);
    let last_sync_receipt = use_state(|| None::<SyncFoundryResultInfo>);

    {
        let mcp_polling_enabled = mcp_polling_enabled.clone();
        let fresh_servers = fresh_servers.clone();
        let mcp_auth_denied = is_auth_denied_error(orgs.error.as_deref())
            || is_auth_denied_error(teams.error.as_deref())
            || is_auth_denied_error(servers.error.as_deref());
        use_effect_with(mcp_auth_denied, move |denied| {
            if *denied {
                if *mcp_polling_enabled {
                    mcp_polling_enabled.set(false);
                }
                if fresh_servers.is_some() {
                    fresh_servers.set(None);
                }
            }
            || ()
        });
    }
    {
        let sources_polling_enabled = sources_polling_enabled.clone();
        let fresh_sources = fresh_sources.clone();
        let sources_auth_denied = is_auth_denied_error(semantic_sources.error.as_deref());
        use_effect_with(sources_auth_denied, move |denied| {
            if *denied {
                if *sources_polling_enabled {
                    sources_polling_enabled.set(false);
                }
                if fresh_sources.is_some() {
                    fresh_sources.set(None);
                }
            }
            || ()
        });
    }

    {
        let fresh_servers = fresh_servers.clone();
        use_effect_with(
            (
                effective_team_id.clone(),
                servers.status,
                servers.last_started_at_ms.to_bits(),
            ),
            move |(team_id, status, ts_bits)| {
                let started_at_ms = f64::from_bits(*ts_bits);
                if let Some((ts, stored_team_id, _)) = fresh_servers.as_ref()
                    && (stored_team_id != team_id
                        || (*status == LoadStatus::Ready && started_at_ms > *ts))
                {
                    fresh_servers.set(None);
                }
                || ()
            },
        );
    }
    {
        let fresh_sources = fresh_sources.clone();
        use_effect_with(
            (
                semantic_sources.status,
                semantic_sources.last_started_at_ms.to_bits(),
            ),
            move |(status, ts_bits)| {
                let started_at_ms = f64::from_bits(*ts_bits);
                if *status == LoadStatus::Ready
                    && let Some((ts, _)) = fresh_sources.as_ref()
                    && started_at_ms > *ts
                {
                    fresh_sources.set(None);
                }
                || ()
            },
        );
    }

    // Create streamable_http MCP server form state
    let mcp_name = use_state(|| "mdn-foundry-crm".to_string());
    let mcp_endpoint = use_state(String::new);
    let mcp_health_url = use_state(String::new);
    let mcp_auth_secret_ref = use_state(String::new);
    let mcp_discovery_mode = use_state(|| "read_only".to_string());
    let mcp_pinned_ontology = use_state(|| "MDNCompany".to_string());
    let mcp_pinned_org = use_state(String::new);
    let mcp_allowlist = use_state(String::new);
    let mcp_feedback = use_state(String::new);
    let mcp_busy = use_state(|| false);
    let mcp_pending = use_mut_ref(|| false);

    // Create mcp_source SemanticSource + live Foundry sync form state
    let source_display_name = use_state(|| "MDN Foundry Opportunities".to_string());
    let source_uri = use_state(|| "mcp://mdn-foundry/MDNCompany/Opportunity".to_string());
    let source_domain_scope = use_state(|| "crm".to_string());
    let source_mcp_server_id = use_state(String::new);
    let selected_source_id = use_state(String::new);
    let sync_override_server_id = use_state(String::new);
    let sync_object_type = use_state(|| "Opportunity".to_string());
    let sync_title_prop = use_state(|| "name".to_string());
    let sync_summary_prop = use_state(|| "nextAction".to_string());
    let sync_mark_stale = use_state(|| false);
    let sync_feedback = use_state(String::new);
    let sync_busy = use_state(|| false);
    let sync_pending = use_mut_ref(|| false);

    let servers_fresh_for_team = fresh_servers
        .as_ref()
        .filter(|(_, team_id, _)| team_id == &effective_team_id)
        .map(|(_, _, list)| list.clone());
    let servers_ready = servers_fresh_for_team.is_some() || servers.loaded;
    let visible_servers: Vec<McpServerInfo> =
        servers_fresh_for_team.unwrap_or_else(|| servers.data.clone());

    let sources_ready = fresh_sources.is_some() || semantic_sources.loaded;
    let raw_sources: Vec<SemanticSourceInfo> = fresh_sources
        .as_ref()
        .map(|(_, list)| list.clone())
        .unwrap_or_else(|| semantic_sources.data.clone());
    let visible_mcp_sources = active_mcp_sources(&raw_sources);

    let effective_source_server_id = if !source_mcp_server_id.is_empty()
        && visible_servers
            .iter()
            .any(|s| s.id == *source_mcp_server_id)
    {
        (*source_mcp_server_id).clone()
    } else {
        visible_servers
            .first()
            .map(|s| s.id.clone())
            .unwrap_or_default()
    };

    let effective_sync_override_server_id = if !sync_override_server_id.is_empty()
        && visible_servers
            .iter()
            .any(|s| s.id == *sync_override_server_id)
    {
        (*sync_override_server_id).clone()
    } else {
        visible_servers
            .first()
            .map(|s| s.id.clone())
            .unwrap_or_default()
    };

    let effective_sync_source = if !selected_source_id.is_empty() {
        visible_mcp_sources
            .iter()
            .find(|s| s.id == *selected_source_id)
            .or_else(|| visible_mcp_sources.first())
            .cloned()
    } else {
        visible_mcp_sources.first().cloned()
    };
    let effective_sync_source_id = effective_sync_source
        .as_ref()
        .map(|s| s.id.clone())
        .unwrap_or_default();
    let (selected_source_bound_server_id, resolved_sync_server_override) = effective_sync_source
        .as_ref()
        .map(|src| resolve_sync_foundry_server_override(src, &effective_sync_override_server_id))
        .unwrap_or_else(|| (None, effective_sync_override_server_id.clone()));

    let on_retry_mcp_auth = {
        let mcp_polling_enabled = mcp_polling_enabled.clone();
        let fresh_servers = fresh_servers.clone();
        Callback::from(move |_| {
            fresh_servers.set(None);
            mcp_polling_enabled.set(true);
        })
    };
    let on_retry_sources_auth = {
        let sources_polling_enabled = sources_polling_enabled.clone();
        let fresh_sources = fresh_sources.clone();
        Callback::from(move |_| {
            fresh_sources.set(None);
            sources_polling_enabled.set(true);
        })
    };

    let on_create_mcp = {
        let effective_team_id = effective_team_id.clone();
        let visible_servers = visible_servers.clone();
        let mcp_name = mcp_name.clone();
        let mcp_endpoint = mcp_endpoint.clone();
        let mcp_health_url = mcp_health_url.clone();
        let mcp_auth_secret_ref = mcp_auth_secret_ref.clone();
        let mcp_discovery_mode = mcp_discovery_mode.clone();
        let mcp_pinned_ontology = mcp_pinned_ontology.clone();
        let mcp_pinned_org = mcp_pinned_org.clone();
        let mcp_allowlist = mcp_allowlist.clone();
        let mcp_feedback = mcp_feedback.clone();
        let mcp_busy = mcp_busy.clone();
        let mcp_pending = mcp_pending.clone();
        let fresh_servers = fresh_servers.clone();
        Callback::from(move |_| {
            if *mcp_pending.borrow() {
                return;
            }
            if effective_team_id.is_empty() {
                mcp_feedback.set(
                    lang.text("Select a team first.", "请先选择一个团队。")
                        .to_string(),
                );
                return;
            }
            let body = match build_streamable_http_mcp_create_body(
                &mcp_name,
                &mcp_endpoint,
                &mcp_health_url,
                &mcp_auth_secret_ref,
                &mcp_discovery_mode,
                &mcp_pinned_ontology,
                &mcp_pinned_org,
                &mcp_allowlist,
            ) {
                Ok(body) => body,
                Err(error) => {
                    mcp_feedback.set(error);
                    return;
                }
            };
            *mcp_pending.borrow_mut() = true;
            mcp_busy.set(true);
            mcp_feedback.set(
                lang.text(
                    "Registering Streamable HTTP MCP server…",
                    "正在注册 Streamable HTTP MCP 服务器…",
                )
                .to_string(),
            );
            let path = "/api/teams/{id}/mcp-servers".replace("{id}", &effective_team_id);
            let team_id = effective_team_id.clone();
            let fallback_list = visible_servers.clone();
            let mcp_feedback = mcp_feedback.clone();
            let mcp_busy = mcp_busy.clone();
            let mcp_pending = mcp_pending.clone();
            let fresh_servers = fresh_servers.clone();
            spawn_local(async move {
                match api_post::<McpServerInfo, _>(&path, &body).await {
                    Ok(created) => {
                        mcp_feedback.set(format!(
                            "{} {} ({})",
                            lang.text("MCP server registered:", "API 已确认注册 MCP 服务器："),
                            created.name,
                            short_id(&created.id)
                        ));
                        let refresh_ts = crate::api::now_ms();
                        let refreshed = api_get::<Vec<McpServerInfo>>(&path)
                            .await
                            .unwrap_or_else(|_| upsert_server_in_list(&fallback_list, created));
                        fresh_servers.set(Some((refresh_ts, team_id, refreshed)));
                    }
                    Err(error) => mcp_feedback.set(format!(
                        "{} {error}",
                        lang.text("Registration not confirmed:", "未确认注册成功：")
                    )),
                }
                *mcp_pending.borrow_mut() = false;
                mcp_busy.set(false);
            });
        })
    };

    let on_create_source = {
        let effective_team_id = effective_team_id.clone();
        let effective_source_server_id = effective_source_server_id.clone();
        let raw_sources = raw_sources.clone();
        let source_display_name = source_display_name.clone();
        let source_uri = source_uri.clone();
        let source_domain_scope = source_domain_scope.clone();
        let sync_feedback = sync_feedback.clone();
        let sync_busy = sync_busy.clone();
        let sync_pending = sync_pending.clone();
        let fresh_sources = fresh_sources.clone();
        let selected_source_id = selected_source_id.clone();
        Callback::from(move |_| {
            if *sync_pending.borrow() {
                return;
            }
            if effective_team_id.is_empty() || effective_source_server_id.is_empty() {
                sync_feedback.set(
                    lang.text(
                        "Select both a team and an MCP server first.",
                        "请先选择团队与 MCP 服务器。",
                    )
                    .to_string(),
                );
                return;
            }
            let display_name = source_display_name.trim().to_string();
            let uri = source_uri.trim().to_string();
            if display_name.is_empty() || uri.is_empty() {
                sync_feedback.set(
                    lang.text(
                        "Source display name and URI are required.",
                        "必须填写语义来源名称和 URI。",
                    )
                    .to_string(),
                );
                return;
            }
            let domain = source_domain_scope.trim().to_string();
            let scopes = if domain.is_empty() {
                json!({})
            } else {
                json!({ "domain_scope": domain })
            };
            let body = json!({
                "source_type": "mcp_source",
                "source_uri": uri,
                "display_name": display_name,
                "owner_type": "team",
                "owner_id": effective_team_id,
                "metadata": {
                    "mcp_server_id": effective_source_server_id,
                    "default_semantic_scopes": scopes,
                }
            });
            *sync_pending.borrow_mut() = true;
            sync_busy.set(true);
            sync_feedback.set(
                lang.text("Creating MCP semantic source…", "正在创建 MCP 语义来源…")
                    .to_string(),
            );
            let fallback_sources = raw_sources.clone();
            let sync_feedback = sync_feedback.clone();
            let sync_busy = sync_busy.clone();
            let sync_pending = sync_pending.clone();
            let fresh_sources = fresh_sources.clone();
            let selected_source_id = selected_source_id.clone();
            spawn_local(async move {
                match api_post::<SemanticSourceInfo, _>("/api/semantic-sources", &body).await {
                    Ok(created) => {
                        sync_feedback.set(format!(
                            "{} {} ({})",
                            lang.text("Semantic source created:", "API 已确认创建语义来源："),
                            created.display_name,
                            short_id(&created.id)
                        ));
                        selected_source_id.set(created.id.clone());
                        let refresh_ts = crate::api::now_ms();
                        let refreshed = api_get::<Vec<SemanticSourceInfo>>("/api/semantic-sources")
                            .await
                            .unwrap_or_else(|_| upsert_source_in_list(&fallback_sources, created));
                        fresh_sources.set(Some((refresh_ts, refreshed)));
                    }
                    Err(error) => sync_feedback.set(format!(
                        "{} {error}",
                        lang.text("Source creation not confirmed:", "未确认创建成功：")
                    )),
                }
                *sync_pending.borrow_mut() = false;
                sync_busy.set(false);
            });
        })
    };

    let on_sync_foundry = {
        let effective_sync_source_id = effective_sync_source_id.clone();
        let selected_source_bound_server_id = selected_source_bound_server_id.clone();
        let resolved_sync_server_override = resolved_sync_server_override.clone();
        let raw_sources = raw_sources.clone();
        let sync_object_type = sync_object_type.clone();
        let sync_title_prop = sync_title_prop.clone();
        let sync_summary_prop = sync_summary_prop.clone();
        let sync_mark_stale = sync_mark_stale.clone();
        let sync_feedback = sync_feedback.clone();
        let sync_busy = sync_busy.clone();
        let sync_pending = sync_pending.clone();
        let fresh_sources = fresh_sources.clone();
        let last_sync_receipt = last_sync_receipt.clone();
        Callback::from(move |_| {
            if *sync_pending.borrow() {
                return;
            }
            if effective_sync_source_id.is_empty() {
                sync_feedback.set(
                    lang.text(
                        "Create or select an mcp_source SemanticSource first.",
                        "请先创建或选择一个 mcp_source 语义来源。",
                    )
                    .to_string(),
                );
                return;
            }
            if selected_source_bound_server_id.is_none()
                && resolved_sync_server_override.trim().is_empty()
            {
                sync_feedback.set(
                    lang.text(
                        "Select an MCP server override for this unbound semantic source.",
                        "该语义来源未绑定 MCP 服务器，请先选择要使用的 MCP 服务器。",
                    )
                    .to_string(),
                );
                return;
            }
            let body = match build_sync_foundry_body(
                &resolved_sync_server_override,
                &sync_object_type,
                &sync_title_prop,
                &sync_summary_prop,
                *sync_mark_stale,
            ) {
                Ok(body) => body,
                Err(error) => {
                    sync_feedback.set(error);
                    return;
                }
            };
            *sync_pending.borrow_mut() = true;
            sync_busy.set(true);
            sync_feedback.set(
                lang.text(
                    "Syncing live objects from MDN Foundry query_ontology…",
                    "正在从 MDN Foundry query_ontology 同步实时对象…",
                )
                .to_string(),
            );
            let path = "/api/semantic-sources/{id}/sync-foundry"
                .replace("{id}", &effective_sync_source_id);
            let fallback_sources = raw_sources.clone();
            let sync_feedback = sync_feedback.clone();
            let sync_busy = sync_busy.clone();
            let sync_pending = sync_pending.clone();
            let fresh_sources = fresh_sources.clone();
            let last_sync_receipt = last_sync_receipt.clone();
            spawn_local(async move {
                match api_post::<SyncFoundryResultInfo, _>(&path, &body).await {
                    Ok(receipt) => {
                        sync_feedback.set(format!(
                            "{} {} · created={} updated={} stale={} pages={}",
                            lang.text("Foundry sync confirmed:", "API 已确认 Foundry 同步："),
                            receipt.foundry_object_type,
                            receipt.created_count,
                            receipt.updated_count,
                            receipt.marked_stale_count,
                            receipt.pages_fetched,
                        ));
                        let refresh_ts = crate::api::now_ms();
                        let refreshed = api_get::<Vec<SemanticSourceInfo>>("/api/semantic-sources")
                            .await
                            .unwrap_or_else(|_| {
                                upsert_source_in_list(&fallback_sources, receipt.source.clone())
                            });
                        fresh_sources.set(Some((refresh_ts, refreshed)));
                        last_sync_receipt.set(Some(receipt));
                    }
                    Err(error) => sync_feedback.set(format!(
                        "{} {error}",
                        lang.text("Foundry sync not confirmed:", "未确认 Foundry 同步成功：")
                    )),
                }
                *sync_pending.borrow_mut() = false;
                sync_busy.set(false);
            });
        })
    };

    let admin_restricted = !*mcp_polling_enabled
        || is_auth_denied_error(orgs.error.as_deref())
        || is_auth_denied_error(teams.error.as_deref())
        || is_auth_denied_error(servers.error.as_deref());
    let mcp_non_auth_error = if !admin_restricted {
        orgs.error
            .clone()
            .or_else(|| teams.error.clone())
            .or_else(|| servers.error.clone())
    } else {
        None
    };

    let sources_restricted =
        !*sources_polling_enabled || is_auth_denied_error(semantic_sources.error.as_deref());
    let sources_non_auth_error = if !sources_restricted {
        semantic_sources.error.clone()
    } else {
        None
    };

    html! {
        <div class="page-grid semantic-debug-grid">
            <Panel title={lang.text("External Ontology / MDN Foundry MCP Servers", "外部本体 / MDN Foundry MCP 服务器")}>
                if admin_restricted {
                    <div class="form-stack">
                        <p class="empty">{ lang.text(
                            "Admin authorization is required to inspect or register team MCP servers. Configure an admin token in Settings if needed.",
                            "查看或注册团队 MCP 服务器需要管理员权限；如需操作请在系统设置中配置管理员令牌。"
                        ) }</p>
                        <button class="secondary" onclick={on_retry_mcp_auth}>
                            { lang.text("Retry", "重试") }
                        </button>
                    </div>
                } else {
                    <div class="form-stack">
                        if let Some(error) = mcp_non_auth_error.as_ref() {
                            <p role="alert">{ format!(
                                "{} {error}",
                                lang.text("MCP server readback error:", "MCP 服务器读取失败：")
                            ) }</p>
                        }
                        <div class="row-actions">
                            <select
                                aria-label={lang.text("Organization", "组织")}
                                value={effective_org_id.clone()}
                                disabled={*mcp_busy}
                                onchange={{
                                    let selected_org_id = selected_org_id.clone();
                                    let selected_team_id = selected_team_id.clone();
                                    let mcp_feedback = mcp_feedback.clone();
                                    Callback::from(move |e: Event| {
                                        if let Some(el) = e.target_dyn_into::<HtmlSelectElement>() {
                                            selected_org_id.set(el.value());
                                            selected_team_id.set(String::new());
                                            mcp_feedback.set(String::new());
                                        }
                                    })
                                }}
                            >
                                if !orgs.loaded && orgs.status != LoadStatus::Error && orgs.data.is_empty() {
                                    <option value="">{ lang.text("Loading organizations…", "正在加载组织…") }</option>
                                } else if orgs.data.is_empty() {
                                    <option value="">{ lang.text("No organizations", "暂无组织") }</option>
                                } else {
                                    { for orgs.data.iter().map(|org| html! {
                                        <option key={org.id.clone()} value={org.id.clone()} selected={org.id == effective_org_id}>
                                            { format!("{} ({})", label_or(&org.name, &org.slug), short_id(&org.id)) }
                                        </option>
                                    }) }
                                }
                            </select>
                            <select
                                aria-label={lang.text("Team", "团队")}
                                value={effective_team_id.clone()}
                                disabled={*mcp_busy}
                                onchange={{
                                    let selected_team_id = selected_team_id.clone();
                                    let mcp_feedback = mcp_feedback.clone();
                                    Callback::from(move |e: Event| {
                                        if let Some(el) = e.target_dyn_into::<HtmlSelectElement>() {
                                            selected_team_id.set(el.value());
                                            mcp_feedback.set(String::new());
                                        }
                                    })
                                }}
                            >
                                if !effective_org_id.is_empty() && !teams.loaded && teams.status != LoadStatus::Error && teams.data.is_empty() {
                                    <option value="">{ lang.text("Loading teams…", "正在加载团队…") }</option>
                                } else if teams.data.is_empty() {
                                    <option value="">{ lang.text("No teams", "暂无团队") }</option>
                                } else {
                                    { for teams.data.iter().map(|team| html! {
                                        <option key={team.id.clone()} value={team.id.clone()} selected={team.id == effective_team_id}>
                                            { format!("{} ({})", label_or(&team.name, &team.slug), short_id(&team.id)) }
                                        </option>
                                    }) }
                                }
                            </select>
                        </div>

                        <details>
                            <summary>{ lang.text("Register Streamable HTTP MCP Server", "注册 Streamable HTTP MCP 服务器") }</summary>
                            <div class="form-stack">
                                <input
                                    value={(*mcp_name).clone()}
                                    placeholder={lang.text("Server name (e.g. mdn-foundry-crm)", "服务器名称（如 mdn-foundry-crm）")}
                                    oninput={{
                                        let mcp_name = mcp_name.clone();
                                        Callback::from(move |e: InputEvent| {
                                            if let Some(el) = e.target_dyn_into::<HtmlInputElement>() {
                                                mcp_name.set(el.value());
                                            }
                                        })
                                    }}
                                />
                                <input
                                    value={(*mcp_endpoint).clone()}
                                    placeholder={lang.text("MCP endpoint URL (https://foundry.internal/mcp)", "MCP 端点 URL（https://foundry.internal/mcp）")}
                                    oninput={{
                                        let mcp_endpoint = mcp_endpoint.clone();
                                        Callback::from(move |e: InputEvent| {
                                            if let Some(el) = e.target_dyn_into::<HtmlInputElement>() {
                                                mcp_endpoint.set(el.value());
                                            }
                                        })
                                    }}
                                />
                                <input
                                    value={(*mcp_health_url).clone()}
                                    placeholder={lang.text("Optional same-origin health URL (https://foundry.internal/health)", "可选同源健康检查 URL（https://foundry.internal/health）")}
                                    oninput={{
                                        let mcp_health_url = mcp_health_url.clone();
                                        Callback::from(move |e: InputEvent| {
                                            if let Some(el) = e.target_dyn_into::<HtmlInputElement>() {
                                                mcp_health_url.set(el.value());
                                            }
                                        })
                                    }}
                                />
                                <input
                                    value={(*mcp_auth_secret_ref).clone()}
                                    placeholder={lang.text("Optional Vault secret ref (vault:mcp/mdn-foundry#bearer_token)", "可选 Vault 密钥引用（vault:mcp/mdn-foundry#bearer_token）")}
                                    oninput={{
                                        let mcp_auth_secret_ref = mcp_auth_secret_ref.clone();
                                        Callback::from(move |e: InputEvent| {
                                            if let Some(el) = e.target_dyn_into::<HtmlInputElement>() {
                                                mcp_auth_secret_ref.set(el.value());
                                            }
                                        })
                                    }}
                                />
                                <div class="row-actions">
                                    <select
                                        aria-label={lang.text("Discovery mode", "发现模式")}
                                        value={(*mcp_discovery_mode).clone()}
                                        onchange={{
                                            let mcp_discovery_mode = mcp_discovery_mode.clone();
                                            Callback::from(move |e: Event| {
                                                if let Some(el) = e.target_dyn_into::<HtmlSelectElement>() {
                                                    mcp_discovery_mode.set(el.value());
                                                }
                                            })
                                        }}
                                    >
                                        <option value="read_only" selected={*mcp_discovery_mode == "read_only"}>{ "read_only" }</option>
                                        <option value="all" selected={*mcp_discovery_mode == "all"}>{ "all" }</option>
                                    </select>
                                    <input
                                        value={(*mcp_pinned_ontology).clone()}
                                        placeholder={lang.text("Pinned ontology (e.g. MDNCompany)", "锁定本体（如 MDNCompany）")}
                                        oninput={{
                                            let mcp_pinned_ontology = mcp_pinned_ontology.clone();
                                            Callback::from(move |e: InputEvent| {
                                                if let Some(el) = e.target_dyn_into::<HtmlInputElement>() {
                                                    mcp_pinned_ontology.set(el.value());
                                                }
                                            })
                                        }}
                                    />
                                    <input
                                        value={(*mcp_pinned_org).clone()}
                                        placeholder={lang.text("Optional pinned _organization", "可选锁定 _organization")}
                                        oninput={{
                                            let mcp_pinned_org = mcp_pinned_org.clone();
                                            Callback::from(move |e: InputEvent| {
                                                if let Some(el) = e.target_dyn_into::<HtmlInputElement>() {
                                                    mcp_pinned_org.set(el.value());
                                                }
                                            })
                                        }}
                                    />
                                </div>
                                <input
                                    value={(*mcp_allowlist).clone()}
                                    placeholder={lang.text("Optional initial tool allowlist (comma-separated)", "可选初始工具白名单（逗号分隔）")}
                                    oninput={{
                                        let mcp_allowlist = mcp_allowlist.clone();
                                        Callback::from(move |e: InputEvent| {
                                            if let Some(el) = e.target_dyn_into::<HtmlInputElement>() {
                                                mcp_allowlist.set(el.value());
                                            }
                                        })
                                    }}
                                />
                                <button disabled={*mcp_busy || effective_team_id.is_empty()} onclick={on_create_mcp}>
                                    { lang.text("Register MCP Server", "注册 MCP 服务器") }
                                </button>
                            </div>
                        </details>

                        if !mcp_feedback.is_empty() {
                            <p role="status" aria-live="polite">{ &*mcp_feedback }</p>
                        }

                        if (!orgs.loaded
                            || (!effective_org_id.is_empty() && !teams.loaded)
                            || (!effective_team_id.is_empty() && !servers_ready))
                            && mcp_non_auth_error.is_none()
                        {
                            <p class="empty">{ lang.text("Loading team MCP servers…", "正在加载团队 MCP 服务器…") }</p>
                        } else if visible_servers.is_empty() && mcp_non_auth_error.is_none() {
                            <p class="empty">{ lang.text("No MCP servers registered for this team.", "当前团队尚未注册 MCP 服务器。") }</p>
                        } else if !visible_servers.is_empty() {
                            <div class="rows">
                                { for visible_servers.iter().map(|server| {
                                    let srv_id = server.id.clone();
                                    let team_id = effective_team_id.clone();
                                    let is_active = server.status == "active";
                                    let health = server_health_map.get(&server.id).cloned();
                                    let current_draft = allowlist_drafts
                                        .get(&server.id)
                                        .cloned()
                                        .unwrap_or_else(|| server.tool_allowlist.join(", "));
                                    let pinned_onto = server.config["pinned_ontology"]
                                        .as_str()
                                        .unwrap_or("-");
                                    let endpoint = server.config["endpoint"]
                                        .as_str()
                                        .unwrap_or("-");

                                    let on_discover = {
                                        let team_id = team_id.clone();
                                        let srv_id = srv_id.clone();
                                        let fallback_list = visible_servers.clone();
                                        let mcp_feedback = mcp_feedback.clone();
                                        let mcp_busy = mcp_busy.clone();
                                        let mcp_pending = mcp_pending.clone();
                                        let fresh_servers = fresh_servers.clone();
                                        let allowlist_drafts = allowlist_drafts.clone();
                                        Callback::from(move |_| {
                                            if *mcp_pending.borrow() {
                                                return;
                                            }
                                            *mcp_pending.borrow_mut() = true;
                                            mcp_busy.set(true);
                                            mcp_feedback.set(
                                                lang.text("Discovering MCP tools…", "正在发现 MCP 工具…").to_string(),
                                            );
                                            let path = "/api/teams/{team_id}/mcp-servers/{server_id}/discover"
                                                .replace("{team_id}", &team_id)
                                                .replace("{server_id}", &srv_id);
                                            let list_path = "/api/teams/{id}/mcp-servers"
                                                .replace("{id}", &team_id);
                                            let team_id_key = team_id.clone();
                                            let fallback_list = fallback_list.clone();
                                            let mcp_feedback = mcp_feedback.clone();
                                            let mcp_busy = mcp_busy.clone();
                                            let mcp_pending = mcp_pending.clone();
                                            let fresh_servers = fresh_servers.clone();
                                            let allowlist_drafts = allowlist_drafts.clone();
                                            spawn_local(async move {
                                                match api_post::<McpServerInfo, _>(&path, &json!({})).await {
                                                    Ok(updated) => {
                                                        mcp_feedback.set(format!(
                                                            "{} {} ({} tools)",
                                                            lang.text("Discovery confirmed:", "API 已确认工具发现："),
                                                            updated.name,
                                                            updated.tool_allowlist.len()
                                                        ));
                                                        let mut drafts = (*allowlist_drafts).clone();
                                                        drafts.remove(&updated.id);
                                                        allowlist_drafts.set(drafts);
                                                        let refresh_ts = crate::api::now_ms();
                                                        let refreshed = api_get::<Vec<McpServerInfo>>(&list_path)
                                                            .await
                                                            .unwrap_or_else(|_| upsert_server_in_list(&fallback_list, updated));
                                                        fresh_servers.set(Some((refresh_ts, team_id_key, refreshed)));
                                                    }
                                                    Err(error) => mcp_feedback.set(format!(
                                                        "{} {error}",
                                                        lang.text("Discovery not confirmed:", "未确认工具发现成功：")
                                                    )),
                                                }
                                                *mcp_pending.borrow_mut() = false;
                                                mcp_busy.set(false);
                                            });
                                        })
                                    };

                                    let on_health = {
                                        let team_id = team_id.clone();
                                        let srv_id = srv_id.clone();
                                        let mcp_feedback = mcp_feedback.clone();
                                        let mcp_busy = mcp_busy.clone();
                                        let mcp_pending = mcp_pending.clone();
                                        let server_health_map = server_health_map.clone();
                                        Callback::from(move |_| {
                                            if *mcp_pending.borrow() {
                                                return;
                                            }
                                            *mcp_pending.borrow_mut() = true;
                                            mcp_busy.set(true);
                                            mcp_feedback.set(
                                                lang.text("Checking MCP server health…", "正在检查 MCP 健康状态…").to_string(),
                                            );
                                            let path = "/api/teams/{team_id}/mcp-servers/{server_id}/health"
                                                .replace("{team_id}", &team_id)
                                                .replace("{server_id}", &srv_id);
                                            let srv_id_key = srv_id.clone();
                                            let mcp_feedback = mcp_feedback.clone();
                                            let mcp_busy = mcp_busy.clone();
                                            let mcp_pending = mcp_pending.clone();
                                            let server_health_map = server_health_map.clone();
                                            spawn_local(async move {
                                                match api_get::<McpServerHealthInfo>(&path).await {
                                                    Ok(result) => {
                                                        mcp_feedback.set(format!(
                                                            "{} {} -> healthy={} ({} issues)",
                                                            lang.text("Health checked:", "健康检查已返回："),
                                                            result.name,
                                                            result.healthy,
                                                            result.issues.len()
                                                        ));
                                                        let mut next = (*server_health_map).clone();
                                                        next.insert(srv_id_key, result);
                                                        server_health_map.set(next);
                                                    }
                                                    Err(error) => mcp_feedback.set(format!(
                                                        "{} {error}",
                                                        lang.text("Health check failed:", "健康检查失败：")
                                                    )),
                                                }
                                                *mcp_pending.borrow_mut() = false;
                                                mcp_busy.set(false);
                                            });
                                        })
                                    };

                                    let on_save_allowlist = {
                                        let team_id = team_id.clone();
                                        let srv_id = srv_id.clone();
                                        let fallback_list = visible_servers.clone();
                                        let draft = current_draft.clone();
                                        let mcp_feedback = mcp_feedback.clone();
                                        let mcp_busy = mcp_busy.clone();
                                        let mcp_pending = mcp_pending.clone();
                                        let fresh_servers = fresh_servers.clone();
                                        let allowlist_drafts = allowlist_drafts.clone();
                                        Callback::from(move |_| {
                                            if *mcp_pending.borrow() {
                                                return;
                                            }
                                            *mcp_pending.borrow_mut() = true;
                                            mcp_busy.set(true);
                                            mcp_feedback.set(
                                                lang.text("Saving MCP tool allowlist…", "正在保存 MCP 工具白名单…").to_string(),
                                            );
                                            let tools = parse_tool_allowlist_csv(&draft);
                                            let path = "/api/teams/{team_id}/mcp-servers/{server_id}"
                                                .replace("{team_id}", &team_id)
                                                .replace("{server_id}", &srv_id);
                                            let list_path = "/api/teams/{id}/mcp-servers"
                                                .replace("{id}", &team_id);
                                            let body = json!({ "tool_allowlist": tools });
                                            let team_id_key = team_id.clone();
                                            let fallback_list = fallback_list.clone();
                                            let mcp_feedback = mcp_feedback.clone();
                                            let mcp_busy = mcp_busy.clone();
                                            let mcp_pending = mcp_pending.clone();
                                            let fresh_servers = fresh_servers.clone();
                                            let allowlist_drafts = allowlist_drafts.clone();
                                            spawn_local(async move {
                                                match api_patch::<McpServerInfo, _>(&path, &body).await {
                                                    Ok(updated) => {
                                                        mcp_feedback.set(format!(
                                                            "{} {} ({} tools)",
                                                            lang.text("Allowlist updated:", "API 已确认更新白名单："),
                                                            updated.name,
                                                            updated.tool_allowlist.len()
                                                        ));
                                                        let mut drafts = (*allowlist_drafts).clone();
                                                        drafts.remove(&updated.id);
                                                        allowlist_drafts.set(drafts);
                                                        let refresh_ts = crate::api::now_ms();
                                                        let refreshed = api_get::<Vec<McpServerInfo>>(&list_path)
                                                            .await
                                                            .unwrap_or_else(|_| upsert_server_in_list(&fallback_list, updated));
                                                        fresh_servers.set(Some((refresh_ts, team_id_key, refreshed)));
                                                    }
                                                    Err(error) => mcp_feedback.set(format!(
                                                        "{} {error}",
                                                        lang.text("Allowlist update not confirmed:", "未确认更新白名单：")
                                                    )),
                                                }
                                                *mcp_pending.borrow_mut() = false;
                                                mcp_busy.set(false);
                                            });
                                        })
                                    };

                                    let on_allowlist_input = {
                                        let srv_id = srv_id.clone();
                                        let allowlist_drafts = allowlist_drafts.clone();
                                        Callback::from(move |e: InputEvent| {
                                            if let Some(el) = e.target_dyn_into::<HtmlInputElement>() {
                                                let mut next = (*allowlist_drafts).clone();
                                                next.insert(srv_id.clone(), el.value());
                                                allowlist_drafts.set(next);
                                            }
                                        })
                                    };

                                    html! {
                                        <article class="row" key={server.id.clone()}>
                                            <div>
                                                <strong>{ format!("{} · {} ({})", server.name, server.transport, short_id(&server.id)) }</strong>
                                                <span>{ format!(
                                                    "endpoint: {} · ontology: {} · allowlist: {}",
                                                    endpoint,
                                                    pinned_onto,
                                                    if server.tool_allowlist.is_empty() {
                                                        "empty".to_string()
                                                    } else {
                                                        server.tool_allowlist.join(", ")
                                                    }
                                                ) }</span>
                                                if let Some(health) = health {
                                                    <span class="row-action-note">{ format!(
                                                        "health: {} · issues: {}",
                                                        if health.healthy { "healthy" } else { "unhealthy" },
                                                        if health.issues.is_empty() {
                                                            "none".to_string()
                                                        } else {
                                                            health.issues.join("; ")
                                                        }
                                                    ) }</span>
                                                }
                                            </div>
                                            <small>{ server.status.clone() }</small>
                                            <div class="row-actions">
                                                <input
                                                    aria-label={lang.text("Tool allowlist", "工具白名单")}
                                                    value={current_draft}
                                                    oninput={on_allowlist_input}
                                                    disabled={*mcp_busy}
                                                />
                                                <button class="secondary" disabled={*mcp_busy || !is_active} onclick={on_discover}>
                                                    { lang.text("Discover", "发现工具") }
                                                </button>
                                                <button class="secondary" disabled={*mcp_busy} onclick={on_health}>
                                                    { lang.text("Health", "健康检查") }
                                                </button>
                                                <button disabled={*mcp_busy} onclick={on_save_allowlist}>
                                                    { lang.text("Save Allowlist", "保存白名单") }
                                                </button>
                                            </div>
                                        </article>
                                    }
                                }) }
                            </div>
                        }
                    </div>
                }
            </Panel>

            <Panel title={lang.text("Live MDN Foundry Ontology -> Semantic Sync", "MDN Foundry 实时本体同步")}>
                if sources_restricted {
                    <div class="form-stack">
                        <p class="empty">{ lang.text(
                            "Authorization is required to read or sync semantic sources.",
                            "查看或同步语义来源需要相应权限。"
                        ) }</p>
                        <button class="secondary" onclick={on_retry_sources_auth}>
                            { lang.text("Retry", "重试") }
                        </button>
                    </div>
                } else {
                    <div class="form-stack">
                        if let Some(error) = sources_non_auth_error.as_ref() {
                            <p role="alert">{ format!(
                                "{} {error}",
                                lang.text("Semantic sources readback error:", "语义来源读取失败：")
                            ) }</p>
                        }
                        <details>
                            <summary>{ lang.text("Create MCP Semantic Source", "创建 MCP 语义来源") }</summary>
                            <div class="form-stack">
                                <input
                                    value={(*source_display_name).clone()}
                                    placeholder={lang.text("Display name", "显示名称")}
                                    oninput={{
                                        let source_display_name = source_display_name.clone();
                                        Callback::from(move |e: InputEvent| {
                                            if let Some(el) = e.target_dyn_into::<HtmlInputElement>() {
                                                source_display_name.set(el.value());
                                            }
                                        })
                                    }}
                                />
                                <input
                                    value={(*source_uri).clone()}
                                    placeholder={lang.text("Source URI (mcp://mdn-foundry/MDNCompany/Opportunity)", "来源 URI")}
                                    oninput={{
                                        let source_uri = source_uri.clone();
                                        Callback::from(move |e: InputEvent| {
                                            if let Some(el) = e.target_dyn_into::<HtmlInputElement>() {
                                                source_uri.set(el.value());
                                            }
                                        })
                                    }}
                                />
                                <div class="row-actions">
                                    <select
                                        aria-label={lang.text("MCP server", "MCP 服务器")}
                                        value={effective_source_server_id.clone()}
                                        onchange={{
                                            let source_mcp_server_id = source_mcp_server_id.clone();
                                            Callback::from(move |e: Event| {
                                                if let Some(el) = e.target_dyn_into::<HtmlSelectElement>() {
                                                    source_mcp_server_id.set(el.value());
                                                }
                                            })
                                        }}
                                    >
                                        if visible_servers.is_empty() {
                                            <option value="">{ lang.text("No MCP servers", "暂无 MCP 服务器") }</option>
                                        } else {
                                            { for visible_servers.iter().map(|s| html! {
                                                <option key={s.id.clone()} value={s.id.clone()} selected={s.id == effective_source_server_id}>
                                                    { format!("{} ({})", s.name, short_id(&s.id)) }
                                                </option>
                                            }) }
                                        }
                                    </select>
                                    <input
                                        value={(*source_domain_scope).clone()}
                                        placeholder={lang.text("Domain scope (e.g. crm)", "领域作用域（如 crm）")}
                                        oninput={{
                                            let source_domain_scope = source_domain_scope.clone();
                                            Callback::from(move |e: InputEvent| {
                                                if let Some(el) = e.target_dyn_into::<HtmlInputElement>() {
                                                    source_domain_scope.set(el.value());
                                                }
                                            })
                                        }}
                                    />
                                </div>
                                <button disabled={*sync_busy || effective_source_server_id.is_empty()} onclick={on_create_source}>
                                    { lang.text("Create Semantic Source", "创建语义来源") }
                                </button>
                            </div>
                        </details>

                        <div class="row-actions">
                            <select
                                aria-label={lang.text("MCP semantic source", "MCP 语义来源")}
                                value={effective_sync_source_id.clone()}
                                disabled={*sync_busy}
                                onchange={{
                                    let selected_source_id = selected_source_id.clone();
                                    Callback::from(move |e: Event| {
                                        if let Some(el) = e.target_dyn_into::<HtmlSelectElement>() {
                                            selected_source_id.set(el.value());
                                        }
                                    })
                                }}
                            >
                                if !sources_ready && sources_non_auth_error.is_none() {
                                    <option value="">{ lang.text("Loading mcp_source semantic sources…", "正在加载 mcp_source 语义来源…") }</option>
                                } else if visible_mcp_sources.is_empty() {
                                    <option value="">{ lang.text("No active mcp_source semantic sources", "暂无可用 mcp_source 语义来源") }</option>
                                } else {
                                    { for visible_mcp_sources.iter().map(|src| html! {
                                        <option key={src.id.clone()} value={src.id.clone()} selected={src.id == effective_sync_source_id}>
                                            { format!("{} ({}) · {}", src.display_name, short_id(&src.id), src.status) }
                                        </option>
                                    }) }
                                }
                            </select>
                            <input
                                value={(*sync_object_type).clone()}
                                placeholder={lang.text("Object type (e.g. Opportunity)", "对象类型（如 Opportunity）")}
                                oninput={{
                                    let sync_object_type = sync_object_type.clone();
                                    Callback::from(move |e: InputEvent| {
                                        if let Some(el) = e.target_dyn_into::<HtmlInputElement>() {
                                            sync_object_type.set(el.value());
                                        }
                                    })
                                }}
                            />
                        </div>

                        if let Some(bound_server_id) = selected_source_bound_server_id.as_deref() {
                            <span class="row-action-note">{ format!(
                                "{} {}",
                                lang.text("Bound MCP server:", "已绑定 MCP 服务器："),
                                visible_servers
                                    .iter()
                                    .find(|s| s.id == bound_server_id)
                                    .map(|s| format!("{} ({})", s.name, short_id(&s.id)))
                                    .unwrap_or_else(|| short_id(bound_server_id))
                            ) }</span>
                        } else if !effective_sync_source_id.is_empty() {
                            <div class="row-actions">
                                <label for="sync-override-mcp-server">
                                    { lang.text("Override MCP server (source unbound):", "覆盖 MCP 服务器（来源未绑定）：") }
                                </label>
                                <select
                                    id="sync-override-mcp-server"
                                    aria-label={lang.text("Override MCP server", "覆盖 MCP 服务器")}
                                    value={effective_sync_override_server_id.clone()}
                                    disabled={*sync_busy}
                                    onchange={{
                                        let sync_override_server_id = sync_override_server_id.clone();
                                        Callback::from(move |e: Event| {
                                            if let Some(el) = e.target_dyn_into::<HtmlSelectElement>() {
                                                sync_override_server_id.set(el.value());
                                            }
                                        })
                                    }}
                                >
                                    if visible_servers.is_empty() {
                                        <option value="">{ lang.text("No MCP servers", "暂无 MCP 服务器") }</option>
                                    } else {
                                        { for visible_servers.iter().map(|s| html! {
                                            <option key={s.id.clone()} value={s.id.clone()} selected={s.id == effective_sync_override_server_id}>
                                                { format!("{} ({})", s.name, short_id(&s.id)) }
                                            </option>
                                        }) }
                                    }
                                </select>
                            </div>
                        }

                        <div class="row-actions">
                            <input
                                value={(*sync_title_prop).clone()}
                                placeholder={lang.text("Title property (optional)", "标题属性（可选）")}
                                oninput={{
                                    let sync_title_prop = sync_title_prop.clone();
                                    Callback::from(move |e: InputEvent| {
                                        if let Some(el) = e.target_dyn_into::<HtmlInputElement>() {
                                            sync_title_prop.set(el.value());
                                        }
                                    })
                                }}
                            />
                            <input
                                value={(*sync_summary_prop).clone()}
                                placeholder={lang.text("Summary property (optional)", "摘要属性（可选）")}
                                oninput={{
                                    let sync_summary_prop = sync_summary_prop.clone();
                                    Callback::from(move |e: InputEvent| {
                                        if let Some(el) = e.target_dyn_into::<HtmlInputElement>() {
                                            sync_summary_prop.set(el.value());
                                        }
                                    })
                                }}
                            />
                            <label>
                                <input
                                    type="checkbox"
                                    checked={*sync_mark_stale}
                                    onchange={{
                                        let sync_mark_stale = sync_mark_stale.clone();
                                        Callback::from(move |e: Event| {
                                            if let Some(el) = e.target_dyn_into::<HtmlInputElement>() {
                                                sync_mark_stale.set(el.checked());
                                            }
                                        })
                                    }}
                                />
                                { lang.text(" Mark missing stale", " 标记缺失对象为过期") }
                            </label>
                        </div>
                        <button
                            disabled={
                                *sync_busy
                                    || effective_sync_source_id.is_empty()
                                    || (selected_source_bound_server_id.is_none()
                                        && resolved_sync_server_override.is_empty())
                            }
                            onclick={on_sync_foundry}
                        >
                            { lang.text("Sync Foundry Objects Now", "立即同步 Foundry 对象") }
                        </button>

                        if !sync_feedback.is_empty() {
                            <p role="status" aria-live="polite">{ &*sync_feedback }</p>
                        }

                        if let Some(receipt) = last_sync_receipt.as_ref() {
                            <KeyMetrics values={vec![
                                (lang.text("Object type", "对象类型").to_string(), receipt.foundry_object_type.clone()),
                                (lang.text("Created", "新增").to_string(), receipt.created_count.to_string()),
                                (lang.text("Updated", "更新").to_string(), receipt.updated_count.to_string()),
                                (lang.text("Marked stale", "标记过期").to_string(), receipt.marked_stale_count.to_string()),
                                (lang.text("Pages", "分页数").to_string(), receipt.pages_fetched.to_string()),
                                (lang.text("Has more", "仍有后续").to_string(), receipt.has_more.to_string()),
                            ]} />
                        }
                    </div>
                }
            </Panel>
        </div>
    }
}

#[derive(Properties, Clone, PartialEq)]
struct SemanticMapProps {
    snapshot: SemanticGraphSnapshot,
    objects: Vec<SemanticObject>,
}

#[component]
fn SemanticMap(props: &SemanticMapProps) -> Html {
    let total = props.objects.len().max(1);
    html! {
        <div class="semantic-map">
            <div class="semantic-canvas">
                <span class="semantic-core">{ props.snapshot.node_count }</span>
                { for props.objects.iter().take(16).enumerate().map(|(index, object)| {
                    let (x, y) = orbit_point(index, total, 50.0, 50.0, 42.0);
                    html! {
                        <b
                            class={classes!("semantic-node", status_tone(&object.status))}
                            title={format!("{} / {}", label_or(&object.title, &object.object_key), object.object_type)}
                            style={position_style(x, y)}
                        />
                    }
                }) }
            </div>
            <div class="semantic-stats">
                <FlowMeter label="Objects" value={props.snapshot.node_count} max={props.snapshot.node_count.max(1)} tone="info" />
                <FlowMeter label="Links" value={props.snapshot.edge_count} max={props.snapshot.edge_count.max(props.snapshot.node_count).max(1)} tone="good" />
                <FlowMeter label="Conflicts" value={props.snapshot.conflicts.len()} max={props.snapshot.conflicts.len().max(1)} tone={if props.snapshot.conflicts.is_empty() { "good" } else { "warn" }} />
            </div>
        </div>
    }
}

#[derive(Properties, Clone, PartialEq)]
struct RenderedContextPreviewProps {
    lang: SemanticLang,
    rendered: Option<RenderedExecutionContext>,
}

#[component]
fn RenderedContextPreview(props: &RenderedContextPreviewProps) -> Html {
    let Some(rendered) = props.rendered.as_ref() else {
        return html! { <p class="empty">{ props.lang.text("No execution context rendered.", "还没有渲染执行上下文。") }</p> };
    };
    let omissions = &rendered.omitted;
    let budget = &rendered.budget;
    html! {
        <div class="context-preview">
            <div class="context-budget">
                <FlowMeter
                    label={props.lang.text("Prompt tokens", "提示词 token")}
                    value={budget.estimated_tokens_used}
                    max={budget.max_prompt_tokens.max(1)}
                    tone={if budget.estimated_tokens_used > budget.max_prompt_tokens { "warn" } else { "good" }}
                />
                <FlowMeter
                    label={props.lang.text("Objects", "对象")}
                    value={rendered.relevant_objects.len()}
                    max={budget.max_objects.max(1)}
                    tone="info"
                />
                <FlowMeter
                    label={props.lang.text("Fetchable", "可拉取")}
                    value={rendered.fetchable_object_ids.len()}
                    max={rendered.fetchable_object_ids.len().max(rendered.relevant_objects.len()).max(1)}
                    tone="neutral"
                />
            </div>
            <KeyMetrics values={vec![
                (props.lang.text("Packet", "上下文包").to_string(), short_id(&rendered.context_packet_id)),
                (props.lang.text("Role", "角色").to_string(), if props.lang == SemanticLang::Zh && rendered.role == "agent" { "智能体".to_string() } else { label_or(&rendered.role, "agent").to_string() }),
                (props.lang.text("Version", "版本").to_string(), rendered.context_packet_version.to_string()),
                (props.lang.text("Full content", "完整内容").to_string(), rendered.full_content_included.to_string()),
                (props.lang.text("Tools", "工具").to_string(), rendered.available_tools.join(", ")),
                (props.lang.text("Omitted", "省略").to_string(), if props.lang == SemanticLang::Zh {
                    format!(
                        "{} 预算 / {} 对象上限 / {} 来源引用 / {} 正文",
                        omissions.token_budget_exceeded,
                        omissions.object_limit_exceeded,
                        omissions.source_refs_not_rendered,
                        omissions.full_content_not_rendered
                    )
                } else {
                    format!(
                        "{} budget / {} object cap / {} source refs / {} content",
                        omissions.token_budget_exceeded,
                        omissions.object_limit_exceeded,
                        omissions.source_refs_not_rendered,
                        omissions.full_content_not_rendered
                    )
                }),
            ]} />
            <Rows empty={props.lang.text("No policy reminders.", "没有策略提醒。")} rows={rendered.must_follow.iter().take(6).map(|item| {
                ("must_follow".to_string(), item.clone(), "rendered reminder".to_string())
            }).collect::<Vec<_>>()} />
            <div class="context-objects">
                { for rendered.relevant_objects.iter().map(|object| html! {
                    <article class="context-object" key={object.id.clone()}>
                        <div>
                            <span>{ format!("{} / {}", label_or(&object.object_type, "semantic_object"), short_id(&object.id)) }</span>
                            <strong>{ label_or(&object.title, &object.object_key) }</strong>
                        </div>
                        <p>{ label_or(&object.summary, "No summary.") }</p>
                        <small>{ format!("{} / {}", label_or(&object.trust_level, "trust"), label_or(&object.freshness, "freshness")) }</small>
                    </article>
                }) }
            </div>
            <JsonPreview value={rendered.semantic_scope.clone()} />
        </div>
    }
}

#[cfg(test)]
mod external_ontology_mcp_panel_tests {
    use super::*;
    use serde_json::json;

    fn sample_source(
        id: &str,
        source_type: &str,
        status: &str,
        metadata: serde_json::Value,
    ) -> SemanticSourceInfo {
        SemanticSourceInfo {
            id: id.to_string(),
            source_type: source_type.to_string(),
            source_uri: format!("mcp://mdn-foundry/{id}"),
            display_name: format!("Source {id}"),
            status: status.to_string(),
            metadata,
            ..Default::default()
        }
    }

    #[test]
    fn resolve_sync_foundry_server_override_preserves_bound_server_and_falls_back_when_unbound() {
        let bound = sample_source(
            "src-1",
            "mcp_source",
            "active",
            json!({ "mcp_server_id": "srv-bound" }),
        );
        assert_eq!(
            resolve_sync_foundry_server_override(&bound, "srv-other"),
            (Some("srv-bound".to_string()), String::new())
        );

        let unbound = sample_source("src-2", "mcp_source", "active", json!({}));
        assert_eq!(
            resolve_sync_foundry_server_override(&unbound, "  srv-fallback  "),
            (None, "srv-fallback".to_string())
        );

        let blank_bound = sample_source(
            "src-3",
            "mcp_source",
            "active",
            json!({ "mcp_server_id": "   " }),
        );
        assert_eq!(
            resolve_sync_foundry_server_override(&blank_bound, "srv-override"),
            (None, "srv-override".to_string())
        );
    }

    #[test]
    fn active_mcp_sources_excludes_non_mcp_and_archived_sources() {
        let sources = vec![
            sample_source("1", "mcp_source", "active", json!({})),
            sample_source("2", "mcp_source", "archived", json!({})),
            sample_source("3", "manual_doc", "active", json!({})),
            sample_source("4", "mcp_source", "degraded", json!({})),
        ];
        let ids: Vec<String> = active_mcp_sources(&sources)
            .into_iter()
            .map(|s| s.id)
            .collect();
        assert_eq!(ids, vec!["1".to_string(), "4".to_string()]);
    }

    #[test]
    fn is_auth_denied_error_only_matches_401_and_403_prefixes() {
        assert!(is_auth_denied_error(Some("401: Unauthorized")));
        assert!(is_auth_denied_error(Some("403: Forbidden")));
        assert!(!is_auth_denied_error(Some("500: Internal Server Error")));
        assert!(!is_auth_denied_error(Some("network timeout")));
        assert!(!is_auth_denied_error(None));
    }
}
