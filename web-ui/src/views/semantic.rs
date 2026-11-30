use std::collections::BTreeMap;

use crate::api::{
    McpServerHealthInfo, McpServerInfo, OrganizationInfo, RenderedExecutionContext,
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

#[component]
fn ExternalOntologyMcpPanel(props: &ExternalOntologyMcpPanelProps) -> Html {
    let lang = props.lang;
    let orgs = crate::use_polling::<Vec<OrganizationInfo>>("/api/organizations", 20_000, true);
    let semantic_sources =
        crate::use_polling::<Vec<SemanticSourceInfo>>("/api/semantic-sources", 12_000, true);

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
        !effective_org_id.is_empty(),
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
        !effective_team_id.is_empty(),
    );

    // Local optimistic readback overlays populated ONLY after API confirmation.
    let local_servers = use_state(BTreeMap::<String, McpServerInfo>::new);
    let server_health_map = use_state(BTreeMap::<String, McpServerHealthInfo>::new);
    let allowlist_drafts = use_state(BTreeMap::<String, String>::new);
    let local_sources = use_state(BTreeMap::<String, SemanticSourceInfo>::new);
    let last_sync_receipt = use_state(|| None::<SyncFoundryResultInfo>);

    // Create streamable_http MCP server form state
    let mcp_name = use_state(|| "mdn-foundry-crm".to_string());
    let mcp_endpoint = use_state(String::new);
    let mcp_health_url = use_state(String::new);
    let mcp_auth_secret_ref = use_state(|| "vault:mcp/mdn-foundry#bearer_token".to_string());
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
    let sync_object_type = use_state(|| "Opportunity".to_string());
    let sync_title_prop = use_state(|| "name".to_string());
    let sync_summary_prop = use_state(|| "nextAction".to_string());
    let sync_mark_stale = use_state(|| false);
    let sync_feedback = use_state(String::new);
    let sync_busy = use_state(|| false);
    let sync_pending = use_mut_ref(|| false);

    // Merge server list (polled + API-confirmed updates for current team).
    let visible_servers: Vec<McpServerInfo> = {
        let mut by_id: BTreeMap<String, McpServerInfo> = servers
            .data
            .iter()
            .cloned()
            .map(|s| (s.id.clone(), s))
            .collect();
        for (id, srv) in local_servers.iter() {
            if srv.team_id == effective_team_id {
                by_id.insert(id.clone(), srv.clone());
            }
        }
        by_id.into_values().collect()
    };

    let visible_mcp_sources: Vec<SemanticSourceInfo> = {
        let mut by_id: BTreeMap<String, SemanticSourceInfo> = semantic_sources
            .data
            .iter()
            .filter(|s| s.source_type == "mcp_source")
            .cloned()
            .map(|s| (s.id.clone(), s))
            .collect();
        for (id, src) in local_sources.iter() {
            if src.source_type == "mcp_source" {
                by_id.insert(id.clone(), src.clone());
            }
        }
        by_id.into_values().collect()
    };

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

    let effective_sync_source_id = if !selected_source_id.is_empty()
        && visible_mcp_sources
            .iter()
            .any(|s| s.id == *selected_source_id)
    {
        (*selected_source_id).clone()
    } else {
        visible_mcp_sources
            .first()
            .map(|s| s.id.clone())
            .unwrap_or_default()
    };

    let on_create_mcp = {
        let effective_team_id = effective_team_id.clone();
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
        let local_servers = local_servers.clone();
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
            let mcp_feedback = mcp_feedback.clone();
            let mcp_busy = mcp_busy.clone();
            let mcp_pending = mcp_pending.clone();
            let local_servers = local_servers.clone();
            spawn_local(async move {
                match api_post::<McpServerInfo, _>(&path, &body).await {
                    Ok(created) => {
                        mcp_feedback.set(format!(
                            "{} {} ({})",
                            lang.text("MCP server registered:", "API 已确认注册 MCP 服务器："),
                            created.name,
                            short_id(&created.id)
                        ));
                        let mut next = (*local_servers).clone();
                        next.insert(created.id.clone(), created);
                        local_servers.set(next);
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
        let source_display_name = source_display_name.clone();
        let source_uri = source_uri.clone();
        let source_domain_scope = source_domain_scope.clone();
        let sync_feedback = sync_feedback.clone();
        let sync_busy = sync_busy.clone();
        let sync_pending = sync_pending.clone();
        let local_sources = local_sources.clone();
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
            let sync_feedback = sync_feedback.clone();
            let sync_busy = sync_busy.clone();
            let sync_pending = sync_pending.clone();
            let local_sources = local_sources.clone();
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
                        let mut next = (*local_sources).clone();
                        next.insert(created.id.clone(), created);
                        local_sources.set(next);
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
        let effective_source_server_id = effective_source_server_id.clone();
        let sync_object_type = sync_object_type.clone();
        let sync_title_prop = sync_title_prop.clone();
        let sync_summary_prop = sync_summary_prop.clone();
        let sync_mark_stale = sync_mark_stale.clone();
        let sync_feedback = sync_feedback.clone();
        let sync_busy = sync_busy.clone();
        let sync_pending = sync_pending.clone();
        let local_sources = local_sources.clone();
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
            let body = match build_sync_foundry_body(
                &effective_source_server_id,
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
            let sync_feedback = sync_feedback.clone();
            let sync_busy = sync_busy.clone();
            let sync_pending = sync_pending.clone();
            let local_sources = local_sources.clone();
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
                        let mut next = (*local_sources).clone();
                        next.insert(receipt.source.id.clone(), receipt.source.clone());
                        local_sources.set(next);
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

    let admin_restricted = is_auth_denied_error(orgs.error.as_deref())
        || is_auth_denied_error(servers.error.as_deref());

    html! {
        <div class="page-grid semantic-debug-grid">
            <Panel title={lang.text("External Ontology / MDN Foundry MCP Servers", "外部本体 / MDN Foundry MCP 服务器")}>
                if admin_restricted {
                    <p class="empty">{ lang.text(
                        "Admin authorization is required to inspect or register team MCP servers. Configure an admin token in Settings if needed.",
                        "查看或注册团队 MCP 服务器需要管理员权限；如需操作请在系统设置中配置管理员令牌。"
                    ) }</p>
                } else {
                    <div class="form-stack">
                        <div class="row-actions">
                            <select
                                aria-label={lang.text("Organization", "组织")}
                                value={effective_org_id.clone()}
                                onchange={{
                                    let selected_org_id = selected_org_id.clone();
                                    Callback::from(move |e: Event| {
                                        if let Some(el) = e.target_dyn_into::<HtmlSelectElement>() {
                                            selected_org_id.set(el.value());
                                        }
                                    })
                                }}
                            >
                                if orgs.data.is_empty() {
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
                                onchange={{
                                    let selected_team_id = selected_team_id.clone();
                                    Callback::from(move |e: Event| {
                                        if let Some(el) = e.target_dyn_into::<HtmlSelectElement>() {
                                            selected_team_id.set(el.value());
                                        }
                                    })
                                }}
                            >
                                if teams.data.is_empty() {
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
                                    placeholder={lang.text("Vault secret ref (vault:mcp/mdn-foundry#bearer_token)", "Vault 密钥引用（vault:mcp/mdn-foundry#bearer_token）")}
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

                        if visible_servers.is_empty() {
                            <p class="empty">{ lang.text("No MCP servers registered for this team.", "当前团队尚未注册 MCP 服务器。") }</p>
                        } else {
                            <div class="rows">
                                { for visible_servers.iter().map(|server| {
                                    let srv_id = server.id.clone();
                                    let team_id = effective_team_id.clone();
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
                                        let mcp_feedback = mcp_feedback.clone();
                                        let mcp_busy = mcp_busy.clone();
                                        let mcp_pending = mcp_pending.clone();
                                        let local_servers = local_servers.clone();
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
                                            let mcp_feedback = mcp_feedback.clone();
                                            let mcp_busy = mcp_busy.clone();
                                            let mcp_pending = mcp_pending.clone();
                                            let local_servers = local_servers.clone();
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
                                                        drafts.insert(updated.id.clone(), updated.tool_allowlist.join(", "));
                                                        allowlist_drafts.set(drafts);
                                                        let mut next = (*local_servers).clone();
                                                        next.insert(updated.id.clone(), updated);
                                                        local_servers.set(next);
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
                                        let draft = current_draft.clone();
                                        let mcp_feedback = mcp_feedback.clone();
                                        let mcp_busy = mcp_busy.clone();
                                        let mcp_pending = mcp_pending.clone();
                                        let local_servers = local_servers.clone();
                                        Callback::from(move |_| {
                                            if *mcp_pending.borrow() {
                                                return;
                                            }
                                            *mcp_pending.borrow_mut() = true;
                                            mcp_busy.set(true);
                                            let tools = parse_tool_allowlist_csv(&draft);
                                            let path = "/api/teams/{team_id}/mcp-servers/{server_id}"
                                                .replace("{team_id}", &team_id)
                                                .replace("{server_id}", &srv_id);
                                            let body = json!({ "tool_allowlist": tools });
                                            let mcp_feedback = mcp_feedback.clone();
                                            let mcp_busy = mcp_busy.clone();
                                            let mcp_pending = mcp_pending.clone();
                                            let local_servers = local_servers.clone();
                                            spawn_local(async move {
                                                match api_patch::<McpServerInfo, _>(&path, &body).await {
                                                    Ok(updated) => {
                                                        mcp_feedback.set(format!(
                                                            "{} {} ({} tools)",
                                                            lang.text("Allowlist updated:", "API 已确认更新白名单："),
                                                            updated.name,
                                                            updated.tool_allowlist.len()
                                                        ));
                                                        let mut next = (*local_servers).clone();
                                                        next.insert(updated.id.clone(), updated);
                                                        local_servers.set(next);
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
                                                <button class="secondary" disabled={*mcp_busy} onclick={on_discover}>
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
                <div class="form-stack">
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
                            onchange={{
                                let selected_source_id = selected_source_id.clone();
                                Callback::from(move |e: Event| {
                                    if let Some(el) = e.target_dyn_into::<HtmlSelectElement>() {
                                        selected_source_id.set(el.value());
                                    }
                                })
                            }}
                        >
                            if visible_mcp_sources.is_empty() {
                                <option value="">{ lang.text("No mcp_source semantic sources", "暂无 mcp_source 语义来源") }</option>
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
                    <button disabled={*sync_busy || effective_sync_source_id.is_empty()} onclick={on_sync_foundry}>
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
