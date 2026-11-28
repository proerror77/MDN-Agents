use crate::api::{RenderedExecutionContext, SemanticGraphSnapshot, SemanticObject};
use crate::components::{FlowMeter, JsonPreview, KeyMetrics, Panel, Rows};
use crate::state::{ConsoleData, UiLang};
use crate::{
    compact_json, label_or, orbit_point, position_style, semantic_scope_summary, short_id,
    status_tone,
};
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
