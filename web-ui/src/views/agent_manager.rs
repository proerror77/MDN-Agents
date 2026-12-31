use std::{cell::Cell, rc::Rc};

use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Value, json};
use wasm_bindgen_futures::spawn_local;
use web_sys::{HtmlInputElement, HtmlSelectElement, HtmlTextAreaElement};
use yew::prelude::*;

use super::session_interaction::SessionInteraction;
use crate::{
    agent_manager_model::{
        AGENT_VERSIONS_ROUTE, EXECUTION_JOB_CANCEL_ROUTE, EvidenceTab,
        SESSION_CONTEXT_PACKET_ROUTE, SESSION_EVENTS_ROUTE, SESSION_MESSAGES_ROUTE,
        SESSION_RUN_ROUTE, SESSIONS_ROUTE, SessionEventInfo, SessionFilters,
        WORKFLOW_RUN_CANCEL_ROUTE, build_session_event_body, build_session_message_body,
        cancelable_execution_jobs, cancelable_workflow_runs, end_session_action, events_up_to,
        origin_label, session_interaction_path, session_list_path, session_pending_approvals,
    },
    api::{AgentVersionInfo, ContextPacket, Session, api_get, api_post, create_session_body},
    components::{ApprovalRows, JsonPreview, KeyMetrics, Panel, StatusLogo},
    is_active_status, label_or, short_id,
    state::{ConsoleData, UiLang},
    status_tone,
};

type ReadResult<T> = Option<Rc<Result<T, String>>>;

#[hook]
fn use_read<T: DeserializeOwned + 'static>(path: Option<String>, refresh: u32) -> ReadResult<T> {
    let result = use_state(|| None::<((Option<String>, u32), Rc<Result<T, String>>)>);
    let key = (path, refresh);
    use_effect_with(key.clone(), {
        let result = result.clone();
        move |key| {
            let cancelled = Rc::new(Cell::new(false));
            if let Some(path) = &key.0 {
                let cancelled = cancelled.clone();
                let path = path.clone();
                let key = key.clone();
                spawn_local(async move {
                    let response = api_get(&path).await;
                    if !cancelled.get() {
                        result.set(Some((key, Rc::new(response))));
                    }
                });
            }
            move || cancelled.set(true)
        }
    });
    // Preserve the previously loaded response for the same path while a manual
    // refresh is in flight so <SessionReplay> stays mounted and retains its tab.
    result
        .as_ref()
        .and_then(|(loaded, response)| (loaded.0 == key.0).then(|| response.clone()))
}

#[derive(PartialEq, Properties)]
pub(crate) struct AgentManagerProps {
    pub(crate) data: ConsoleData,
    pub(crate) lang: UiLang,
    pub(crate) on_approve_approval: Callback<String>,
    pub(crate) on_reject_approval: Callback<String>,
    pub(crate) on_status: Callback<String>,
}

#[component]
pub(crate) fn AgentManagerView(props: &AgentManagerProps) -> Html {
    let lang = props.lang;
    let data = &props.data;
    let filters = use_state(SessionFilters::default);
    let session_id = use_state(String::new);
    let at_seq = use_state(|| None::<i64>);
    let refresh = use_state(|| 0_u32);

    // Live session launcher form state
    let show_launcher = use_state(|| false);
    let launch_agent_id = use_state(String::new);
    let launch_env_id = use_state(String::new);
    let launch_title = use_state(String::new);
    let launch_message = use_state(String::new);
    let launch_busy = use_state(|| false);
    let launch_notice = use_state(String::new);

    let sessions = use_read::<Vec<Session>>(Some(session_list_path(&filters)), *refresh);
    let versions = use_read::<Vec<AgentVersionInfo>>(
        (!filters.agent_id.is_empty())
            .then(|| AGENT_VERSIONS_ROUTE.replace("{id}", &filters.agent_id)),
        *refresh,
    );

    let runnable_agents = data
        .agents
        .data
        .iter()
        .filter(|agent| agent.is_runnable())
        .collect::<Vec<_>>();
    let runnable_envs = data
        .environments
        .data
        .iter()
        .filter(|env| env.is_runnable_for_release(data.agent_release_environment()))
        .collect::<Vec<_>>();
    let effective_launch_agent = runnable_agents
        .iter()
        .find(|agent| agent.id == *launch_agent_id)
        .or_else(|| runnable_agents.first())
        .map(|agent| agent.id.clone())
        .unwrap_or_default();
    let direct_launch_allowed = data.direct_session_launch_allowed();

    let change_filter = |update: fn(&mut SessionFilters, String)| {
        let filters = filters.clone();
        let session_id = session_id.clone();
        let at_seq = at_seq.clone();
        Callback::from(move |event: Event| {
            let mut next = (*filters).clone();
            update(
                &mut next,
                event.target_unchecked_into::<HtmlSelectElement>().value(),
            );
            filters.set(next);
            session_id.set(String::new());
            at_seq.set(None);
        })
    };

    let trigger_refresh = {
        let refresh = refresh.clone();
        Callback::from(move |_: ()| refresh.set(refresh.wrapping_add(1)))
    };

    let refresh_reads = {
        let trigger_refresh = trigger_refresh.clone();
        Callback::from(move |_| trigger_refresh.emit(()))
    };

    let on_start_session = {
        let effective_launch_agent = effective_launch_agent.clone();
        let launch_env_id = launch_env_id.clone();
        let launch_title = launch_title.clone();
        let launch_message = launch_message.clone();
        let launch_busy = launch_busy.clone();
        let launch_notice = launch_notice.clone();
        let session_id = session_id.clone();
        let at_seq = at_seq.clone();
        let trigger_refresh = trigger_refresh.clone();
        let on_status = props.on_status.clone();
        Callback::from(move |event: SubmitEvent| {
            event.prevent_default();
            if *launch_busy || effective_launch_agent.is_empty() {
                return;
            }
            let env_opt = (!launch_env_id.trim().is_empty()).then(|| launch_env_id.as_str());
            let body = create_session_body(
                &effective_launch_agent,
                env_opt,
                &launch_title,
                &launch_message,
            );
            launch_busy.set(true);
            launch_notice.set(
                lang.text("Creating live governed session…", "正在创建受治理实时会话…")
                    .to_string(),
            );
            let launch_busy = launch_busy.clone();
            let launch_notice = launch_notice.clone();
            let launch_title = launch_title.clone();
            let launch_message = launch_message.clone();
            let session_id = session_id.clone();
            let at_seq = at_seq.clone();
            let trigger_refresh = trigger_refresh.clone();
            let on_status = on_status.clone();
            spawn_local(async move {
                match api_post::<Session, _>(SESSIONS_ROUTE, &body).await {
                    Ok(created) => {
                        let msg = format!(
                            "{} {} ({})",
                            lang.text("Session started:", "已启动会话："),
                            short_id(&created.id),
                            created.status
                        );
                        launch_notice.set(msg.clone());
                        on_status.emit(msg);
                        launch_title.set(String::new());
                        launch_message.set(String::new());
                        at_seq.set(None);
                        session_id.set(created.id);
                        trigger_refresh.emit(());
                    }
                    Err(error) => {
                        let msg = format!(
                            "{} {error}",
                            lang.text("Failed to start session:", "启动会话失败：")
                        );
                        launch_notice.set(msg.clone());
                        on_status.emit(msg);
                    }
                }
                launch_busy.set(false);
            });
        })
    };

    let sessions_data = sessions.as_deref().and_then(|result| result.as_ref().ok());
    let filtered_sessions: Option<Vec<&Session>> = sessions_data.map(|raw_list| {
        raw_list
            .iter()
            .filter(|session| {
                (filters.agent_version_id.trim().is_empty()
                    || session.agent_version_id.as_deref() == Some(filters.agent_version_id.trim()))
                    && (filters.origin.trim().is_empty() || {
                        let eff_origin = if session.origin.trim().is_empty() {
                            "unknown"
                        } else {
                            session.origin.trim()
                        };
                        eff_origin == filters.origin.trim()
                    })
            })
            .collect()
    });
    let selected = filtered_sessions.as_deref().and_then(|list| {
        list.iter()
            .copied()
            .find(|session| session.id == *session_id)
    });

    let total_sessions = filtered_sessions.as_ref().map_or(0, Vec::len);
    let active_sessions = filtered_sessions.as_ref().map_or(0, |list| {
        list.iter()
            .filter(|session| is_active_status(&session.status))
            .count()
    });
    let total_pending_approvals = data
        .approvals
        .data
        .iter()
        .filter(|approval| matches!(approval.status.as_str(), "pending" | "requires_action"))
        .count();

    html! {
        <div class="page-stack agent-manager-shell">
            <section class="page-purpose">
                <p class="eyebrow">{ lang.text("Agent Manager / 智能体管理器", "智能体管理器 / Agent Manager") }</p>
                <h2>{ lang.text(
                    "Cross-agent session operations, point-in-time sequence replay, and interactive operator controls.",
                    "跨智能体会话中心、按事件序号的时间点回放以及交互式操作控制。"
                ) }</h2>
                <p>{ lang.text(
                    "Filter sessions across agents, versions, origins, and statuses; step backward to any event seq without leaking current mutable state; or operate live sessions with messages, events, approvals, and active-run cancellation.",
                    "按智能体、版本、来源和状态筛选会话；按事件序号回放历史状态且不混入当前可变数据；或在实时模式下发送消息/事件、处理审批与取消活跃运行。"
                ) }</p>
                <KeyMetrics values={vec![
                    (lang.text("Matching sessions", "匹配会话").to_string(), total_sessions.to_string()),
                    (lang.text("Active", "活跃").to_string(), active_sessions.to_string()),
                    (lang.text("Pending approvals", "待审批").to_string(), total_pending_approvals.to_string()),
                    (lang.text("Active jobs", "活跃任务").to_string(), data.execution_jobs.data.iter().filter(|j| is_active_status(&j.status)).count().to_string()),
                ]} />
            </section>

            <section class="panel agent-manager">
                <header class="stack-panel-head">
                    <h2>{ lang.text("Session Filter & Live Launch", "会话筛选与实时启动") }</h2>
                    <div class="stack-actions-row">
                        <button
                            type="button"
                            class={if *show_launcher { "secondary" } else { "" }}
                            onclick={{
                                let show_launcher = show_launcher.clone();
                                Callback::from(move |_| show_launcher.set(!*show_launcher))
                            }}
                        >
                            { if *show_launcher {
                                lang.text("Hide Live Session Launcher", "收起会话启动器")
                            } else {
                                lang.text("+ Start Live Session", "+ 启动实时会话")
                            } }
                        </button>
                        <button type="button" class="secondary" onclick={refresh_reads}>
                            { lang.text("Refresh", "刷新") }
                        </button>
                    </div>
                </header>

                if *show_launcher {
                    <div class="stack-subcard">
                        if direct_launch_allowed {
                            <form class="stack-form-grid" onsubmit={on_start_session}>
                                <label>
                                    <span>{ lang.text("Runnable agent", "可运行智能体") }</span>
                                    <select
                                        value={effective_launch_agent.clone()}
                                        onchange={{
                                            let launch_agent_id = launch_agent_id.clone();
                                            Callback::from(move |event: Event| {
                                                launch_agent_id.set(
                                                    event.target_unchecked_into::<HtmlSelectElement>().value(),
                                                );
                                            })
                                        }}
                                    >
                                        { for runnable_agents.iter().map(|agent| html! {
                                            <option value={agent.id.clone()} selected={agent.id == effective_launch_agent}>
                                                { format!("{} ({} / {})", agent.name, label_or(&agent.provider, "provider"), label_or(&agent.model, "model")) }
                                            </option>
                                        }) }
                                    </select>
                                </label>
                                <label>
                                    <span>{ lang.text("Environment (optional)", "运行环境（可选）") }</span>
                                    <select
                                        value={(*launch_env_id).clone()}
                                        onchange={{
                                            let launch_env_id = launch_env_id.clone();
                                            Callback::from(move |event: Event| {
                                                launch_env_id.set(
                                                    event.target_unchecked_into::<HtmlSelectElement>().value(),
                                                );
                                            })
                                        }}
                                    >
                                        <option value="">{ lang.text("Default environment", "默认环境") }</option>
                                        { for runnable_envs.iter().map(|env| html! {
                                            <option value={env.id.clone()} selected={env.id == *launch_env_id}>
                                                { &env.name }
                                            </option>
                                        }) }
                                    </select>
                                </label>
                                <label>
                                    <span>{ lang.text("Session title", "会话标题") }</span>
                                    <input
                                        value={(*launch_title).clone()}
                                        placeholder={lang.text("Operator live session title", "操作员实时会话标题")}
                                        oninput={{
                                            let launch_title = launch_title.clone();
                                            Callback::from(move |event: InputEvent| {
                                                launch_title.set(
                                                    event.target_unchecked_into::<HtmlInputElement>().value(),
                                                );
                                            })
                                        }}
                                    />
                                </label>
                                <label class="stack-span-full">
                                    <span>{ lang.text("Initial user message (optional)", "首条用户消息（可选）") }</span>
                                    <textarea
                                        rows="3"
                                        value={(*launch_message).clone()}
                                        placeholder={lang.text("Optional task prompt to enqueue the session loop immediately.", "可选任务指令，将立即触发会话循环。")}
                                        oninput={{
                                            let launch_message = launch_message.clone();
                                            Callback::from(move |event: InputEvent| {
                                                launch_message.set(
                                                    event.target_unchecked_into::<HtmlTextAreaElement>().value(),
                                                );
                                            })
                                        }}
                                    />
                                </label>
                                <div class="stack-actions-row stack-span-full">
                                    <button type="submit" disabled={*launch_busy || runnable_agents.is_empty()}>
                                        { if *launch_busy {
                                            lang.text("Starting…", "正在启动…")
                                        } else {
                                            lang.text("Create & Open Session", "创建并打开会话")
                                        } }
                                    </button>
                                    if !launch_notice.is_empty() {
                                        <span class="stack-inline-note" role="status">{ (*launch_notice).clone() }</span>
                                    }
                                </div>
                            </form>
                        } else {
                            <p role="status" class="stack-inline-note">
                                { lang.text(
                                    "Production release enforcement is active: direct /api/sessions creation is blocked by server policy and sessions must be launched through a WorkflowRun TaskGrant.",
                                    "当前已启用生产发布强制门禁：后端策略禁止直接调用 /api/sessions，会话必须通过 WorkflowRun TaskGrant 启动。"
                                ) }
                            </p>
                        }
                    </div>
                }

                <div class="agent-manager-filters">
                    <label>{ lang.text("Agent", "智能体") }
                        <select value={filters.agent_id.clone()} onchange={change_filter(|f, value| {
                            f.agent_id = value;
                            f.agent_version_id.clear();
                        })}>
                            <option value="" selected={filters.agent_id.is_empty()}>{ lang.text("All agents", "所有智能体") }</option>
                            { for data.agents.data.iter().map(|agent| html! {
                                <option value={agent.id.clone()} selected={filters.agent_id == agent.id}>{ &agent.name }</option>
                            }) }
                        </select>
                    </label>
                    <label>{ lang.text("Version", "版本") }
                        <select value={filters.agent_version_id.clone()} disabled={filters.agent_id.is_empty()}
                            onchange={change_filter(|f, value| f.agent_version_id = value)}>
                            <option value="" selected={filters.agent_version_id.is_empty()}>{ lang.text("All versions", "所有版本") }</option>
                            { for versions.as_deref().and_then(|value| value.as_ref().ok()).into_iter().flatten().map(|version| html! {
                                <option value={version.id.clone()} selected={filters.agent_version_id == version.id}>
                                    { format!("v{} · {}", version.version, short_id(&version.id)) }
                                </option>
                            }) }
                        </select>
                    </label>
                    <label>{ lang.text("Origin", "来源") }
                        <select value={filters.origin.clone()} onchange={change_filter(|f, value| f.origin = value)}>
                            <option value="" selected={filters.origin.is_empty()}>{ lang.text("All origins", "所有来源") }</option>
                            { for ["api", "workflow", "handoff", "unknown"].into_iter().map(|origin| html! {
                                <option value={origin} selected={filters.origin == origin}>{ origin_label(origin, lang) }</option>
                            }) }
                        </select>
                    </label>
                    <label>{ lang.text("Status", "状态") }
                        <select value={filters.status.clone()} onchange={change_filter(|f, value| f.status = value)}>
                            <option value="" selected={filters.status.is_empty()}>{ lang.text("All statuses", "所有状态") }</option>
                            { for ["idle", "running", "requires_action", "rescheduling", "terminated", "failed"].into_iter().map(|status| html! {
                                <option value={status} selected={filters.status == status}>{ status }</option>
                            }) }
                        </select>
                    </label>
                </div>

                { for data.agents.error.iter().chain(versions.as_deref().and_then(|result| result.as_ref().err())).map(|error| html! {
                    <p role="alert" class="stack-alert">{ error }</p>
                }) }

                <div class="agent-manager-workspace">
                    <aside class="agent-manager-list-pane" aria-label={lang.text("Matching sessions", "匹配的会话")}>
                        { match sessions.as_deref() {
                            None => html! { <p role="status">{ lang.text("Loading sessions…", "正在加载会话…") }</p> },
                            Some(Err(error)) => html! { <p role="alert" class="stack-alert">{ error }</p> },
                            Some(Ok(raw_list)) => {
                                let list = filtered_sessions.as_deref().unwrap_or(&[]);
                                if list.is_empty() {
                                    html! { <p class="empty">{ lang.text("No matching sessions.", "没有匹配的会话。") }</p> }
                                } else {
                                    html! {
                                        <>
                                        { if raw_list.len() == 200 {
                                            html! { <p class="stack-inline-note">{ lang.text("Showing the newest 200 matches.", "显示最新的 200 条匹配结果。") }</p> }
                                        } else { Html::default() } }
                                        <ul class="agent-manager-sessions">
                                            { for list.iter().copied().map(|session| {
                                                let id = session.id.clone();
                                                let session_id = session_id.clone();
                                                let at_seq = at_seq.clone();
                                                let active = id == *session_id;
                                                let pending_for_session = session_pending_approvals(&data.approvals.data, &session.id).len();
                                                html! {
                                                    <li key={session.id.clone()}>
                                                        <button
                                                            type="button"
                                                            class={classes!("secondary", "agent-manager-session-card", status_tone(&session.status))}
                                                            aria-pressed={active.to_string()}
                                                            onclick={move |_| {
                                                                if !active {
                                                                    at_seq.set(None);
                                                                    session_id.set(id.clone());
                                                                }
                                                            }}
                                                        >
                                                            <div class="session-card-top">
                                                                <StatusLogo status={session.status.clone()} />
                                                                <strong>{ label_or(&session.title, "Untitled session") }</strong>
                                                            </div>
                                                            <small>
                                                                { origin_label(&session.origin, lang) }
                                                                { if let Some(mode) = session.mode.as_deref().filter(|m| !m.trim().is_empty()) {
                                                                    format!(" · {mode}")
                                                                } else {
                                                                    String::new()
                                                                } }
                                                                { " · " }
                                                                { &session.status }
                                                                { if pending_for_session > 0 {
                                                                    format!(" · {pending_for_session} {}", lang.text("approval", "审批"))
                                                                } else {
                                                                    String::new()
                                                                } }
                                                            </small>
                                                            <small class="mono-meta">{ short_id(&session.id) }{ " · " }{ &session.created_at }</small>
                                                        </button>
                                                    </li>
                                                }
                                            }) }
                                        </ul>
                                        </>
                                    }
                                }
                            },
                        } }
                    </aside>

                    <div class="agent-manager-detail">
                        { if let Some(session) = selected {
                            html! {
                                <SessionReplayAndControls
                                    key={session.id.clone()}
                                    session={session.clone()}
                                    data={data.clone()}
                                    at_seq={at_seq.clone()}
                                    refresh={*refresh}
                                    lang={lang}
                                    on_refresh={trigger_refresh.clone()}
                                    on_approve_approval={props.on_approve_approval.clone()}
                                    on_reject_approval={props.on_reject_approval.clone()}
                                    on_status={props.on_status.clone()}
                                />
                            }
                        } else if filtered_sessions.as_ref().is_some_and(|list| !list.is_empty()) {
                            html! {
                                <p class="empty">
                                    { lang.text("Select a session on the left to inspect timeline replay, context packets, approvals, and live controls.", "请在左侧选择一个会话以查看时间线回放、上下文包、审批与实时操作。") }
                                </p>
                            }
                        } else {
                            Html::default()
                        } }
                    </div>
                </div>
            </section>
        </div>
    }
}

#[derive(PartialEq, Properties)]
struct ReplayAndControlsProps {
    session: Session,
    data: ConsoleData,
    at_seq: UseStateHandle<Option<i64>>,
    refresh: u32,
    lang: UiLang,
    on_refresh: Callback<()>,
    on_approve_approval: Callback<String>,
    on_reject_approval: Callback<String>,
    on_status: Callback<String>,
}

#[derive(Deserialize)]
struct InteractionReadback {
    state: Option<String>,
    revision: i64,
    items: Vec<Value>,
}

#[component]
fn SessionReplayAndControls(props: &ReplayAndControlsProps) -> Html {
    let session = &props.session;
    let id = &session.id;
    let lang = props.lang;
    let tab = use_state(EvidenceTab::default);
    let at_seq = props.at_seq.clone();

    // Operator interaction controls state
    let message_text = use_state(String::new);
    let event_type = use_state(|| "user.message".to_string());
    let event_payload = use_state(|| r#"{"content":""}"#.to_string());
    let op_busy = use_state(|| false);
    let op_notice = use_state(String::new);
    let show_event_form = use_state(|| false);
    let confirm_end = use_state(|| false);
    let end_reason = use_state(String::new);

    let events = use_read::<Vec<SessionEventInfo>>(
        Some(SESSION_EVENTS_ROUTE.replace("{id}", id)),
        props.refresh,
    );
    let current_rows = use_read::<Vec<Value>>(tab.current_rows_path(id, *at_seq), props.refresh);
    let interaction = use_read::<InteractionReadback>(
        (*tab == EvidenceTab::Context).then(|| session_interaction_path(id, *at_seq)),
        props.refresh,
    );

    let pending_approvals = session_pending_approvals(&props.data.approvals.data, id);
    let active_jobs = cancelable_execution_jobs(&props.data.execution_jobs.data, id);
    let active_workflows = cancelable_workflow_runs(&props.data.workflow_runs.data, id);
    let end_action = end_session_action(
        &session.status,
        *at_seq,
        &end_reason,
        &active_workflows,
        props.data.workflow_runs.status,
    );

    let pick_seq = {
        let at_seq = at_seq.clone();
        let confirm_end = confirm_end.clone();
        let end_reason = end_reason.clone();
        Callback::from(move |event: Event| {
            confirm_end.set(false);
            end_reason.set(String::new());
            at_seq.set(
                event
                    .target_unchecked_into::<HtmlSelectElement>()
                    .value()
                    .parse()
                    .ok(),
            );
        })
    };

    let on_send_message = {
        let session_id = id.clone();
        let message_text = message_text.clone();
        let op_busy = op_busy.clone();
        let op_notice = op_notice.clone();
        let on_refresh = props.on_refresh.clone();
        let on_status = props.on_status.clone();
        Callback::from(move |event: SubmitEvent| {
            event.prevent_default();
            if *op_busy {
                return;
            }
            let body = match build_session_message_body(&message_text) {
                Ok(body) => body,
                Err(error) => {
                    op_notice.set(error);
                    return;
                }
            };
            op_busy.set(true);
            op_notice.set(lang.text("Sending message…", "正在发送消息…").to_string());
            let path = SESSION_MESSAGES_ROUTE.replace("{id}", &session_id);
            let message_text = message_text.clone();
            let op_busy = op_busy.clone();
            let op_notice = op_notice.clone();
            let on_refresh = on_refresh.clone();
            let on_status = on_status.clone();
            spawn_local(async move {
                match api_post::<Value, _>(&path, &body).await {
                    Ok(ev) => {
                        let seq = ev["seq"].as_i64().unwrap_or_default();
                        let msg = format!(
                            "{} #{seq}",
                            lang.text("Message recorded as event", "消息已记录为事件")
                        );
                        op_notice.set(msg.clone());
                        on_status.emit(msg);
                        message_text.set(String::new());
                        on_refresh.emit(());
                    }
                    Err(error) => {
                        let msg = format!("{} {error}", lang.text("Send failed:", "发送失败："));
                        op_notice.set(msg.clone());
                        on_status.emit(msg);
                    }
                }
                op_busy.set(false);
            });
        })
    };

    let send_event = {
        let session_id = id.clone();
        let confirm_end = confirm_end.clone();
        let end_reason = end_reason.clone();
        let op_busy = op_busy.clone();
        let op_notice = op_notice.clone();
        let on_refresh = props.on_refresh.clone();
        let on_status = props.on_status.clone();
        Callback::from(move |body: Value| {
            if *op_busy {
                return;
            }
            let ending = body["events"][0]["type"] == "user.interrupt";
            let confirm_end = confirm_end.clone();
            let end_reason = end_reason.clone();
            op_busy.set(true);
            op_notice.set(
                lang.text("Appending session event…", "正在追加会话事件…")
                    .to_string(),
            );
            let path = SESSION_EVENTS_ROUTE.replace("{id}", &session_id);
            let op_busy = op_busy.clone();
            let op_notice = op_notice.clone();
            let on_refresh = on_refresh.clone();
            let on_status = on_status.clone();
            spawn_local(async move {
                match api_post::<Value, _>(&path, &body).await {
                    Ok(arr) => {
                        let msg = if ending {
                            confirm_end.set(false);
                            end_reason.set(String::new());
                            lang.text("Session ended", "会话已结束").to_string()
                        } else {
                            let count = arr.as_array().map_or(1, Vec::len);
                            format!(
                                "{} ({count})",
                                lang.text("Session event persisted", "会话事件已持久化")
                            )
                        };
                        op_notice.set(msg.clone());
                        on_status.emit(msg);
                        on_refresh.emit(());
                    }
                    Err(error) => {
                        let msg = format!(
                            "{} {error}",
                            lang.text("Event append failed:", "事件追加失败：")
                        );
                        op_notice.set(msg.clone());
                        on_status.emit(msg);
                    }
                }
                op_busy.set(false);
            });
        })
    };

    let on_send_event = {
        let send_event = send_event.clone();
        let event_type = event_type.clone();
        let event_payload = event_payload.clone();
        let op_notice = op_notice.clone();
        Callback::from(move |event: SubmitEvent| {
            event.prevent_default();
            match build_session_event_body(&event_type, &event_payload) {
                Ok(body) => send_event.emit(body),
                Err(error) => op_notice.set(error),
            }
        })
    };

    let on_trigger_run = {
        let session_id = id.clone();
        let op_busy = op_busy.clone();
        let op_notice = op_notice.clone();
        let on_refresh = props.on_refresh.clone();
        let on_status = props.on_status.clone();
        Callback::from(move |_| {
            if *op_busy {
                return;
            }
            op_busy.set(true);
            op_notice.set(
                lang.text("Triggering session run…", "正在触发会话运行…")
                    .to_string(),
            );
            let path = SESSION_RUN_ROUTE.replace("{id}", &session_id);
            let op_busy = op_busy.clone();
            let op_notice = op_notice.clone();
            let on_refresh = on_refresh.clone();
            let on_status = on_status.clone();
            spawn_local(async move {
                match api_post::<Session, _>(&path, &json!({})).await {
                    Ok(updated) => {
                        let msg = format!(
                            "{} {} ({})",
                            lang.text("Session run enqueued:", "已入队会话运行："),
                            short_id(&updated.id),
                            updated.status
                        );
                        op_notice.set(msg.clone());
                        on_status.emit(msg);
                        on_refresh.emit(());
                    }
                    Err(error) => {
                        let msg = format!(
                            "{} {error}",
                            lang.text("Run trigger failed:", "触发运行失败：")
                        );
                        op_notice.set(msg.clone());
                        on_status.emit(msg);
                    }
                }
                op_busy.set(false);
            });
        })
    };

    let on_generate_packet = {
        let session_id = id.clone();
        let op_busy = op_busy.clone();
        let op_notice = op_notice.clone();
        let on_refresh = props.on_refresh.clone();
        let on_status = props.on_status.clone();
        Callback::from(move |_| {
            if *op_busy {
                return;
            }
            op_busy.set(true);
            op_notice.set(
                lang.text("Generating ContextPacket…", "正在生成上下文包…")
                    .to_string(),
            );
            let path = SESSION_CONTEXT_PACKET_ROUTE.replace("{id}", &session_id);
            let op_busy = op_busy.clone();
            let op_notice = op_notice.clone();
            let on_refresh = on_refresh.clone();
            let on_status = on_status.clone();
            spawn_local(async move {
                match api_post::<ContextPacket, _>(&path, &json!({})).await {
                    Ok(packet) => {
                        let msg = format!(
                            "{} v{} ({})",
                            lang.text("ContextPacket created:", "已生成上下文包："),
                            packet.version,
                            short_id(&packet.id)
                        );
                        op_notice.set(msg.clone());
                        on_status.emit(msg);
                        on_refresh.emit(());
                    }
                    Err(error) => {
                        let msg = format!(
                            "{} {error}",
                            lang.text("ContextPacket failed:", "生成上下文包失败：")
                        );
                        op_notice.set(msg.clone());
                        on_status.emit(msg);
                    }
                }
                op_busy.set(false);
            });
        })
    };

    let make_cancel_job = |job_id: String| {
        let op_busy = op_busy.clone();
        let op_notice = op_notice.clone();
        let on_refresh = props.on_refresh.clone();
        let on_status = props.on_status.clone();
        Callback::from(move |_| {
            if *op_busy {
                return;
            }
            op_busy.set(true);
            let path = EXECUTION_JOB_CANCEL_ROUTE.replace("{id}", &job_id);
            let job_short = short_id(&job_id);
            let op_busy = op_busy.clone();
            let op_notice = op_notice.clone();
            let on_refresh = on_refresh.clone();
            let on_status = on_status.clone();
            spawn_local(async move {
                match api_post::<Value, _>(&path, &json!({})).await {
                    Ok(resp) => {
                        let st = resp["status"].as_str().unwrap_or("cancel_requested");
                        let msg = format!(
                            "{} {job_short} -> {st}",
                            lang.text("Execution job cancellation:", "执行任务取消：")
                        );
                        op_notice.set(msg.clone());
                        on_status.emit(msg);
                        on_refresh.emit(());
                    }
                    Err(error) => {
                        let msg = format!(
                            "{} {error}",
                            lang.text("Cancel job failed:", "取消任务失败：")
                        );
                        op_notice.set(msg.clone());
                        on_status.emit(msg);
                    }
                }
                op_busy.set(false);
            });
        })
    };

    let make_cancel_workflow = |run_id: String| {
        let op_busy = op_busy.clone();
        let op_notice = op_notice.clone();
        let on_refresh = props.on_refresh.clone();
        let on_status = props.on_status.clone();
        Callback::from(move |_| {
            if *op_busy {
                return;
            }
            op_busy.set(true);
            let path = WORKFLOW_RUN_CANCEL_ROUTE.replace("{id}", &run_id);
            let run_short = short_id(&run_id);
            let op_busy = op_busy.clone();
            let op_notice = op_notice.clone();
            let on_refresh = on_refresh.clone();
            let on_status = on_status.clone();
            spawn_local(async move {
                match api_post::<Value, _>(&path, &json!({})).await {
                    Ok(resp) => {
                        let st = resp["status"].as_str().unwrap_or("cancel_requested");
                        let msg = format!(
                            "{} {run_short} -> {st}",
                            lang.text("Workflow run cancellation:", "工作流运行取消：")
                        );
                        op_notice.set(msg.clone());
                        on_status.emit(msg);
                        on_refresh.emit(());
                    }
                    Err(error) => {
                        let msg = format!(
                            "{} {error}",
                            lang.text("Cancel run failed:", "取消运行失败：")
                        );
                        op_notice.set(msg.clone());
                        on_status.emit(msg);
                    }
                }
                op_busy.set(false);
            });
        })
    };

    html! {
        <div class="agent-manager-detail-stack">
            <header class="session-detail-header">
                <div>
                    <h2>{ label_or(&session.title, "Untitled session") }</h2>
                    <p class="mono-meta">
                        { origin_label(&session.origin, lang) }
                        { for session.origin_ref.iter().map(|reference| html! { <code>{ " " }{ reference }</code> }) }
                        { " · " }
                        <code>{ &session.id }</code>
                        { for session.agent_version_id.iter().map(|version| html! { <code>{ " · ver " }{ short_id(version) }</code> }) }
                    </p>
                </div>
                <div class="session-header-badges">
                    if at_seq.is_none() {
                        <span class={classes!("stack-pill", status_tone(&session.status))}>{ &session.status }</span>
                        { for session.mode.iter().map(|mode| html! { <span class="stack-pill info">{ mode }</span> }) }
                    } else {
                        <span class="stack-pill warn">{ format!("{} #{}", lang.text("Historical replay", "历史回放"), at_seq.unwrap_or(0)) }</span>
                    }
                </div>
            </header>

            <div class="replay-bar">
                <label class="agent-manager-sequence">
                    <span>{ lang.text("Point-in-time replay (at_seq)", "时间点回放（at_seq）") }</span>
                    <select onchange={pick_seq}>
                        <option value="" selected={at_seq.is_none()}>{ lang.text("Current (live view)", "当前（实时视图）") }</option>
                        <option value="0" selected={*at_seq == Some(0)}>{ lang.text("Before first event (seq 0)", "首个事件之前（seq 0）") }</option>
                        { for events.as_deref().and_then(|result| result.as_ref().ok()).into_iter().flatten().map(|event| html! {
                            <option value={event.seq.to_string()} selected={*at_seq == Some(event.seq)}>
                                { format!("#{} · {}", event.seq, event.event_type) }
                            </option>
                        }) }
                    </select>
                </label>
                if at_seq.is_some() {
                    <button
                        type="button"
                        class="secondary"
                        onclick={{
                            let at_seq = at_seq.clone();
                            Callback::from(move |_| at_seq.set(None))
                        }}
                    >
                        { lang.text("Return to Live", "返回实时状态") }
                    </button>
                }
            </div>

            if at_seq.is_none() {
                <section class="stack-subcard operator-controls-card" aria-label={lang.text("Interactive operator controls", "交互式操作控制")}>
                    <div class="stack-panel-head">
                        <h3>{ lang.text("Live Operator Controls", "实时操作控制") }</h3>
                        <div class="stack-actions-row">
                            if end_action.is_some() && !*confirm_end {
                                <button type="button" class="action-danger" disabled={*op_busy} onclick={{
                                    let confirm_end = confirm_end.clone();
                                    Callback::from(move |_| confirm_end.set(true))
                                }}>{ lang.text("End session", "结束会话") }</button>
                            }
                            <button type="button" class="secondary" disabled={*op_busy} onclick={on_trigger_run}>
                                { lang.text("Trigger Run", "触发运行") }
                            </button>
                            <button type="button" class="secondary" disabled={*op_busy} onclick={on_generate_packet}>
                                { lang.text("Build ContextPacket", "生成上下文包") }
                            </button>
                            <button
                                type="button"
                                class="secondary"
                                onclick={{
                                    let show_event_form = show_event_form.clone();
                                    Callback::from(move |_| show_event_form.set(!*show_event_form))
                                }}
                            >
                                { if *show_event_form {
                                    lang.text("Message Mode", "消息模式")
                                } else {
                                    lang.text("Raw Event Mode", "原始事件模式")
                                } }
                            </button>
                        </div>
                    </div>

                    if let Some(body) = end_action.filter(|_| *confirm_end) {
                        <div class="operator-alert-strip" role="group" aria-label={lang.text("End session", "结束会话")}>
                            <p>{ lang.text(
                                "The agent will stop. Pending approvals will be declined and queued jobs canceled. Running tools will finish.",
                                "智能体将停止，待审批项将被拒绝，排队中的任务将取消。正在运行的工具会继续执行到结束。"
                            ) }</p>
                            <label>
                                <span>{ lang.text("Reason (optional)", "原因（可选）") }</span>
                                <input type="text" disabled={*op_busy} value={(*end_reason).clone()} oninput={{
                                    let end_reason = end_reason.clone();
                                    Callback::from(move |event: InputEvent| end_reason.set(event.target_unchecked_into::<HtmlInputElement>().value()))
                                }}/>
                            </label>
                            <div class="stack-actions-row">
                                <button type="button" class="secondary" disabled={*op_busy} onclick={{
                                    let confirm_end = confirm_end.clone();
                                    let end_reason = end_reason.clone();
                                    Callback::from(move |_| {
                                        confirm_end.set(false);
                                        end_reason.set(String::new());
                                    })
                                }}>{ lang.text("Cancel", "取消") }</button>
                                <button type="button" class="action-danger" disabled={*op_busy} onclick={
                                    Callback::from(move |_| send_event.emit(body.clone()))
                                }>{ lang.text("Confirm end", "确认结束") }</button>
                            </div>
                        </div>
                    }

                    if !*show_event_form {
                        <form class="stack-inline-composer" onsubmit={on_send_message}>
                            <input
                                value={(*message_text).clone()}
                                disabled={*op_busy}
                                placeholder={lang.text("Send a user message to this governed session…", "向当前受治理会话发送用户消息…")}
                                oninput={{
                                    let message_text = message_text.clone();
                                    Callback::from(move |event: InputEvent| {
                                        message_text.set(
                                            event.target_unchecked_into::<HtmlInputElement>().value(),
                                        );
                                    })
                                }}
                            />
                            <button type="submit" disabled={*op_busy || message_text.trim().is_empty()}>
                                { lang.text("Send Message", "发送消息") }
                            </button>
                        </form>
                    } else {
                        <form class="stack-form-grid" onsubmit={on_send_event}>
                            <label>
                                <span>{ lang.text("Event type", "事件类型") }</span>
                                <input
                                    value={(*event_type).clone()}
                                    disabled={*op_busy}
                                    oninput={{
                                        let event_type = event_type.clone();
                                        Callback::from(move |event: InputEvent| {
                                            event_type.set(
                                                event.target_unchecked_into::<HtmlInputElement>().value(),
                                            );
                                        })
                                    }}
                                />
                            </label>
                            <label class="stack-span-full">
                                <span>{ lang.text("Payload JSON", "事件负载 JSON") }</span>
                                <textarea
                                    rows="3"
                                    value={(*event_payload).clone()}
                                    disabled={*op_busy}
                                    oninput={{
                                        let event_payload = event_payload.clone();
                                        Callback::from(move |event: InputEvent| {
                                            event_payload.set(
                                                event.target_unchecked_into::<HtmlTextAreaElement>().value(),
                                            );
                                        })
                                    }}
                                />
                            </label>
                            <div>
                                <button type="submit" disabled={*op_busy}>
                                    { lang.text("Append Event", "追加事件") }
                                </button>
                            </div>
                        </form>
                    }

                    if !op_notice.is_empty() {
                        <p class="stack-inline-note" role="status">{ (*op_notice).clone() }</p>
                    }

                    if !pending_approvals.is_empty() {
                        <div class="operator-alert-strip">
                            <h4>{ format!("{} ({})", lang.text("Pending Session Approvals", "本会话待审批项"), pending_approvals.len()) }</h4>
                            <ApprovalRows
                                approvals={pending_approvals.into_iter().cloned().collect::<Vec<_>>()}
                                lang={lang}
                                limit={10}
                                on_approve={props.on_approve_approval.clone()}
                                on_reject={props.on_reject_approval.clone()}
                            />
                        </div>
                    }

                    if !active_jobs.is_empty() || !active_workflows.is_empty() {
                        <div class="operator-cancel-strip">
                            <h4>{ lang.text("Active Runs & Execution Jobs (Cancelable)", "可取消的活跃运行与执行任务") }</h4>
                            <div class="rows">
                                { for active_workflows.iter().map(|run| {
                                    let on_cancel = make_cancel_workflow(run.id.clone());
                                    html! {
                                        <article class="row" key={run.id.clone()}>
                                            <StatusLogo status={run.status.clone()} />
                                            <div>
                                                <strong>{ format!("WorkflowRun {}", short_id(&run.id)) }</strong>
                                                <span>{ label_or(&run.title, &run.execution_strategy) }</span>
                                            </div>
                                            <small>{ &run.status }</small>
                                            <button type="button" class="action-danger" disabled={*op_busy} onclick={on_cancel}>
                                                { lang.text("Cancel Run", "取消运行") }
                                            </button>
                                        </article>
                                    }
                                }) }
                                { for active_jobs.iter().map(|job| {
                                    let on_cancel = make_cancel_job(job.id.clone());
                                    html! {
                                        <article class="row" key={job.id.clone()}>
                                            <StatusLogo status={job.status.clone()} />
                                            <div>
                                                <strong>{ format!("ExecutionJob {}", short_id(&job.id)) }</strong>
                                                <span>{ job.worker_id.clone().unwrap_or_else(|| job.updated_at.clone()) }</span>
                                            </div>
                                            <small>{ &job.status }</small>
                                            <button type="button" class="action-danger" disabled={*op_busy} onclick={on_cancel}>
                                                { lang.text("Cancel Job", "取消任务") }
                                            </button>
                                        </article>
                                    }
                                }) }
                            </div>
                        </div>
                    }

                    <details class="stack-collapsible">
                        <summary>{ lang.text("Structured Session Interaction Contract", "结构化会话交互契约") }</summary>
                        <SessionInteraction key={id.clone()} session_id={id.clone()} lang={lang} />
                    </details>
                </section>
            }

            { if let Some(Err(error)) = events.as_deref() {
                html! { <p role="alert" class="stack-alert">{ error }</p> }
            } else { Html::default() } }

            <div class="agent-manager-tabs" role="group" aria-label={lang.text("Evidence sections", "证据分类")}>
                { for EvidenceTab::ALL.into_iter().map(|entry| {
                    let tab = tab.clone();
                    html! {
                        <button
                            type="button"
                            class="secondary"
                            aria-pressed={(*tab == entry).to_string()}
                            onclick={move |_| tab.set(entry)}
                        >
                            { entry.label(lang) }
                        </button>
                    }
                }) }
            </div>

            <Panel title={tab.label(lang)}>
                { match *tab {
                    EvidenceTab::Timeline => match events.as_deref() {
                        None => html! { <p role="status">{ lang.text("Loading events…", "正在加载事件…") }</p> },
                        Some(Err(_)) => Html::default(),
                        Some(Ok(events)) => {
                            let mut visible = events_up_to(events, *at_seq).peekable();
                            if visible.peek().is_none() {
                                html! { <p class="empty">{ lang.text("No recorded events at this point.", "此时没有已记录的事件。") }</p> }
                            } else {
                                html! {
                                    <ol class="agent-manager-events">
                                        { for visible.map(|event| html! {
                                            <li key={event.seq}>
                                                <details>
                                                    <summary>
                                                        <span class="mono-tag">{ format!("#{}", event.seq) }</span>
                                                        <strong>{ &event.event_type }</strong>
                                                        <span class="mono-meta">{ &event.created_at }</span>
                                                    </summary>
                                                    <JsonPreview value={event.payload.clone()} />
                                                </details>
                                            </li>
                                        }) }
                                    </ol>
                                }
                            }
                        }
                    },
                    EvidenceTab::Context => html! {
                        <div class="stack-vertical-gap">
                            { match interaction.as_deref() {
                                None => html! { <p role="status">{ lang.text("Loading interaction state…", "正在加载交互状态…") }</p> },
                                Some(Err(error)) => html! { <p role="alert" class="stack-alert">{ error }</p> },
                                Some(Ok(snapshot)) => match &snapshot.state {
                                    Some(state) => html! {
                                        <>
                                            <p>
                                                <strong>{ lang.text("Interaction state", "交互状态") }</strong>
                                                { " · " }{ state }
                                                { " · " }{ lang.text("Revision", "修订") }{ format!(" {}", snapshot.revision) }
                                            </p>
                                            { render_rows(&snapshot.items, lang) }
                                        </>
                                    },
                                    None => html! { <p class="stack-inline-note">{ lang.text("No interaction contract for this session.", "此会话没有交互契约。") }</p> },
                                }
                            } }
                            { if at_seq.is_none() {
                                html! {
                                    <>
                                        <h3>{ lang.text("Current Context Packets", "当前上下文包") }</h3>
                                        { render_current_rows(&current_rows, lang) }
                                    </>
                                }
                            } else {
                                html! {
                                    <p class="stack-inline-note">
                                        { lang.text("Context packets reflect current mutable state and are only shown in Current (live) view.", "上下文包反映当前可变状态，仅在当前实时视图中展示。") }
                                    </p>
                                }
                            } }
                        </div>
                    },
                    _ if at_seq.is_some() => html! {
                        <p class="stack-inline-note">
                            { lang.text("This evidence reflects current mutable rows and is only shown in Current (live) view.", "此证据反映当前可变记录，仅在当前实时视图中展示。") }
                        </p>
                    },
                    _ => render_current_rows(&current_rows, lang),
                } }
            </Panel>
        </div>
    }
}

fn render_current_rows(rows: &ReadResult<Vec<Value>>, lang: UiLang) -> Html {
    match rows.as_deref() {
        None => html! { <p role="status">{ lang.text("Loading evidence…", "正在加载证据…") }</p> },
        Some(Err(error)) => html! { <p role="alert" class="stack-alert">{ error }</p> },
        Some(Ok(rows)) => render_rows(rows, lang),
    }
}

fn render_rows(rows: &[Value], lang: UiLang) -> Html {
    if rows.is_empty() {
        return html! { <p class="empty">{ lang.text("No recorded evidence.", "没有已记录的证据。") }</p> };
    }
    html! {
        <ul class="agent-manager-events">
            { for rows.iter().enumerate().map(|(index, row)| {
                let label = ["action", "tool_name", "thread_kind", "event_name", "title", "id"]
                    .into_iter()
                    .find_map(|key| row[key].as_str())
                    .unwrap_or_else(|| lang.text("Record", "记录"));
                let status = row["status"].as_str().unwrap_or("");
                html! {
                    <li key={format!("{index}-{label}")}>
                        <details>
                            <summary>
                                <strong>{ label }</strong>
                                if !status.is_empty() {
                                    <span class={classes!("stack-pill", status_tone(status))}>{ status }</span>
                                }
                            </summary>
                            <JsonPreview value={row.clone()} />
                        </details>
                    </li>
                }
            }) }
        </ul>
    }
}
