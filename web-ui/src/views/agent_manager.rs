use std::{cell::Cell, rc::Rc};

use serde::{Deserialize, de::DeserializeOwned};
use serde_json::Value;
use wasm_bindgen_futures::spawn_local;
use web_sys::HtmlSelectElement;
use yew::prelude::*;

use crate::{
    agent_manager_model::{
        EvidenceTab, SessionEventInfo, SessionFilters, events_up_to, origin_label,
        session_list_path,
    },
    api::{Agent, ApiState, Session, api_get},
    components::JsonPreview,
    state::UiLang,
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

#[derive(Clone, Debug, Deserialize)]
struct Version {
    id: String,
    version: u32,
}

#[derive(PartialEq, Properties)]
pub(crate) struct AgentManagerProps {
    pub(crate) agents: ApiState<Vec<Agent>>,
    pub(crate) lang: UiLang,
}

#[component]
pub(crate) fn AgentManagerView(props: &AgentManagerProps) -> Html {
    let lang = props.lang;
    let filters = use_state(SessionFilters::default);
    let session_id = use_state(String::new);
    let at_seq = use_state(|| None::<i64>);
    let refresh = use_state(|| 0_u32);
    let sessions = use_read::<Vec<Session>>(Some(session_list_path(&filters)), *refresh);
    let versions = use_read::<Vec<Version>>(
        (!filters.agent_id.is_empty())
            .then(|| format!("/api/agents/{}/versions", filters.agent_id)),
        *refresh,
    );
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
    let refresh_reads = {
        let refresh = refresh.clone();
        Callback::from(move |_| refresh.set(refresh.wrapping_add(1)))
    };
    let sessions_data = sessions.as_deref().and_then(|result| result.as_ref().ok());
    let selected =
        sessions_data.and_then(|data| data.iter().find(|session| session.id == *session_id));

    html! {
        <section class="agent-manager">
            <div class="agent-manager-filters">
                <label>{lang.text("Agent", "智能体")}
                    <select value={filters.agent_id.clone()} onchange={change_filter(|f, value| {
                        f.agent_id = value;
                        f.agent_version_id.clear();
                    })}>
                        <option value="" selected={filters.agent_id.is_empty()}>{lang.text("All agents", "所有智能体")}</option>
                        {for props.agents.data.iter().map(|agent| html! {
                            <option value={agent.id.clone()} selected={filters.agent_id == agent.id}>{&agent.name}</option>
                        })}
                    </select>
                </label>
                <label>{lang.text("Version", "版本")}
                    <select value={filters.agent_version_id.clone()} disabled={filters.agent_id.is_empty()}
                        onchange={change_filter(|f, value| f.agent_version_id = value)}>
                        <option value="" selected={filters.agent_version_id.is_empty()}>{lang.text("All versions", "所有版本")}</option>
                        {for versions.as_deref().and_then(|value| value.as_ref().ok()).into_iter().flatten().map(|version| html! {
                            <option value={version.id.clone()} selected={filters.agent_version_id == version.id}>{format!("v{}", version.version)}</option>
                        })}
                    </select>
                </label>
                <label>{lang.text("Origin", "来源")}
                    <select value={filters.origin.clone()} onchange={change_filter(|f, value| f.origin = value)}>
                        <option value="" selected={filters.origin.is_empty()}>{lang.text("All origins", "所有来源")}</option>
                        {for ["api", "workflow", "handoff", "unknown"].into_iter().map(|origin| html! {
                            <option value={origin} selected={filters.origin == origin}>{origin_label(origin, lang)}</option>
                        })}
                    </select>
                </label>
                <label>{lang.text("Status", "状态")}
                    <select value={filters.status.clone()} onchange={change_filter(|f, value| f.status = value)}>
                        <option value="" selected={filters.status.is_empty()}>{lang.text("All statuses", "所有状态")}</option>
                        {for ["idle", "running", "requires_action", "rescheduling", "terminated", "failed"].into_iter().map(|status| html! {
                            <option value={status} selected={filters.status == status}>{status}</option>
                        })}
                    </select>
                </label>
                <button type="button" class="secondary" onclick={refresh_reads}>{lang.text("Refresh", "刷新")}</button>
            </div>
            {for props.agents.error.iter().chain(versions.as_deref().and_then(|result| result.as_ref().err())).map(|error| html! {
                <p role="alert">{error}</p>
            })}
            <div class="agent-manager-workspace">
                <aside aria-label={lang.text("Matching sessions", "匹配的会话")}>
                    {match sessions.as_deref() {
                        None => html! { <p role="status">{lang.text("Loading sessions…", "正在加载会话…")}</p> },
                        Some(Err(error)) => html! { <p role="alert">{error}</p> },
                        Some(Ok(data)) if data.is_empty() => html! { <p>{lang.text("No matching sessions.", "没有匹配的会话。")}</p> },
                        Some(Ok(data)) => html! {
                            <>
                            {if data.len() == 200 {
                                html! { <p>{lang.text("Showing the newest 200 matches.", "显示最新的 200 条匹配结果。")}</p> }
                            } else { Html::default() }}
                            <ul class="agent-manager-sessions">
                                {for data.iter().map(|session| {
                                    let id = session.id.clone();
                                    let session_id = session_id.clone();
                                    let at_seq = at_seq.clone();
                                    let active = id == *session_id;
                                    html! {
                                        <li key={session.id.clone()}>
                                            <button type="button" class="secondary" aria-pressed={active.to_string()}
                                                onclick={move |_| {
                                                    if !active {
                                                        at_seq.set(None);
                                                        session_id.set(id.clone());
                                                    }
                                                }}>
                                                <strong>{&session.title}</strong>
                                                <small>{origin_label(&session.origin, lang)}{" · "}{&session.created_at}</small>
                                            </button>
                                        </li>
                                    }
                                })}
                            </ul>
                            </>
                        },
                    }}
                </aside>
                <div class="agent-manager-detail">
                    {if let Some(session) = selected {
                        html! { <SessionReplay key={session.id.clone()} session={session.clone()} at_seq={at_seq.clone()} refresh={*refresh} {lang} /> }
                    } else if sessions_data.is_some_and(|data| !data.is_empty()) {
                        html! { <p>{lang.text("Select a session to inspect its evidence.", "请选择会话以查看证据。")}</p> }
                    } else {
                        Html::default()
                    }}
                </div>
            </div>
        </section>
    }
}

#[derive(PartialEq, Properties)]
struct ReplayProps {
    session: Session,
    at_seq: UseStateHandle<Option<i64>>,
    refresh: u32,
    lang: UiLang,
}

#[derive(Deserialize)]
struct InteractionReadback {
    state: Option<String>,
    revision: i64,
    items: Vec<Value>,
}

#[component]
fn SessionReplay(props: &ReplayProps) -> Html {
    let session = &props.session;
    let id = &session.id;
    let lang = props.lang;
    let tab = use_state(EvidenceTab::default);
    let at_seq = props.at_seq.clone();
    let events = use_read::<Vec<SessionEventInfo>>(
        Some(format!("/api/sessions/{id}/events")),
        props.refresh,
    );
    let current_rows = use_read::<Vec<Value>>(tab.current_rows_path(id, *at_seq), props.refresh);
    let interaction = use_read::<InteractionReadback>(
        (*tab == EvidenceTab::Context).then(|| {
            let path = format!("/api/sessions/{id}/interaction");
            match *at_seq {
                Some(seq) => format!("{path}?at_seq={seq}"),
                None => path,
            }
        }),
        props.refresh,
    );
    let pick_seq = {
        let at_seq = at_seq.clone();
        Callback::from(move |event: Event| {
            at_seq.set(
                event
                    .target_unchecked_into::<HtmlSelectElement>()
                    .value()
                    .parse()
                    .ok(),
            );
        })
    };

    html! {
        <>
            <h2>{&session.title}</h2>
            <p>
                {origin_label(&session.origin, lang)}
                {for session.origin_ref.iter().map(|reference| html! { <code>{" "}{reference}</code> })}
                {for session.agent_version_id.iter().map(|version| html! { <code>{" · "}{version}</code> })}
            </p>
            {if at_seq.is_none() {
                html! { <p>{&session.status}{for session.mode.iter().map(|mode| html! { <span>{" · "}{mode}</span> })}</p> }
            } else { Html::default() }}
            <label class="agent-manager-sequence">{lang.text("Replay through event", "回放至事件")}
                <select value={at_seq.map(|seq| seq.to_string()).unwrap_or_default()} onchange={pick_seq}>
                    <option value="" selected={at_seq.is_none()}>{lang.text("Current", "当前")}</option>
                    <option value="0" selected={*at_seq == Some(0)}>{lang.text("Before first event", "首个事件前")}</option>
                    {for events.as_deref().and_then(|result| result.as_ref().ok()).into_iter().flatten().map(|event| html! {
                        <option value={event.seq.to_string()} selected={*at_seq == Some(event.seq)}>
                            {format!("#{}", event.seq)}
                        </option>
                    })}
                </select>
            </label>
            {if let Some(Err(error)) = events.as_deref() { html! { <p role="alert">{error}</p> } } else { Html::default() }}
            <div class="agent-manager-tabs" role="group" aria-label={lang.text("Evidence sections", "证据分类")}>
                {for EvidenceTab::ALL.into_iter().map(|entry| {
                    let tab = tab.clone();
                    html! {
                        <button type="button" class="secondary" aria-pressed={(*tab == entry).to_string()} onclick={move |_| tab.set(entry)}>
                            {entry.label(lang)}
                        </button>
                    }
                })}
            </div>
            {match *tab {
                EvidenceTab::Timeline => match events.as_deref() {
                    None => html! { <p role="status">{lang.text("Loading events…", "正在加载事件…")}</p> },
                    Some(Err(_)) => Html::default(),
                    Some(Ok(events)) => {
                        let mut visible = events_up_to(events, *at_seq).peekable();
                        if visible.peek().is_none() {
                            html! { <p>{lang.text("No recorded events at this point.", "此时没有已记录的事件。")}</p> }
                        } else {
                            html! { <ol class="agent-manager-events">
                                {for visible.map(|event| html! {
                                    <li key={event.seq}>
                                        <details>
                                            <summary>{format!("#{} {} · {}", event.seq, event.event_type, event.created_at)}</summary>
                                            <JsonPreview value={event.payload.clone()} />
                                        </details>
                                    </li>
                                })}
                            </ol> }
                        }
                    }
                },
                EvidenceTab::Context => html! {
                    <>
                    {match interaction.as_deref() {
                        None => html! { <p role="status">{lang.text("Loading interaction state…", "正在加载交互状态…")}</p> },
                        Some(Err(error)) => html! { <p role="alert">{error}</p> },
                        Some(Ok(snapshot)) => match &snapshot.state {
                            Some(state) => html! {
                                <><p>{lang.text("Interaction state", "交互状态")}{" · "}{state}{" · "}{lang.text("Revision", "修订")}{format!(" {}", snapshot.revision)}</p>
                                {render_rows(&snapshot.items, lang)}</>
                            },
                            None => html! { <p>{lang.text("No interaction contract for this session.", "此会话没有交互契约。")}</p> },
                        }
                    }}
                    {if at_seq.is_none() {
                        html! {
                            <>
                            <h3>{lang.text("Current context packets", "当前上下文包")}</h3>
                            {render_current_rows(&current_rows, lang)}
                            </>
                        }
                    } else {
                        html! { <p>{lang.text("Context packets are available in Current view.", "上下文包可在当前视图中查看。")}</p> }
                    }}
                    </>
                },
                _ if at_seq.is_some() => html! {
                    <p>{lang.text("This evidence is available in Current view.", "此证据可在当前视图中查看。")}</p>
                },
                _ => render_current_rows(&current_rows, lang),
            }}
        </>
    }
}

fn render_current_rows(rows: &ReadResult<Vec<Value>>, lang: UiLang) -> Html {
    match rows.as_deref() {
        None => html! { <p role="status">{lang.text("Loading evidence…", "正在加载证据…")}</p> },
        Some(Err(error)) => html! { <p role="alert">{error}</p> },
        Some(Ok(rows)) => render_rows(rows, lang),
    }
}

fn render_rows(rows: &[Value], lang: UiLang) -> Html {
    if rows.is_empty() {
        return html! { <p>{lang.text("No recorded evidence.", "没有已记录的证据。")}</p> };
    }
    html! {
        <ul class="agent-manager-events">
            {for rows.iter().map(|row| {
                let label = ["action", "tool_name", "thread_kind", "event_name", "id"].into_iter()
                    .find_map(|key| row[key].as_str())
                    .unwrap_or_else(|| lang.text("Record", "记录"));
                html! { <li><details><summary>{label}</summary><JsonPreview value={row.clone()} /></details></li> }
            })}
        </ul>
    }
}
