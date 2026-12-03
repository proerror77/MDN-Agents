use std::collections::BTreeMap;
use std::fmt::Write;

use crate::api::{api_get, api_post};
use crate::components::JsonPreview;
use crate::state::UiLang;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use web_sys::{HtmlSelectElement, HtmlTextAreaElement};
use yew::prelude::*;

const INTERACTION: &str = "/api/sessions/{session_id}/interaction";
const EVENTS: &str = "/api/sessions/{session_id}/events";

#[derive(Deserialize)]
pub(super) struct Snapshot {
    session_id: String,
    agent_version_id: Option<String>,
    definition: Option<Definition>,
    state: Option<String>,
    revision: i64,
    allowed_events: Vec<String>,
    items: Vec<ContextItem>,
}

#[derive(Deserialize, Serialize)]
struct Definition {
    states: Vec<String>,
    initial_state: String,
    context_types: BTreeMap<String, Value>,
    events: BTreeMap<String, EventDefinition>,
}

#[derive(Deserialize, Serialize)]
struct EventDefinition {
    from: Vec<String>,
    to: String,
    context_type: String,
}

#[derive(Deserialize)]
struct ContextItem {
    request_id: String,
    actor_subject: String,
    event_name: String,
    context_type: String,
    value: Value,
    revision: i64,
    seq: i64,
}

impl Snapshot {
    fn input_schema(&self, event_name: &str) -> Option<&Value> {
        if !self.allowed_events.iter().any(|event| event == event_name) {
            return None;
        }
        let definition = self.definition.as_ref()?;
        let event = definition.events.get(event_name)?;
        definition.context_types.get(&event.context_type)
    }
}

async fn read_snapshot(path: &str, attempt: Option<(i64, String)>) -> Result<Snapshot, String> {
    let mut current: Snapshot = api_get(path).await?;
    let Some((revision, request_id)) = attempt else {
        return Ok(current);
    };
    let Some(first) = current
        .items
        .first()
        .filter(|item| item.revision > revision)
    else {
        return Ok(current);
    };
    // The live read is paged. Locate the submitted revision without scanning the session history.
    let mut low = revision;
    let mut high = first.seq - 1;
    while low <= high {
        let seq = low + (high - low) / 2;
        let old: Snapshot = api_get(&format!("{path}?at_seq={seq}&limit=1")).await?;
        if old.session_id != current.session_id || old.agent_version_id != current.agent_version_id
        {
            return Err("Unexpected session or Agent version in historical response".into());
        }
        match old.revision.cmp(&revision) {
            std::cmp::Ordering::Less => low = seq + 1,
            std::cmp::Ordering::Greater => high = seq - 1,
            std::cmp::Ordering::Equal => {
                if let Some(item) = old
                    .items
                    .into_iter()
                    .find(|item| item.request_id == request_id)
                {
                    current.items.insert(0, item);
                }
                break;
            }
        }
    }
    Ok(current)
}

#[derive(Clone, Serialize)]
struct Submission {
    event_name: String,
    request_id: String,
    expected_revision: i64,
    input: Value,
}

impl Submission {
    fn body(&self) -> Value {
        json!({"events": [{"type": "user.interaction", "payload": self}]})
    }
}

fn new_request_id() -> Option<String> {
    let mut bytes = [0u8; 16];
    web_sys::window()?
        .crypto()
        .ok()?
        .get_random_values_with_u8_array(&mut bytes)
        .ok()?;
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    let mut id = String::with_capacity(36);
    for (index, byte) in bytes.iter().enumerate() {
        if matches!(index, 4 | 6 | 8 | 10) {
            id.push('-');
        }
        write!(&mut id, "{byte:02x}").ok()?;
    }
    Some(id)
}

#[derive(PartialEq, Debug)]
enum Readback {
    Recorded,
    Changed,
    Rejected,
    Unconfirmed,
}

fn reconcile(snapshot: &Snapshot, submission: &Submission, rejection: Option<&str>) -> Readback {
    if snapshot
        .items
        .iter()
        .any(|item| item.request_id == submission.request_id)
    {
        return Readback::Recorded;
    }
    if snapshot.revision != submission.expected_revision {
        return Readback::Changed;
    }
    if rejection.is_some() {
        return Readback::Rejected;
    }
    Readback::Unconfirmed
}

fn definite_rejection(message: &str) -> bool {
    let status = message
        .split_once(':')
        .and_then(|(status, _)| status.parse::<u16>().ok());
    matches!(status, Some(400 | 401 | 403 | 404 | 409 | 413 | 422))
}

#[derive(Properties, PartialEq)]
pub(super) struct Props {
    pub(super) session_id: String,
    pub(super) lang: UiLang,
}

pub(super) enum Msg {
    Refresh,
    Loaded(Result<Snapshot, String>),
    Select(String),
    Edit(String),
    Submit,
    Sent(Result<Value, String>),
}

pub(super) struct SessionInteraction {
    snapshot: Option<Snapshot>,
    selected: String,
    input: String,
    busy: bool,
    pending: Option<Submission>,
    post_error: Option<String>,
    notice: String,
}

impl SessionInteraction {
    fn read(ctx: &Context<Self>, pending: Option<&Submission>) {
        let path = INTERACTION.replace("{session_id}", &ctx.props().session_id);
        let attempt = pending.map(|item| (item.expected_revision + 1, item.request_id.clone()));
        ctx.link()
            .send_future(async move { Msg::Loaded(read_snapshot(&path, attempt).await) });
    }

    fn apply_snapshot(&mut self, snapshot: Snapshot, lang: UiLang) {
        if let Some(submission) = &self.pending {
            let request_id = &submission.request_id;
            let rejection = self
                .post_error
                .as_deref()
                .filter(|message| definite_rejection(message));
            match reconcile(&snapshot, submission, rejection) {
                Readback::Recorded => {
                    self.notice = format!(
                        "{} {request_id}",
                        lang.text("Recorded request", "已记录请求")
                    );
                    self.pending = None;
                    self.post_error = None;
                    self.input.clear();
                }
                Readback::Changed => {
                    self.notice = lang.text("The session changed. Review the current state before submitting again.", "会话状态已更新，请核对后再提交。").to_owned();
                    self.pending = None;
                    self.post_error = None;
                }
                Readback::Rejected => {
                    self.notice = self.post_error.take().unwrap_or_default();
                    self.pending = None;
                }
                Readback::Unconfirmed => {
                    self.notice = format!(
                        "{} {request_id}",
                        lang.text(
                            "No recorded result yet for request",
                            "尚未查到结果，请求编号"
                        )
                    );
                }
            }
        }
        // While delivery is uncertain only the original event can be retried.
        if self.pending.is_none() && snapshot.input_schema(&self.selected).is_none() {
            self.selected = snapshot
                .allowed_events
                .iter()
                .find(|name| snapshot.input_schema(name).is_some())
                .cloned()
                .unwrap_or_default();
            self.input.clear();
        }
        self.snapshot = Some(snapshot);
    }

    fn editor(&self, ctx: &Context<Self>, snapshot: &Snapshot) -> Html {
        let Some(schema) = snapshot.input_schema(&self.selected) else {
            return Html::default();
        };
        let lang = ctx.props().lang;
        let locked = self.busy || self.pending.is_some();
        let rows = schema["properties"]
            .as_object()
            .map_or(4, |fields| (fields.len() + 2).clamp(4, 14));
        html! {
            <div class="form-stack">
                <label>
                    <span>{lang.text("Available event", "可用事件")}</span>
                    <select disabled={locked} onchange={ctx.link().callback(|event: Event| Msg::Select(event.target_unchecked_into::<HtmlSelectElement>().value()))}>
                        {for snapshot.allowed_events.iter().filter(|name| snapshot.input_schema(name).is_some()).map(|name| html! {
                            <option value={name.clone()} selected={name == &self.selected}>{name}</option>
                        })}
                    </select>
                </label>
                <label>
                    <span>{lang.text("Event input (JSON)", "事件输入（JSON）")}</span>
                    <textarea rows={rows.to_string()} value={self.input.clone()} disabled={locked}
                        oninput={ctx.link().callback(|event: InputEvent| Msg::Edit(event.target_unchecked_into::<HtmlTextAreaElement>().value()))} />
                </label>
                <details><summary>{lang.text("Input schema", "输入结构")}</summary><JsonPreview value={schema.clone()} /></details>
                <button type="button" disabled={self.busy || self.input.trim().is_empty()}
                    onclick={ctx.link().callback(|_| Msg::Submit)}>
                    { if self.pending.is_some() { lang.text("Retry same request", "重试原请求") } else { lang.text("Send event", "提交事件") } }
                </button>
            </div>
        }
    }
}

impl Component for SessionInteraction {
    type Message = Msg;
    type Properties = Props;

    fn create(ctx: &Context<Self>) -> Self {
        Self::read(ctx, None);
        Self {
            snapshot: None,
            selected: String::new(),
            input: String::new(),
            busy: true,
            pending: None,
            post_error: None,
            notice: String::new(),
        }
    }

    fn update(&mut self, ctx: &Context<Self>, msg: Msg) -> bool {
        let lang = ctx.props().lang;
        match msg {
            Msg::Refresh if !self.busy => {
                self.notice.clear();
                self.busy = true;
                Self::read(ctx, self.pending.as_ref());
            }
            Msg::Loaded(Ok(snapshot)) if snapshot.session_id == ctx.props().session_id => {
                self.busy = false;
                self.apply_snapshot(snapshot, lang);
            }
            Msg::Loaded(result) => {
                self.busy = false;
                self.snapshot = None;
                self.notice = result.err().unwrap_or_else(|| {
                    lang.text("Unexpected session in response", "读取结果中的会话不匹配")
                        .to_owned()
                });
            }
            Msg::Select(name) if !self.busy && self.pending.is_none() => {
                self.selected = name;
                self.input.clear();
                self.notice.clear();
            }
            Msg::Edit(text) if !self.busy && self.pending.is_none() => {
                self.input = text;
                self.notice.clear();
            }
            Msg::Submit if !self.busy => {
                let Some(snapshot) = &self.snapshot else {
                    return false;
                };
                if snapshot.input_schema(&self.selected).is_none() {
                    return false;
                }
                if self.pending.is_none() {
                    let input = match serde_json::from_str::<Value>(&self.input) {
                        Ok(value) => value,
                        Err(error) => {
                            self.notice = format!(
                                "{} {error}",
                                lang.text("Invalid JSON.", "JSON 格式无效。")
                            );
                            return true;
                        }
                    };
                    let Some(request_id) = new_request_id() else {
                        self.notice = lang
                            .text("Could not generate a request ID.", "未能生成请求编号。")
                            .to_owned();
                        return true;
                    };
                    self.pending = Some(Submission {
                        event_name: self.selected.clone(),
                        expected_revision: snapshot.revision,
                        request_id,
                        input,
                    });
                }
                let Some(submission) = &self.pending else {
                    return false;
                };
                let path = EVENTS.replace("{session_id}", &ctx.props().session_id);
                let body = submission.body();
                self.post_error = None;
                self.notice.clear();
                self.busy = true;
                ctx.link()
                    .send_future(async move { Msg::Sent(api_post(&path, &body).await) });
            }
            Msg::Sent(result) => {
                self.post_error = result.err();
                Self::read(ctx, self.pending.as_ref());
            }
            _ => return false,
        }
        true
    }

    fn view(&self, ctx: &Context<Self>) -> Html {
        let lang = ctx.props().lang;
        html! {
            <section aria-label={lang.text("Session interaction", "会话交互")}>
                <h3>{lang.text("Session interaction", "会话交互")}</h3>
                if let Some(snapshot) = &self.snapshot {
                    <small>{format!("{} {}", lang.text("Session", "会话"), snapshot.session_id)}</small>
                    if let Some(definition) = &snapshot.definition {
                        <p>{format!("{} {} · {} {} · {} {}", lang.text("Agent version", "智能体版本"), snapshot.agent_version_id.as_deref().unwrap_or("—"),
                            lang.text("State", "状态"), snapshot.state.as_deref().unwrap_or("—"), lang.text("Revision", "修订"), snapshot.revision)}</p>
                        <details><summary>{lang.text("Published definition", "发布定义")}</summary><JsonPreview value={json!(definition)} /></details>
                        { self.editor(ctx, snapshot) }
                        if !snapshot.items.is_empty() {
                            <h4>{lang.text("Context history", "上下文记录")}</h4>
                            {for snapshot.items.iter().rev().map(|item| html! {
                                <details key={item.request_id.clone()}>
                                    <summary>{format!("#{} · {} · {}", item.seq, item.event_name, item.actor_subject)}</summary>
                                    <small>{format!("{} · {} {} · {}", item.context_type, lang.text("revision", "修订"), item.revision, item.request_id)}</small>
                                    <JsonPreview value={item.value.clone()} />
                                </details>
                            })}
                        }
                    } else {
                        <p>{lang.text("This agent version has no interaction definition.", "此智能体版本未定义会话交互。")}</p>
                    }
                }
                <button type="button" class="secondary" disabled={self.busy} onclick={ctx.link().callback(|_| Msg::Refresh)}>{lang.text("Refresh session state", "刷新会话状态")}</button>
                <p role="status">{if self.busy {lang.text("Reading session state…", "正在核对会话状态…")} else {&self.notice}}</p>
            </section>
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn open_session() -> Snapshot {
        serde_json::from_value(json!({
            "session_id": "session-a", "agent_version_id": "version-a", "state": "quoted", "revision": 2,
            "definition": {"states":["quoted","review"], "initial_state":"quoted", "context_types":{"amount":{"type":"number"}},
                "events":{"quote.adjust":{"from":["quoted"],"to":"review","context_type":"amount"}}},
            "allowed_events": ["quote.adjust"], "items": []
        })).unwrap()
    }

    #[test]
    fn retry_reuses_original_message_until_readback_confirms_or_rejects_it() {
        let mut snapshot = open_session();
        let submission = Submission {
            event_name: "quote.adjust".into(),
            request_id: "attempt-a".into(),
            expected_revision: 2,
            input: json!(120),
        };
        let original = submission.body();
        assert_eq!(original["events"][0]["payload"]["expected_revision"], 2);
        assert_eq!(
            reconcile(&snapshot, &submission, None),
            Readback::Unconfirmed
        );
        assert_eq!(submission.body(), original);
        assert!(definite_rejection("409: stale revision"));
        assert!(!definite_rejection("request failed: network error"));
        assert!(!definite_rejection("503: temporarily unavailable"));
        assert_eq!(
            reconcile(&snapshot, &submission, Some("403: write denied")),
            Readback::Rejected
        );
        snapshot.revision = 3;
        assert_eq!(reconcile(&snapshot, &submission, None), Readback::Changed);
        snapshot.items.push(ContextItem {
            request_id: "attempt-a".into(),
            actor_subject: "operator".into(),
            event_name: "quote.adjust".into(),
            context_type: "amount".into(),
            value: json!(120),
            revision: 3,
            seq: 19,
        });
        assert_eq!(reconcile(&snapshot, &submission, None), Readback::Recorded);
    }

    #[test]
    fn editor_uses_only_events_the_session_offers_this_caller() {
        let mut snapshot = open_session();
        assert_eq!(
            snapshot.input_schema("quote.adjust"),
            Some(&json!({"type":"number"}))
        );
        assert!(snapshot.input_schema("undeclared").is_none());
        snapshot.allowed_events.clear();
        assert!(snapshot.input_schema("quote.adjust").is_none());
    }

    #[test]
    fn uncertain_retry_stays_bound_to_the_original_draft_and_revision() {
        let mut panel = SessionInteraction {
            snapshot: None,
            selected: "quote.adjust".into(),
            input: "120".into(),
            busy: false,
            pending: Some(Submission {
                event_name: "quote.adjust".into(),
                request_id: "attempt-a".into(),
                expected_revision: 2,
                input: json!(120),
            }),
            post_error: Some("request failed: disconnected".into()),
            notice: String::new(),
        };
        let mut read_only = open_session();
        read_only.allowed_events.clear();
        panel.apply_snapshot(read_only, UiLang::En);
        assert!(
            panel
                .snapshot
                .as_ref()
                .unwrap()
                .input_schema(&panel.selected)
                .is_none()
        );
        assert_eq!(panel.input, "120");
        panel.apply_snapshot(open_session(), UiLang::En);
        let retry = panel.pending.as_ref().unwrap().body();
        assert_eq!(
            retry["events"][0],
            json!({
                "type": "user.interaction", "payload": {
                    "event_name":"quote.adjust", "request_id":"attempt-a", "expected_revision":2, "input":120
                }
            })
        );
        let mut advanced = open_session();
        advanced.revision = 3;
        panel.apply_snapshot(advanced, UiLang::En);
        assert!(panel.pending.is_none());
        assert_eq!(panel.input, "120");
    }
}
