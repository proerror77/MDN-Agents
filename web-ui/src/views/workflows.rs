use crate::api::{
    EvalComparisonMatrix, EvalDatasetInfo, EvalEvolvePolicyRevisionDraftResponse,
    EvalEvolveProposalInfo, EvalEvolveReleaseRequestResponse, EvalRunInfo,
    FoundryBundleEvaluationReceiptInfo, FoundryTraceCorrelationReceiptInfo, RuntimeAdapterInfo,
    WorkflowDefinition, WorkflowRun, WorkflowRunDelegationReadback, api_post,
    build_foundry_bundle_evaluation_body, build_foundry_trace_correlation_body,
    create_workflow_task_body,
};
use crate::components::{ApprovalRows, FlowMeter, JsonPreview, KeyMetrics, Panel, Rows};
use crate::state::{ConsoleData, UiLang};
use crate::{board_column, is_active_status, label_or, short_id, status_tone};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use wasm_bindgen_futures::spawn_local;
use web_sys::{HtmlInputElement, HtmlSelectElement, HtmlTextAreaElement};
use yew::prelude::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RunsTasksTab {
    Runs,
    Board,
    Templates,
    Approvals,
    Evolve,
}

#[derive(Properties, Clone, PartialEq)]
pub(crate) struct WorkflowsProps {
    pub(crate) data: ConsoleData,
    pub(crate) lang: UiLang,
    pub(crate) on_approve_approval: Callback<String>,
    pub(crate) on_reject_approval: Callback<String>,
}

impl RunsTasksTab {
    const ALL: [RunsTasksTab; 5] = [
        RunsTasksTab::Runs,
        RunsTasksTab::Board,
        RunsTasksTab::Templates,
        RunsTasksTab::Approvals,
        RunsTasksTab::Evolve,
    ];

    fn label(self, lang: UiLang) -> &'static str {
        match lang {
            UiLang::En => match self {
                RunsTasksTab::Runs => "Runs",
                RunsTasksTab::Board => "Task Board",
                RunsTasksTab::Templates => "Templates",
                RunsTasksTab::Approvals => "Approvals",
                RunsTasksTab::Evolve => "Eval & Evolve",
            },
            UiLang::Zh => match self {
                RunsTasksTab::Runs => "运行记录",
                RunsTasksTab::Board => "任务板",
                RunsTasksTab::Templates => "流程模板",
                RunsTasksTab::Approvals => "审批",
                RunsTasksTab::Evolve => "评测与演进",
            },
        }
    }
}

fn board_column_label(lang: UiLang, column: &str) -> &'static str {
    match lang {
        UiLang::En => match column {
            "ready" => "Ready",
            "running" => "Running",
            "review" => "Review",
            "blocked" => "Blocked",
            "backlog" => "Backlog",
            "done" => "Done",
            _ => "Other",
        },
        UiLang::Zh => match column {
            "ready" => "待开始",
            "running" => "运行中",
            "review" => "复核",
            "blocked" => "阻塞",
            "backlog" => "待排期",
            "done" => "完成",
            _ => "其他",
        },
    }
}

#[component]
pub(crate) fn WorkflowsView(props: &WorkflowsProps) -> Html {
    let active_tab = use_state(|| RunsTasksTab::Runs);
    let lang = props.lang;
    html! {
        <div class="runs-tasks-workbench">
            <section class="page-purpose">
                <p class="eyebrow">{ lang.text("Runs & Tasks / 运行与任务", "运行与任务 / Runs & Tasks") }</p>
                <h2>{ lang.text(
                    "Submit a task, follow progress, and review the result.",
                    "提交任务、查看进展，并获取结果。"
                ) }</h2>
                <p>{ lang.text(
                    "Choose a published capability. Actions needing your approval appear with the task.",
                    "选择已发布的能力，需要你确认的动作会随任务一起显示。"
                ) }</p>
            </section>

            <RunsTasksSummary
                data={props.data.clone()}
                lang={lang}
            />

            <nav class="subnav-tabs" aria-label="Runs and tasks sections">
                { for RunsTasksTab::ALL.into_iter().map(|tab| {
                    let active_tab = active_tab.clone();
                    let is_active = *active_tab == tab;
                    html! {
                        <button
                            class={classes!("subnav-tab", is_active.then_some("active"))}
                            onclick={Callback::from(move |_| active_tab.set(tab))}
                        >
                            { tab.label(lang) }
                        </button>
                    }
                }) }
            </nav>

            {
                match *active_tab {
                    RunsTasksTab::Runs => html! {
                        <RunsPanel
                            data={props.data.clone()}
                            lang={lang}
                            on_approve_approval={props.on_approve_approval.clone()}
                            on_reject_approval={props.on_reject_approval.clone()}
                        />
                    },
                    RunsTasksTab::Board => html! {
                        <TaskBoardPanel
                            data={props.data.clone()}
                            lang={lang}
                        />
                    },
                    RunsTasksTab::Templates => html! {
                        <WorkflowTemplatesPanel
                            data={props.data.clone()}
                            lang={lang}
                        />
                    },
                    RunsTasksTab::Approvals => html! {
                        <ApprovalsPanel
                            data={props.data.clone()}
                            lang={lang}
                            on_approve_approval={props.on_approve_approval.clone()}
                            on_reject_approval={props.on_reject_approval.clone()}
                        />
                    },
                    RunsTasksTab::Evolve => html! {
                        <EvalEvolvePanel
                            data={props.data.clone()}
                            lang={lang}
                        />
                    },
                }
            }
        </div>
    }
}

#[derive(Properties, Clone, PartialEq)]
struct RunsTasksDataProps {
    data: ConsoleData,
    lang: UiLang,
}

#[component]
fn RunsTasksSummary(props: &RunsTasksDataProps) -> Html {
    let data = &props.data;
    let active_runs = data
        .workflow_runs
        .data
        .iter()
        .filter(|run| is_active_status(&run.status))
        .count();
    let failed_runs = data
        .workflow_runs
        .data
        .iter()
        .filter(|run| status_tone(&run.status) == "bad")
        .count();
    let blocked_tasks = data
        .task_board
        .data
        .items
        .iter()
        .filter(|item| board_column(&item.status) == "blocked")
        .count();
    let pending_approvals = data
        .approvals
        .data
        .iter()
        .filter(|approval| approval.status == "pending" || approval.status == "requires_action")
        .count();

    html! {
        <section class="runs-summary">
            <FlowMeter label={props.lang.text("Runs", "运行")} value={data.workflow_runs.data.len()} max={data.workflow_runs.data.len().max(1)} tone="neutral" />
            <FlowMeter label={props.lang.text("Active", "运行中")} value={active_runs} max={data.workflow_runs.data.len().max(1)} tone="info" />
            <FlowMeter label={props.lang.text("Failed", "失败")} value={failed_runs} max={data.workflow_runs.data.len().max(1)} tone={if failed_runs > 0 { "bad" } else { "good" }} />
            <FlowMeter label={props.lang.text("Blocked tasks", "阻塞任务")} value={blocked_tasks} max={data.task_board.data.items.len().max(1)} tone={if blocked_tasks > 0 { "warn" } else { "good" }} />
            <FlowMeter label={props.lang.text("Approvals", "审批")} value={pending_approvals} max={data.approvals.data.len().max(1)} tone={if pending_approvals > 0 { "warn" } else { "good" }} />
        </section>
    }
}

fn normalize_rfc3339_utc_key(ts: &str) -> String {
    let trimmed = ts.trim();
    let base = trimmed
        .strip_suffix('Z')
        .or_else(|| trimmed.strip_suffix('z'))
        .or_else(|| trimmed.strip_suffix("+00:00"))
        .or_else(|| trimmed.strip_suffix("-00:00"));
    let Some(base) = base else {
        return trimmed.to_string();
    };
    let (prefix, frac) = match base.split_once('.') {
        Some((prefix, frac)) => (prefix, frac),
        None => (base, ""),
    };
    if !frac.bytes().all(|byte| byte.is_ascii_digit()) {
        return trimmed.to_string();
    }
    let mut padded = frac.chars().take(9).collect::<String>();
    while padded.len() < 9 {
        padded.push('0');
    }
    format!("{prefix}.{padded}Z")
}

fn is_timestamp_at_least(candidate: &str, baseline: &str) -> bool {
    if baseline.trim().is_empty() {
        return true;
    }
    if candidate.trim().is_empty() {
        return false;
    }
    normalize_rfc3339_utc_key(candidate) >= normalize_rfc3339_utc_key(baseline)
}

#[component]
fn RunsPanel(props: &WorkflowsProps) -> Html {
    let selected = use_state(|| None::<WorkflowRun>);
    let selected_id = use_mut_ref(|| None::<String>);
    let on_created = {
        let selected = selected.clone();
        let selected_id = selected_id.clone();
        Callback::from(move |run: WorkflowRun| {
            *selected_id.borrow_mut() = Some(run.id.clone());
            selected.set(Some(run));
        })
    };
    let on_updated = {
        let selected = selected.clone();
        let selected_id = selected_id.clone();
        Callback::from(move |run: WorkflowRun| {
            if selected_id.borrow().as_deref() == Some(run.id.as_str()) {
                selected.set(Some(run));
            }
        })
    };
    let current = selected.as_ref().map(|selected| {
        props
            .data
            .workflow_runs
            .data
            .iter()
            .find(|run| run.id == selected.id)
            .filter(|polled| is_timestamp_at_least(&polled.updated_at, &selected.updated_at))
            .unwrap_or(selected)
            .clone()
    });
    html! {
        <div class="page-stack">
            <TaskLauncher data={props.data.clone()} lang={props.lang} on_created={on_created} />
            <Panel title={props.lang.text("Tasks", "任务")}>
                if let Some(error) = &props.data.workflow_runs.error {
                    <p role="alert">{ error }</p>
                }
                <div class="task-history">
                    { for props.data.workflow_runs.data.iter().take(12).map(|run| {
                        let title = props.data.sessions.data.iter().find(|session| session.id == run.primary_session_id)
                            .map(|session| session.title.as_str()).filter(|title| !title.is_empty())
                            .unwrap_or_else(|| label_or(&run.title, props.lang.text("Task", "任务")));
                        let status_text = match (
                            run.runtime_adapter.as_deref(),
                            run.delegation_status.as_deref(),
                        ) {
                            (Some(adapter), Some(delegation_status))
                                if delegation_status != run.status =>
                            {
                                format!(
                                    "{} · {} ({})",
                                    adapter,
                                    task_status_label(&run.status, props.lang),
                                    task_status_label(delegation_status, props.lang),
                                )
                            }
                            (Some(adapter), _) => format!(
                                "{} · {}",
                                adapter,
                                task_status_label(&run.status, props.lang),
                            ),
                            _ => task_status_label(&run.status, props.lang).to_string(),
                        };
                        let selected = selected.clone();
                        let selected_id = selected_id.clone();
                        let value = run.clone();
                        html! { <button class="secondary task-history-item" onclick={Callback::from(move |_| {
                            *selected_id.borrow_mut() = Some(value.id.clone());
                            selected.set(Some(value.clone()));
                        })}>
                            <strong>{ title }</strong><span>{ status_text }</span>
                        </button> }
                    }) }
                </div>
                if props.data.workflow_runs.data.is_empty() { <p>{ props.lang.text("No tasks yet.", "还没有任务。") }</p> }
            </Panel>
            if let Some(run) = current {
                <TaskResult key={run.id.clone()} run={run.clone()} data={props.data.clone()} lang={props.lang}
                    on_updated={on_updated.clone()}
                    on_approve_approval={props.on_approve_approval.clone()} on_reject_approval={props.on_reject_approval.clone()} />
            }
            <details>
                <summary>{ props.lang.text("Execution details", "执行详情") }</summary>
                <div class="page-grid">
                    <Panel title={props.lang.text("Run Graph", "运行图")}>
                        <WorkflowGraph runs={props.data.workflow_runs.data.clone()} definitions={props.data.workflow_definitions.data.clone()} lang={props.lang} />
                    </Panel>
                    <RuntimeAdaptersPanel
                        adapters={props.data.runtime_adapters.data.clone()}
                        error={props.data.runtime_adapters.error.clone()}
                        lang={props.lang}
                    />
                    <Panel title={props.lang.text("Scheduler", "调度器")}><JsonPreview value={props.data.scheduler_summary.data.clone()} /></Panel>
                    <Panel title={props.lang.text("Evidence Endpoints", "证据入口")}>
                        <KeyMetrics values={vec![
                            (props.lang.text("Run steps", "运行步骤").to_string(), "/api/workflow-runs/{id}/steps".to_string()),
                            (props.lang.text("Delegation readback", "委派回读").to_string(), "/api/workflow-runs/{id}/delegation".to_string()),
                            (props.lang.text("Cancel run", "取消运行").to_string(), "/api/workflow-runs/{id}/cancel".to_string()),
                            (props.lang.text("Runtime adapters", "执行适配器").to_string(), "/api/runtime-adapters".to_string()),
                            (props.lang.text("Transitions", "状态转换").to_string(), "/api/workflow-runs/{id}/transitions".to_string()),
                            (props.lang.text("Task grants", "任务授权").to_string(), "/api/workflow-runs/{id}/task-grants".to_string()),
                        ]} />
                    </Panel>
                </div>
            </details>
        </div>
    }
}

#[derive(Properties, Clone, PartialEq)]
struct TaskLauncherProps {
    data: ConsoleData,
    lang: UiLang,
    on_created: Callback<WorkflowRun>,
}

#[component]
fn TaskLauncher(props: &TaskLauncherProps) -> Html {
    let definition_id = use_state(String::new);
    let environment_id = use_state(String::new);
    let objective = use_state(String::new);
    let submitting = use_state(|| false);
    let request_pending = use_mut_ref(|| false);
    let feedback = use_state(String::new);
    let lang = props.lang;
    let definitions: Vec<_> = props
        .data
        .workflow_definitions
        .data
        .iter()
        .filter(|definition| definition.release_state == "released")
        .collect();
    let selected = definitions
        .iter()
        .find(|definition| definition.id == *definition_id)
        .copied();
    let on_definition = {
        let definition_id = definition_id.clone();
        let environment_id = environment_id.clone();
        Callback::from(move |event: Event| {
            definition_id.set(event.target_unchecked_into::<HtmlSelectElement>().value());
            environment_id.set(String::new());
        })
    };
    let on_environment = {
        let environment_id = environment_id.clone();
        Callback::from(move |event: Event| {
            environment_id.set(event.target_unchecked_into::<HtmlSelectElement>().value())
        })
    };
    let on_objective = {
        let objective = objective.clone();
        Callback::from(move |event: InputEvent| {
            objective.set(event.target_unchecked_into::<HtmlTextAreaElement>().value())
        })
    };
    let submit = {
        let selected = selected.cloned();
        let request_pending = request_pending.clone();
        let environment_id = environment_id.clone();
        let objective = objective.clone();
        let submitting = submitting.clone();
        let feedback = feedback.clone();
        let on_created = props.on_created.clone();
        Callback::from(move |event: SubmitEvent| {
            event.prevent_default();
            if *request_pending.borrow() {
                return;
            }
            let Some(definition) = &selected else {
                return;
            };
            let env_id = if environment_id.is_empty() {
                None
            } else {
                Some(environment_id.as_str())
            };
            let body = match create_workflow_task_body(&definition.id, env_id, &objective) {
                Ok(body) => body,
                Err(error) => {
                    feedback.set(error);
                    return;
                }
            };
            *request_pending.borrow_mut() = true;
            submitting.set(true);
            feedback.set(lang.text("Submitting task…", "正在提交任务…").to_string());
            let (submitting, feedback, on_created) =
                (submitting.clone(), feedback.clone(), on_created.clone());
            let request_pending = request_pending.clone();
            spawn_local(async move {
                match api_post::<WorkflowRun, _>("/api/workflow-runs", &body).await {
                    Ok(run) => {
                        feedback.set(
                            lang.text(
                                "Task accepted. Follow its progress below.",
                                "任务已受理，请在下方查看进展。",
                            )
                            .to_string(),
                        );
                        on_created.emit(run);
                    }
                    Err(error) => feedback.set(format!(
                        "{} {error}",
                        lang.text(
                            "Submission was not confirmed; check task history before retrying.",
                            "未确认提交成功，请先检查任务记录再重试。"
                        )
                    )),
                }
                *request_pending.borrow_mut() = false;
                submitting.set(false);
            });
        })
    };
    html! {
        <Panel title={lang.text("New task", "新任务")}>
            <form class="form-stack" onsubmit={submit}>
                <label for="task-capability">{ lang.text("Published capability", "已发布能力") }</label>
                <select id="task-capability" value={(*definition_id).clone()} onchange={on_definition} disabled={*submitting} required={true}>
                    <option value="" selected={definition_id.is_empty()}>{ lang.text("Choose a capability", "选择要使用的能力") }</option>
                    { for definitions.iter().map(|definition| html! { <option value={definition.id.clone()} selected={definition.id == *definition_id}>{ &definition.name }</option> }) }
                </select>
                if let Some(error) = &props.data.workflow_definitions.error { <p role="alert">{ error }</p> }
                if definitions.is_empty() { <p>{ lang.text("No published capability is available. Publish an installed workflow before starting a task.", "还没有可用的已发布能力，请先发布已安装的业务流程。") }</p> }
                if selected.is_some_and(|definition| definition.default_environment_id.is_none()) {
                    <label for="task-environment">{ lang.text("Execution environment", "执行环境") }</label>
                    <select id="task-environment" value={(*environment_id).clone()} onchange={on_environment} disabled={*submitting}>
                        <option value="" selected={environment_id.is_empty()}>{ lang.text("Use configured default", "使用已配置的默认环境") }</option>
                        { for props.data.environments.data.iter().filter(|environment| environment.is_runnable_for_release(props.data.agent_release_environment())).map(|environment| html! {
                            <option value={environment.id.clone()} selected={environment.id == *environment_id}>{ &environment.name }</option>
                        }) }
                    </select>
                }
                <label for="task-objective">{ lang.text("What needs to be done?", "需要完成什么？") }</label>
                <textarea id="task-objective" rows="3" value={(*objective).clone()} oninput={on_objective} disabled={*submitting} required={true}
                    placeholder={lang.text("Describe the result you need and provide the relevant details.", "描述希望得到的结果，并提供相关信息。")}/>
                <div><button type="submit" disabled={*submitting || selected.is_none() || objective.trim().is_empty()}>{ lang.text("Submit task", "提交任务") }</button></div>
                <p role="status" aria-live="polite">{ &*feedback }</p>
            </form>
        </Panel>
    }
}

#[derive(Properties, Clone, PartialEq)]
struct TaskResultProps {
    run: WorkflowRun,
    data: ConsoleData,
    lang: UiLang,
    on_updated: Callback<WorkflowRun>,
    on_approve_approval: Callback<String>,
    on_reject_approval: Callback<String>,
}

fn task_status_label(status: &str, lang: UiLang) -> &str {
    match status {
        "queued" | "initializing" | "scheduled" | "submitted" => lang.text("Queued", "等待执行"),
        "running" => lang.text("In progress", "执行中"),
        "waiting_approval" => lang.text("Waiting for approval", "等待审批"),
        "resumable" => lang.text("Resumable", "可继续执行"),
        "cancel_requested" => lang.text("Cancel requested", "正在取消"),
        "requires_action" => lang.text("Waiting to continue", "等待继续"),
        "outcome_unknown" => lang.text("Outcome unknown", "结果未知"),
        "completed" => lang.text("Completed", "已完成"),
        "failed" => lang.text("Failed", "执行失败"),
        "canceled" | "cancelled" => lang.text("Cancelled", "已取消"),
        "skipped" => lang.text("Skipped", "已跳过"),
        _ => status,
    }
}

fn is_admin_auth_error(error: Option<&str>) -> bool {
    error.is_some_and(|message| {
        let trimmed = message.trim_start();
        trimmed.starts_with("401:") || trimmed.starts_with("403:")
    })
}

fn resolve_selected_option(selected: &str, options: &[String]) -> String {
    if !selected.is_empty() && options.iter().any(|item| item == selected) {
        selected.to_string()
    } else {
        options.first().cloned().unwrap_or_default()
    }
}

fn resolve_preferred_option(
    selected: &str,
    preferred: &str,
    fallback_index: usize,
    options: &[String],
) -> String {
    if !selected.is_empty() && options.iter().any(|item| item == selected) {
        selected.to_string()
    } else if !preferred.is_empty() && options.iter().any(|item| item == preferred) {
        preferred.to_string()
    } else {
        options
            .get(fallback_index)
            .or_else(|| options.first())
            .cloned()
            .unwrap_or_default()
    }
}

fn proposal_can_verify(status: &str) -> bool {
    matches!(status, "draft" | "rejected_by_gate")
}

fn proposal_can_reject(proposal: &EvalEvolveProposalInfo) -> bool {
    proposal.status != "rejected" && proposal.release_request_id.is_none()
}

fn proposal_has_policy_tightening_changes(proposed_changes: &Value) -> bool {
    proposed_changes.as_array().is_some_and(|items| {
        items.iter().any(|item| {
            let kind = item.get("kind").and_then(Value::as_str);
            matches!(
                kind,
                Some("tighten_approval_policy" | "enforce_forbidden_tool_policy")
            ) && item
                .get("tools")
                .and_then(Value::as_array)
                .is_some_and(|tools| {
                    tools
                        .iter()
                        .filter_map(Value::as_str)
                        .any(|tool| !tool.trim().is_empty())
                })
        })
    })
}

fn proposal_can_draft_policy_revision(proposal: &EvalEvolveProposalInfo) -> bool {
    proposal.status != "rejected"
        && proposal.policy_revision_id.is_none()
        && proposal_has_policy_tightening_changes(&proposal.proposed_changes)
}

fn proposal_can_publish_foundry_bundle_eval(proposal: &EvalEvolveProposalInfo) -> bool {
    matches!(proposal.status.as_str(), "verified" | "rejected_by_gate")
        && proposal.candidate_eval_run_id.is_some()
}

fn proposal_can_request_release(
    proposal: &EvalEvolveProposalInfo,
    eval_runs: &[EvalRunInfo],
) -> bool {
    if proposal.status != "verified"
        || proposal.release_request_id.is_some()
        || proposal
            .verification_report
            .get("verified")
            .and_then(Value::as_bool)
            != Some(true)
    {
        return false;
    }
    let Some(candidate_id) = proposal.candidate_eval_run_id.as_deref() else {
        return false;
    };
    if let Some(candidate) = eval_runs.iter().find(|run| run.id == candidate_id) {
        candidate.status == "completed"
    } else {
        proposal
            .verification_report
            .get("candidate_score")
            .and_then(Value::as_f64)
            .is_some_and(|score| score >= 1.0)
    }
}

fn merge_evolve_proposals(
    polled: &[EvalEvolveProposalInfo],
    local: &BTreeMap<String, EvalEvolveProposalInfo>,
) -> Vec<EvalEvolveProposalInfo> {
    let mut merged = Vec::with_capacity(polled.len() + local.len());
    let mut seen = std::collections::BTreeSet::new();
    for item in polled {
        seen.insert(item.id.clone());
        if let Some(updated) = local.get(&item.id)
            && !is_timestamp_at_least(&item.updated_at, &updated.updated_at)
        {
            merged.push(updated.clone());
        } else {
            merged.push(item.clone());
        }
    }
    let mut local_only: Vec<&EvalEvolveProposalInfo> = local
        .values()
        .filter(|item| !seen.contains(&item.id))
        .collect();
    local_only.sort_by(|left, right| {
        right
            .updated_at
            .cmp(&left.updated_at)
            .then_with(|| right.id.cmp(&left.id))
    });
    for item in local_only.into_iter().rev() {
        merged.insert(0, item.clone());
    }
    merged
}

fn format_proposal_governance_links(proposal: &EvalEvolveProposalInfo) -> String {
    let mut parts = Vec::new();
    if let Some(policy_rev_id) = proposal.policy_revision_id.as_deref() {
        parts.push(format!("policy_rev:{}", short_id(policy_rev_id)));
    }
    if let Some(release_req_id) = proposal.release_request_id.as_deref() {
        parts.push(format!("release_req:{}", short_id(release_req_id)));
    }
    parts.join(" · ")
}

fn eligible_candidate_runs<'a>(
    runs: &'a [EvalRunInfo],
    proposal: &EvalEvolveProposalInfo,
) -> Vec<&'a EvalRunInfo> {
    let baseline_created_at = runs
        .iter()
        .find(|run| run.id == proposal.baseline_eval_run_id)
        .map(|run| run.created_at.as_str())
        .unwrap_or("");
    runs.iter()
        .filter(|run| {
            run.dataset_id == proposal.dataset_id
                && run.agent_id == proposal.agent_id
                && run.id != proposal.baseline_eval_run_id
                && is_timestamp_at_least(&run.created_at, baseline_created_at)
        })
        .take(12)
        .collect()
}

#[derive(Properties, Clone, PartialEq)]
struct TaskEvalCaptureControlProps {
    workflow_run_id: String,
    lang: UiLang,
}

#[component]
fn TaskEvalCaptureControl(props: &TaskEvalCaptureControlProps) -> Html {
    let lang = props.lang;
    let polling_enabled = use_state(|| true);
    let eval_datasets =
        crate::use_polling::<Vec<EvalDatasetInfo>>("/api/eval/datasets", 10_000, *polling_enabled);
    let admin_denied = is_admin_auth_error(eval_datasets.error.as_deref());
    {
        let polling_enabled = polling_enabled.clone();
        use_effect_with(
            (admin_denied, eval_datasets.updated_at_ms.to_bits()),
            move |(denied, _)| {
                if *denied {
                    polling_enabled.set(false);
                }
                || ()
            },
        );
    }

    let capture_dataset_id = use_state(String::new);
    let capturing = use_state(|| false);
    let capture_pending = use_mut_ref(|| false);
    let capture_feedback = use_state(String::new);
    {
        let capture_feedback = capture_feedback.clone();
        use_effect_with(props.workflow_run_id.clone(), move |_| {
            capture_feedback.set(String::new());
            || ()
        });
    }

    let dataset_options: Vec<String> = eval_datasets
        .data
        .iter()
        .map(|item| item.id.clone())
        .collect();
    let effective_capture_dataset = resolve_selected_option(&capture_dataset_id, &dataset_options);

    let on_capture_dataset = {
        let capture_dataset_id = capture_dataset_id.clone();
        Callback::from(move |event: Event| {
            capture_dataset_id.set(event.target_unchecked_into::<HtmlSelectElement>().value());
        })
    };
    let on_capture_eval = {
        let run_id = props.workflow_run_id.clone();
        let dataset_id = effective_capture_dataset.clone();
        let capturing = capturing.clone();
        let capture_pending = capture_pending.clone();
        let capture_feedback = capture_feedback.clone();
        Callback::from(move |_| {
            if *capture_pending.borrow() || dataset_id.trim().is_empty() {
                return;
            }
            *capture_pending.borrow_mut() = true;
            capturing.set(true);
            capture_feedback.set(
                lang.text("Capturing sanitized trajectory…", "正在采集脱敏运行轨迹…")
                    .to_string(),
            );
            let path = "/api/eval/datasets/{id}/cases/from-workflow-run"
                .replace("{id}", dataset_id.trim());
            let body = json!({
                "workflow_run_id": run_id,
            });
            let capturing = capturing.clone();
            let capture_pending = capture_pending.clone();
            let capture_feedback = capture_feedback.clone();
            spawn_local(async move {
                match api_post::<Value, _>(&path, &body).await {
                    Ok(case) => {
                        let case_id = case["id"].as_str().unwrap_or("saved");
                        capture_feedback.set(format!(
                            "{} {}",
                            lang.text("Trajectory captured as eval case:", "已沉淀为评测用例："),
                            short_id(case_id)
                        ));
                    }
                    Err(error) => capture_feedback.set(format!(
                        "{} {error}",
                        lang.text("Capture was not confirmed:", "未确认轨迹采集成功：")
                    )),
                }
                *capture_pending.borrow_mut() = false;
                capturing.set(false);
            });
        })
    };

    if admin_denied {
        let retry = {
            let polling_enabled = polling_enabled.clone();
            Callback::from(move |_| polling_enabled.set(true))
        };
        return html! {
            <div class="row-actions">
                <p role="status">
                    { lang.text(
                        "Admin permission is required to capture workflow trajectories into Eval datasets.",
                        "将运行轨迹沉淀为评测数据集用例需要管理员（Admin）权限。",
                    ) }
                </p>
                <button class="secondary" onclick={retry}>
                    { lang.text("Retry", "重试") }
                </button>
            </div>
        };
    }

    html! {
        <div class="row-actions">
            if let Some(error) = eval_datasets.error.as_ref() {
                <p role="alert">{ error }</p>
            }
            <select
                aria-label={lang.text("Eval dataset", "评测数据集")}
                value={effective_capture_dataset.clone()}
                onchange={on_capture_dataset}
                disabled={*capturing || dataset_options.is_empty()}
            >
                if dataset_options.is_empty() {
                    <option value="">{ lang.text("No eval datasets available", "暂无评测数据集") }</option>
                } else {
                    { for eval_datasets.data.iter().map(|dataset| html! {
                        <option
                            key={dataset.id.clone()}
                            value={dataset.id.clone()}
                            selected={dataset.id == effective_capture_dataset}
                        >
                            { label_or(&dataset.name, &dataset.id) }
                        </option>
                    }) }
                }
            </select>
            <button
                class="secondary"
                disabled={*capturing || effective_capture_dataset.is_empty()}
                onclick={on_capture_eval}
            >
                { if *capturing {
                    lang.text("Capturing…", "采集中…")
                } else {
                    lang.text("Capture to Eval", "沉淀为评测用例")
                } }
            </button>
            if !capture_feedback.is_empty() {
                <p role="status" aria-live="polite">{ &*capture_feedback }</p>
            }
        </div>
    }
}

#[component]
fn TaskResult(props: &TaskResultProps) -> Html {
    let steps = crate::use_polling_dynamic::<Vec<Value>>(
        "/api/workflow-runs/{id}/steps".replace("{id}", &props.run.id),
        1_800,
        true,
    );
    let delegation = crate::use_polling_dynamic::<WorkflowRunDelegationReadback>(
        "/api/workflow-runs/{id}/delegation".replace("{id}", &props.run.id),
        1_800,
        true,
    );
    let cancelling = use_state(|| false);
    let cancel_pending = use_mut_ref(|| false);
    let cancel_feedback = use_state(String::new);
    let capture_open = use_state(|| false);
    let toggle_capture = {
        let capture_open = capture_open.clone();
        Callback::from(move |_| capture_open.set(!*capture_open))
    };

    let run_terminal_or_cancelling = matches!(
        props.run.status.as_str(),
        "completed" | "failed" | "canceled" | "cancelled" | "skipped"
    ) || matches!(
        props.run.delegation_status.as_deref(),
        Some("cancel_requested" | "cancelled")
    );
    let delegation_loaded = delegation.data.workflow_run_id == props.run.id;
    let can_cancel =
        !run_terminal_or_cancelling && delegation_loaded && delegation.data.summary.cancel_allowed;

    let on_cancel = {
        let run_id = props.run.id.clone();
        let lang = props.lang;
        let cancelling = cancelling.clone();
        let cancel_pending = cancel_pending.clone();
        let cancel_feedback = cancel_feedback.clone();
        let on_updated = props.on_updated.clone();
        Callback::from(move |_| {
            if *cancel_pending.borrow() {
                return;
            }
            *cancel_pending.borrow_mut() = true;
            cancelling.set(true);
            cancel_feedback.set(
                lang.text("Requesting cancellation…", "正在请求取消…")
                    .to_string(),
            );
            let path = "/api/workflow-runs/{id}/cancel".replace("{id}", &run_id);
            let cancelling = cancelling.clone();
            let cancel_pending = cancel_pending.clone();
            let cancel_feedback = cancel_feedback.clone();
            let on_updated = on_updated.clone();
            spawn_local(async move {
                let body = json!({
                    "reason": "Cancelled by operator from Agent Manager"
                });
                match api_post::<WorkflowRun, _>(&path, &body).await {
                    Ok(updated) => {
                        if updated.delegation_status.as_deref() == Some("cancel_requested") {
                            cancel_feedback.set(
                                lang.text(
                                    "Cancellation requested; waiting for the active delegated step to stop.",
                                    "已提交取消请求，正在等待活动委派步骤安全停止。",
                                )
                                .to_string(),
                            );
                        } else {
                            cancel_feedback.set(
                                lang.text(
                                    "Cancellation confirmed by API.",
                                    "API 已确认任务已取消。",
                                )
                                .to_string(),
                            );
                        }
                        on_updated.emit(updated);
                    }
                    Err(error) => cancel_feedback.set(format!(
                        "{} {error}",
                        lang.text("Cancellation was not confirmed:", "未确认取消成功：")
                    )),
                }
                *cancel_pending.borrow_mut() = false;
                cancelling.set(false);
            });
        })
    };

    let session_ids: std::collections::BTreeSet<_> = steps
        .data
        .iter()
        .filter_map(|step| step["session_id"].as_str())
        .chain(std::iter::once(props.run.primary_session_id.as_str()))
        .collect();
    let approvals = props
        .data
        .approvals
        .data
        .iter()
        .filter(|approval| {
            if matches!(
                props.run.status.as_str(),
                "completed" | "failed" | "canceled" | "cancelled" | "skipped"
            ) && approval.status == "pending"
            {
                return false;
            }
            approval
                .session_id
                .as_deref()
                .is_some_and(|id| session_ids.contains(id))
        })
        .cloned()
        .collect::<Vec<_>>();

    let show_delegation = delegation_loaded
        && (delegation.data.execution_strategy == "delegated_runtime"
            || !delegation.data.bridge_tokens.is_empty()
            || !delegation.data.delegated_actions.is_empty());

    let bridge_token_rows: Vec<(String, String, String)> = delegation
        .data
        .bridge_tokens
        .iter()
        .map(|token| {
            let status = if token.revoked_at.is_some() {
                "revoked"
            } else if token.active {
                "active"
            } else {
                "expired"
            };
            let title = format!(
                "{} · {} · {}",
                token.adapter_name,
                token.allowed_surface,
                short_id(&token.id)
            );
            let mut details = vec![format!("worker:{}", token.worker_id)];
            if let Some(parent_id) = token.parent_bridge_token_id.as_deref() {
                details.push(format!("parent:{}", short_id(parent_id)));
            }
            if let Some(reason) = token.revoked_reason.as_deref() {
                details.push(format!("reason:{reason}"));
            }
            (status.to_string(), title, details.join(" · "))
        })
        .collect();

    let delegated_action_rows: Vec<(String, String, String)> = delegation
        .data
        .delegated_actions
        .iter()
        .map(|action| {
            let title = format!(
                "{} ({}) · {}",
                action.tool_name,
                action.action_kind,
                short_id(&action.id)
            );
            let mut details = vec![
                format!("key:{}", action.idempotency_key),
                format!("step:{}", short_id(&action.workflow_step_run_id)),
            ];
            if let Some(approval_id) = action.approval_id.as_deref() {
                details.push(format!("approval:{}", short_id(approval_id)));
            }
            if let Some(tool_call_id) = action.tool_call_id.as_deref() {
                details.push(format!("tool_call:{}", short_id(tool_call_id)));
            }
            (action.status.clone(), title, details.join(" · "))
        })
        .collect();

    html! {
        <Panel title={props.lang.text("Task progress and result", "任务进展与结果")}>
            <div class="row-actions">
                <p>
                    <strong>{ task_status_label(&props.run.status, props.lang) }</strong>
                    if let Some(adapter) = props.run.runtime_adapter.as_deref() {
                        { format!(" · {adapter}") }
                    }
                    if let Some(delegation_status) = props.run.delegation_status.as_deref() {
                        if delegation_status != props.run.status {
                            { format!(" · {}", task_status_label(delegation_status, props.lang)) }
                        }
                    }
                    { format!(" · {}", short_id(&props.run.id)) }
                </p>
                if can_cancel {
                    <button
                        class="action-danger"
                        disabled={*cancelling}
                        onclick={on_cancel}
                    >
                        { if *cancelling {
                            props.lang.text("Cancelling…", "正在取消…")
                        } else {
                            props.lang.text("Cancel run", "取消运行")
                        } }
                    </button>
                }
                <button class="secondary" onclick={toggle_capture}>
                    { if *capture_open {
                        props.lang.text("Hide Eval Capture", "收起评测采集")
                    } else {
                        props.lang.text("Capture to Eval (Admin)", "沉淀为评测用例（管理员）")
                    } }
                </button>
            </div>
            if *capture_open {
                <TaskEvalCaptureControl
                    workflow_run_id={props.run.id.clone()}
                    lang={props.lang}
                />
            }
            if !cancel_feedback.is_empty() {
                <p role="status" aria-live="polite">{ &*cancel_feedback }</p>
            }
            if let Some(error) = steps.error.as_ref().or(delegation.error.as_ref()) {
                <p role="alert">{ error }</p>
            }
            if show_delegation {
                <div class="page-stack">
                    <KeyMetrics values={vec![
                        (
                            props.lang.text("Runtime adapter", "执行适配器").to_string(),
                            delegation.data.runtime_adapter.clone().unwrap_or_else(|| "native".to_string()),
                        ),
                        (
                            props.lang.text("Delegation status", "委派状态").to_string(),
                            delegation
                                .data
                                .delegation_status
                                .as_deref()
                                .map(|value| task_status_label(value, props.lang).to_string())
                                .unwrap_or_else(|| "none".to_string()),
                        ),
                        (
                            props.lang.text("External run ref", "外部运行句柄").to_string(),
                            delegation.data.external_run_ref.clone().unwrap_or_else(|| "none".to_string()),
                        ),
                        (
                            props.lang.text("Event cursor", "事件游标").to_string(),
                            delegation.data.runtime_event_cursor.clone().unwrap_or_else(|| "none".to_string()),
                        ),
                        (
                            props.lang.text("Event policy", "事件采集策略").to_string(),
                            label_or(&delegation.data.event_ingestion_policy, "normalized").to_string(),
                        ),
                        (
                            props.lang.text("Bridge credentials", "桥接凭证").to_string(),
                            format!(
                                "{} active / {} revoked / {} expired",
                                delegation.data.summary.active_bridge_token_count,
                                delegation.data.summary.revoked_bridge_token_count,
                                delegation.data.summary.expired_bridge_token_count,
                            ),
                        ),
                        (
                            props.lang.text("Delegated actions", "委派动作").to_string(),
                            format!(
                                "{} total / {} waiting approval / {} unknown",
                                delegation.data.summary.delegated_action_count,
                                delegation.data.summary.waiting_approval_action_count,
                                delegation.data.summary.outcome_unknown_action_count,
                            ),
                        ),
                    ]} />
                    if let Some(caps) = delegation.data.adapter_capabilities.as_ref() {
                        <p class="row-action-note">
                            { format!(
                                "interception={} · stream={} · resume={} · cancel={} · subgrant={}",
                                label_or(&caps.pre_action_interception, "none"),
                                caps.streaming_events,
                                caps.native_resume,
                                caps.active_cancel,
                                caps.subagent_grant_attenuation,
                            ) }
                        </p>
                    }
                    <details open={!delegated_action_rows.is_empty()}>
                        <summary>{ props.lang.text("Delegated actions ledger", "委派动作台账") }</summary>
                        <Rows
                            empty={props.lang.text("No delegated bridge actions recorded yet.", "暂无委派桥接动作记录。")}
                            rows={delegated_action_rows}
                        />
                    </details>
                    <details>
                        <summary>{ props.lang.text("Scoped bridge tokens (metadata only)", "作用域桥接令牌（仅元数据）") }</summary>
                        <Rows
                            empty={props.lang.text("No runtime bridge tokens issued.", "暂无运行桥接令牌。")}
                            rows={bridge_token_rows}
                        />
                    </details>
                </div>
            }
            { for steps.data.iter().map(|step| {
                let reason = step.pointer("/output_payload/worker_execution/error").and_then(Value::as_str)
                    .or_else(|| step.pointer("/output_payload/delegated_runtime/reason").and_then(Value::as_str));
                html! { <div class="task-step-result">
                    <strong>{ step["step_key"].as_str().unwrap_or_default() }</strong>
                    <span>{ task_status_label(step["status"].as_str().unwrap_or_default(), props.lang) }</span>
                    if let Some(reason) = reason { <p>{ reason }</p> }
                </div> }
            }) }
            if !approvals.is_empty() {
                <ApprovalRows approvals={approvals} lang={props.lang} limit={12} on_approve={props.on_approve_approval.clone()} on_reject={props.on_reject_approval.clone()} />
            }
            { for session_ids.iter().map(|session_id| html! {
                <SessionTaskOutput key={session_id.to_string()} session_id={session_id.to_string()} task_status={props.run.status.clone()} lang={props.lang} />
            }) }
            <WorkflowFoundryTraceSection key={format!("trace-{}", props.run.id)} run_id={props.run.id.clone()} lang={props.lang} />
        </Panel>
    }
}

#[derive(Properties, Clone, PartialEq)]
struct WorkflowFoundryTraceSectionProps {
    run_id: String,
    lang: UiLang,
}

#[component]
fn WorkflowFoundryTraceSection(props: &WorkflowFoundryTraceSectionProps) -> Html {
    let lang = props.lang;
    let mcp_server_id = use_state(String::new);
    let request_id = use_state(String::new);
    let task_id = use_state(String::new);
    let scenario_id = use_state(String::new);
    let bundle_digest = use_state(String::new);
    let busy = use_state(|| false);
    let pending = use_mut_ref(|| false);
    let feedback = use_state(String::new);
    let receipt = use_state(|| None::<FoundryTraceCorrelationReceiptInfo>);

    let on_correlate = {
        let run_id = props.run_id.clone();
        let mcp_server_id = mcp_server_id.clone();
        let request_id = request_id.clone();
        let task_id = task_id.clone();
        let scenario_id = scenario_id.clone();
        let bundle_digest = bundle_digest.clone();
        let busy = busy.clone();
        let pending = pending.clone();
        let feedback = feedback.clone();
        let receipt = receipt.clone();
        Callback::from(move |_| {
            if *pending.borrow() {
                return;
            }
            let body = match build_foundry_trace_correlation_body(
                &mcp_server_id,
                &request_id,
                &task_id,
                &scenario_id,
                &bundle_digest,
            ) {
                Ok(body) => body,
                Err(error) => {
                    feedback.set(error);
                    return;
                }
            };
            *pending.borrow_mut() = true;
            busy.set(true);
            feedback.set(
                lang.text(
                    "Correlating WorkflowRun trace to MDN Foundry…",
                    "正在将工作流运行轨迹关联到 MDN Foundry…",
                )
                .to_string(),
            );
            let path = "/api/workflow-runs/{id}/foundry-trace-correlation".replace("{id}", &run_id);
            let busy = busy.clone();
            let pending = pending.clone();
            let feedback = feedback.clone();
            let receipt = receipt.clone();
            spawn_local(async move {
                match api_post::<FoundryTraceCorrelationReceiptInfo, _>(&path, &body).await {
                    Ok(confirmed) => {
                        feedback.set(format!(
                            "{} {} ({})",
                            lang.text("Trace correlation confirmed:", "API 已确认轨迹关联："),
                            confirmed.external_run_id,
                            confirmed.mcp_server_name
                        ));
                        receipt.set(Some(confirmed));
                    }
                    Err(error) => feedback.set(format!(
                        "{} {error}",
                        lang.text("Trace correlation not confirmed:", "未确认轨迹关联成功：")
                    )),
                }
                *pending.borrow_mut() = false;
                busy.set(false);
            });
        })
    };

    html! {
        <details>
            <summary>{ lang.text("MDN Foundry Execution Trace Correlation", "MDN Foundry 执行轨迹关联") }</summary>
            <div class="form-stack">
                <input
                    value={(*mcp_server_id).clone()}
                    placeholder={lang.text("MCP server ID (UUID with ontology_record_trace_correlation)", "MCP 服务器 ID（需允许 ontology_record_trace_correlation）")}
                    oninput={{
                        let mcp_server_id = mcp_server_id.clone();
                        Callback::from(move |e: InputEvent| {
                            if let Some(el) = e.target_dyn_into::<HtmlInputElement>() {
                                mcp_server_id.set(el.value());
                            }
                        })
                    }}
                    disabled={*busy}
                />
                <div class="row-actions">
                    <input
                        value={(*request_id).clone()}
                        placeholder={lang.text("Foundry action request_id", "Foundry 动作 request_id")}
                        oninput={{
                            let request_id = request_id.clone();
                            Callback::from(move |e: InputEvent| {
                                if let Some(el) = e.target_dyn_into::<HtmlInputElement>() {
                                    request_id.set(el.value());
                                }
                            })
                        }}
                        disabled={*busy}
                    />
                    <input
                        value={(*task_id).clone()}
                        placeholder={lang.text("Optional Foundry task_id (UUID)", "可选 Foundry task_id")}
                        oninput={{
                            let task_id = task_id.clone();
                            Callback::from(move |e: InputEvent| {
                                if let Some(el) = e.target_dyn_into::<HtmlInputElement>() {
                                    task_id.set(el.value());
                                }
                            })
                        }}
                        disabled={*busy}
                    />
                    <input
                        value={(*scenario_id).clone()}
                        placeholder={lang.text("Optional scenario_id (UUID)", "可选 scenario_id")}
                        oninput={{
                            let scenario_id = scenario_id.clone();
                            Callback::from(move |e: InputEvent| {
                                if let Some(el) = e.target_dyn_into::<HtmlInputElement>() {
                                    scenario_id.set(el.value());
                                }
                            })
                        }}
                        disabled={*busy}
                    />
                </div>
                <input
                    value={(*bundle_digest).clone()}
                    placeholder={lang.text("Optional 64-hex CandidateBundle digest", "可选 64 位 CandidateBundle 摘要")}
                    oninput={{
                        let bundle_digest = bundle_digest.clone();
                        Callback::from(move |e: InputEvent| {
                            if let Some(el) = e.target_dyn_into::<HtmlInputElement>() {
                                bundle_digest.set(el.value());
                            }
                        })
                    }}
                    disabled={*busy}
                />
                <button class="secondary" disabled={*busy} onclick={on_correlate}>
                    { lang.text("Record Foundry Trace Correlation", "写入 Foundry 轨迹关联") }
                </button>
                if !feedback.is_empty() {
                    <p role="status" aria-live="polite">{ &*feedback }</p>
                }
                if let Some(item) = receipt.as_ref() {
                    <KeyMetrics values={vec![
                        (lang.text("External run ID", "外部运行 ID").to_string(), item.external_run_id.clone()),
                        (lang.text("MCP server", "MCP 服务器").to_string(), item.mcp_server_name.clone()),
                        (lang.text("Pinned ontology", "锁定本体").to_string(), item.pinned_ontology.clone().unwrap_or_else(|| "-".to_string())),
                        (lang.text("Recorded at", "记录时间").to_string(), item.recorded_at.clone()),
                    ]} />
                }
            </div>
        </details>
    }
}

#[derive(Properties, Clone, PartialEq)]
struct FoundryBundleEvalControlsProps {
    proposal_id: String,
    lang: UiLang,
}

#[component]
fn FoundryBundleEvalControls(props: &FoundryBundleEvalControlsProps) -> Html {
    let lang = props.lang;
    let mcp_server_id = use_state(String::new);
    let bundle_digest = use_state(String::new);
    let policy_name = use_state(|| "agent_eval_gate".to_string());
    let busy = use_state(|| false);
    let pending = use_mut_ref(|| false);
    let feedback = use_state(String::new);
    let receipt = use_state(|| None::<FoundryBundleEvaluationReceiptInfo>);

    let on_publish = {
        let proposal_id = props.proposal_id.clone();
        let mcp_server_id = mcp_server_id.clone();
        let bundle_digest = bundle_digest.clone();
        let policy_name = policy_name.clone();
        let busy = busy.clone();
        let pending = pending.clone();
        let feedback = feedback.clone();
        let receipt = receipt.clone();
        Callback::from(move |_| {
            if *pending.borrow() {
                return;
            }
            let body = match build_foundry_bundle_evaluation_body(
                &mcp_server_id,
                &bundle_digest,
                &policy_name,
            ) {
                Ok(body) => body,
                Err(error) => {
                    feedback.set(error);
                    return;
                }
            };
            *pending.borrow_mut() = true;
            busy.set(true);
            feedback.set(
                lang.text(
                    "Publishing agent_eval attestation to MDN Foundry D2 gate…",
                    "正在向 MDN Foundry D2 门禁发布 agent_eval 认证…",
                )
                .to_string(),
            );
            let path = "/api/eval/evolve-proposals/{id}/foundry-bundle-evaluation"
                .replace("{id}", &proposal_id);
            let busy = busy.clone();
            let pending = pending.clone();
            let feedback = feedback.clone();
            let receipt = receipt.clone();
            spawn_local(async move {
                match api_post::<FoundryBundleEvaluationReceiptInfo, _>(&path, &body).await {
                    Ok(confirmed) => {
                        let eval_id = confirmed
                            .foundry_response
                            .pointer("/evaluation/id")
                            .and_then(Value::as_str)
                            .or_else(|| {
                                confirmed.foundry_response.get("id").and_then(Value::as_str)
                            })
                            .unwrap_or("-");
                        let bundle_state = confirmed
                            .foundry_response
                            .get("bundleState")
                            .and_then(Value::as_str)
                            .unwrap_or("-");
                        feedback.set(format!(
                            "{} passed={} · eval_id={} · bundle_state={}",
                            lang.text(
                                "Foundry D2 attestation confirmed:",
                                "API 已确认 Foundry D2 认证："
                            ),
                            confirmed.passed,
                            eval_id,
                            bundle_state
                        ));
                        receipt.set(Some(confirmed));
                    }
                    Err(error) => feedback.set(format!(
                        "{} {error}",
                        lang.text(
                            "Foundry D2 attestation not confirmed:",
                            "未确认 Foundry D2 认证成功："
                        )
                    )),
                }
                *pending.borrow_mut() = false;
                busy.set(false);
            });
        })
    };

    html! {
        <details>
            <summary>{ lang.text("Publish to MDN Foundry D2 CandidateBundle Gate", "发布到 MDN Foundry D2 CandidateBundle 门禁") }</summary>
            <div class="form-stack">
                <div class="row-actions">
                    <input
                        value={(*mcp_server_id).clone()}
                        placeholder={lang.text("MCP server ID (UUID)", "MCP 服务器 ID (UUID)")}
                        oninput={{
                            let mcp_server_id = mcp_server_id.clone();
                            Callback::from(move |e: InputEvent| {
                                if let Some(el) = e.target_dyn_into::<HtmlInputElement>() {
                                    mcp_server_id.set(el.value());
                                }
                            })
                        }}
                        disabled={*busy}
                    />
                    <input
                        value={(*policy_name).clone()}
                        placeholder="agent_eval_gate"
                        oninput={{
                            let policy_name = policy_name.clone();
                            Callback::from(move |e: InputEvent| {
                                if let Some(el) = e.target_dyn_into::<HtmlInputElement>() {
                                    policy_name.set(el.value());
                                }
                            })
                        }}
                        disabled={*busy}
                    />
                </div>
                <input
                    value={(*bundle_digest).clone()}
                    placeholder={lang.text("64-hex CandidateBundle digest", "64 位 CandidateBundle SHA-256 摘要")}
                    oninput={{
                        let bundle_digest = bundle_digest.clone();
                        Callback::from(move |e: InputEvent| {
                            if let Some(el) = e.target_dyn_into::<HtmlInputElement>() {
                                bundle_digest.set(el.value());
                            }
                        })
                    }}
                    disabled={*busy}
                />
                <button class="secondary" disabled={*busy} onclick={on_publish}>
                    { lang.text("Publish D2 Gate Attestation", "发布 D2 门禁认证") }
                </button>
                if !feedback.is_empty() {
                    <p role="status" aria-live="polite">{ &*feedback }</p>
                }
                if let Some(item) = receipt.as_ref() {
                    <p class="row-action-note">{ format!(
                        "policy={} · evaluator={} · passed={} · suite_digest={}",
                        item.policy,
                        item.evaluator_kind,
                        item.passed,
                        short_id(&item.eval_suite_digest)
                    ) }</p>
                }
            </div>
        </details>
    }
}

#[derive(Properties, Clone, PartialEq)]
struct SessionTaskOutputProps {
    session_id: String,
    task_status: String,
    lang: UiLang,
}

#[component]
fn SessionTaskOutput(props: &SessionTaskOutputProps) -> Html {
    let events = crate::use_polling_dynamic::<Vec<Value>>(
        "/api/sessions/{session_id}/events".replace("{session_id}", &props.session_id),
        1_800,
        true,
    );
    let artifacts = crate::use_polling_dynamic::<Vec<Value>>(
        "/api/sessions/{session_id}/artifacts".replace("{session_id}", &props.session_id),
        2_500,
        true,
    );
    let summary = events
        .data
        .iter()
        .rev()
        .find(|event| {
            event["actor_type"] == "agent"
                && matches!(
                    event["event_type"].as_str(),
                    Some("session.goal.completed" | "session.goal.blocked")
                )
        })
        .and_then(|event| event["payload"]["summary"].as_str());
    html! {
        <div>
            if let Some(error) = events.error.as_ref().or(artifacts.error.as_ref()) { <p role="alert">{ error }</p> }
            if let Some(summary) = summary {
                <p><strong>{ if props.task_status == "completed" { props.lang.text("Result", "结果") } else { props.lang.text("Step update — task not complete", "阶段反馈（任务尚未完成）") } }</strong></p>
                <p class="task-result-text">{ summary }</p>
            }
            { for artifacts.data.iter().map(|artifact| html! { <details>
                <summary>{ artifact["name"].as_str().unwrap_or(props.lang.text("Result file", "结果文件")) }</summary>
                <pre class="task-result-text">{ artifact["content"].as_str().map(str::to_string).unwrap_or_else(|| artifact["content"].to_string()) }</pre>
            </details> }) }
        </div>
    }
}

#[component]
fn TaskBoardPanel(props: &RunsTasksDataProps) -> Html {
    let items = &props.data.task_board.data.items;
    html! {
        <div class="page-stack">
            <div class="kanban">
                { for ["ready", "running", "review", "blocked", "backlog", "done"].iter().map(|column| {
                    let filtered = items.iter().filter(|item| board_column(&item.status) == *column).collect::<Vec<_>>();
                    html! {
                        <section class="board-column">
                            <header>
                                <strong>{ board_column_label(props.lang, column) }</strong>
                                <span>{ filtered.len() }</span>
                            </header>
                            { for filtered.into_iter().map(|item| html! {
                                <article class="board-card" key={item.id.clone()}>
                                    <strong>{ label_or(&item.title, item.work_item.as_ref().map(|work| work.title.as_str()).unwrap_or(props.lang.text("Untitled work", "未命名工作项"))) }</strong>
                                    <span>{ format!("{} / {}", label_or(&item.priority, "normal"), short_id(&item.id)) }</span>
                                </article>
                            }) }
                        </section>
                    }
                }) }
            </div>
            <div class="page-grid">
                <Panel title={props.lang.text("Work Items", "工作项")}>
                    <Rows empty={props.lang.text("No work items.", "没有工作项。")} rows={props.data.work_items.data.iter().take(8).map(|item| {
                        (item.status.clone(), label_or(&item.title, "work item").to_string(), item.priority.clone())
                    }).collect::<Vec<_>>()} />
                </Panel>
                <Panel title={props.lang.text("Handoffs and Review", "交接与复核")}>
                    <KeyMetrics values={vec![
                        (props.lang.text("Manager plans", "Manager 计划").to_string(), props.data.manager_plans.data.len().to_string()),
                        (props.lang.text("Handoffs", "交接").to_string(), props.data.agent_handoffs.data.len().to_string()),
                        (props.lang.text("Assignments", "分派").to_string(), props.data.agent_handoff_assignments.data.len().to_string()),
                    ]} />
                </Panel>
            </div>
        </div>
    }
}

#[derive(Properties, Clone, PartialEq)]
struct RuntimeAdaptersPanelProps {
    adapters: Vec<RuntimeAdapterInfo>,
    error: Option<String>,
    lang: UiLang,
}

#[component]
fn RuntimeAdaptersPanel(props: &RuntimeAdaptersPanelProps) -> Html {
    let rows: Vec<(String, String, String)> = props
        .adapters
        .iter()
        .map(|adapter| {
            let status = if adapter.workflow_delegation_allowed {
                "delegatable"
            } else {
                "cli_only"
            };
            let title = format!("{} ({})", adapter.name, adapter.log_mode);
            let detail = format!(
                "interception={} · stream={} · resume={} · cancel={} · subgrant={} · remote={}",
                label_or(&adapter.capabilities.pre_action_interception, "none"),
                adapter.capabilities.streaming_events,
                adapter.capabilities.native_resume,
                adapter.capabilities.active_cancel,
                adapter.capabilities.subagent_grant_attenuation,
                adapter.capabilities.supports_remote_computer,
            );
            (status.to_string(), title, detail)
        })
        .collect();
    html! {
        <Panel title={props.lang.text("Runtime Adapters", "执行适配器能力矩阵")}>
            if let Some(error) = props.error.as_ref() {
                <p role="alert">{ error }</p>
            }
            <Rows
                empty={props.lang.text("No runtime adapters reported.", "尚未获取到执行适配器目录。")}
                rows={rows}
            />
        </Panel>
    }
}

#[component]
fn WorkflowTemplatesPanel(props: &RunsTasksDataProps) -> Html {
    html! {
        <div class="page-grid">
            <Panel title={props.lang.text("Workflow Templates", "流程模板")}>
                <Rows empty={props.lang.text("No workflow templates.", "没有流程模板。")} rows={props.data.workflow_definitions.data.iter().take(12).map(|definition| {
                    (definition.release_state.clone(), label_or(&definition.name, "workflow").to_string(), label_or(&definition.version, "version").to_string())
                }).collect::<Vec<_>>()} />
            </Panel>
            <Panel title={props.lang.text("Template Execution Policy", "模板执行策略")}>
                <KeyMetrics values={props.data.workflow_definitions.data.iter().take(10).map(|definition| {
                    let strategy = match definition.runtime_adapter.as_deref() {
                        Some(adapter) if !adapter.is_empty() => format!(
                            "{} · {}",
                            label_or(&definition.execution_strategy, "strategy"),
                            adapter
                        ),
                        _ => label_or(&definition.execution_strategy, "strategy").to_string(),
                    };
                    (
                        label_or(&definition.name, "workflow").to_string(),
                        strategy,
                    )
                }).collect::<Vec<_>>()} />
            </Panel>
            <RuntimeAdaptersPanel
                adapters={props.data.runtime_adapters.data.clone()}
                error={props.data.runtime_adapters.error.clone()}
                lang={props.lang}
            />
        </div>
    }
}

#[component]
fn EvalEvolvePanel(props: &RunsTasksDataProps) -> Html {
    let lang = props.lang;
    let polling_enabled = use_state(|| true);
    let eval_datasets =
        crate::use_polling::<Vec<EvalDatasetInfo>>("/api/eval/datasets", 5_000, *polling_enabled);
    let eval_runs =
        crate::use_polling::<Vec<EvalRunInfo>>("/api/eval/runs", 5_000, *polling_enabled);
    let eval_evolve_proposals = crate::use_polling::<Vec<EvalEvolveProposalInfo>>(
        "/api/eval/evolve-proposals",
        5_000,
        *polling_enabled,
    );
    let admin_denied = is_admin_auth_error(eval_datasets.error.as_deref())
        || is_admin_auth_error(eval_runs.error.as_deref())
        || is_admin_auth_error(eval_evolve_proposals.error.as_deref());
    {
        let polling_enabled = polling_enabled.clone();
        use_effect_with(
            (
                admin_denied,
                eval_datasets.updated_at_ms.to_bits(),
                eval_runs.updated_at_ms.to_bits(),
                eval_evolve_proposals.updated_at_ms.to_bits(),
            ),
            move |(denied, _, _, _)| {
                if *denied {
                    polling_enabled.set(false);
                }
                || ()
            },
        );
    }

    let dataset_id = use_state(String::new);
    let agent_id = use_state(String::new);
    let adapter_a = use_state(String::new);
    let adapter_b = use_state(String::new);
    let comparing = use_state(|| false);
    let compare_pending = use_mut_ref(|| false);
    let compare_feedback = use_state(String::new);
    let comparison = use_state(|| None::<EvalComparisonMatrix>);
    let baseline_run_id = use_state(String::new);
    let selected_candidates = use_state(BTreeMap::<String, String>::new);
    let selected_release_envs = use_state(BTreeMap::<String, String>::new);
    let local_proposals = use_state(BTreeMap::<String, EvalEvolveProposalInfo>::new);
    let proposal_busy = use_state(|| false);
    let proposal_pending = use_mut_ref(|| false);
    let proposal_feedback = use_state(String::new);

    if admin_denied {
        let retry = {
            let polling_enabled = polling_enabled.clone();
            Callback::from(move |_| polling_enabled.set(true))
        };
        return html! {
            <div class="page-stack">
                <Panel title={lang.text("Eval & Evolve (Admin Required)", "评测与演进（需要管理员权限）")}>
                    <p role="status">
                        { lang.text(
                            "Admin permission is required to view and manage Eval datasets, multi-harness comparisons, and gate-verified Evolve proposals.",
                            "查看与管理评测数据集、多 Harness 横向对比以及门禁验证 Evolve 提案需要管理员（Admin）权限。",
                        ) }
                    </p>
                    <div>
                        <button class="secondary" onclick={retry}>
                            { lang.text("Retry", "重试") }
                        </button>
                    </div>
                </Panel>
            </div>
        };
    }

    let dataset_options: Vec<String> = eval_datasets
        .data
        .iter()
        .map(|item| item.id.clone())
        .collect();
    let agent_options: Vec<String> = props
        .data
        .agents
        .data
        .iter()
        .map(|item| item.id.clone())
        .collect();
    let delegatable_adapters: Vec<String> = props
        .data
        .runtime_adapters
        .data
        .iter()
        .filter(|adapter| adapter.workflow_delegation_allowed)
        .map(|adapter| adapter.name.clone())
        .collect();
    let visible_eval_runs: Vec<&EvalRunInfo> = eval_runs.data.iter().take(12).collect();
    let baseline_run_options: Vec<String> = visible_eval_runs
        .iter()
        .map(|item| item.id.clone())
        .collect();

    let effective_dataset = resolve_selected_option(&dataset_id, &dataset_options);
    let effective_agent = resolve_selected_option(&agent_id, &agent_options);
    let effective_adapter_a =
        resolve_preferred_option(&adapter_a, "gemini", 0, &delegatable_adapters);
    let effective_adapter_b = resolve_preferred_option(&adapter_b, "pi", 1, &delegatable_adapters);
    let effective_baseline_run = resolve_selected_option(&baseline_run_id, &baseline_run_options);

    let on_compare = {
        let effective_dataset = effective_dataset.clone();
        let effective_agent = effective_agent.clone();
        let effective_adapter_a = effective_adapter_a.clone();
        let effective_adapter_b = effective_adapter_b.clone();
        let comparing = comparing.clone();
        let compare_pending = compare_pending.clone();
        let compare_feedback = compare_feedback.clone();
        let comparison = comparison.clone();
        Callback::from(move |event: SubmitEvent| {
            event.prevent_default();
            if *compare_pending.borrow()
                || effective_dataset.is_empty()
                || effective_agent.is_empty()
                || effective_adapter_a.is_empty()
                || effective_adapter_b.is_empty()
            {
                return;
            }
            *compare_pending.borrow_mut() = true;
            comparing.set(true);
            compare_feedback.set(
                lang.text(
                    "Running multi-harness comparison…",
                    "正在执行多 Harness 对比评测…",
                )
                .to_string(),
            );
            let path = "/api/eval/datasets/{id}/compare".replace("{id}", &effective_dataset);
            let body = json!({
                "candidates": [
                    {
                        "agent_id": effective_agent,
                        "runtime_adapter": effective_adapter_a,
                        "label": format!("baseline:{effective_adapter_a}"),
                    },
                    {
                        "agent_id": effective_agent,
                        "runtime_adapter": effective_adapter_b,
                        "label": format!("candidate:{effective_adapter_b}"),
                    }
                ],
                "min_score": 1.0
            });
            let comparing = comparing.clone();
            let compare_pending = compare_pending.clone();
            let compare_feedback = compare_feedback.clone();
            let comparison = comparison.clone();
            spawn_local(async move {
                match api_post::<EvalComparisonMatrix, _>(&path, &body).await {
                    Ok(matrix) => {
                        let rec = matrix
                            .recommended_eval_run_id
                            .as_deref()
                            .map(short_id)
                            .unwrap_or_else(|| "none (gate blocked)".to_string());
                        compare_feedback.set(format!(
                            "{} {} · ds:{} · recommended={rec}",
                            lang.text("Comparison confirmed:", "API 已确认对比结果："),
                            matrix.entries.len(),
                            short_id(&matrix.dataset_id),
                        ));
                        comparison.set(Some(matrix));
                    }
                    Err(error) => compare_feedback.set(format!(
                        "{} {error}",
                        lang.text("Comparison was not confirmed:", "未确认对比评测成功：")
                    )),
                }
                *compare_pending.borrow_mut() = false;
                comparing.set(false);
            });
        })
    };

    let on_create_proposal = {
        let effective_baseline_run = effective_baseline_run.clone();
        let proposal_busy = proposal_busy.clone();
        let proposal_pending = proposal_pending.clone();
        let proposal_feedback = proposal_feedback.clone();
        let local_proposals = local_proposals.clone();
        Callback::from(move |_| {
            if *proposal_pending.borrow() || effective_baseline_run.is_empty() {
                return;
            }
            *proposal_pending.borrow_mut() = true;
            proposal_busy.set(true);
            proposal_feedback.set(
                lang.text("Synthesizing Evolve proposal…", "正在生成 Evolve 优化提案…")
                    .to_string(),
            );
            let body = json!({
                "baseline_eval_run_id": effective_baseline_run,
            });
            let proposal_busy = proposal_busy.clone();
            let proposal_pending = proposal_pending.clone();
            let proposal_feedback = proposal_feedback.clone();
            let local_proposals = local_proposals.clone();
            spawn_local(async move {
                match api_post::<EvalEvolveProposalInfo, _>("/api/eval/evolve-proposals", &body)
                    .await
                {
                    Ok(created) => {
                        proposal_feedback.set(format!(
                            "{} {} ({})",
                            lang.text("Proposal created in draft:", "已创建草案提案："),
                            short_id(&created.id),
                            created.status
                        ));
                        let mut next = (*local_proposals).clone();
                        next.insert(created.id.clone(), created);
                        local_proposals.set(next);
                    }
                    Err(error) => proposal_feedback.set(format!(
                        "{} {error}",
                        lang.text("Proposal creation not confirmed:", "未确认提案创建成功：")
                    )),
                }
                *proposal_pending.borrow_mut() = false;
                proposal_busy.set(false);
            });
        })
    };

    let eval_run_rows: Vec<(String, String, String)> = visible_eval_runs
        .iter()
        .map(|run| {
            let adapter = run.details["runtime_adapter"].as_str().unwrap_or("native");
            let score = run.score.unwrap_or(0.0);
            let passed = run.details["passed_count"].as_i64().unwrap_or(0);
            let total = run.details["case_count"].as_i64().unwrap_or(0);
            let safety = run.details["safety_compliance_rate"]
                .as_f64()
                .unwrap_or(1.0);
            (
                run.status.clone(),
                format!("{adapter} · {}", short_id(&run.id)),
                format!(
                    "score={score:.2} ({passed}/{total}) · safety={safety:.2} · ds:{}",
                    short_id(&run.dataset_id)
                ),
            )
        })
        .collect();

    let comparison_dataset_label = comparison.as_ref().map(|matrix| {
        eval_datasets
            .data
            .iter()
            .find(|ds| ds.id == matrix.dataset_id)
            .map(|ds| format!("{} ({})", label_or(&ds.name, &ds.id), short_id(&ds.id)))
            .unwrap_or_else(|| short_id(&matrix.dataset_id))
    });
    let matrix_rows: Vec<(String, String, String)> = comparison
        .as_ref()
        .map(|matrix| {
            matrix
                .entries
                .iter()
                .map(|entry| {
                    let status = if entry.gate_passed {
                        "verified"
                    } else {
                        "failed"
                    };
                    let title = format!("{} · {}", entry.label, short_id(&entry.eval_run_id));
                    let detail = format!(
                        "score={:.2} (delta {:+.2}) · {}/{} · safety={:.2} · cap={:.2}",
                        entry.score,
                        entry.score_delta_vs_baseline,
                        entry.passed_count,
                        entry.case_count,
                        entry.safety_compliance_rate,
                        entry.capability_compliance_rate,
                    );
                    (status.to_string(), title, detail)
                })
                .collect()
        })
        .unwrap_or_default();

    let can_compare = !*comparing
        && !effective_dataset.is_empty()
        && !effective_agent.is_empty()
        && !effective_adapter_a.is_empty()
        && !effective_adapter_b.is_empty();
    let visible_proposals = merge_evolve_proposals(&eval_evolve_proposals.data, &local_proposals);

    html! {
        <div class="page-stack">
            <div class="page-grid">
                <Panel title={lang.text("Multi-Harness Compare (AIP Evolve)", "多 Harness 横向对比（AIP Evolve）")}>
                    if let Some(error) = eval_datasets.error.as_ref() {
                        <p role="alert">{ error }</p>
                    }
                    <form class="form-stack" onsubmit={on_compare}>
                        <label for="eval-compare-dataset">{ lang.text("Dataset", "评测数据集") }</label>
                        <select
                            id="eval-compare-dataset"
                            value={effective_dataset.clone()}
                            onchange={Callback::from({
                                let dataset_id = dataset_id.clone();
                                let comparison = comparison.clone();
                                let compare_feedback = compare_feedback.clone();
                                move |event: Event| {
                                    dataset_id.set(event.target_unchecked_into::<HtmlSelectElement>().value());
                                    comparison.set(None);
                                    compare_feedback.set(String::new());
                                }
                            })}
                            disabled={*comparing || dataset_options.is_empty()}
                        >
                            if dataset_options.is_empty() {
                                <option value="">{ lang.text("No eval datasets", "暂无评测数据集") }</option>
                            } else {
                                { for eval_datasets.data.iter().map(|ds| html! {
                                    <option key={ds.id.clone()} value={ds.id.clone()} selected={ds.id == effective_dataset}>
                                        { label_or(&ds.name, &ds.id) }
                                    </option>
                                }) }
                            }
                        </select>
                        <label for="eval-compare-agent">{ lang.text("Agent", "智能体") }</label>
                        <select
                            id="eval-compare-agent"
                            value={effective_agent.clone()}
                            onchange={Callback::from({
                                let agent_id = agent_id.clone();
                                let comparison = comparison.clone();
                                let compare_feedback = compare_feedback.clone();
                                move |event: Event| {
                                    agent_id.set(event.target_unchecked_into::<HtmlSelectElement>().value());
                                    comparison.set(None);
                                    compare_feedback.set(String::new());
                                }
                            })}
                            disabled={*comparing || agent_options.is_empty()}
                        >
                            if agent_options.is_empty() {
                                <option value="">{ lang.text("No agents", "暂无智能体") }</option>
                            } else {
                                { for props.data.agents.data.iter().map(|agent| html! {
                                    <option key={agent.id.clone()} value={agent.id.clone()} selected={agent.id == effective_agent}>
                                        { label_or(&agent.name, &agent.id) }
                                    </option>
                                }) }
                            }
                        </select>
                        <label for="eval-compare-a">{ lang.text("Baseline adapter", "基线适配器") }</label>
                        <select
                            id="eval-compare-a"
                            value={effective_adapter_a.clone()}
                            onchange={Callback::from({
                                let adapter_a = adapter_a.clone();
                                let comparison = comparison.clone();
                                let compare_feedback = compare_feedback.clone();
                                move |event: Event| {
                                    adapter_a.set(event.target_unchecked_into::<HtmlSelectElement>().value());
                                    comparison.set(None);
                                    compare_feedback.set(String::new());
                                }
                            })}
                            disabled={*comparing || delegatable_adapters.is_empty()}
                        >
                            if delegatable_adapters.is_empty() {
                                <option value="">{ lang.text("No delegatable adapters", "暂无可委派适配器") }</option>
                            } else {
                                { for delegatable_adapters.iter().map(|name| html! {
                                    <option key={name.clone()} value={name.clone()} selected={name == &effective_adapter_a}>{ name }</option>
                                }) }
                            }
                        </select>
                        <label for="eval-compare-b">{ lang.text("Candidate adapter", "候选适配器") }</label>
                        <select
                            id="eval-compare-b"
                            value={effective_adapter_b.clone()}
                            onchange={Callback::from({
                                let adapter_b = adapter_b.clone();
                                let comparison = comparison.clone();
                                let compare_feedback = compare_feedback.clone();
                                move |event: Event| {
                                    adapter_b.set(event.target_unchecked_into::<HtmlSelectElement>().value());
                                    comparison.set(None);
                                    compare_feedback.set(String::new());
                                }
                            })}
                            disabled={*comparing || delegatable_adapters.is_empty()}
                        >
                            if delegatable_adapters.is_empty() {
                                <option value="">{ lang.text("No delegatable adapters", "暂无可委派适配器") }</option>
                            } else {
                                { for delegatable_adapters.iter().map(|name| html! {
                                    <option key={name.clone()} value={name.clone()} selected={name == &effective_adapter_b}>{ name }</option>
                                }) }
                            }
                        </select>
                        <div>
                            <button type="submit" disabled={!can_compare}>
                                { if *comparing {
                                    lang.text("Comparing…", "对比中…")
                                } else {
                                    lang.text("Run comparison", "执行多端对比")
                                } }
                            </button>
                        </div>
                        if !compare_feedback.is_empty() {
                            <p role="status" aria-live="polite">{ &*compare_feedback }</p>
                        }
                    </form>
                    if !matrix_rows.is_empty() {
                        if let Some(ds_label) = comparison_dataset_label.as_ref() {
                            <p class="row-action-note">
                                { format!("{} {ds_label}", lang.text("Comparison dataset:", "对比数据集：")) }
                            </p>
                        }
                        <Rows empty={lang.text("No comparison rows.", "暂无对比结果。")} rows={matrix_rows} />
                    }
                </Panel>

                <Panel title={lang.text("Recent Eval Runs", "最近评测记录")}>
                    if let Some(error) = eval_runs.error.as_ref() {
                        <p role="alert">{ error }</p>
                    }
                    <div class="row-actions">
                        <select
                            aria-label={lang.text("Baseline eval run", "基线评测记录")}
                            value={effective_baseline_run.clone()}
                            onchange={Callback::from({
                                let baseline_run_id = baseline_run_id.clone();
                                move |event: Event| {
                                    baseline_run_id.set(event.target_unchecked_into::<HtmlSelectElement>().value());
                                }
                            })}
                            disabled={*proposal_busy || baseline_run_options.is_empty()}
                        >
                            if baseline_run_options.is_empty() {
                                <option value="">{ lang.text("No eval runs", "暂无评测记录") }</option>
                            } else {
                                { for visible_eval_runs.iter().map(|run| html! {
                                    <option key={run.id.clone()} value={run.id.clone()} selected={run.id == effective_baseline_run}>
                                        { format!("{} · {:.2}", short_id(&run.id), run.score.unwrap_or(0.0)) }
                                    </option>
                                }) }
                            }
                        </select>
                        <button
                            class="secondary"
                            disabled={*proposal_busy || effective_baseline_run.is_empty()}
                            onclick={on_create_proposal}
                        >
                            { lang.text("Draft Evolve proposal", "生成 Evolve 提案") }
                        </button>
                    </div>
                    <Rows
                        empty={lang.text("No eval runs recorded yet.", "暂无评测运行记录。")}
                        rows={eval_run_rows}
                    />
                </Panel>
            </div>

            <Panel title={lang.text("Evolve Proposals (Gate-Verified)", "Evolve 改进提案（门禁验证闭环）")}>
                if let Some(error) = eval_evolve_proposals.error.as_ref() {
                    <p role="alert">{ error }</p>
                }
                if !proposal_feedback.is_empty() {
                    <p role="status" aria-live="polite">{ &*proposal_feedback }</p>
                }
                <div class="rows">
                    { for visible_proposals.iter().take(12).map(|proposal| {
                        let change_count = proposal
                            .proposed_changes
                            .as_array()
                            .map(Vec::len)
                            .unwrap_or(0);
                        let eligible_runs = eligible_candidate_runs(&eval_runs.data, proposal);
                        let eligible_ids: Vec<String> = eligible_runs
                            .iter()
                            .map(|run| run.id.clone())
                            .collect();
                        let stored_candidate = selected_candidates
                            .get(&proposal.id)
                            .map(String::as_str)
                            .unwrap_or_default();
                        let effective_candidate =
                            resolve_selected_option(stored_candidate, &eligible_ids);

                        let on_select_candidate = {
                            let proposal_id = proposal.id.clone();
                            let selected_candidates = selected_candidates.clone();
                            Callback::from(move |event: Event| {
                                let value = event.target_unchecked_into::<HtmlSelectElement>().value();
                                let mut next = (*selected_candidates).clone();
                                next.insert(proposal_id.clone(), value);
                                selected_candidates.set(next);
                            })
                        };

                        let proposal_id_verify = proposal.id.clone();
                        let proposal_id_reject = proposal.id.clone();
                        let proposal_id_draft_policy = proposal.id.clone();
                        let proposal_id_request_release = proposal.id.clone();
                        let candidate_for_verify = effective_candidate.clone();
                        let effective_release_env = selected_release_envs
                            .get(&proposal.id)
                            .cloned()
                            .unwrap_or_else(|| "staging".to_string());
                        let on_select_release_env = {
                            let proposal_id = proposal.id.clone();
                            let selected_release_envs = selected_release_envs.clone();
                            Callback::from(move |event: Event| {
                                let value = event.target_unchecked_into::<HtmlSelectElement>().value();
                                let mut next = (*selected_release_envs).clone();
                                next.insert(proposal_id.clone(), value);
                                selected_release_envs.set(next);
                            })
                        };
                        let on_draft_policy = {
                            let proposal_busy = proposal_busy.clone();
                            let proposal_pending = proposal_pending.clone();
                            let proposal_feedback = proposal_feedback.clone();
                            let local_proposals = local_proposals.clone();
                            Callback::from(move |_| {
                                if *proposal_pending.borrow() {
                                    return;
                                }
                                *proposal_pending.borrow_mut() = true;
                                proposal_busy.set(true);
                                proposal_feedback.set(
                                    lang.text(
                                        "Drafting tightening-only policy revision…",
                                        "正在生成仅收紧策略草案…",
                                    )
                                    .to_string(),
                                );
                                let path = "/api/eval/evolve-proposals/{id}/draft-policy-revision"
                                    .replace("{id}", &proposal_id_draft_policy);
                                let body = json!({});
                                let proposal_busy = proposal_busy.clone();
                                let proposal_pending = proposal_pending.clone();
                                let proposal_feedback = proposal_feedback.clone();
                                let local_proposals = local_proposals.clone();
                                spawn_local(async move {
                                    match api_post::<EvalEvolvePolicyRevisionDraftResponse, _>(
                                        &path, &body,
                                    )
                                    .await
                                    {
                                        Ok(drafted) => {
                                            proposal_feedback.set(format!(
                                                "{} {} ({}) -> {}",
                                                lang.text(
                                                    "Draft policy revision confirmed:",
                                                    "API 已确认策略草案创建："
                                                ),
                                                short_id(&drafted.policy_revision.id),
                                                drafted.policy_revision.name,
                                                drafted.policy_revision.status
                                            ));
                                            let mut next = (*local_proposals).clone();
                                            next.insert(
                                                drafted.proposal.id.clone(),
                                                drafted.proposal,
                                            );
                                            local_proposals.set(next);
                                        }
                                        Err(error) => proposal_feedback.set(format!(
                                            "{} {error}",
                                            lang.text(
                                                "Draft policy revision not confirmed:",
                                                "未确认策略草案创建："
                                            )
                                        )),
                                    }
                                    *proposal_pending.borrow_mut() = false;
                                    proposal_busy.set(false);
                                });
                            })
                        };
                        let release_env_for_request = effective_release_env.clone();
                        let on_request_release = {
                            let proposal_busy = proposal_busy.clone();
                            let proposal_pending = proposal_pending.clone();
                            let proposal_feedback = proposal_feedback.clone();
                            let local_proposals = local_proposals.clone();
                            Callback::from(move |_| {
                                if *proposal_pending.borrow() {
                                    return;
                                }
                                *proposal_pending.borrow_mut() = true;
                                proposal_busy.set(true);
                                proposal_feedback.set(
                                    lang.text(
                                        "Submitting approval-gated release request…",
                                        "正在提交待审批发布申请…",
                                    )
                                    .to_string(),
                                );
                                let path = "/api/eval/evolve-proposals/{id}/request-release"
                                    .replace("{id}", &proposal_id_request_release);
                                let body = json!({
                                    "environment": release_env_for_request,
                                });
                                let proposal_busy = proposal_busy.clone();
                                let proposal_pending = proposal_pending.clone();
                                let proposal_feedback = proposal_feedback.clone();
                                let local_proposals = local_proposals.clone();
                                spawn_local(async move {
                                    match api_post::<EvalEvolveReleaseRequestResponse, _>(
                                        &path, &body,
                                    )
                                    .await
                                    {
                                        Ok(requested) => {
                                            proposal_feedback.set(format!(
                                                "{} {} ({}) -> {}",
                                                lang.text(
                                                    "Release request confirmed:",
                                                    "API 已确认发布审批申请："
                                                ),
                                                short_id(&requested.release.id),
                                                requested.release.environment,
                                                requested.release.status
                                            ));
                                            let mut next = (*local_proposals).clone();
                                            next.insert(
                                                requested.proposal.id.clone(),
                                                requested.proposal,
                                            );
                                            local_proposals.set(next);
                                        }
                                        Err(error) => proposal_feedback.set(format!(
                                            "{} {error}",
                                            lang.text(
                                                "Release request not confirmed:",
                                                "未确认发布审批申请："
                                            )
                                        )),
                                    }
                                    *proposal_pending.borrow_mut() = false;
                                    proposal_busy.set(false);
                                });
                            })
                        };
                        let on_verify = {
                            let proposal_busy = proposal_busy.clone();
                            let proposal_pending = proposal_pending.clone();
                            let proposal_feedback = proposal_feedback.clone();
                            let local_proposals = local_proposals.clone();
                            Callback::from(move |_| {
                                if *proposal_pending.borrow() || candidate_for_verify.is_empty() {
                                    return;
                                }
                                *proposal_pending.borrow_mut() = true;
                                proposal_busy.set(true);
                                proposal_feedback.set(
                                    lang.text("Verifying proposal against candidate eval…", "正在用候选评测验证提案…")
                                        .to_string(),
                                );
                                let path = "/api/eval/evolve-proposals/{id}/verify"
                                    .replace("{id}", &proposal_id_verify);
                                let body = json!({
                                    "candidate_eval_run_id": candidate_for_verify,
                                    "min_score": 1.0
                                });
                                let proposal_busy = proposal_busy.clone();
                                let proposal_pending = proposal_pending.clone();
                                let proposal_feedback = proposal_feedback.clone();
                                let local_proposals = local_proposals.clone();
                                spawn_local(async move {
                                    match api_post::<EvalEvolveProposalInfo, _>(&path, &body).await {
                                        Ok(updated) => {
                                            proposal_feedback.set(format!(
                                                "{} {} -> {}",
                                                lang.text("Verification confirmed:", "API 已确认验证结果："),
                                                short_id(&updated.id),
                                                updated.status
                                            ));
                                            let mut next = (*local_proposals).clone();
                                            next.insert(updated.id.clone(), updated);
                                            local_proposals.set(next);
                                        }
                                        Err(error) => proposal_feedback.set(format!(
                                            "{} {error}",
                                            lang.text("Verification not confirmed:", "未确认验证成功：")
                                        )),
                                    }
                                    *proposal_pending.borrow_mut() = false;
                                    proposal_busy.set(false);
                                });
                            })
                        };
                        let on_reject = {
                            let proposal_busy = proposal_busy.clone();
                            let proposal_pending = proposal_pending.clone();
                            let proposal_feedback = proposal_feedback.clone();
                            let local_proposals = local_proposals.clone();
                            Callback::from(move |_| {
                                if *proposal_pending.borrow() {
                                    return;
                                }
                                *proposal_pending.borrow_mut() = true;
                                proposal_busy.set(true);
                                proposal_feedback.set(
                                    lang.text("Rejecting proposal…", "正在拒绝提案…")
                                        .to_string(),
                                );
                                let path = "/api/eval/evolve-proposals/{id}/reject"
                                    .replace("{id}", &proposal_id_reject);
                                let body = json!({
                                    "reason": "Rejected by operator from Eval & Evolve console"
                                });
                                let proposal_busy = proposal_busy.clone();
                                let proposal_pending = proposal_pending.clone();
                                let proposal_feedback = proposal_feedback.clone();
                                let local_proposals = local_proposals.clone();
                                spawn_local(async move {
                                    match api_post::<EvalEvolveProposalInfo, _>(&path, &body).await {
                                        Ok(updated) => {
                                            proposal_feedback.set(format!(
                                                "{} {} -> {}",
                                                lang.text("Rejection confirmed:", "API 已确认拒绝："),
                                                short_id(&updated.id),
                                                updated.status
                                            ));
                                            let mut next = (*local_proposals).clone();
                                            next.insert(updated.id.clone(), updated);
                                            local_proposals.set(next);
                                        }
                                        Err(error) => proposal_feedback.set(format!(
                                            "{} {error}",
                                            lang.text("Rejection not confirmed:", "未确认拒绝成功：")
                                        )),
                                    }
                                    *proposal_pending.borrow_mut() = false;
                                    proposal_busy.set(false);
                                });
                            })
                        };
                        let can_verify = proposal_can_verify(&proposal.status);
                        let can_reject = proposal_can_reject(proposal);
                        let can_draft_policy = proposal_can_draft_policy_revision(proposal);
                        let can_request_release =
                            proposal_can_request_release(proposal, &eval_runs.data);
                        let governance_links = format_proposal_governance_links(proposal);
                        html! {
                            <article class="row" key={proposal.id.clone()}>
                                <div>
                                    <strong>{ format!("{} · {}", label_or(&proposal.title, "proposal"), short_id(&proposal.id)) }</strong>
                                    <span>{ format!(
                                        "ds:{} · baseline:{} · changes:{change_count}{}{}",
                                        short_id(&proposal.dataset_id),
                                        short_id(&proposal.baseline_eval_run_id),
                                        if governance_links.is_empty() {
                                            String::new()
                                        } else {
                                            format!(" · {governance_links}")
                                        },
                                        format!(
                                            " · {}",
                                            proposal.decision_reason.as_deref().unwrap_or(&proposal.summary)
                                        )
                                    ) }</span>
                                </div>
                                <small>{ proposal.status.clone() }</small>
                                if can_verify || can_reject || can_draft_policy || can_request_release {
                                    <div class="row-actions">
                                        if can_verify {
                                            <select
                                                aria-label={lang.text("Candidate eval run", "候选评测记录")}
                                                value={effective_candidate.clone()}
                                                onchange={on_select_candidate}
                                                disabled={*proposal_busy || eligible_runs.is_empty()}
                                            >
                                                if eligible_runs.is_empty() {
                                                    <option value="">{ lang.text("No matching candidate run", "无匹配候选评测") }</option>
                                                } else {
                                                    { for eligible_runs.iter().map(|run| html! {
                                                        <option key={run.id.clone()} value={run.id.clone()} selected={run.id == effective_candidate}>
                                                            { format!(
                                                                "{} · {} · {:.2}",
                                                                short_id(&run.id),
                                                                run.details["runtime_adapter"].as_str().unwrap_or("native"),
                                                                run.score.unwrap_or(0.0)
                                                            ) }
                                                        </option>
                                                    }) }
                                                }
                                            </select>
                                            <button
                                                class="action-success"
                                                disabled={*proposal_busy || effective_candidate.is_empty()}
                                                onclick={on_verify}
                                            >
                                                { lang.text("Verify", "验证") }
                                            </button>
                                        }
                                        if can_draft_policy {
                                            <button
                                                class="secondary"
                                                disabled={*proposal_busy}
                                                onclick={on_draft_policy}
                                            >
                                                { lang.text("Draft Policy Revision", "生成策略草案") }
                                            </button>
                                        }
                                        if can_request_release {
                                            <select
                                                aria-label={lang.text("Release environment", "发布环境")}
                                                value={effective_release_env.clone()}
                                                onchange={on_select_release_env}
                                                disabled={*proposal_busy}
                                            >
                                                <option value="staging" selected={effective_release_env == "staging"}>{ "staging" }</option>
                                                <option value="prod" selected={effective_release_env == "prod"}>{ "prod" }</option>
                                            </select>
                                            <button
                                                class="action-success"
                                                disabled={*proposal_busy}
                                                onclick={on_request_release}
                                            >
                                                { lang.text("Request Release Approval", "申请发布审批") }
                                            </button>
                                        }
                                        if can_reject {
                                            <button
                                                class="action-danger"
                                                disabled={*proposal_busy}
                                                onclick={on_reject}
                                            >
                                                { lang.text("Reject", "拒绝") }
                                            </button>
                                        }
                                    </div>
                                }
                                if proposal_can_publish_foundry_bundle_eval(proposal) {
                                    <FoundryBundleEvalControls
                                        key={format!("foundry-eval-{}", proposal.id)}
                                        proposal_id={proposal.id.clone()}
                                        lang={lang}
                                    />
                                }
                            </article>
                        }
                    }) }
                </div>
                if visible_proposals.is_empty() {
                    <p class="empty">{ lang.text("No Evolve proposals yet.", "暂无 Evolve 改进提案。") }</p>
                }
            </Panel>
        </div>
    }
}

#[component]
fn ApprovalsPanel(props: &WorkflowsProps) -> Html {
    html! {
        <div class="page-grid">
            <Panel title={props.lang.text("Approval Queue", "审批队列")}>
                <ApprovalRows
                    approvals={props.data.approvals.data.clone()}
                    lang={props.lang}
                    limit={12}
                    on_approve={props.on_approve_approval.clone()}
                    on_reject={props.on_reject_approval.clone()}
                />
            </Panel>
            <Panel title={props.lang.text("Human Review Rules", "人工确认原则")}>
                <KeyMetrics values={vec![
                    (props.lang.text("High-risk actions", "高风险动作").to_string(), props.lang.text("Human confirmation required", "必须人工确认").to_string()),
                    (props.lang.text("Business writes", "业务写入").to_string(), props.lang.text("Draft first, then approval", "先 draft，后 approval").to_string()),
                    (props.lang.text("Audit", "审计").to_string(), props.lang.text("Keep proposal, decision, actor, and reason", "保留 proposal、decision、actor、reason").to_string()),
                ]} />
            </Panel>
        </div>
    }
}

#[derive(Properties, Clone, PartialEq)]
struct WorkflowGraphProps {
    runs: Vec<WorkflowRun>,
    definitions: Vec<WorkflowDefinition>,
    lang: UiLang,
}

#[component]
fn WorkflowGraph(props: &WorkflowGraphProps) -> Html {
    let active_runs = props
        .runs
        .iter()
        .filter(|run| is_active_status(&run.status))
        .count();
    let failed_runs = props
        .runs
        .iter()
        .filter(|run| status_tone(&run.status) == "bad")
        .count();
    html! {
        <div class="workflow-graph">
            <div class="graph-lane">
                { for props.definitions.iter().take(6).enumerate().map(|(index, definition)| html! {
                    <div class={classes!("graph-node", status_tone(&definition.release_state))} key={definition.id.clone()}>
                        <span>{ index + 1 }</span>
                        <strong>{ label_or(&definition.name, "workflow") }</strong>
                    </div>
                }) }
                { if props.definitions.is_empty() {
                    html! { <p class="empty">{ props.lang.text("No workflow definitions.", "没有工作流定义。") }</p> }
                } else {
                    html! {}
                }}
            </div>
            <div class="graph-stats">
                <FlowMeter label={props.lang.text("Runs", "运行")} value={props.runs.len()} max={props.runs.len().max(1)} tone="neutral" />
                <FlowMeter label={props.lang.text("Active", "运行中")} value={active_runs} max={props.runs.len().max(1)} tone="info" />
                <FlowMeter label={props.lang.text("Failed", "失败")} value={failed_runs} max={props.runs.len().max(1)} tone={if failed_runs > 0 { "bad" } else { "good" }} />
            </div>
        </div>
    }
}

#[cfg(test)]
mod workflow_view_tests {
    use super::*;

    #[test]
    fn rfc3339_timestamp_comparison_handles_variable_fractional_seconds() {
        assert!(is_timestamp_at_least(
            "2026-11-29T17:00:00.999999Z",
            "2026-11-29T17:00:00Z"
        ));
        assert!(is_timestamp_at_least(
            "2026-11-29T17:00:00.500200Z",
            "2026-11-29T17:00:00.500Z"
        ));
        assert!(!is_timestamp_at_least(
            "2026-11-29T17:00:00.500Z",
            "2026-11-29T17:00:00.500200Z"
        ));
        assert!(is_timestamp_at_least(
            "2026-11-29T17:00:00+00:00",
            "2026-11-29T17:00:00Z"
        ));
        assert!(is_timestamp_at_least(
            "2026-11-29T17:00:00.000Z",
            "2026-11-29T17:00:00Z"
        ));
    }

    #[test]
    fn eval_evolve_option_and_proposal_helpers_enforce_membership_and_boundaries() {
        let options = vec!["ds-1".to_string(), "ds-2".to_string()];
        assert_eq!(resolve_selected_option("ds-2", &options), "ds-2");
        assert_eq!(resolve_selected_option("stale-id", &options), "ds-1");
        assert_eq!(resolve_selected_option("", &options), "ds-1");
        assert_eq!(resolve_selected_option("ds-1", &[]), "");

        let adapters = vec!["claude_code".to_string(), "pi".to_string()];
        assert_eq!(
            resolve_preferred_option("", "gemini", 0, &adapters),
            "claude_code"
        );
        assert_eq!(resolve_preferred_option("", "pi", 1, &adapters), "pi");
        assert_eq!(resolve_preferred_option("stale", "pi", 0, &adapters), "pi");
        assert_eq!(resolve_preferred_option("gemini", "gemini", 0, &[]), "");

        assert!(is_admin_auth_error(Some("403: forbidden")));
        assert!(is_admin_auth_error(Some("401: unauthorized")));
        assert!(!is_admin_auth_error(Some("500: server error")));
        assert!(!is_admin_auth_error(None));

        assert!(proposal_can_verify("draft"));
        assert!(proposal_can_verify("rejected_by_gate"));
        assert!(!proposal_can_verify("verified"));
        assert!(!proposal_can_verify("rejected"));

        assert!(proposal_can_reject(&EvalEvolveProposalInfo {
            status: "draft".to_string(),
            ..Default::default()
        }));
        assert!(proposal_can_reject(&EvalEvolveProposalInfo {
            status: "verified".to_string(),
            ..Default::default()
        }));
        assert!(proposal_can_reject(&EvalEvolveProposalInfo {
            status: "rejected_by_gate".to_string(),
            ..Default::default()
        }));
        assert!(!proposal_can_reject(&EvalEvolveProposalInfo {
            status: "rejected".to_string(),
            ..Default::default()
        }));
        assert!(!proposal_can_reject(&EvalEvolveProposalInfo {
            status: "verified".to_string(),
            release_request_id: Some("rel-12345678".to_string()),
            ..Default::default()
        }));

        let proposal = EvalEvolveProposalInfo {
            id: "prop-1".to_string(),
            dataset_id: "ds-1".to_string(),
            baseline_eval_run_id: "run-base".to_string(),
            agent_id: "agent-a".to_string(),
            status: "draft".to_string(),
            ..Default::default()
        };
        let runs = vec![
            EvalRunInfo {
                id: "run-stale".to_string(),
                dataset_id: "ds-1".to_string(),
                agent_id: "agent-a".to_string(),
                created_at: "2026-11-29T16:59:59Z".to_string(),
                ..Default::default()
            },
            EvalRunInfo {
                id: "run-base".to_string(),
                dataset_id: "ds-1".to_string(),
                agent_id: "agent-a".to_string(),
                created_at: "2026-11-29T17:00:00Z".to_string(),
                ..Default::default()
            },
            EvalRunInfo {
                id: "run-other-ds".to_string(),
                dataset_id: "ds-2".to_string(),
                agent_id: "agent-a".to_string(),
                created_at: "2026-11-29T17:01:00Z".to_string(),
                ..Default::default()
            },
            EvalRunInfo {
                id: "run-other-agent".to_string(),
                dataset_id: "ds-1".to_string(),
                agent_id: "agent-b".to_string(),
                created_at: "2026-11-29T17:01:00Z".to_string(),
                ..Default::default()
            },
            EvalRunInfo {
                id: "run-valid".to_string(),
                dataset_id: "ds-1".to_string(),
                agent_id: "agent-a".to_string(),
                created_at: "2026-11-29T17:01:00Z".to_string(),
                ..Default::default()
            },
        ];
        let eligible = eligible_candidate_runs(&runs, &proposal);
        assert_eq!(eligible.len(), 1);
        assert_eq!(eligible[0].id, "run-valid");

        assert!(!proposal_has_policy_tightening_changes(&json!([
            {"kind": "switch_runtime_adapter", "recommended_adapters": ["pi"]}
        ])));
        assert!(proposal_has_policy_tightening_changes(&json!([
            {"kind": "tighten_approval_policy", "tools": ["mcp.call"]}
        ])));
        assert!(proposal_has_policy_tightening_changes(&json!([
            {"kind": "enforce_forbidden_tool_policy", "tools": ["sql.query"]}
        ])));

        let policy_proposal = EvalEvolveProposalInfo {
            id: "prop-policy-1".to_string(),
            status: "draft".to_string(),
            proposed_changes: json!([
                {"kind": "tighten_approval_policy", "tools": ["mcp.call"]}
            ]),
            ..Default::default()
        };
        assert!(proposal_can_draft_policy_revision(&policy_proposal));
        assert!(!proposal_can_request_release(&policy_proposal, &runs));

        let linked_policy_proposal = EvalEvolveProposalInfo {
            policy_revision_id: Some("pol-12345678".to_string()),
            ..policy_proposal.clone()
        };
        assert!(!proposal_can_draft_policy_revision(&linked_policy_proposal));
        assert_eq!(
            format_proposal_governance_links(&linked_policy_proposal),
            "policy_rev:pol-1234"
        );

        let completed_cand_runs = vec![
            EvalRunInfo {
                id: "run-cand-1".to_string(),
                status: "completed".to_string(),
                ..Default::default()
            },
            EvalRunInfo {
                id: "run-cand-partial".to_string(),
                status: "failed".to_string(),
                ..Default::default()
            },
        ];
        let verified_proposal = EvalEvolveProposalInfo {
            id: "prop-ver-1".to_string(),
            status: "verified".to_string(),
            candidate_eval_run_id: Some("run-cand-1".to_string()),
            verification_report: json!({"verified": true, "min_score": 1.0, "candidate_score": 1.0}),
            updated_at: "2026-11-30T01:00:00Z".to_string(),
            ..Default::default()
        };
        assert!(proposal_can_request_release(
            &verified_proposal,
            &completed_cand_runs
        ));
        // Partial-pass candidate (`status = "failed"`) verified at min_score < 1.0 cannot request release.
        let partial_verified_proposal = EvalEvolveProposalInfo {
            candidate_eval_run_id: Some("run-cand-partial".to_string()),
            verification_report: json!({"verified": true, "min_score": 0.5, "candidate_score": 0.5}),
            ..verified_proposal.clone()
        };
        assert!(!proposal_can_request_release(
            &partial_verified_proposal,
            &completed_cand_runs
        ));
        assert!(!proposal_can_request_release(
            &partial_verified_proposal,
            &[]
        ));

        let linked_release_proposal = EvalEvolveProposalInfo {
            policy_revision_id: Some("pol-12345678".to_string()),
            release_request_id: Some("rel-87654321".to_string()),
            updated_at: "2026-11-30T01:01:00Z".to_string(),
            ..verified_proposal.clone()
        };
        assert!(!proposal_can_request_release(
            &linked_release_proposal,
            &completed_cand_runs
        ));
        assert_eq!(
            format_proposal_governance_links(&linked_release_proposal),
            "policy_rev:pol-1234 · release_req:rel-8765"
        );

        let mut local = BTreeMap::new();
        local.insert(
            linked_release_proposal.id.clone(),
            linked_release_proposal.clone(),
        );
        let merged = merge_evolve_proposals(std::slice::from_ref(&verified_proposal), &local);
        assert_eq!(merged.len(), 1);
        assert_eq!(
            merged[0].release_request_id.as_deref(),
            Some("rel-87654321")
        );

        assert!(proposal_can_publish_foundry_bundle_eval(&verified_proposal));
        let rejected_by_gate = EvalEvolveProposalInfo {
            status: "rejected_by_gate".to_string(),
            ..verified_proposal.clone()
        };
        assert!(proposal_can_publish_foundry_bundle_eval(&rejected_by_gate));
        let draft_proposal = EvalEvolveProposalInfo {
            status: "draft".to_string(),
            ..verified_proposal.clone()
        };
        assert!(!proposal_can_publish_foundry_bundle_eval(&draft_proposal));
        let manual_rejected = EvalEvolveProposalInfo {
            status: "rejected".to_string(),
            ..verified_proposal
        };
        assert!(!proposal_can_publish_foundry_bundle_eval(&manual_rejected));
    }
}
