use crate::api::{
    EvalComparisonMatrix, EvalDatasetInfo, EvalEvolvePolicyRevisionDraftResponse,
    EvalEvolveProposalInfo, EvalEvolveReleaseRequestResponse, EvalJudgeProfileInfo, EvalRunInfo,
    FOUNDRY_DEPENDENCY_RESOURCE_KINDS, FOUNDRY_DEPENDENCY_TARGET_KINDS,
    FdeChangeProposalReceiptInfo, FdeModesRegistryInfo, FdeProposalArtifactInfo,
    FdeProposalDiffSummaryInfo, FdeProposalExecutionReceiptInfo,
    FdeProposalVerificationReceiptInfo, FoundryBundleEvaluationReceiptInfo,
    FoundryCrossRepoImpactReportInfo, FoundryImpactEvolvePlanInfo, FoundryImpactEvolveResultInfo,
    FoundryOntologyDependencyInfo, FoundryTraceCorrelationReceiptInfo,
    FoundryUnifiedBundleReceiptInfo, McpServerInfo, OrganizationInfo, RuntimeAdapterInfo, TeamInfo,
    WorkflowDefinition, WorkflowRun, WorkflowRunDelegationReadback, api_delete, api_get, api_post,
    build_eval_compare_body, build_fde_approve_body, build_fde_cancel_body,
    build_fde_continue_body, build_fde_proposal_body, build_fde_reject_body,
    build_foundry_bundle_evaluation_body, build_foundry_dependency_body,
    build_foundry_impact_analysis_body, build_foundry_impact_evolve_body,
    build_foundry_impact_plan_body, build_foundry_trace_correlation_body,
    build_foundry_unified_bundle_body, create_workflow_task_body, format_fde_action_error,
};
use crate::components::{
    ApprovalRows, FlowMeter, JsonPreview, KeyMetrics, Panel, Rows, StatusLogo,
};
use crate::state::{ConsoleData, UiLang, View};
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
    pub(crate) on_view: Callback<View>,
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
                            on_view={props.on_view.clone()}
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
                            on_view={props.on_view.clone()}
                        />
                    },
                    RunsTasksTab::Evolve => html! {
                        <EvalEvolvePanel
                            data={props.data.clone()}
                            lang={lang}
                            on_view={props.on_view.clone()}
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
                    if !item.checks.is_empty() {
                        <p class="row-action-note">{ item
                            .checks
                            .iter()
                            .map(|check| {
                                let state = if check.passed { "pass" } else { "FAIL" };
                                match check.detail.as_deref() {
                                    Some(detail) if !detail.is_empty() => {
                                        format!("{}={state} ({detail})", check.name)
                                    }
                                    _ => format!("{}={state}", check.name),
                                }
                            })
                            .collect::<Vec<_>>()
                            .join(" · ") }</p>
                    }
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

#[derive(Properties, Clone, PartialEq)]
struct EvalEvolvePanelProps {
    data: ConsoleData,
    lang: UiLang,
    on_view: Callback<View>,
}

#[component]
fn EvalEvolvePanel(props: &EvalEvolvePanelProps) -> Html {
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
    let eval_judge_profiles = crate::use_polling::<Vec<EvalJudgeProfileInfo>>(
        "/api/eval/judge-profiles",
        10_000,
        *polling_enabled,
    );
    let admin_denied = is_admin_auth_error(eval_datasets.error.as_deref())
        || is_admin_auth_error(eval_runs.error.as_deref())
        || is_admin_auth_error(eval_evolve_proposals.error.as_deref())
        || is_admin_auth_error(eval_judge_profiles.error.as_deref());
    {
        let polling_enabled = polling_enabled.clone();
        use_effect_with(
            (
                admin_denied,
                eval_datasets.updated_at_ms.to_bits(),
                eval_runs.updated_at_ms.to_bits(),
                eval_evolve_proposals.updated_at_ms.to_bits(),
                eval_judge_profiles.updated_at_ms.to_bits(),
            ),
            move |(denied, _, _, _, _)| {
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
    let execution_mode = use_state(|| "trajectory_replay".to_string());
    let min_score_input = use_state(|| "1.0".to_string());
    let live_timeout_input = use_state(|| "30".to_string());
    let max_live_cases_input = use_state(|| "10".to_string());
    let max_live_tokens_input = use_state(|| "25000".to_string());
    let use_judge = use_state(|| false);
    let judge_profile = use_state(String::new);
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

    let active_judge_profiles: Vec<&EvalJudgeProfileInfo> = eval_judge_profiles
        .data
        .iter()
        .filter(|profile| profile.status == "active")
        .collect();
    let effective_judge_profile = if active_judge_profiles
        .iter()
        .any(|profile| profile.name == *judge_profile)
    {
        (*judge_profile).clone()
    } else {
        String::new()
    };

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
        let execution_mode = execution_mode.clone();
        let min_score_input = min_score_input.clone();
        let live_timeout_input = live_timeout_input.clone();
        let max_live_cases_input = max_live_cases_input.clone();
        let max_live_tokens_input = max_live_tokens_input.clone();
        let use_judge = use_judge.clone();
        let effective_judge_profile = effective_judge_profile.clone();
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
            let body = match build_eval_compare_body(
                &effective_agent,
                &effective_adapter_a,
                &effective_adapter_b,
                &execution_mode,
                &min_score_input,
                &live_timeout_input,
                &max_live_cases_input,
                &max_live_tokens_input,
                *use_judge,
                &effective_judge_profile,
            ) {
                Ok(body) => body,
                Err(error) => {
                    compare_feedback.set(error);
                    return;
                }
            };
            *compare_pending.borrow_mut() = true;
            comparing.set(true);
            let mode_label = (*execution_mode).clone();
            compare_feedback.set(
                if mode_label == "live_replay" {
                    lang.text(
                        "Running isolated live sandbox replay A/B comparison…",
                        "正在执行隔离沙箱 Live Replay A/B 对比评测…",
                    )
                } else {
                    lang.text(
                        "Running multi-harness comparison…",
                        "正在执行多 Harness 对比评测…",
                    )
                }
                .to_string(),
            );
            let path = "/api/eval/datasets/{id}/compare".replace("{id}", &effective_dataset);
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
                            .unwrap_or_else(|| {
                                lang.text("none (gate blocked)", "无（门禁拦截）")
                                    .to_string()
                            });
                        compare_feedback.set(format!(
                            "{} {} · mode={mode_label} · ds:{} · recommended={rec}",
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
            let mode = run.details["execution_mode"]
                .as_str()
                .unwrap_or("trajectory_replay");
            let score = run.score.unwrap_or(0.0);
            let passed = run.details["passed_count"].as_i64().unwrap_or(0);
            let total = run.details["case_count"].as_i64().unwrap_or(0);
            let safety = run.details["safety_compliance_rate"]
                .as_f64()
                .unwrap_or(1.0);
            let mut detail = format!(
                "mode={mode} · score={score:.2} ({passed}/{total}) · safety={safety:.2} · ds:{}",
                short_id(&run.dataset_id)
            );
            if let Some(latency) = run.details["live_metrics"]["avg_latency_ms"]
                .as_f64()
                .or_else(|| run.details["avg_latency_ms"].as_f64())
            {
                detail.push_str(&format!(" · latency={latency:.0}ms"));
            }
            if let Some(tokens) = run.details["live_metrics"]["total_tokens"]
                .as_i64()
                .or_else(|| run.details["total_tokens"].as_i64())
            {
                detail.push_str(&format!(" · tokens={tokens}"));
            }
            if let Some(judge_rate) = run.details["live_metrics"]["judge_pass_rate"]
                .as_f64()
                .or_else(|| run.details["judge_pass_rate"].as_f64())
            {
                detail.push_str(&format!(" · judge={judge_rate:.2}"));
            }
            (
                run.status.clone(),
                format!("{adapter} · {}", short_id(&run.id)),
                detail,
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
                    let mode = if entry.execution_mode.is_empty() {
                        "trajectory_replay"
                    } else {
                        entry.execution_mode.as_str()
                    };
                    let title = format!("{} · {}", entry.label, short_id(&entry.eval_run_id));
                    let mut detail = format!(
                        "mode={mode} · score={:.2} (delta {:+.2}) · {}/{} · safety={:.2} · cap={:.2}",
                        entry.score,
                        entry.score_delta_vs_baseline,
                        entry.passed_count,
                        entry.case_count,
                        entry.safety_compliance_rate,
                        entry.capability_compliance_rate,
                    );
                    if let Some(latency) = entry.avg_latency_ms {
                        detail.push_str(&format!(" · latency={latency:.0}ms"));
                    }
                    if let Some(tokens) = entry.total_tokens {
                        detail.push_str(&format!(" · tokens={tokens}"));
                    }
                    if let Some(judge_rate) = entry.judge_pass_rate {
                        detail.push_str(&format!(" · judge={judge_rate:.2}"));
                    }
                    if !entry.gate_failure_reasons.is_empty() {
                        detail.push_str(&format!(
                            " · blocked=[{}]",
                            entry.gate_failure_reasons.join("; ")
                        ));
                    }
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
                        <label for="eval-compare-mode">{ lang.text("Execution mode", "执行模式") }</label>
                        <select
                            id="eval-compare-mode"
                            value={(*execution_mode).clone()}
                            onchange={Callback::from({
                                let execution_mode = execution_mode.clone();
                                let comparison = comparison.clone();
                                let compare_feedback = compare_feedback.clone();
                                move |event: Event| {
                                    execution_mode.set(event.target_unchecked_into::<HtmlSelectElement>().value());
                                    comparison.set(None);
                                    compare_feedback.set(String::new());
                                }
                            })}
                            disabled={*comparing}
                        >
                            <option value="trajectory_replay" selected={*execution_mode == "trajectory_replay"}>
                                { lang.text("trajectory_replay (deterministic offline)", "trajectory_replay（离线确定性轨迹回放）") }
                            </option>
                            <option value="live_replay" selected={*execution_mode == "live_replay"}>
                                { lang.text("live_replay (isolated sandbox A/B)", "live_replay（隔离沙箱实时 A/B 重跑）") }
                            </option>
                        </select>
                        <label for="eval-compare-min-score">{ lang.text("Min score (0.0–1.0)", "最低门禁分（0.0–1.0）") }</label>
                        <input
                            id="eval-compare-min-score"
                            value={(*min_score_input).clone()}
                            placeholder="1.0"
                            oninput={{
                                let min_score_input = min_score_input.clone();
                                Callback::from(move |e: InputEvent| {
                                    if let Some(el) = e.target_dyn_into::<HtmlInputElement>() {
                                        min_score_input.set(el.value());
                                    }
                                })
                            }}
                            disabled={*comparing}
                        />
                        if *execution_mode == "live_replay" {
                            <p class="row-action-note">
                                { lang.text(
                                    "Isolated single-turn provider replay with dry-run policy, SQL, and sandbox path inspection (zero tool side effects).",
                                    "单轮隔离 Provider 重跑 + 策略/SQL/沙箱路径干跑检查（零工具副作用）。",
                                ) }
                            </p>
                            <div class="row-actions">
                                <input
                                    aria-label={lang.text("Timeout seconds", "超时秒数")}
                                    value={(*live_timeout_input).clone()}
                                    placeholder={lang.text("Timeout (s, 1-60)", "超时秒数（1-60）")}
                                    oninput={{
                                        let live_timeout_input = live_timeout_input.clone();
                                        Callback::from(move |e: InputEvent| {
                                            if let Some(el) = e.target_dyn_into::<HtmlInputElement>() {
                                                live_timeout_input.set(el.value());
                                            }
                                        })
                                    }}
                                    disabled={*comparing}
                                />
                                <input
                                    aria-label={lang.text("Max live cases", "最大实时用例数")}
                                    value={(*max_live_cases_input).clone()}
                                    placeholder={lang.text("Max cases (1-50)", "最大用例数（1-50）")}
                                    oninput={{
                                        let max_live_cases_input = max_live_cases_input.clone();
                                        Callback::from(move |e: InputEvent| {
                                            if let Some(el) = e.target_dyn_into::<HtmlInputElement>() {
                                                max_live_cases_input.set(el.value());
                                            }
                                        })
                                    }}
                                    disabled={*comparing}
                                />
                                <input
                                    aria-label={lang.text("Max total tokens", "最大 Token 预算")}
                                    value={(*max_live_tokens_input).clone()}
                                    placeholder={lang.text("Max total tokens (1-1,000,000)", "总 Token 上限（1-1,000,000）")}
                                    oninput={{
                                        let max_live_tokens_input = max_live_tokens_input.clone();
                                        Callback::from(move |e: InputEvent| {
                                            if let Some(el) = e.target_dyn_into::<HtmlInputElement>() {
                                                max_live_tokens_input.set(el.value());
                                            }
                                        })
                                    }}
                                    disabled={*comparing}
                                />
                            </div>
                            <label class="checkbox-inline">
                                <input
                                    type="checkbox"
                                    checked={*use_judge}
                                    onchange={{
                                        let use_judge = use_judge.clone();
                                        Callback::from(move |e: Event| {
                                            use_judge.set(e.target_unchecked_into::<HtmlInputElement>().checked());
                                        })
                                    }}
                                    disabled={*comparing}
                                />
                                { lang.text("Enable HTTP EvalJudge grading", "启用 HTTP EvalJudge 评分") }
                            </label>
                            if let Some(error) = eval_judge_profiles.error.as_ref() {
                                <p role="alert">{ error }</p>
                            }
                            if *use_judge {
                                <label for="eval-compare-judge-profile">{ lang.text("Judge profile", "Judge 配置") }</label>
                                <select
                                    id="eval-compare-judge-profile"
                                    value={effective_judge_profile.clone()}
                                    onchange={{
                                        let judge_profile = judge_profile.clone();
                                        Callback::from(move |event: Event| {
                                            judge_profile.set(event.target_unchecked_into::<HtmlSelectElement>().value());
                                        })
                                    }}
                                    disabled={*comparing}
                                >
                                    <option value="" selected={effective_judge_profile.is_empty()}>
                                        { lang.text("Default server judge profile", "服务端默认 Judge 配置") }
                                    </option>
                                    { for active_judge_profiles.iter().map(|profile| html! {
                                        <option
                                            key={profile.id.clone()}
                                            value={profile.name.clone()}
                                            selected={effective_judge_profile == profile.name}
                                        >
                                            { format!(
                                                "{} ({})",
                                                profile.name,
                                                profile.default_model.as_deref().unwrap_or("default")
                                            ) }
                                        </option>
                                    }) }
                                </select>
                            }
                        }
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

            <FoundryImpactFdePanel
                workflows={props.data.workflow_definitions.data.clone()}
                agents={props.data.agents.data.clone()}
                datasets={eval_datasets.data.clone()}
                lang={lang}
                on_view={props.on_view.clone()}
            />
        </div>
    }
}

#[derive(Properties, Clone, PartialEq)]
struct FoundryImpactFdePanelProps {
    workflows: Vec<WorkflowDefinition>,
    agents: Vec<crate::api::Agent>,
    datasets: Vec<EvalDatasetInfo>,
    lang: UiLang,
    on_view: Callback<View>,
}

#[component]
fn FoundryImpactFdePanel(props: &FoundryImpactFdePanelProps) -> Html {
    let lang = props.lang;
    let polling_enabled = use_state(|| true);
    let dependencies_poll = crate::use_polling::<Vec<FoundryOntologyDependencyInfo>>(
        "/api/foundry/dependencies",
        10_000,
        *polling_enabled,
    );
    let orgs_poll =
        crate::use_polling::<Vec<OrganizationInfo>>("/api/organizations", 30_000, *polling_enabled);
    let admin_denied = is_admin_auth_error(dependencies_poll.error.as_deref())
        || is_admin_auth_error(orgs_poll.error.as_deref());
    let foundry_servers = use_state(Vec::<McpServerInfo>::new);
    let server_discovery_error = use_state(|| None::<String>);
    let server_refresh_nonce = use_state(|| 0u64);
    let server_fetch_gen = use_mut_ref(|| 0u64);
    // Authoritative override with timestamp guard so stale background polls never revert fresh writes.
    let deps_override = use_state(|| None::<(f64, Vec<FoundryOntologyDependencyInfo>)>);
    {
        let polling_enabled = polling_enabled.clone();
        let foundry_servers = foundry_servers.clone();
        let server_discovery_error = server_discovery_error.clone();
        let deps_override = deps_override.clone();
        use_effect_with(
            (
                admin_denied,
                dependencies_poll.updated_at_ms.to_bits(),
                orgs_poll.updated_at_ms.to_bits(),
            ),
            move |(denied, _, _)| {
                if *denied {
                    polling_enabled.set(false);
                    foundry_servers.set(Vec::new());
                    server_discovery_error.set(None);
                    deps_override.set(None);
                }
                || ()
            },
        );
    }

    {
        let foundry_servers = foundry_servers.clone();
        let server_discovery_error = server_discovery_error.clone();
        let server_fetch_gen = server_fetch_gen.clone();
        let org_ids: Vec<String> = orgs_poll.data.iter().map(|org| org.id.clone()).collect();
        let enabled = *polling_enabled && !admin_denied;
        let nonce = *server_refresh_nonce;
        use_effect_with((org_ids, enabled, nonce), move |(org_ids, enabled, _)| {
            let fetch_gen = {
                let mut g = server_fetch_gen.borrow_mut();
                *g = g.wrapping_add(1);
                *g
            };
            if !*enabled || org_ids.is_empty() {
                foundry_servers.set(Vec::new());
                server_discovery_error.set(None);
            } else {
                let org_ids = org_ids.clone();
                let foundry_servers = foundry_servers.clone();
                let server_discovery_error = server_discovery_error.clone();
                let server_fetch_gen = server_fetch_gen.clone();
                spawn_local(async move {
                    let mut discovered = Vec::new();
                    let mut first_error = None::<String>;
                    for org_id in org_ids {
                        if *server_fetch_gen.borrow() != fetch_gen {
                            return;
                        }
                        let teams_path = "/api/organizations/{id}/teams".replace("{id}", &org_id);
                        match api_get::<Vec<TeamInfo>>(&teams_path).await {
                            Ok(teams) => {
                                for team in teams {
                                    if *server_fetch_gen.borrow() != fetch_gen {
                                        return;
                                    }
                                    let mcp_path =
                                        "/api/teams/{id}/mcp-servers".replace("{id}", &team.id);
                                    match api_get::<Vec<McpServerInfo>>(&mcp_path).await {
                                        Ok(servers) => {
                                            for srv in servers {
                                                if srv.status == "active"
                                                    && srv
                                                        .transport
                                                        .trim()
                                                        .eq_ignore_ascii_case("streamable_http")
                                                {
                                                    discovered.push(srv);
                                                }
                                            }
                                        }
                                        Err(error) if first_error.is_none() => {
                                            first_error = Some(error);
                                        }
                                        Err(_) => {}
                                    }
                                }
                            }
                            Err(error) if first_error.is_none() => {
                                first_error = Some(error);
                            }
                            Err(_) => {}
                        }
                    }
                    if *server_fetch_gen.borrow() != fetch_gen {
                        return;
                    }
                    discovered.sort_by(|a, b| a.name.cmp(&b.name).then(a.id.cmp(&b.id)));
                    foundry_servers.set(discovered);
                    server_discovery_error.set(first_error);
                });
            }
            let server_fetch_gen = server_fetch_gen.clone();
            move || {
                let mut g = server_fetch_gen.borrow_mut();
                *g = g.wrapping_add(1);
            }
        });
    }

    let effective_dependencies: Vec<FoundryOntologyDependencyInfo> = match deps_override.as_ref() {
        Some((override_ts, items)) if *override_ts >= dependencies_poll.last_started_at_ms => {
            items.clone()
        }
        _ => dependencies_poll.data.clone(),
    };

    // Shared MCP server selection (dropdown or manual override).
    let selected_server_id = use_state(String::new);
    let custom_server_id = use_state(String::new);

    // Section A: Persistent Ontology Dependency state.
    let dep_ontology_name = use_state(String::new);
    let dep_target_kind = use_state(|| "workflow_definition".to_string());
    let dep_target_id = use_state(String::new);
    let dep_resource_kind = use_state(|| "property".to_string());
    let dep_resource_ref = use_state(String::new);
    let dep_policy_name = use_state(|| "agent_eval_gate".to_string());
    let dep_required_for_gate = use_state(|| true);
    let dep_busy = use_state(|| false);
    let dep_pending = use_mut_ref(|| false);
    let dep_feedback = use_state(String::new);

    // Section B: Cross-repo Impact Analysis & Impact-Driven Evolve state.
    let impact_ontology_name = use_state(String::new);
    let changed_properties = use_state(String::new);
    let changed_interfaces = use_state(String::new);
    let changed_functions = use_state(String::new);
    let changed_actions = use_state(String::new);
    let ontology_release = use_state(String::new);
    let impact_bundle_digest = use_state(String::new);
    let impact_policy = use_state(|| "agent_eval_gate".to_string());
    let impact_min_score = use_state(|| "0.8".to_string());
    let impact_default_agent = use_state(String::new);
    let impact_trigger_evals = use_state(|| false);
    let impact_record_bundle_eval = use_state(|| false);
    let impact_require_matched = use_state(|| true);
    let impact_busy = use_state(|| false);
    let impact_pending = use_mut_ref(|| false);
    let impact_feedback = use_state(String::new);
    let impact_report = use_state(|| None::<FoundryCrossRepoImpactReportInfo>);
    let impact_plan = use_state(|| None::<FoundryImpactEvolvePlanInfo>);
    let impact_evolve_result = use_state(|| None::<FoundryImpactEvolveResultInfo>);

    // Section C: Unified CandidateBundle & Proposal-Only AI FDE state.
    let bundle_name = use_state(String::new);
    let bundle_base_digest = use_state(String::new);
    let bundle_agent_ids = use_state(String::new);
    let bundle_policy_rev_ids = use_state(String::new);
    let bundle_busy = use_state(|| false);
    let bundle_pending = use_mut_ref(|| false);
    let bundle_feedback = use_state(String::new);
    let bundle_receipt = use_state(|| None::<FoundryUnifiedBundleReceiptInfo>);

    let fde_title = use_state(String::new);
    let fde_goal = use_state(String::new);
    let fde_create_bundle = use_state(|| false);
    let fde_run_evolve = use_state(|| true);
    let fde_record_d2_gate = use_state(|| false);
    let fde_busy = use_state(|| false);
    let fde_pending = use_mut_ref(|| false);
    let fde_feedback = use_state(String::new);
    let fde_receipt = use_state(|| None::<FdeChangeProposalReceiptInfo>);
    let fde_list_refresh_nonce = use_state(|| 0u64);

    if admin_denied {
        let retry = {
            let polling_enabled = polling_enabled.clone();
            Callback::from(move |_| polling_enabled.set(true))
        };
        return html! {
            <div class="page-stack">
                <Panel title={lang.text("MDN Foundry Impact, Unified Bundle & AI FDE (Admin Required)", "MDN Foundry 影响面、统一 Bundle 与 AI FDE（需要管理员权限）")}>
                    <p role="status">
                        { lang.text(
                            "Admin permission is required to manage Foundry ontology dependencies, cross-repo impact analysis, unified CandidateBundles, and synthesize new AI FDE proposals. Reviewers with approval permissions can still inspect and review persisted proposals below.",
                            "管理 Foundry 本体依赖、跨仓影响面分析、统一 CandidateBundle 与生成新 AI FDE 提案需要管理员（Admin）权限。具备审批权限的审核人仍可在下方查看并审批已持久化的提案。",
                        ) }
                    </p>
                    <button class="secondary" onclick={retry}>{ lang.text("Retry", "重试") }</button>
                </Panel>
                <PersistedFdeProposalsPanel
                    lang={lang}
                    refresh_nonce={*fde_list_refresh_nonce}
                    latest_created={(*fde_receipt).clone()}
                    on_view={props.on_view.clone()}
                />
            </div>
        };
    }

    let server_options: Vec<String> = foundry_servers.iter().map(|s| s.id.clone()).collect();
    let effective_server_id = if !custom_server_id.trim().is_empty() {
        custom_server_id.trim().to_string()
    } else {
        resolve_selected_option(&selected_server_id, &server_options)
    };

    let target_options: Vec<(String, String)> = if *dep_target_kind == "eval_dataset" {
        props
            .datasets
            .iter()
            .map(|ds| {
                (
                    ds.id.clone(),
                    format!("{} ({})", label_or(&ds.name, &ds.id), short_id(&ds.id)),
                )
            })
            .collect()
    } else {
        props
            .workflows
            .iter()
            .map(|wf| {
                (
                    wf.id.clone(),
                    format!("{} ({})", label_or(&wf.name, &wf.id), short_id(&wf.id)),
                )
            })
            .collect()
    };
    let target_ids: Vec<String> = target_options.iter().map(|(id, _)| id.clone()).collect();
    let effective_target_id = resolve_selected_option(&dep_target_id, &target_ids);

    let on_add_dependency = {
        let effective_server_id = effective_server_id.clone();
        let dep_ontology_name = dep_ontology_name.clone();
        let dep_target_kind = dep_target_kind.clone();
        let effective_target_id = effective_target_id.clone();
        let dep_resource_kind = dep_resource_kind.clone();
        let dep_resource_ref = dep_resource_ref.clone();
        let dep_required_for_gate = dep_required_for_gate.clone();
        let dep_policy_name = dep_policy_name.clone();
        let dep_busy = dep_busy.clone();
        let dep_pending = dep_pending.clone();
        let dep_feedback = dep_feedback.clone();
        let deps_override = deps_override.clone();
        let effective_dependencies_for_add = effective_dependencies.clone();
        Callback::from(move |event: SubmitEvent| {
            event.prevent_default();
            if *dep_pending.borrow() {
                return;
            }
            let body = match build_foundry_dependency_body(
                &effective_server_id,
                &dep_ontology_name,
                &dep_target_kind,
                &effective_target_id,
                &dep_resource_kind,
                &dep_resource_ref,
                *dep_required_for_gate,
                &dep_policy_name,
            ) {
                Ok(body) => body,
                Err(error) => {
                    dep_feedback.set(error);
                    return;
                }
            };
            *dep_pending.borrow_mut() = true;
            dep_busy.set(true);
            dep_feedback.set(
                lang.text(
                    "Registering persistent Foundry ontology dependency…",
                    "正在登记持久化 Foundry 本体依赖关系…",
                )
                .to_string(),
            );
            let dep_busy = dep_busy.clone();
            let dep_pending = dep_pending.clone();
            let dep_feedback = dep_feedback.clone();
            let deps_override = deps_override.clone();
            let dep_resource_ref = dep_resource_ref.clone();
            let current_deps = effective_dependencies_for_add.clone();
            spawn_local(async move {
                match api_post::<FoundryOntologyDependencyInfo, _>(
                    "/api/foundry/dependencies",
                    &body,
                )
                .await
                {
                    Ok(created) => {
                        let ts = js_sys::Date::now();
                        match api_get::<Vec<FoundryOntologyDependencyInfo>>(
                            "/api/foundry/dependencies",
                        )
                        .await
                        {
                            Ok(refreshed) => deps_override.set(Some((ts, refreshed))),
                            Err(_) => {
                                let mut fallback = current_deps;
                                fallback.retain(|item| item.id != created.id);
                                fallback.insert(0, created.clone());
                                deps_override.set(Some((ts, fallback)));
                            }
                        }
                        dep_resource_ref.set(String::new());
                        dep_feedback.set(format!(
                            "{} {} ({}:{} -> {}:{})",
                            lang.text("Dependency registered:", "已登记本体依赖："),
                            short_id(&created.id),
                            created.resource_kind,
                            created.resource_ref,
                            created.target_kind,
                            short_id(&created.target_id),
                        ));
                    }
                    Err(error) => dep_feedback.set(format!(
                        "{} {error}",
                        lang.text("Dependency registration failed:", "本体依赖登记失败：")
                    )),
                }
                *dep_pending.borrow_mut() = false;
                dep_busy.set(false);
            });
        })
    };

    let on_analyze_impact = {
        let effective_server_id = effective_server_id.clone();
        let impact_ontology_name = impact_ontology_name.clone();
        let changed_properties = changed_properties.clone();
        let changed_interfaces = changed_interfaces.clone();
        let changed_functions = changed_functions.clone();
        let changed_actions = changed_actions.clone();
        let ontology_release = ontology_release.clone();
        let impact_bundle_digest = impact_bundle_digest.clone();
        let impact_min_score = impact_min_score.clone();
        let impact_trigger_evals = impact_trigger_evals.clone();
        let impact_require_matched = impact_require_matched.clone();
        let impact_default_agent = impact_default_agent.clone();
        let impact_busy = impact_busy.clone();
        let impact_pending = impact_pending.clone();
        let impact_feedback = impact_feedback.clone();
        let impact_report = impact_report.clone();
        Callback::from(move |_| {
            if *impact_pending.borrow() {
                return;
            }
            let body = match build_foundry_impact_analysis_body(
                &effective_server_id,
                &impact_ontology_name,
                &changed_properties,
                &changed_interfaces,
                &changed_functions,
                &changed_actions,
                &ontology_release,
                &impact_bundle_digest,
                &impact_min_score,
                *impact_trigger_evals,
                *impact_require_matched,
                &impact_default_agent,
            ) {
                Ok(body) => body,
                Err(error) => {
                    impact_feedback.set(error);
                    return;
                }
            };
            *impact_pending.borrow_mut() = true;
            impact_busy.set(true);
            impact_feedback.set(
                lang.text(
                    "Running cross-repo MDN Foundry impact analysis…",
                    "正在执行跨仓 MDN Foundry 影响面分析…",
                )
                .to_string(),
            );
            let impact_busy = impact_busy.clone();
            let impact_pending = impact_pending.clone();
            let impact_feedback = impact_feedback.clone();
            let impact_report = impact_report.clone();
            spawn_local(async move {
                match api_post::<FoundryCrossRepoImpactReportInfo, _>(
                    "/api/foundry/impact-analysis",
                    &body,
                )
                .await
                {
                    Ok(report) => {
                        impact_feedback.set(format!(
                            "{} workflows={} · required_datasets={} · all_passed={} · digest={}",
                            lang.text("Impact analysis confirmed:", "影响面分析已完成："),
                            report.gate_summary.impacted_workflow_count,
                            report.gate_summary.required_dataset_count,
                            report.gate_summary.all_required_evals_passed,
                            short_id(&report.impact_digest),
                        ));
                        impact_report.set(Some(report));
                    }
                    Err(error) => impact_feedback.set(format!(
                        "{} {error}",
                        lang.text("Impact analysis failed:", "影响面分析失败：")
                    )),
                }
                *impact_pending.borrow_mut() = false;
                impact_busy.set(false);
            });
        })
    };

    let on_plan_impact_evolve = {
        let effective_server_id = effective_server_id.clone();
        let changed_properties = changed_properties.clone();
        let changed_interfaces = changed_interfaces.clone();
        let changed_functions = changed_functions.clone();
        let changed_actions = changed_actions.clone();
        let ontology_release = ontology_release.clone();
        let impact_busy = impact_busy.clone();
        let impact_pending = impact_pending.clone();
        let impact_feedback = impact_feedback.clone();
        let impact_plan = impact_plan.clone();
        Callback::from(move |_| {
            if *impact_pending.borrow() {
                return;
            }
            let body = match build_foundry_impact_plan_body(
                &effective_server_id,
                &changed_properties,
                &changed_interfaces,
                &changed_functions,
                &changed_actions,
                &ontology_release,
            ) {
                Ok(body) => body,
                Err(error) => {
                    impact_feedback.set(error);
                    return;
                }
            };
            *impact_pending.borrow_mut() = true;
            impact_busy.set(true);
            impact_feedback.set(
                lang.text(
                    "Computing impact-driven Evolve target plan…",
                    "正在计算影响面驱动的 Evolve 目标计划…",
                )
                .to_string(),
            );
            let impact_busy = impact_busy.clone();
            let impact_pending = impact_pending.clone();
            let impact_feedback = impact_feedback.clone();
            let impact_plan = impact_plan.clone();
            spawn_local(async move {
                match api_post::<FoundryImpactEvolvePlanInfo, _>(
                    "/api/eval/foundry-impact-plan",
                    &body,
                )
                .await
                {
                    Ok(plan) => {
                        impact_feedback.set(format!(
                            "{} affected_rids={} · matched_targets={} · digest={}",
                            lang.text("Impact Evolve plan confirmed:", "Evolve 影响计划已确认："),
                            plan.affected_rids.len(),
                            plan.matched_targets.len(),
                            short_id(&plan.impact_digest),
                        ));
                        impact_plan.set(Some(plan));
                    }
                    Err(error) => impact_feedback.set(format!(
                        "{} {error}",
                        lang.text("Impact Evolve plan failed:", "影响面计划生成失败：")
                    )),
                }
                *impact_pending.borrow_mut() = false;
                impact_busy.set(false);
            });
        })
    };

    let on_run_impact_evolve = {
        let effective_server_id = effective_server_id.clone();
        let changed_properties = changed_properties.clone();
        let changed_interfaces = changed_interfaces.clone();
        let changed_functions = changed_functions.clone();
        let changed_actions = changed_actions.clone();
        let ontology_release = ontology_release.clone();
        let impact_min_score = impact_min_score.clone();
        let impact_bundle_digest = impact_bundle_digest.clone();
        let impact_policy = impact_policy.clone();
        let impact_record_bundle_eval = impact_record_bundle_eval.clone();
        let impact_require_matched = impact_require_matched.clone();
        let impact_busy = impact_busy.clone();
        let impact_pending = impact_pending.clone();
        let impact_feedback = impact_feedback.clone();
        let impact_evolve_result = impact_evolve_result.clone();
        Callback::from(move |_| {
            if *impact_pending.borrow() {
                return;
            }
            let body = match build_foundry_impact_evolve_body(
                &effective_server_id,
                &changed_properties,
                &changed_interfaces,
                &changed_functions,
                &changed_actions,
                &ontology_release,
                &impact_min_score,
                &impact_bundle_digest,
                &impact_policy,
                *impact_record_bundle_eval,
                *impact_require_matched,
            ) {
                Ok(body) => body,
                Err(error) => {
                    impact_feedback.set(error);
                    return;
                }
            };
            *impact_pending.borrow_mut() = true;
            impact_busy.set(true);
            impact_feedback.set(
                lang.text(
                    "Running impact-driven Evolve evaluations…",
                    "正在执行影响面驱动的 Evolve 评测闭环…",
                )
                .to_string(),
            );
            let impact_busy = impact_busy.clone();
            let impact_pending = impact_pending.clone();
            let impact_feedback = impact_feedback.clone();
            let impact_evolve_result = impact_evolve_result.clone();
            spawn_local(async move {
                match api_post::<FoundryImpactEvolveResultInfo, _>(
                    "/api/eval/foundry-impact-evolve",
                    &body,
                )
                .await
                {
                    Ok(result) => {
                        impact_feedback.set(format!(
                            "{} overall_passed={} · runs={} · bundle_recorded={} · suite_digest={}",
                            lang.text("Impact Evolve confirmed:", "影响面 Evolve 已确认："),
                            result.overall_passed,
                            result.executions.len(),
                            result.bundle_evaluation_recorded,
                            short_id(&result.eval_suite_digest),
                        ));
                        impact_evolve_result.set(Some(result));
                    }
                    Err(error) => impact_feedback.set(format!(
                        "{} {error}",
                        lang.text("Impact Evolve failed:", "影响面 Evolve 执行失败：")
                    )),
                }
                *impact_pending.borrow_mut() = false;
                impact_busy.set(false);
            });
        })
    };

    let on_stage_unified_bundle = {
        let effective_server_id = effective_server_id.clone();
        let bundle_name = bundle_name.clone();
        let ontology_release = ontology_release.clone();
        let bundle_base_digest = bundle_base_digest.clone();
        let bundle_agent_ids = bundle_agent_ids.clone();
        let bundle_policy_rev_ids = bundle_policy_rev_ids.clone();
        let bundle_busy = bundle_busy.clone();
        let bundle_pending = bundle_pending.clone();
        let bundle_feedback = bundle_feedback.clone();
        let bundle_receipt = bundle_receipt.clone();
        Callback::from(move |event: SubmitEvent| {
            event.prevent_default();
            if *bundle_pending.borrow() {
                return;
            }
            let body = match build_foundry_unified_bundle_body(
                &effective_server_id,
                &bundle_name,
                &ontology_release,
                &bundle_base_digest,
                &bundle_agent_ids,
                &bundle_policy_rev_ids,
            ) {
                Ok(body) => body,
                Err(error) => {
                    bundle_feedback.set(error);
                    return;
                }
            };
            *bundle_pending.borrow_mut() = true;
            bundle_busy.set(true);
            bundle_feedback.set(
                lang.text(
                    "Staging unified CandidateBundle in MDN Foundry…",
                    "正在向 MDN Foundry 暂存统一 CandidateBundle…",
                )
                .to_string(),
            );
            let bundle_busy = bundle_busy.clone();
            let bundle_pending = bundle_pending.clone();
            let bundle_feedback = bundle_feedback.clone();
            let bundle_receipt = bundle_receipt.clone();
            spawn_local(async move {
                match api_post::<FoundryUnifiedBundleReceiptInfo, _>(
                    "/api/eval/foundry-unified-bundle",
                    &body,
                )
                .await
                {
                    Ok(confirmed) => {
                        bundle_feedback.set(format!(
                            "{} {} · digest={} · staged_agents={}",
                            lang.text(
                                "Unified CandidateBundle staged:",
                                "统一 CandidateBundle 已暂存："
                            ),
                            confirmed.bundle_rid,
                            confirmed.bundle_digest,
                            confirmed.staged_agent_versions.len(),
                        ));
                        bundle_receipt.set(Some(confirmed));
                    }
                    Err(error) => bundle_feedback.set(format!(
                        "{} {error}",
                        lang.text(
                            "Unified CandidateBundle failed:",
                            "统一 CandidateBundle 暂存失败："
                        )
                    )),
                }
                *bundle_pending.borrow_mut() = false;
                bundle_busy.set(false);
            });
        })
    };

    let on_create_fde_proposal = {
        let effective_server_id = effective_server_id.clone();
        let fde_title = fde_title.clone();
        let fde_goal = fde_goal.clone();
        let changed_properties = changed_properties.clone();
        let changed_interfaces = changed_interfaces.clone();
        let changed_functions = changed_functions.clone();
        let changed_actions = changed_actions.clone();
        let ontology_release = ontology_release.clone();
        let bundle_name = bundle_name.clone();
        let bundle_base_digest = bundle_base_digest.clone();
        let impact_policy = impact_policy.clone();
        let impact_min_score = impact_min_score.clone();
        let fde_create_bundle = fde_create_bundle.clone();
        let fde_run_evolve = fde_run_evolve.clone();
        let fde_record_d2_gate = fde_record_d2_gate.clone();
        let fde_busy = fde_busy.clone();
        let fde_pending = fde_pending.clone();
        let fde_feedback = fde_feedback.clone();
        let fde_receipt = fde_receipt.clone();
        let fde_list_refresh_nonce = fde_list_refresh_nonce.clone();
        Callback::from(move |event: SubmitEvent| {
            event.prevent_default();
            if *fde_pending.borrow() {
                return;
            }
            let effective_fde_policy = if *fde_record_d2_gate {
                if !*fde_create_bundle || !*fde_run_evolve {
                    fde_feedback.set(
                        lang.text(
                            "Recording a Foundry D2 gate attestation requires both 'Stage CandidateBundle draft' and 'Run impact Evolve checks'.",
                            "写入 Foundry D2 门禁认证需同时勾选「同步暂存 CandidateBundle 草案」和「执行影响面 Evolve 检查」。",
                        )
                        .to_string(),
                    );
                    return;
                }
                if impact_policy.trim().is_empty() {
                    fde_feedback.set(
                        lang.text(
                            "Set a policy name in the Impact panel before enabling Foundry D2 gate attestation.",
                            "启用 Foundry D2 门禁认证前，请先在影响面面板填写策略名（policy）。",
                        )
                        .to_string(),
                    );
                    return;
                }
                impact_policy.trim()
            } else {
                ""
            };
            let body = match build_fde_proposal_body(
                &effective_server_id,
                &fde_title,
                &fde_goal,
                &changed_properties,
                &changed_interfaces,
                &changed_functions,
                &changed_actions,
                &ontology_release,
                &bundle_name,
                &bundle_base_digest,
                effective_fde_policy,
                &impact_min_score,
                *fde_create_bundle,
                *fde_run_evolve,
            ) {
                Ok(body) => body,
                Err(error) => {
                    fde_feedback.set(error);
                    return;
                }
            };
            *fde_pending.borrow_mut() = true;
            fde_busy.set(true);
            fde_feedback.set(
                lang.text(
                    "Synthesizing proposal-only AI FDE change dossier…",
                    "正在生成仅提案模式的 AI FDE 变更方案…",
                )
                .to_string(),
            );
            let fde_busy = fde_busy.clone();
            let fde_pending = fde_pending.clone();
            let fde_feedback = fde_feedback.clone();
            let fde_receipt = fde_receipt.clone();
            let fde_list_refresh_nonce = fde_list_refresh_nonce.clone();
            spawn_local(async move {
                match api_post::<FdeChangeProposalReceiptInfo, _>("/api/fde/proposals", &body).await
                {
                    Ok(confirmed) => {
                        fde_feedback.set(format!(
                            "{} {} · status={} · approval_required={} · blockers={}",
                            lang.text("AI FDE proposal synthesized:", "AI FDE 提案已生成："),
                            short_id(confirmed.effective_id()),
                            confirmed.status,
                            confirmed.approval_required,
                            confirmed.blocking_reasons.len(),
                        ));
                        fde_receipt.set(Some(confirmed));
                        fde_list_refresh_nonce.set(fde_list_refresh_nonce.wrapping_add(1));
                    }
                    Err(error) => fde_feedback.set(format!(
                        "{} {error}",
                        lang.text("AI FDE proposal failed:", "AI FDE 提案生成失败：")
                    )),
                }
                *fde_pending.borrow_mut() = false;
                fde_busy.set(false);
            });
        })
    };

    html! {
        <div class="page-stack">
            <Panel title={lang.text("MDN Foundry Control Plane (Dependencies, Impact Evolve, Unified Bundle & AI FDE)", "MDN Foundry 联动控制面（依赖绑定、影响面 Evolve、统一 Bundle 与 AI FDE）")}>
                <p class="row-action-note">
                    { lang.text(
                        "Select an active governed Streamable HTTP MDN Foundry MCP server shared across dependency bindings, cross-repo impact analysis, unified CandidateBundle staging, and proposal-only AI FDE.",
                        "选择受治理且处于 active 状态的 Streamable HTTP MDN Foundry MCP 服务器，用于下方的依赖绑定、跨仓影响面分析、统一 CandidateBundle 暂存与仅提案模式 AI FDE。",
                    ) }
                </p>
                if let Some(error) = orgs_poll.error.as_ref() {
                    <p role="alert">{ error }</p>
                }
                if let Some(error) = server_discovery_error.as_ref() {
                    <p role="alert">{ error }</p>
                }
                <div class="row-actions">
                    <select
                        aria-label={lang.text("Foundry MCP server", "Foundry MCP 服务器")}
                        value={resolve_selected_option(&selected_server_id, &server_options)}
                        onchange={{
                            let selected_server_id = selected_server_id.clone();
                            let custom_server_id = custom_server_id.clone();
                            Callback::from(move |e: Event| {
                                selected_server_id.set(e.target_unchecked_into::<HtmlSelectElement>().value());
                                custom_server_id.set(String::new());
                            })
                        }}
                    >
                        if foundry_servers.is_empty() {
                            <option value="">{ lang.text("No active streamable_http MCP servers discovered", "未发现 active 的 streamable_http MCP 服务器") }</option>
                        } else {
                            { for foundry_servers.iter().map(|srv| html! {
                                <option
                                    key={srv.id.clone()}
                                    value={srv.id.clone()}
                                    selected={srv.id == resolve_selected_option(&selected_server_id, &server_options)}
                                >
                                    { format!(
                                        "{} · {} ({})",
                                        label_or(&srv.name, &srv.id),
                                        srv.config["pinned_ontology"]
                                            .as_str()
                                            .unwrap_or(lang.text("unpinned", "未固定本体")),
                                        short_id(&srv.id)
                                    ) }
                                </option>
                            }) }
                        }
                    </select>
                    <input
                        value={(*custom_server_id).clone()}
                        placeholder={lang.text("Or override MCP server UUID", "或手动指定 MCP 服务器 UUID")}
                        oninput={{
                            let custom_server_id = custom_server_id.clone();
                            Callback::from(move |e: InputEvent| {
                                if let Some(el) = e.target_dyn_into::<HtmlInputElement>() {
                                    custom_server_id.set(el.value());
                                }
                            })
                        }}
                    />
                    <button
                        type="button"
                        class="secondary"
                        onclick={{
                            let server_refresh_nonce = server_refresh_nonce.clone();
                            Callback::from(move |_| {
                                server_refresh_nonce.set((*server_refresh_nonce).wrapping_add(1));
                            })
                        }}
                    >
                        { lang.text("Refresh servers", "刷新服务器列表") }
                    </button>
                </div>
            </Panel>

            <div class="page-grid">
                <Panel title={lang.text("Persistent Ontology Dependencies", "持久化本体依赖绑定")}>
                    if let Some(error) = dependencies_poll.error.as_ref() {
                        <p role="alert">{ error }</p>
                    }
                    <form class="form-stack" onsubmit={on_add_dependency}>
                        <div class="row-actions">
                            <select
                                aria-label={lang.text("Target kind", "目标类型")}
                                value={(*dep_target_kind).clone()}
                                onchange={{
                                    let dep_target_kind = dep_target_kind.clone();
                                    let dep_target_id = dep_target_id.clone();
                                    Callback::from(move |e: Event| {
                                        dep_target_kind.set(e.target_unchecked_into::<HtmlSelectElement>().value());
                                        dep_target_id.set(String::new());
                                    })
                                }}
                                disabled={*dep_busy}
                            >
                                { for FOUNDRY_DEPENDENCY_TARGET_KINDS.iter().map(|kind| html! {
                                    <option key={*kind} value={*kind} selected={*dep_target_kind == *kind}>{ *kind }</option>
                                }) }
                            </select>
                            <select
                                aria-label={lang.text("Target resource", "绑定目标")}
                                value={effective_target_id.clone()}
                                onchange={{
                                    let dep_target_id = dep_target_id.clone();
                                    Callback::from(move |e: Event| {
                                        dep_target_id.set(e.target_unchecked_into::<HtmlSelectElement>().value());
                                    })
                                }}
                                disabled={*dep_busy || target_options.is_empty()}
                            >
                                if target_options.is_empty() {
                                    <option value="">{ lang.text("No matching targets", "暂无可选目标") }</option>
                                } else {
                                    { for target_options.iter().map(|(id, label)| html! {
                                        <option key={id.clone()} value={id.clone()} selected={id == &effective_target_id}>{ label }</option>
                                    }) }
                                }
                            </select>
                        </div>
                        <div class="row-actions">
                            <select
                                aria-label={lang.text("Ontology resource kind", "本体资源类型")}
                                value={(*dep_resource_kind).clone()}
                                onchange={{
                                    let dep_resource_kind = dep_resource_kind.clone();
                                    Callback::from(move |e: Event| {
                                        dep_resource_kind.set(e.target_unchecked_into::<HtmlSelectElement>().value());
                                    })
                                }}
                                disabled={*dep_busy}
                            >
                                { for FOUNDRY_DEPENDENCY_RESOURCE_KINDS.iter().map(|kind| html! {
                                    <option key={*kind} value={*kind} selected={*dep_resource_kind == *kind}>{ *kind }</option>
                                }) }
                            </select>
                            <input
                                value={(*dep_resource_ref).clone()}
                                placeholder={lang.text("Resource ref (e.g. Opportunity.stage)", "本体资源标识（如 Opportunity.stage）")}
                                oninput={{
                                    let dep_resource_ref = dep_resource_ref.clone();
                                    Callback::from(move |e: InputEvent| {
                                        if let Some(el) = e.target_dyn_into::<HtmlInputElement>() {
                                            dep_resource_ref.set(el.value());
                                        }
                                    })
                                }}
                                disabled={*dep_busy}
                            />
                        </div>
                        <div class="row-actions">
                            <input
                                value={(*dep_ontology_name).clone()}
                                placeholder={lang.text("Ontology name (optional if pinned)", "本体名称（已固定时可留空）")}
                                oninput={{
                                    let dep_ontology_name = dep_ontology_name.clone();
                                    Callback::from(move |e: InputEvent| {
                                        if let Some(el) = e.target_dyn_into::<HtmlInputElement>() {
                                            dep_ontology_name.set(el.value());
                                        }
                                    })
                                }}
                                disabled={*dep_busy}
                            />
                            <input
                                value={(*dep_policy_name).clone()}
                                placeholder="agent_eval_gate"
                                oninput={{
                                    let dep_policy_name = dep_policy_name.clone();
                                    Callback::from(move |e: InputEvent| {
                                        if let Some(el) = e.target_dyn_into::<HtmlInputElement>() {
                                            dep_policy_name.set(el.value());
                                        }
                                    })
                                }}
                                disabled={*dep_busy}
                            />
                        </div>
                        <label class="checkbox-inline">
                            <input
                                type="checkbox"
                                checked={*dep_required_for_gate}
                                onchange={{
                                    let dep_required_for_gate = dep_required_for_gate.clone();
                                    Callback::from(move |e: Event| {
                                        dep_required_for_gate.set(e.target_unchecked_into::<HtmlInputElement>().checked());
                                    })
                                }}
                                disabled={*dep_busy}
                            />
                            { lang.text("Required for D2 release gate", "作为 D2 发布门禁必检依赖") }
                        </label>
                        <div>
                            <button type="submit" disabled={*dep_busy || effective_server_id.is_empty() || effective_target_id.is_empty()}>
                                { lang.text("Bind Dependency", "绑定本体依赖") }
                            </button>
                        </div>
                        if !dep_feedback.is_empty() {
                            <p role="status" aria-live="polite">{ &*dep_feedback }</p>
                        }
                    </form>
                    <div class="rows">
                        { for effective_dependencies.iter().take(15).map(|dep| {
                            let dep_id = dep.id.clone();
                            let on_delete = {
                                let dep_busy = dep_busy.clone();
                                let dep_pending = dep_pending.clone();
                                let dep_feedback = dep_feedback.clone();
                                let deps_override = deps_override.clone();
                                let current_deps = effective_dependencies.clone();
                                Callback::from(move |_| {
                                    if *dep_pending.borrow() {
                                        return;
                                    }
                                    *dep_pending.borrow_mut() = true;
                                    dep_busy.set(true);
                                    let path = "/api/foundry/dependencies/{id}"
                                        .replace("{id}", &dep_id);
                                    let dep_busy = dep_busy.clone();
                                    let dep_pending = dep_pending.clone();
                                    let dep_feedback = dep_feedback.clone();
                                    let deps_override = deps_override.clone();
                                    let current_deps = current_deps.clone();
                                    spawn_local(async move {
                                        match api_delete::<FoundryOntologyDependencyInfo>(&path).await {
                                            Ok(deleted) => {
                                                let ts = js_sys::Date::now();
                                                match api_get::<Vec<FoundryOntologyDependencyInfo>>(
                                                    "/api/foundry/dependencies",
                                                )
                                                .await
                                                {
                                                    Ok(refreshed) => {
                                                        deps_override.set(Some((ts, refreshed)));
                                                    }
                                                    Err(_) => {
                                                        let mut fallback = current_deps;
                                                        fallback.retain(|item| item.id != deleted.id);
                                                        deps_override.set(Some((ts, fallback)));
                                                    }
                                                }
                                                dep_feedback.set(format!(
                                                    "{} {}",
                                                    lang.text("Dependency removed:", "已删除本体依赖："),
                                                    short_id(&deleted.id),
                                                ));
                                            }
                                            Err(error) => dep_feedback.set(format!(
                                                "{} {error}",
                                                lang.text("Dependency removal failed:", "删除本体依赖失败：")
                                            )),
                                        }
                                        *dep_pending.borrow_mut() = false;
                                        dep_busy.set(false);
                                    });
                                })
                            };
                            html! {
                                <article class="row" key={dep.id.clone()}>
                                    <div>
                                        <strong>{ format!("{}:{} -> {}", dep.resource_kind, dep.resource_ref, dep.target_kind) }</strong>
                                        <span>{ format!(
                                            "ontology={} · target:{} · gate={}{}",
                                            dep.ontology_name,
                                            short_id(&dep.target_id),
                                            if dep.required_for_gate { "required" } else { "advisory" },
                                            dep.policy_name.as_deref().map(|p| format!(" · policy={p}")).unwrap_or_default()
                                        ) }</span>
                                    </div>
                                    <button class="action-danger" disabled={*dep_busy} onclick={on_delete}>
                                        { lang.text("Delete", "删除") }
                                    </button>
                                </article>
                            }
                        }) }
                    </div>
                    if effective_dependencies.is_empty() {
                        <p class="empty">{ lang.text("No Foundry ontology dependencies registered.", "尚未登记 Foundry 本体依赖。") }</p>
                    }
                </Panel>

                <Panel title={lang.text("Cross-Repo Impact Analysis & Impact-Driven Evolve", "跨仓影响面分析与影响驱动 Evolve")}>
                    <div class="form-stack">
                        <input
                            value={(*changed_properties).clone()}
                            placeholder={lang.text("Changed properties (CSV: Opportunity.stage, Opportunity.amount)", "变更属性（逗号分隔：Opportunity.stage, Opportunity.amount）")}
                            oninput={{
                                let changed_properties = changed_properties.clone();
                                Callback::from(move |e: InputEvent| {
                                    if let Some(el) = e.target_dyn_into::<HtmlInputElement>() {
                                        changed_properties.set(el.value());
                                    }
                                })
                            }}
                            disabled={*impact_busy}
                        />
                        <div class="row-actions">
                            <input
                                value={(*changed_interfaces).clone()}
                                placeholder={lang.text("Changed interfaces (CSV)", "变更接口（逗号分隔）")}
                                oninput={{
                                    let changed_interfaces = changed_interfaces.clone();
                                    Callback::from(move |e: InputEvent| {
                                        if let Some(el) = e.target_dyn_into::<HtmlInputElement>() {
                                            changed_interfaces.set(el.value());
                                        }
                                    })
                                }}
                                disabled={*impact_busy}
                            />
                            <input
                                value={(*changed_functions).clone()}
                                placeholder={lang.text("Changed functions (CSV)", "变更函数（逗号分隔）")}
                                oninput={{
                                    let changed_functions = changed_functions.clone();
                                    Callback::from(move |e: InputEvent| {
                                        if let Some(el) = e.target_dyn_into::<HtmlInputElement>() {
                                            changed_functions.set(el.value());
                                        }
                                    })
                                }}
                                disabled={*impact_busy}
                            />
                            <input
                                value={(*changed_actions).clone()}
                                placeholder={lang.text("Changed actions (CSV)", "变更动作（逗号分隔）")}
                                oninput={{
                                    let changed_actions = changed_actions.clone();
                                    Callback::from(move |e: InputEvent| {
                                        if let Some(el) = e.target_dyn_into::<HtmlInputElement>() {
                                            changed_actions.set(el.value());
                                        }
                                    })
                                }}
                                disabled={*impact_busy}
                            />
                        </div>
                        <div class="row-actions">
                            <input
                                value={(*impact_ontology_name).clone()}
                                placeholder={lang.text("Ontology name (required for unpinned server)", "本体名称（未固定本体的服务器必填）")}
                                oninput={{
                                    let impact_ontology_name = impact_ontology_name.clone();
                                    Callback::from(move |e: InputEvent| {
                                        if let Some(el) = e.target_dyn_into::<HtmlInputElement>() {
                                            impact_ontology_name.set(el.value());
                                        }
                                    })
                                }}
                                disabled={*impact_busy}
                            />
                            <input
                                value={(*ontology_release).clone()}
                                placeholder={lang.text("Ontology release (e.g. 0.3.0)", "本体发布版本（如 0.3.0）")}
                                oninput={{
                                    let ontology_release = ontology_release.clone();
                                    Callback::from(move |e: InputEvent| {
                                        if let Some(el) = e.target_dyn_into::<HtmlInputElement>() {
                                            ontology_release.set(el.value());
                                        }
                                    })
                                }}
                                disabled={*impact_busy}
                            />
                        </div>
                        <div class="row-actions">
                            <input
                                value={(*impact_min_score).clone()}
                                placeholder="0.8"
                                oninput={{
                                    let impact_min_score = impact_min_score.clone();
                                    Callback::from(move |e: InputEvent| {
                                        if let Some(el) = e.target_dyn_into::<HtmlInputElement>() {
                                            impact_min_score.set(el.value());
                                        }
                                    })
                                }}
                                disabled={*impact_busy}
                            />
                            <input
                                value={(*impact_policy).clone()}
                                placeholder="agent_eval_gate"
                                oninput={{
                                    let impact_policy = impact_policy.clone();
                                    Callback::from(move |e: InputEvent| {
                                        if let Some(el) = e.target_dyn_into::<HtmlInputElement>() {
                                            impact_policy.set(el.value());
                                        }
                                    })
                                }}
                                disabled={*impact_busy}
                            />
                        </div>
                        <input
                            value={(*impact_bundle_digest).clone()}
                            placeholder={lang.text("Optional 64-hex bundle_digest (required if recording bundle evaluation)", "可选 64 位 bundle_digest（写入 Foundry 门禁认证时必填）")}
                            oninput={{
                                let impact_bundle_digest = impact_bundle_digest.clone();
                                Callback::from(move |e: InputEvent| {
                                    if let Some(el) = e.target_dyn_into::<HtmlInputElement>() {
                                        impact_bundle_digest.set(el.value());
                                    }
                                })
                            }}
                            disabled={*impact_busy}
                        />
                        <select
                            aria-label={lang.text("Default agent for impact evals", "影响面评测默认智能体")}
                            value={(*impact_default_agent).clone()}
                            onchange={{
                                let impact_default_agent = impact_default_agent.clone();
                                Callback::from(move |e: Event| {
                                    impact_default_agent.set(e.target_unchecked_into::<HtmlSelectElement>().value());
                                })
                            }}
                            disabled={*impact_busy}
                        >
                            <option value="" selected={impact_default_agent.is_empty()}>
                                { lang.text("Default agent (optional)", "默认智能体（可选）") }
                            </option>
                            { for props.agents.iter().map(|agent| html! {
                                <option key={agent.id.clone()} value={agent.id.clone()} selected={*impact_default_agent == agent.id}>
                                    { label_or(&agent.name, &agent.id) }
                                </option>
                            }) }
                        </select>
                        <div class="row-actions">
                            <label class="checkbox-inline">
                                <input
                                    type="checkbox"
                                    checked={*impact_trigger_evals}
                                    onchange={{
                                        let impact_trigger_evals = impact_trigger_evals.clone();
                                        Callback::from(move |e: Event| {
                                            impact_trigger_evals.set(e.target_unchecked_into::<HtmlInputElement>().checked());
                                        })
                                    }}
                                    disabled={*impact_busy}
                                />
                                { lang.text("Trigger linked evals", "触发关联评测") }
                            </label>
                            <label class="checkbox-inline">
                                <input
                                    type="checkbox"
                                    checked={*impact_record_bundle_eval}
                                    onchange={{
                                        let impact_record_bundle_eval = impact_record_bundle_eval.clone();
                                        Callback::from(move |e: Event| {
                                            impact_record_bundle_eval.set(e.target_unchecked_into::<HtmlInputElement>().checked());
                                        })
                                    }}
                                    disabled={*impact_busy}
                                />
                                { lang.text("Record Foundry D2 evaluation", "回写 Foundry D2 评估") }
                            </label>
                            <label class="checkbox-inline">
                                <input
                                    type="checkbox"
                                    checked={*impact_require_matched}
                                    onchange={{
                                        let impact_require_matched = impact_require_matched.clone();
                                        Callback::from(move |e: Event| {
                                            impact_require_matched.set(e.target_unchecked_into::<HtmlInputElement>().checked());
                                        })
                                    }}
                                    disabled={*impact_busy}
                                />
                                { lang.text("Fail closed if 0 targets match", "无命中目标时 fail-closed") }
                            </label>
                        </div>
                        <div class="row-actions">
                            <button class="secondary" disabled={*impact_busy || effective_server_id.is_empty()} onclick={on_analyze_impact}>
                                { lang.text("Analyze Impact", "跨仓影响分析") }
                            </button>
                            <button class="secondary" disabled={*impact_busy || effective_server_id.is_empty()} onclick={on_plan_impact_evolve}>
                                { lang.text("Preview Evolve Plan", "预览 Evolve 计划") }
                            </button>
                            <button disabled={*impact_busy || effective_server_id.is_empty()} onclick={on_run_impact_evolve}>
                                { lang.text("Run Impact Evolve", "执行影响面 Evolve") }
                            </button>
                        </div>
                        if !impact_feedback.is_empty() {
                            <p role="status" aria-live="polite">{ &*impact_feedback }</p>
                        }
                        if let Some(report) = impact_report.as_ref() {
                            <p class="row-action-note">{ format!(
                                "{} ({}) · affected_rids={} · workflows={} · required_datasets={} · advisory_datasets={} · all_passed={}",
                                lang.text("Impact Report", "影响面报告"),
                                report.ontology_name,
                                report.foundry_impact.affected_rids.len(),
                                report.gate_summary.impacted_workflow_count,
                                report.gate_summary.required_dataset_count,
                                report.gate_summary.advisory_dataset_count,
                                report.gate_summary.all_required_evals_passed
                            ) }</p>
                            <Rows
                                empty={lang.text("No impacted workflows.", "无受影响工作流。")}
                                rows={report.impacted_workflows.iter().map(|wf| (
                                    wf.release_state.clone(),
                                    format!("{} ({})", wf.name, wf.workflow_rid),
                                    format!("matched=[{}]", wf.matched_resources.join(", "))
                                )).collect::<Vec<_>>()}
                            />
                            if !report.required_eval_datasets.is_empty() {
                                <Rows
                                    empty={lang.text("No linked eval datasets.", "无关联评测数据集。")}
                                    rows={report.required_eval_datasets.iter().map(|ds| (
                                        if ds.required_for_gate { "required".to_string() } else { "advisory".to_string() },
                                        format!("{} ({})", ds.name, ds.dataset_rid),
                                        format!(
                                            "latest={} ({}) · reasons=[{}]",
                                            ds.latest_eval_status.as_deref().unwrap_or("-"),
                                            ds.latest_eval_score.map(|s| format!("{s:.2}")).unwrap_or_else(|| "-".to_string()),
                                            ds.match_reasons.join(", ")
                                        )
                                    )).collect::<Vec<_>>()}
                                />
                            }
                            if !report.triggered_eval_runs.is_empty() {
                                <Rows
                                    empty={lang.text("No triggered eval runs.", "无触发评测运行。")}
                                    rows={report.triggered_eval_runs.iter().map(|run| (
                                        if run.passed { "verified".to_string() } else { run.status.clone() },
                                        format!(
                                            "{} · run:{}",
                                            run.dataset_name,
                                            run.eval_run_id.as_deref().map(short_id).unwrap_or_else(|| "-".to_string())
                                        ),
                                        format!(
                                            "score={} · passed={}{}",
                                            run.score.map(|s| format!("{s:.2}")).unwrap_or_else(|| "-".to_string()),
                                            run.passed,
                                            run.reason.as_deref().map(|r| format!(" · reason={r}")).unwrap_or_default()
                                        )
                                    )).collect::<Vec<_>>()}
                                />
                            }
                        }
                        if let Some(plan) = impact_plan.as_ref() {
                            <p class="row-action-note">{ format!(
                                "{} · server={} · affected_rids={} · matched_targets={}",
                                lang.text("Evolve Plan", "Evolve 计划"),
                                plan.mcp_server_rid,
                                plan.affected_rids.len(),
                                plan.matched_targets.len()
                            ) }</p>
                            <Rows
                                empty={lang.text("No matched eval targets.", "无命中评测目标。")}
                                rows={plan.matched_targets.iter().map(|t| (
                                    "planned".to_string(),
                                    format!("{} -> {}", t.agent_name, t.dataset_name),
                                    format!("rids=[{}]", t.matched_rids.join(", "))
                                )).collect::<Vec<_>>()}
                            />
                        }
                        if let Some(res) = impact_evolve_result.as_ref() {
                            <p class="row-action-note">{ format!(
                                "{} · overall_passed={} · min_score={:.2} · suite_digest={} · bundle_recorded={}",
                                lang.text("Evolve Result", "Evolve 结果"),
                                res.overall_passed,
                                res.min_score,
                                short_id(&res.eval_suite_digest),
                                res.bundle_evaluation_recorded
                            ) }</p>
                            <Rows
                                empty={lang.text("No executions recorded.", "无评测执行结果。")}
                                rows={res.executions.iter().map(|ex| (
                                    if ex.passed { "verified".to_string() } else { "failed".to_string() },
                                    format!("run:{} ({})", short_id(&ex.candidate_eval_run_id), ex.status),
                                    format!(
                                        "score={:.2} · ds:{} · checks={}",
                                        ex.score.unwrap_or(0.0),
                                        short_id(&ex.dataset_id),
                                        ex.checks.iter().map(|c| format!("{}={}", c.name, if c.passed { "ok" } else { "FAIL" })).collect::<Vec<_>>().join(",")
                                    )
                                )).collect::<Vec<_>>()}
                            />
                        }
                    </div>
                </Panel>
            </div>

            <div class="page-grid">
                <Panel title={lang.text("Stage Unified CandidateBundle", "暂存统一 CandidateBundle")}>
                    <form class="form-stack" onsubmit={on_stage_unified_bundle}>
                        <input
                            value={(*bundle_name).clone()}
                            placeholder={lang.text("Bundle name (e.g. crm-q4-candidate)", "Bundle 名称（如 crm-q4-candidate）")}
                            oninput={{
                                let bundle_name = bundle_name.clone();
                                Callback::from(move |e: InputEvent| {
                                    if let Some(el) = e.target_dyn_into::<HtmlInputElement>() {
                                        bundle_name.set(el.value());
                                    }
                                })
                            }}
                            disabled={*bundle_busy}
                        />
                        <input
                            value={(*bundle_base_digest).clone()}
                            placeholder={lang.text("Optional 64-hex base_bundle_digest", "可选 64 位基线 base_bundle_digest")}
                            oninput={{
                                let bundle_base_digest = bundle_base_digest.clone();
                                Callback::from(move |e: InputEvent| {
                                    if let Some(el) = e.target_dyn_into::<HtmlInputElement>() {
                                        bundle_base_digest.set(el.value());
                                    }
                                })
                            }}
                            disabled={*bundle_busy}
                        />
                        <input
                            value={(*bundle_agent_ids).clone()}
                            placeholder={lang.text("Agent IDs CSV (provide Agent IDs and/or Policy Revision IDs)", "关联 Agent ID（逗号分隔；与策略修订 ID 至少填一项）")}
                            oninput={{
                                let bundle_agent_ids = bundle_agent_ids.clone();
                                Callback::from(move |e: InputEvent| {
                                    if let Some(el) = e.target_dyn_into::<HtmlInputElement>() {
                                        bundle_agent_ids.set(el.value());
                                    }
                                })
                            }}
                            disabled={*bundle_busy}
                        />
                        <input
                            value={(*bundle_policy_rev_ids).clone()}
                            placeholder={lang.text("Policy revision IDs CSV (provide Agent IDs and/or Policy Revision IDs)", "关联策略修订 ID（逗号分隔；与 Agent ID 至少填一项）")}
                            oninput={{
                                let bundle_policy_rev_ids = bundle_policy_rev_ids.clone();
                                Callback::from(move |e: InputEvent| {
                                    if let Some(el) = e.target_dyn_into::<HtmlInputElement>() {
                                        bundle_policy_rev_ids.set(el.value());
                                    }
                                })
                            }}
                            disabled={*bundle_busy}
                        />
                        <p class="row-action-note">
                            { format!(
                                "{} {} · {}",
                                lang.text("Uses ontology_release from Impact panel:", "使用影响面面板中的 ontology_release："),
                                if ontology_release.trim().is_empty() { "-" } else { ontology_release.trim() },
                                lang.text("Requires at least one Agent ID or Policy Revision ID.", "至少需要提供一个 Agent ID 或策略修订 ID。")
                            ) }
                        </p>
                        <div>
                            <button type="submit" disabled={*bundle_busy || effective_server_id.is_empty()}>
                                { lang.text("Stage CandidateBundle", "暂存统一 CandidateBundle") }
                            </button>
                        </div>
                        if !bundle_feedback.is_empty() {
                            <p role="status" aria-live="polite">{ &*bundle_feedback }</p>
                        }
                        if let Some(receipt) = bundle_receipt.as_ref() {
                            <p class="row-action-note">{ format!(
                                "bundle_rid={} · digest={} · agent_cfg={} · staged_agents={} · external_artifacts={}",
                                receipt.bundle_rid,
                                receipt.bundle_digest,
                                short_id(&receipt.agent_config_digest),
                                receipt.staged_agent_versions.len(),
                                receipt.external_artifacts.len()
                            ) }</p>
                        }
                    </form>
                </Panel>

                <Panel title={lang.text("Proposal-Only AI FDE", "AI FDE 变更提案（仅提案模式）")}>
                    <p class="row-action-note">
                        { lang.text(
                            "Proposal-only boundary: AI FDE always returns approval_required=true drafts and never auto-activates policies or deploys bundles. Inherits change signals, ontology_release, and min_score from Impact panel (plus bundle name/base digest when staging a CandidateBundle).",
                            "仅提案安全边界：AI FDE 始终输出 approval_required=true 草案，绝不自动激活策略或自动部署发布。将复用影响面面板中的变更信号、ontology_release 与 min_score（若暂存 CandidateBundle 也会复用名称与基线摘要）。",
                        ) }
                    </p>
                    <form class="form-stack" onsubmit={on_create_fde_proposal}>
                        <input
                            value={(*fde_title).clone()}
                            placeholder={lang.text("Proposal title", "变更提案标题")}
                            oninput={{
                                let fde_title = fde_title.clone();
                                Callback::from(move |e: InputEvent| {
                                    if let Some(el) = e.target_dyn_into::<HtmlInputElement>() {
                                        fde_title.set(el.value());
                                    }
                                })
                            }}
                            disabled={*fde_busy}
                        />
                        <textarea
                            rows="3"
                            value={(*fde_goal).clone()}
                            placeholder={lang.text("Describe the ontology/agent change goal to analyze and package…", "描述需要分析与打包的 Ontology / Agent 变更目标…")}
                            oninput={{
                                let fde_goal = fde_goal.clone();
                                Callback::from(move |e: InputEvent| {
                                    if let Some(el) = e.target_dyn_into::<HtmlTextAreaElement>() {
                                        fde_goal.set(el.value());
                                    }
                                })
                            }}
                            disabled={*fde_busy}
                        />
                        <div class="row-actions">
                            <label class="checkbox-inline">
                                <input
                                    type="checkbox"
                                    checked={*fde_run_evolve}
                                    onchange={{
                                        let fde_run_evolve = fde_run_evolve.clone();
                                        let fde_record_d2_gate = fde_record_d2_gate.clone();
                                        Callback::from(move |e: Event| {
                                            let checked = e.target_unchecked_into::<HtmlInputElement>().checked();
                                            fde_run_evolve.set(checked);
                                            if !checked {
                                                fde_record_d2_gate.set(false);
                                            }
                                        })
                                    }}
                                    disabled={*fde_busy}
                                />
                                { lang.text("Run impact Evolve checks", "执行影响面 Evolve 检查") }
                            </label>
                            <label class="checkbox-inline">
                                <input
                                    type="checkbox"
                                    checked={*fde_create_bundle}
                                    onchange={{
                                        let fde_create_bundle = fde_create_bundle.clone();
                                        let fde_record_d2_gate = fde_record_d2_gate.clone();
                                        Callback::from(move |e: Event| {
                                            let checked = e.target_unchecked_into::<HtmlInputElement>().checked();
                                            fde_create_bundle.set(checked);
                                            if !checked {
                                                fde_record_d2_gate.set(false);
                                            }
                                        })
                                    }}
                                    disabled={*fde_busy}
                                />
                                { lang.text("Stage CandidateBundle draft", "同步暂存 CandidateBundle 草案") }
                            </label>
                            <label class="checkbox-inline">
                                <input
                                    type="checkbox"
                                    checked={*fde_record_d2_gate}
                                    onchange={{
                                        let fde_record_d2_gate = fde_record_d2_gate.clone();
                                        Callback::from(move |e: Event| {
                                            fde_record_d2_gate.set(e.target_unchecked_into::<HtmlInputElement>().checked());
                                        })
                                    }}
                                    disabled={*fde_busy || !*fde_create_bundle || !*fde_run_evolve}
                                />
                                { lang.text("Also record Foundry D2 gate attestation (uses Impact policy)", "同时写入 Foundry D2 门禁认证（使用影响面策略名）") }
                            </label>
                        </div>
                        <div>
                            <button type="submit" disabled={*fde_busy || effective_server_id.is_empty()}>
                                { lang.text("Synthesize FDE Proposal", "生成 AI FDE 提案") }
                            </button>
                        </div>
                        if !fde_feedback.is_empty() {
                            <p role="status" aria-live="polite">{ &*fde_feedback }</p>
                        }
                        if let Some(receipt) = fde_receipt.as_ref() {
                            <KeyMetrics values={vec![
                                (lang.text("Status", "状态").to_string(), receipt.status.clone()),
                                (lang.text("Approval Required", "需人工审批").to_string(), receipt.approval_required.to_string()),
                                (lang.text("Matched Targets", "命中目标").to_string(), receipt.impact_plan.matched_targets.len().to_string()),
                                (lang.text("Blocking Reasons", "阻塞项").to_string(), receipt.blocking_reasons.len().to_string()),
                            ]} />
                            if !receipt.blocking_reasons.is_empty() {
                                <p role="alert">{ receipt.blocking_reasons.join(" · ") }</p>
                            }
                            if let Some(bundle) = receipt.unified_bundle.as_ref() {
                                <p class="row-action-note">{ format!(
                                    "{} {} ({})",
                                    lang.text("Staged bundle:", "已暂存 Bundle："),
                                    bundle.bundle_rid,
                                    bundle.bundle_digest
                                ) }</p>
                            }
                        }
                    </form>
                </Panel>
            </div>

            <PersistedFdeProposalsPanel
                lang={lang}
                refresh_nonce={*fde_list_refresh_nonce}
                latest_created={(*fde_receipt).clone()}
                on_view={props.on_view.clone()}
            />
        </div>
    }
}

#[derive(Properties, Clone, PartialEq)]
struct PersistedFdeProposalsPanelProps {
    lang: UiLang,
    refresh_nonce: u64,
    latest_created: Option<FdeChangeProposalReceiptInfo>,
    on_view: Callback<View>,
}

#[component]
fn PersistedFdeProposalsPanel(props: &PersistedFdeProposalsPanelProps) -> Html {
    let lang = props.lang;
    let is_zh = lang == UiLang::Zh;
    let polling_enabled = use_state(|| true);
    let proposals_poll = crate::use_polling::<Vec<FdeChangeProposalReceiptInfo>>(
        "/api/fde/proposals",
        15_000,
        *polling_enabled,
    );
    let modes_poll =
        crate::use_polling::<FdeModesRegistryInfo>("/api/fde/modes", 60_000, *polling_enabled);
    let proposals_override = use_state(|| None::<(f64, Vec<FdeChangeProposalReceiptInfo>)>);
    let status_filter = use_state(|| "all".to_string());
    let mode_filter = use_state(|| "all".to_string());
    let selected_id = use_state(String::new);
    let selected_detail = use_state(|| None::<FdeChangeProposalReceiptInfo>);
    let detail_loading = use_state(|| false);
    let detail_error = use_state(|| None::<String>);
    let detail_fetch_gen = use_mut_ref(|| 0u64);

    let approve_comment = use_state(String::new);
    let reject_reason = use_state(String::new);
    let continue_note = use_state(String::new);
    let cancel_reason = use_state(String::new);
    let action_busy = use_state(|| false);
    let action_pending = use_mut_ref(|| false);
    let action_feedback = use_state(String::new);
    let action_is_error = use_state(|| false);

    // Stop polling automatically if caller lacks read permission on /api/fde/proposals.
    let read_denied = is_admin_auth_error(proposals_poll.error.as_deref());
    {
        let polling_enabled = polling_enabled.clone();
        use_effect_with(read_denied, move |denied| {
            if *denied {
                polling_enabled.set(false);
            }
            || ()
        });
    }

    // Refresh list and auto-select newly synthesized proposals when parent creates one.
    {
        let proposals_override = proposals_override.clone();
        let selected_id = selected_id.clone();
        let latest_created = props.latest_created.clone();
        use_effect_with(props.refresh_nonce, move |nonce| {
            if *nonce > 0 {
                if let Some(created) = latest_created {
                    let cid = created.effective_id().to_string();
                    if !cid.is_empty() {
                        selected_id.set(cid);
                    }
                }
                spawn_local(async move {
                    if let Ok(items) =
                        api_get::<Vec<FdeChangeProposalReceiptInfo>>("/api/fde/proposals").await
                    {
                        proposals_override.set(Some((js_sys::Date::now(), items)));
                    }
                });
            }
            || ()
        });
    }

    // Fetch full detail (including audit_history & four-eyes viewer context) whenever selected_id changes.
    {
        let selected_detail = selected_detail.clone();
        let detail_loading = detail_loading.clone();
        let detail_error = detail_error.clone();
        let detail_fetch_gen = detail_fetch_gen.clone();
        use_effect_with((*selected_id).clone(), move |id| {
            let fetch_gen = {
                let mut g = detail_fetch_gen.borrow_mut();
                *g = g.wrapping_add(1);
                *g
            };
            if id.trim().is_empty() {
                selected_detail.set(None);
                detail_loading.set(false);
                detail_error.set(None);
            } else {
                let id = id.clone();
                let selected_detail = selected_detail.clone();
                let detail_loading = detail_loading.clone();
                let detail_error = detail_error.clone();
                let detail_fetch_gen = detail_fetch_gen.clone();
                detail_loading.set(true);
                detail_error.set(None);
                spawn_local(async move {
                    let path = "/api/fde/proposals/{id}".replace("{id}", &id);
                    let res = api_get::<FdeChangeProposalReceiptInfo>(&path).await;
                    if *detail_fetch_gen.borrow() != fetch_gen {
                        return;
                    }
                    match res {
                        Ok(record) => {
                            selected_detail.set(Some(record));
                            detail_error.set(None);
                        }
                        Err(err) => {
                            detail_error.set(Some(format_fde_action_error(&err, is_zh)));
                        }
                    }
                    detail_loading.set(false);
                });
            }
            || ()
        });
    }

    let effective_proposals: Vec<FdeChangeProposalReceiptInfo> = match proposals_override.as_ref() {
        Some((override_ts, items)) if *override_ts >= proposals_poll.last_started_at_ms => {
            items.clone()
        }
        _ => proposals_poll.data.clone(),
    };

    let filtered_proposals: Vec<FdeChangeProposalReceiptInfo> = effective_proposals
        .iter()
        .filter(|item| *status_filter == "all" || item.status == *status_filter)
        .filter(|item| *mode_filter == "all" || item.mode.as_deref() == Some(mode_filter.as_str()))
        .cloned()
        .collect();

    let on_refresh_list = {
        let proposals_override = proposals_override.clone();
        let polling_enabled = polling_enabled.clone();
        let selected_id = selected_id.clone();
        let selected_detail = selected_detail.clone();
        let action_feedback = action_feedback.clone();
        let action_is_error = action_is_error.clone();
        Callback::from(move |_| {
            polling_enabled.set(true);
            let proposals_override = proposals_override.clone();
            let selected_id_val = (*selected_id).clone();
            let selected_detail = selected_detail.clone();
            let action_feedback = action_feedback.clone();
            let action_is_error = action_is_error.clone();
            spawn_local(async move {
                match api_get::<Vec<FdeChangeProposalReceiptInfo>>("/api/fde/proposals").await {
                    Ok(items) => {
                        proposals_override.set(Some((js_sys::Date::now(), items)));
                        action_is_error.set(false);
                        action_feedback.set(
                            lang.text(
                                "Refreshed persisted AI FDE proposals.",
                                "已刷新持久化 AI FDE 提案列表。",
                            )
                            .to_string(),
                        );
                    }
                    Err(err) => {
                        action_is_error.set(true);
                        action_feedback.set(format_fde_action_error(&err, is_zh));
                    }
                }
                if !selected_id_val.is_empty() {
                    let path = "/api/fde/proposals/{id}".replace("{id}", &selected_id_val);
                    if let Ok(detail) = api_get::<FdeChangeProposalReceiptInfo>(&path).await {
                        selected_detail.set(Some(detail));
                    }
                }
            });
        })
    };

    let make_lifecycle_handler = |action_kind: &'static str| {
        let selected_id = selected_id.clone();
        let selected_detail = selected_detail.clone();
        let proposals_override = proposals_override.clone();
        let approve_comment = approve_comment.clone();
        let reject_reason = reject_reason.clone();
        let continue_note = continue_note.clone();
        let cancel_reason = cancel_reason.clone();
        let action_busy = action_busy.clone();
        let action_pending = action_pending.clone();
        let action_feedback = action_feedback.clone();
        let action_is_error = action_is_error.clone();
        Callback::from(move |_: MouseEvent| {
            if *action_pending.borrow() {
                return;
            }
            let pid = (*selected_id).trim().to_string();
            if pid.is_empty() {
                return;
            }
            let (path, body) = match action_kind {
                "approve" => (
                    "/api/fde/proposals/{id}/approve".replace("{id}", &pid),
                    build_fde_approve_body(&approve_comment),
                ),
                "reject" => match build_fde_reject_body(&reject_reason) {
                    Ok(body) => ("/api/fde/proposals/{id}/reject".replace("{id}", &pid), body),
                    Err(err) => {
                        action_is_error.set(true);
                        action_feedback.set(err);
                        return;
                    }
                },
                "continue" => {
                    if selected_detail
                        .as_ref()
                        .is_some_and(|d| !fde_proposal_allows_generic_continue(d))
                    {
                        action_is_error.set(true);
                        action_feedback.set(
                            lang.text(
                                "workflow_revision proposals cannot use generic /continue; publish via Foundry Gateway and verify readback in AIP Evolve.",
                                "workflow_revision 提案不可使用通用 /continue；请通过 Foundry Gateway 发布并在 AIP 演进控制台中完成服务端回读验证。",
                            )
                            .to_string(),
                        );
                        return;
                    }
                    (
                        "/api/fde/proposals/{id}/continue".replace("{id}", &pid),
                        build_fde_continue_body(&continue_note),
                    )
                }
                "cancel" => (
                    "/api/fde/proposals/{id}/cancel".replace("{id}", &pid),
                    build_fde_cancel_body(&cancel_reason),
                ),
                _ => return,
            };

            *action_pending.borrow_mut() = true;
            action_busy.set(true);
            action_is_error.set(false);
            action_feedback.set(
                lang.text(
                    "Submitting AI FDE proposal lifecycle action…",
                    "正在提交 AI FDE 提案生命周期操作…",
                )
                .to_string(),
            );

            let selected_detail = selected_detail.clone();
            let proposals_override = proposals_override.clone();
            let approve_comment = approve_comment.clone();
            let reject_reason = reject_reason.clone();
            let continue_note = continue_note.clone();
            let cancel_reason = cancel_reason.clone();
            let action_busy = action_busy.clone();
            let action_pending = action_pending.clone();
            let action_feedback = action_feedback.clone();
            let action_is_error = action_is_error.clone();

            spawn_local(async move {
                match api_post::<FdeChangeProposalReceiptInfo, _>(&path, &body).await {
                    Ok(updated) => {
                        action_is_error.set(false);
                        action_feedback.set(format!(
                            "{} {} · status={}",
                            lang.text("Proposal updated:", "提案状态已更新："),
                            short_id(updated.effective_id()),
                            updated.status
                        ));
                        match action_kind {
                            "approve" => approve_comment.set(String::new()),
                            "reject" => reject_reason.set(String::new()),
                            "continue" => continue_note.set(String::new()),
                            "cancel" => cancel_reason.set(String::new()),
                            _ => {}
                        }
                        // Refresh full detail (with updated audit_history) and persisted list.
                        let detail_path = "/api/fde/proposals/{id}".replace("{id}", &pid);
                        match api_get::<FdeChangeProposalReceiptInfo>(&detail_path).await {
                            Ok(fresh_detail) => selected_detail.set(Some(fresh_detail)),
                            Err(_) => selected_detail.set(Some(updated)),
                        }
                        if let Ok(items) =
                            api_get::<Vec<FdeChangeProposalReceiptInfo>>("/api/fde/proposals").await
                        {
                            proposals_override.set(Some((js_sys::Date::now(), items)));
                        }
                    }
                    Err(err) => {
                        action_is_error.set(true);
                        action_feedback.set(format_fde_action_error(&err, is_zh));
                    }
                }
                *action_pending.borrow_mut() = false;
                action_busy.set(false);
            });
        })
    };

    let on_approve = make_lifecycle_handler("approve");
    let on_reject = make_lifecycle_handler("reject");
    let on_continue = make_lifecycle_handler("continue");
    let on_cancel = make_lifecycle_handler("cancel");

    let on_open_aip_evolve = {
        let on_view = props.on_view.clone();
        Callback::from(move |_: MouseEvent| on_view.emit(View::AipEvolve))
    };

    html! {
        <Panel title={lang.text("Persisted AI FDE Proposals Lifecycle & Four-Eyes Review", "持久化 AI FDE 提案生命周期与四眼审批")}>
            <p class="row-action-note">
                { lang.text(
                    "Inspect persisted AI FDE proposals, review impact targets and audit history, and execute four-eyes approval, rejection, continuation, or cancellation.",
                    "查看已持久化的 AI FDE 提案、影响目标与审计记录，并执行四眼审批、驳回、继续交付或取消操作。",
                ) }
            </p>
            <div class="row-actions">
                <select
                    aria-label={lang.text("Filter FDE proposals by status", "按状态筛选 FDE 提案")}
                    value={(*status_filter).clone()}
                    onchange={{
                        let status_filter = status_filter.clone();
                        Callback::from(move |e: Event| {
                            status_filter.set(e.target_unchecked_into::<HtmlSelectElement>().value());
                        })
                    }}
                >
                    <option value="all">{ lang.text("All statuses", "全部状态") }</option>
                    <option value="awaiting_human_approval">{ "awaiting_human_approval" }</option>
                    <option value="approved">{ "approved" }</option>
                    <option value="applied">{ "applied" }</option>
                    <option value="execution_failed">{ "execution_failed" }</option>
                    <option value="blocked_by_gate">{ "blocked_by_gate" }</option>
                    <option value="completed">{ "completed" }</option>
                    <option value="rejected">{ "rejected" }</option>
                    <option value="cancelled">{ "cancelled" }</option>
                </select>
                <select
                    aria-label={lang.text("Filter FDE proposals by mode", "按模式筛选 FDE 提案")}
                    value={(*mode_filter).clone()}
                    onchange={{
                        let mode_filter = mode_filter.clone();
                        Callback::from(move |e: Event| {
                            mode_filter.set(e.target_unchecked_into::<HtmlSelectElement>().value());
                        })
                    }}
                >
                    <option value="all">{ lang.text("All modes", "全部模式") }</option>
                    { if !modes_poll.data.modes.is_empty() {
                        html! {
                            <>
                                { for modes_poll.data.modes.iter().map(|m| html! {
                                    <option value={m.id.clone()} key={m.id.clone()}>
                                        { format!("{} ({})", m.label, m.id) }
                                    </option>
                                }) }
                            </>
                        }
                    } else {
                        html! {
                            <>
                                <option value="data_integration">{ "data_integration" }</option>
                                <option value="ontology_editing">{ "ontology_editing" }</option>
                                <option value="governance_triage">{ "governance_triage" }</option>
                                <option value="exploration">{ "exploration" }</option>
                                <option value="functions_editing">{ "functions_editing" }</option>
                                <option value="workshop_builder">{ "workshop_builder" }</option>
                                <option value="ontology_assistant">{ "ontology_assistant" }</option>
                            </>
                        }
                    } }
                </select>
                <button class="secondary" onclick={on_refresh_list}>
                    { lang.text("Refresh Proposals", "刷新提案列表") }
                </button>
            </div>
            if let Some(err) = proposals_poll.error.as_ref() {
                <p role="alert">{ format_fde_action_error(err, is_zh) }</p>
            }
            if !action_feedback.is_empty() {
                <p
                    role={if *action_is_error { "alert" } else { "status" }}
                    aria-live="polite"
                >
                    { &*action_feedback }
                </p>
            }
            <div class="page-grid">
                <div class="form-stack">
                    if filtered_proposals.is_empty() {
                        <p class="empty">
                            { lang.text(
                                "No persisted AI FDE proposals match the current filter.",
                                "当前筛选条件下暂无已持久化的 AI FDE 提案。",
                            ) }
                        </p>
                    } else {
                        <div class="rows">
                            { for filtered_proposals.iter().map(|proposal| {
                                let pid = proposal.effective_id().to_string();
                                let is_selected = *selected_id == pid;
                                let ontology_summary = format!(
                                    "{} / {}",
                                    proposal.impact_plan.ontology.as_deref().unwrap_or("—"),
                                    proposal.impact_plan.ontology_release.as_deref().unwrap_or("—"),
                                );
                                let impact_summary = format!(
                                    "{} · by {} · {} · {} {} · {} {}",
                                    short_id(&pid),
                                    label_or(&proposal.created_by, "unknown"),
                                    ontology_summary,
                                    proposal.impact_plan.matched_targets.len(),
                                    lang.text("targets", "命中目标"),
                                    proposal.blocking_reasons.len(),
                                    lang.text("blockers", "阻塞项"),
                                );
                                let on_select = {
                                    let selected_id = selected_id.clone();
                                    let action_feedback = action_feedback.clone();
                                    let pid = pid.clone();
                                    Callback::from(move |_| {
                                        action_feedback.set(String::new());
                                        selected_id.set(pid.clone());
                                    })
                                };
                                let tone = status_tone(&proposal.status);
                                let mode_pill = format_fde_mode_pill(proposal.mode.as_deref(), lang);
                                let artifact_badge = format_fde_artifact_badge(
                                    proposal.artifact.as_ref(),
                                    proposal.artifact_digest.as_deref(),
                                );
                                let verification_badge = format_fde_verification_badge(
                                    proposal.verification_receipt.as_ref(),
                                );
                                html! {
                                    <article
                                        class={classes!("row", is_selected.then_some("selected"))}
                                        key={pid.clone()}
                                        onclick={on_select.clone()}
                                    >
                                        <StatusLogo status={proposal.status.clone()} />
                                        <div class="form-stack">
                                            <strong>{ label_or(&proposal.title, &pid) }</strong>
                                            <span>{ impact_summary }</span>
                                            <span>{ &proposal.goal }</span>
                                            { render_fde_four_eyes_actor_chain(proposal, lang) }
                                            if mode_pill.is_some()
                                                || artifact_badge.is_some()
                                                || verification_badge.is_some()
                                            {
                                                <div class="row-actions">
                                                    if let Some((mode_text, mode_variant)) = mode_pill {
                                                        <span
                                                            class={classes!("metric", "fde-mode-pill", mode_variant)}
                                                            data-fde-mode={proposal.mode.clone().unwrap_or_default()}
                                                        >
                                                            { mode_text }
                                                        </span>
                                                    }
                                                    if let Some(artifact_text) = artifact_badge {
                                                        <span
                                                            class="metric"
                                                            data-fde-artifact-digest={short_fde_digest(proposal.artifact_digest.as_deref()).unwrap_or_default()}
                                                        >
                                                            { artifact_text }
                                                        </span>
                                                    }
                                                    if let Some((verify_text, verify_tone)) = verification_badge {
                                                        <span
                                                            class={classes!("metric", verify_tone)}
                                                            data-fde-verification={proposal.verification_receipt.as_ref().map(|r| r.status.clone()).unwrap_or_default()}
                                                        >
                                                            { verify_text }
                                                        </span>
                                                    }
                                                </div>
                                            }
                                            if let Some(artifact_card) = render_fde_artifact_card(proposal, lang, true) {
                                                { artifact_card }
                                            }
                                            if let Some(receipt_panel) = render_fde_execution_receipt_panel(proposal, lang, true) {
                                                { receipt_panel }
                                            }
                                            if let Some(diff) = proposal.diff_summary.as_ref() {
                                                { render_fde_diff_summary_details(diff, lang, false) }
                                            }
                                        </div>
                                        <div class="row-actions">
                                            <span class={classes!("metric", tone)}>{ &proposal.status }</span>
                                            <button
                                                type="button"
                                                class="secondary"
                                                onclick={on_select}
                                            >
                                                { if is_selected {
                                                    lang.text("Selected", "已选中")
                                                } else {
                                                    lang.text("Inspect", "查看详情")
                                                } }
                                            </button>
                                        </div>
                                    </article>
                                }
                            }) }
                        </div>
                    }
                </div>

                <div class="form-stack">
                    if selected_id.is_empty() {
                        <p class="empty">
                            { lang.text(
                                "Select a persisted AI FDE proposal on the left to inspect changes, impact targets, audit history, and four-eyes approval controls.",
                                "在左侧选择一个持久化 AI FDE 提案以查看变更详情、影响目标、审计历史及四眼审批控制。",
                            ) }
                        </p>
                    } else if *detail_loading && selected_detail.is_none() {
                        <p role="status">
                            { lang.text("Loading proposal details…", "正在加载提案详情…") }
                        </p>
                    } else if let Some(err) = detail_error.as_ref() {
                        <p role="alert">{ err }</p>
                    } else if let Some(detail) = selected_detail.as_ref() {
                        { render_fde_proposal_detail(
                            detail,
                            lang,
                            *action_busy,
                            &approve_comment,
                            &reject_reason,
                            &continue_note,
                            &cancel_reason,
                            on_approve,
                            on_reject,
                            on_continue,
                            on_cancel,
                            on_open_aip_evolve,
                        ) }
                    }
                </div>
            </div>
        </Panel>
    }
}

#[cfg(test)]
fn format_fde_mode_badge(mode: Option<&str>) -> Option<String> {
    let trimmed = mode.map(str::trim).filter(|value| !value.is_empty())?;
    Some(format!("mode: {trimmed}"))
}

fn format_fde_mode_pill(mode: Option<&str>, lang: UiLang) -> Option<(String, &'static str)> {
    let trimmed = mode.map(str::trim).filter(|value| !value.is_empty())?;
    let normalized = trimmed.to_ascii_lowercase();
    let (label, variant) = match normalized.as_str() {
        "functions_editing" => (
            lang.text(
                "Functions Editing (wasm_function)",
                "函数编写 (wasm_function)",
            )
            .to_string(),
            "fn",
        ),
        "workshop_builder" => (
            lang.text(
                "Workshop Builder (workshop_view)",
                "应用构建 (workshop_view)",
            )
            .to_string(),
            "workshop",
        ),
        "data_integration" => (
            lang.text(
                "Data Integration (pipeline_draft)",
                "数据集成 (pipeline_draft)",
            )
            .to_string(),
            "pipeline",
        ),
        "ontology_editing" => (
            lang.text(
                "Ontology Editing (ontology_branch)",
                "本体建模 (ontology_branch)",
            )
            .to_string(),
            "ontology",
        ),
        "governance_triage" => (
            lang.text("Governance Triage", "治理分诊").to_string(),
            "governance",
        ),
        "exploration" => (
            lang.text("Exploration", "只读探索").to_string(),
            "exploration",
        ),
        "ontology_assistant" => (
            lang.text("Ontology Assistant", "本体业务助手 · 日常查改与动作协作")
                .to_string(),
            "assistant",
        ),
        _ => (format!("mode: {trimmed}"), "default"),
    };
    Some((label, variant))
}

fn resolve_wasm_sandbox_tests_passed(proposal: &FdeChangeProposalReceiptInfo) -> Option<String> {
    if let Some(passed) = proposal
        .execution_receipt
        .as_ref()
        .and_then(FdeProposalExecutionReceiptInfo::effective_sandbox_tests_passed)
    {
        return Some(passed);
    }
    let metrics = proposal
        .verification_receipt
        .as_ref()?
        .preview_metrics
        .as_ref()?
        .as_object()?;
    for key in [
        "sandbox_tests_passed",
        "sandboxTestsPassed",
        "tests_passed",
        "testsPassed",
    ] {
        if let Some(val) = metrics.get(key) {
            if let Some(n) = val.as_u64() {
                return Some(n.to_string());
            }
            if let Some(b) = val.as_bool() {
                return Some(b.to_string());
            }
        }
    }
    None
}

fn render_fde_artifact_card(
    proposal: &FdeChangeProposalReceiptInfo,
    lang: UiLang,
    compact: bool,
) -> Option<Html> {
    let artifact = proposal.artifact.as_ref()?;
    let kind = artifact.kind.trim().to_ascii_lowercase();
    let stop_bubble = Callback::from(|e: MouseEvent| {
        e.stop_propagation();
    });
    match kind.as_str() {
        "wasm_function" => {
            let fn_name = artifact
                .effective_function_name()
                .or_else(|| {
                    proposal
                        .execution_receipt
                        .as_ref()
                        .and_then(|r| r.effective_function_name(None))
                })
                .unwrap_or("—");
            let fn_meta = match (
                artifact.effective_language(),
                artifact.effective_function_kind(),
            ) {
                (Some(language), Some(fn_kind)) => Some(format!("{language} · {fn_kind}")),
                (Some(language), None) => Some(language.to_string()),
                (None, Some(fn_kind)) => Some(fn_kind.to_string()),
                (None, None) => None,
            };
            let line_count = artifact.source_line_count();
            let total_tests = artifact.test_case_count();
            let passed_raw = resolve_wasm_sandbox_tests_passed(proposal);
            let test_summary = match (passed_raw.as_deref(), total_tests) {
                (Some(passed), total)
                    if total > 0 && passed.chars().all(|c| c.is_ascii_digit()) =>
                {
                    format!(
                        "{}: {passed}/{total}",
                        lang.text("Sandbox tests passed", "沙箱测试通过")
                    )
                }
                (Some(passed), _) => format!(
                    "{}: {passed}",
                    lang.text("Sandbox tests passed", "沙箱测试通过")
                ),
                (None, total) => format!(
                    "{}: {total}",
                    lang.text("Sandbox test cases", "沙箱测试用例")
                ),
            };
            let heading = lang.text(
                "Functions Editing (wasm_function)",
                "函数编写 (wasm_function)",
            );
            Some(html! {
                <section
                    class="fde-artifact-card wasm-function"
                    data-fde-artifact-kind="wasm_function"
                    aria-label={heading}
                >
                    <div class="fde-artifact-card-header">
                        <strong>{ heading }</strong>
                        if let Some(meta) = fn_meta {
                            <small>{ meta }</small>
                        }
                    </div>
                    <div class="fde-artifact-card-meta">
                        <span class="fde-artifact-chip" data-fde-artifact-field="function_name">
                            { format!("{}: {fn_name}", lang.text("Function", "函数")) }
                        </span>
                        <span class="fde-artifact-chip" data-fde-artifact-field="sandbox_tests_passed">
                            { test_summary }
                        </span>
                        <span class="fde-artifact-chip" data-fde-artifact-field="code_lines">
                            { format!(
                                "{}: {line_count}{}",
                                lang.text("Code lines", "代码行数"),
                                lang.text("", " 行")
                            ) }
                        </span>
                    </div>
                    if !compact {
                        if let Some(source) = artifact.effective_source() {
                            <details class="semantic-inline-details" onclick={stop_bubble}>
                                <summary>
                                    { format!(
                                        "{} ({line_count}{})",
                                        lang.text("Function source", "函数源码"),
                                        lang.text(" lines", " 行")
                                    ) }
                                </summary>
                                <pre class="fde-code-preview">{ source }</pre>
                            </details>
                        }
                    }
                </section>
            })
        }
        "workshop_view" => {
            let view_title = artifact
                .effective_view_title()
                .or_else(|| artifact.effective_view_id())
                .unwrap_or("—");
            let view_id = artifact.effective_view_id().or_else(|| {
                proposal
                    .execution_receipt
                    .as_ref()
                    .and_then(|r| r.effective_view_id(None))
            });
            let object_type = artifact.effective_object_type().unwrap_or("—");
            let kpis = artifact.kpi_count();
            let columns = artifact.column_count();
            let filters = artifact.filter_count();
            let actions = artifact.action_count();
            let heading = lang.text(
                "Workshop Builder (workshop_view)",
                "应用构建 (workshop_view)",
            );
            Some(html! {
                <section
                    class="fde-artifact-card workshop-view"
                    data-fde-artifact-kind="workshop_view"
                    aria-label={heading}
                >
                    <div class="fde-artifact-card-header">
                        <strong>{ heading }</strong>
                        if let Some(vid) = view_id {
                            <small data-fde-artifact-field="view_id">{ format!("view_id: {vid}") }</small>
                        }
                    </div>
                    <div class="fde-artifact-card-meta">
                        <span class="fde-artifact-chip" data-fde-artifact-field="view_title">
                            { format!("{}: {view_title}", lang.text("View title", "视图标题")) }
                        </span>
                        <span class="fde-artifact-chip" data-fde-artifact-field="object_type">
                            { format!("{}: {object_type}", lang.text("Object type", "绑定对象类型")) }
                        </span>
                        <span class="fde-artifact-chip" data-fde-artifact-field="kpi_count">
                            { format!("KPI: {kpis}") }
                        </span>
                        <span class="fde-artifact-chip" data-fde-artifact-field="column_count">
                            { format!("{}: {columns}", lang.text("Columns", "列数")) }
                        </span>
                        if filters > 0 {
                            <span class="fde-artifact-chip" data-fde-artifact-field="filter_count">
                                { format!("{}: {filters}", lang.text("Filters", "筛选")) }
                            </span>
                        }
                        if actions > 0 {
                            <span class="fde-artifact-chip" data-fde-artifact-field="action_count">
                                { format!("{}: {actions}", lang.text("Actions", "操作")) }
                            </span>
                        }
                    </div>
                </section>
            })
        }
        _ => None,
    }
}

fn short_fde_digest(digest: Option<&str>) -> Option<String> {
    let trimmed = digest.map(str::trim).filter(|value| !value.is_empty())?;
    let prefix: String = trimmed.chars().take(12).collect();
    Some(prefix)
}

fn format_fde_artifact_badge(
    artifact: Option<&FdeProposalArtifactInfo>,
    digest: Option<&str>,
) -> Option<String> {
    let kind = artifact
        .map(|item| item.kind.trim())
        .filter(|value| !value.is_empty());
    let short_digest = short_fde_digest(digest);
    match (kind, short_digest) {
        (Some(kind), Some(short)) => Some(format!("{kind} · {short}")),
        (Some(kind), None) => Some(kind.to_string()),
        (None, Some(short)) => Some(format!("digest: {short}")),
        (None, None) => None,
    }
}

fn format_fde_verification_badge(
    receipt: Option<&FdeProposalVerificationReceiptInfo>,
) -> Option<(String, &'static str)> {
    let receipt = receipt?;
    let status = receipt.status.trim();
    if status.is_empty() {
        return None;
    }
    let normalized = status.to_ascii_lowercase();
    let tone = match normalized.as_str() {
        "passed" => "good",
        "failed" => "bad",
        _ => "neutral",
    };
    let label = match receipt.iterations {
        Some(iters) => format!("verified: {normalized} ({iters} iters)"),
        None => format!("verified: {normalized}"),
    };
    Some((label, tone))
}

fn format_fde_diff_summary_counts(diff: &FdeProposalDiffSummaryInfo) -> String {
    format!(
        "+{} / ~{} / -{}",
        diff.added.len(),
        diff.modified.len(),
        diff.removed.len()
    )
}

fn format_fde_diff_item(item: &Value) -> String {
    match item {
        Value::String(text) => text.clone(),
        Value::Object(map) => {
            if let Some(label) = map
                .get("path")
                .or_else(|| map.get("name"))
                .or_else(|| map.get("id"))
                .or_else(|| map.get("resource"))
                .and_then(Value::as_str)
            {
                let detail = map
                    .get("detail")
                    .or_else(|| map.get("description"))
                    .or_else(|| map.get("change"))
                    .or_else(|| map.get("type"))
                    .and_then(Value::as_str);
                match detail {
                    Some(detail) if !detail.trim().is_empty() => format!("{label}: {detail}"),
                    _ => label.to_string(),
                }
            } else {
                serde_json::to_string(item).unwrap_or_else(|_| "{}".to_string())
            }
        }
        other => other.to_string(),
    }
}

fn render_fde_four_eyes_actor_chain(proposal: &FdeChangeProposalReceiptInfo, lang: UiLang) -> Html {
    let creator_value = label_or(&proposal.created_by, "—").to_string();
    let (reviewer_value, reviewer_tone) = match proposal
        .approved_by
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        Some(approver) => (approver.to_string(), "good"),
        None => match proposal
            .rejected_by
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
        {
            Some(rejector) => (
                format!("{} ({rejector})", lang.text("Rejected", "已驳回")),
                "bad",
            ),
            None => (
                lang.text("Pending review", "待独立审阅").to_string(),
                "warn",
            ),
        },
    };
    let executor_subject = proposal
        .applied_by
        .as_deref()
        .or_else(|| {
            proposal
                .execution_receipt
                .as_ref()
                .and_then(|receipt| receipt.applied_by.as_deref())
        })
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let (executor_value, executor_tone) = match executor_subject {
        Some(executor) => {
            let tone = if proposal.status == "execution_failed"
                || proposal
                    .execution_receipt
                    .as_ref()
                    .is_some_and(|r| r.outcome == "execution_failed")
            {
                "bad"
            } else {
                "good"
            };
            (executor.to_string(), tone)
        }
        None => (lang.text("Pending apply", "待受控落地").to_string(), ""),
    };
    html! {
        <div
            class="fde-actor-chain"
            data-fde-four-eyes-chain="true"
            aria-label={lang.text("Four-eyes governance actor chain", "四眼治理责任链")}
        >
            <span class="fde-actor-step" data-fde-actor-role="creator">
                <span class="fde-actor-role">{ lang.text("Creator", "发起人") }</span>
                <span>{ creator_value }</span>
            </span>
            <span class="fde-actor-arrow" aria-hidden="true">{ "→" }</span>
            <span class={classes!("fde-actor-step", reviewer_tone)} data-fde-actor-role="reviewer">
                <span class="fde-actor-role">{ lang.text("Independent Reviewer", "独立审阅人") }</span>
                <span>{ reviewer_value }</span>
            </span>
            <span class="fde-actor-arrow" aria-hidden="true">{ "→" }</span>
            <span class={classes!("fde-actor-step", executor_tone)} data-fde-actor-role="executor">
                <span class="fde-actor-role">{ lang.text("Apply Executor", "落地执行人") }</span>
                <span>{ executor_value }</span>
            </span>
        </div>
    }
}

fn render_fde_execution_receipt_panel(
    proposal: &FdeChangeProposalReceiptInfo,
    lang: UiLang,
    compact: bool,
) -> Option<Html> {
    let receipt_opt = proposal.execution_receipt.as_ref();
    let outcome = receipt_opt
        .map(|r| r.outcome.trim())
        .filter(|s| !s.is_empty())
        .unwrap_or(proposal.status.as_str());
    if receipt_opt.is_none() && !matches!(outcome, "applied" | "execution_failed") {
        return None;
    }
    let is_failed = outcome == "execution_failed";
    let tone = if is_failed { "bad" } else { "good" };
    let heading = if is_failed {
        lang.text(
            "Execution Failed (execution_failed)",
            "落地失败 (execution_failed)",
        )
    } else {
        lang.text("Governed Apply Confirmed (applied)", "已受控落地 (applied)")
    };

    let artifact_digest = receipt_opt
        .and_then(|r| r.effective_artifact_digest(proposal.artifact_digest.as_deref()))
        .or_else(|| {
            proposal
                .artifact_digest
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
        });
    let pipeline_id = receipt_opt
        .and_then(|r| {
            r.effective_pipeline_id(
                proposal
                    .artifact
                    .as_ref()
                    .and_then(|a| a.pipeline_id.as_deref()),
            )
        })
        .or_else(|| {
            proposal
                .artifact
                .as_ref()
                .and_then(|a| a.pipeline_id.as_deref())
                .map(str::trim)
                .filter(|s| !s.is_empty())
        });
    let branch_id = receipt_opt
        .and_then(|r| {
            r.effective_branch_id(
                proposal
                    .artifact
                    .as_ref()
                    .and_then(|a| a.branch_id.as_deref()),
            )
        })
        .or_else(|| {
            proposal
                .artifact
                .as_ref()
                .and_then(|a| a.branch_id.as_deref())
                .map(str::trim)
                .filter(|s| !s.is_empty())
        });
    let function_name = receipt_opt.and_then(|r| {
        r.effective_function_name(
            proposal
                .artifact
                .as_ref()
                .filter(|a| a.kind.eq_ignore_ascii_case("wasm_function"))
                .and_then(FdeProposalArtifactInfo::effective_function_name),
        )
    });
    let function_id = receipt_opt.and_then(|r| {
        r.effective_function_id(
            proposal
                .artifact
                .as_ref()
                .and_then(FdeProposalArtifactInfo::effective_function_id),
        )
    });
    let view_id = receipt_opt.and_then(|r| {
        r.effective_view_id(
            proposal
                .artifact
                .as_ref()
                .and_then(FdeProposalArtifactInfo::effective_view_id),
        )
    });
    let installation_id = receipt_opt.and_then(|r| {
        r.effective_installation_id(
            proposal
                .artifact
                .as_ref()
                .and_then(FdeProposalArtifactInfo::effective_installation_id),
        )
    });
    let sandbox_tests_passed =
        receipt_opt.and_then(FdeProposalExecutionReceiptInfo::effective_sandbox_tests_passed);
    let release_digest =
        receipt_opt.and_then(FdeProposalExecutionReceiptInfo::effective_release_digest);
    let base_release_digest = receipt_opt.and_then(|r| {
        r.effective_base_release_digest(
            proposal
                .artifact
                .as_ref()
                .and_then(|a| a.base_release_digest.as_deref()),
        )
    });
    let applied_by = proposal
        .applied_by
        .as_deref()
        .or_else(|| receipt_opt.and_then(|r| r.applied_by.as_deref()))
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let applied_at = proposal
        .applied_at
        .as_deref()
        .or_else(|| receipt_opt.and_then(|r| r.applied_at.as_deref()))
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let error_msg = receipt_opt
        .and_then(|r| r.error.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let result_json = receipt_opt
        .and_then(|r| r.result.as_ref())
        .filter(|v| !v.is_null());

    let display_artifact_digest = artifact_digest.map(|d| {
        if compact {
            short_fde_digest(Some(d)).unwrap_or_else(|| d.to_string())
        } else {
            d.to_string()
        }
    });
    let display_release_digest = release_digest.map(|d| {
        if compact {
            short_fde_digest(Some(d)).unwrap_or_else(|| d.to_string())
        } else {
            d.to_string()
        }
    });
    let display_base_digest = base_release_digest.map(|d| {
        if compact {
            short_fde_digest(Some(d)).unwrap_or_else(|| d.to_string())
        } else {
            d.to_string()
        }
    });

    Some(html! {
        <section
            class={classes!("fde-execution-receipt", tone)}
            data-fde-execution-outcome={outcome.to_string()}
            aria-label={heading}
        >
            <div class="fde-execution-receipt-header">
                <strong>{ heading }</strong>
                if let Some(executor) = applied_by {
                    <small>
                        { format!(
                            "{}: {}{}",
                            lang.text("Executor", "落地执行人"),
                            executor,
                            applied_at.map(|ts| format!(" · {ts}")).unwrap_or_default(),
                        ) }
                    </small>
                }
            </div>
            <div class="fde-execution-receipt-meta">
                if let Some(digest_text) = display_artifact_digest {
                    <span
                        class="fde-receipt-chip"
                        data-fde-receipt-field="artifact_digest"
                        title={artifact_digest.unwrap_or_default().to_string()}
                    >
                        { format!("artifact_digest: {digest_text}") }
                    </span>
                }
                if let Some(pid) = pipeline_id {
                    <span class="fde-receipt-chip" data-fde-receipt-field="pipeline_id">
                        { format!("pipeline_id: {pid}") }
                    </span>
                }
                if let Some(bid) = branch_id {
                    <span class="fde-receipt-chip" data-fde-receipt-field="branch_id">
                        { format!("branch_id: {bid}") }
                    </span>
                }
                if let Some(fname) = function_name {
                    <span class="fde-receipt-chip" data-fde-receipt-field="function_name">
                        { format!("function_name: {fname}") }
                    </span>
                }
                if let Some(fid) = function_id {
                    <span class="fde-receipt-chip" data-fde-receipt-field="function_id">
                        { format!("function_id: {fid}") }
                    </span>
                }
                if let Some(vid) = view_id {
                    <span class="fde-receipt-chip" data-fde-receipt-field="view_id">
                        { format!("view_id: {vid}") }
                    </span>
                }
                if let Some(inst_id) = installation_id {
                    <span class="fde-receipt-chip" data-fde-receipt-field="installation_id">
                        { format!("installation_id: {inst_id}") }
                    </span>
                }
                if let Some(passed) = sandbox_tests_passed {
                    <span class="fde-receipt-chip" data-fde-receipt-field="sandbox_tests_passed">
                        { format!("sandbox_tests_passed: {passed}") }
                    </span>
                }
                if let Some(rel) = display_release_digest {
                    <span
                        class="fde-receipt-chip"
                        data-fde-receipt-field="release_digest"
                        title={release_digest.unwrap_or_default().to_string()}
                    >
                        { format!("release_digest: {rel}") }
                    </span>
                }
                if let Some(base) = display_base_digest {
                    <span
                        class="fde-receipt-chip"
                        data-fde-receipt-field="base_release_digest"
                        title={base_release_digest.unwrap_or_default().to_string()}
                    >
                        { format!("base_release_digest: {base}") }
                    </span>
                }
            </div>
            if let Some(err) = error_msg {
                <p role="alert" data-fde-receipt-field="error">
                    { format!("{}: {err}", lang.text("Apply error", "落地错误")) }
                </p>
            }
            if !compact {
                if let Some(result_val) = result_json {
                    <JsonPreview value={result_val.clone()} />
                }
            }
        </section>
    })
}

fn render_fde_diff_summary_details(
    diff: &FdeProposalDiffSummaryInfo,
    lang: UiLang,
    open_by_default: bool,
) -> Html {
    let counts = format_fde_diff_summary_counts(diff);
    let summary_text = match diff
        .summary
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        Some(summary) => format!(
            "{} ({counts}) — {summary}",
            lang.text("Diff summary", "差异摘要")
        ),
        None => format!("{} ({counts})", lang.text("Diff summary", "差异摘要")),
    };
    let stop_bubble = Callback::from(|e: MouseEvent| {
        e.stop_propagation();
    });
    html! {
        <details
            class="semantic-inline-details"
            open={open_by_default}
            onclick={stop_bubble}
        >
            <summary>{ summary_text }</summary>
            if diff.added.is_empty() && diff.modified.is_empty() && diff.removed.is_empty() {
                <p class="empty">
                    { lang.text("No structured diff entries recorded.", "未记录结构化差异条目。") }
                </p>
            } else {
                <div class="form-stack">
                    if !diff.added.is_empty() {
                        <div class="fde-diff-group" data-fde-diff-section="added">
                            <span class="fde-diff-badge added">
                                { format!("+ {} ({})", lang.text("Added", "新增"), diff.added.len()) }
                            </span>
                            <ul class="fde-diff-list">
                                { for diff.added.iter().enumerate().map(|(idx, item)| html! {
                                    <li
                                        class="fde-diff-item added"
                                        data-fde-diff-kind="added"
                                        key={format!("add-{idx}")}
                                    >
                                        { format!("+ {}", format_fde_diff_item(item)) }
                                    </li>
                                }) }
                            </ul>
                        </div>
                    }
                    if !diff.modified.is_empty() {
                        <div class="fde-diff-group" data-fde-diff-section="modified">
                            <span class="fde-diff-badge modified">
                                { format!("~ {} ({})", lang.text("Modified", "修改"), diff.modified.len()) }
                            </span>
                            <ul class="fde-diff-list">
                                { for diff.modified.iter().enumerate().map(|(idx, item)| html! {
                                    <li
                                        class="fde-diff-item modified"
                                        data-fde-diff-kind="modified"
                                        key={format!("mod-{idx}")}
                                    >
                                        { format!("~ {}", format_fde_diff_item(item)) }
                                    </li>
                                }) }
                            </ul>
                        </div>
                    }
                    if !diff.removed.is_empty() {
                        <div class="fde-diff-group" data-fde-diff-section="removed">
                            <span class="fde-diff-badge removed">
                                { format!("- {} ({})", lang.text("Removed", "删除"), diff.removed.len()) }
                            </span>
                            <ul class="fde-diff-list">
                                { for diff.removed.iter().enumerate().map(|(idx, item)| html! {
                                    <li
                                        class="fde-diff-item removed"
                                        data-fde-diff-kind="removed"
                                        key={format!("rem-{idx}")}
                                    >
                                        { format!("- {}", format_fde_diff_item(item)) }
                                    </li>
                                }) }
                            </ul>
                        </div>
                    }
                </div>
            }
        </details>
    }
}

pub(crate) fn fde_proposal_allows_generic_continue(detail: &FdeChangeProposalReceiptInfo) -> bool {
    detail.status == "approved"
        && !detail
            .artifact
            .as_ref()
            .is_some_and(|a| a.kind.eq_ignore_ascii_case("workflow_revision"))
}

#[allow(clippy::too_many_arguments)]
fn render_fde_proposal_detail(
    detail: &FdeChangeProposalReceiptInfo,
    lang: UiLang,
    busy: bool,
    approve_comment: &UseStateHandle<String>,
    reject_reason: &UseStateHandle<String>,
    continue_note: &UseStateHandle<String>,
    cancel_reason: &UseStateHandle<String>,
    on_approve: Callback<MouseEvent>,
    on_reject: Callback<MouseEvent>,
    on_continue: Callback<MouseEvent>,
    on_cancel: Callback<MouseEvent>,
    on_open_aip_evolve: Callback<MouseEvent>,
) -> Html {
    let self_approval_blocked = detail.is_self_approval_blocked();
    let is_workflow_revision = detail
        .artifact
        .as_ref()
        .is_some_and(|a| a.kind.eq_ignore_ascii_case("workflow_revision"));
    let can_review = detail.status == "awaiting_human_approval";
    let can_continue = fde_proposal_allows_generic_continue(detail);
    let can_cancel = matches!(
        detail.status.as_str(),
        "blocked_by_gate" | "awaiting_human_approval" | "approved"
    );
    let viewer_label = detail
        .viewer_subject_id
        .as_deref()
        .unwrap_or("current principal");
    let four_eyes_summary = if can_review {
        if self_approval_blocked {
            lang.text("Self-approval blocked (four-eyes)", "禁止自审（四眼原则）")
                .to_string()
        } else {
            lang.text("Eligible independent approver", "独立审核人可审批")
                .to_string()
        }
    } else if let Some(approver) = detail.approved_by.as_deref() {
        format!("{} {approver}", lang.text("Approved by", "审批人："))
    } else if let Some(rejector) = detail.rejected_by.as_deref() {
        format!("{} {rejector}", lang.text("Rejected by", "驳回人："))
    } else if let Some(canceller) = detail.cancelled_by.as_deref() {
        format!("{} {canceller}", lang.text("Cancelled by", "取消人："))
    } else {
        detail.status.clone()
    };

    let ontology_label = format!(
        "{} / {}",
        detail.impact_plan.ontology.as_deref().unwrap_or("—"),
        detail
            .impact_plan
            .ontology_release
            .as_deref()
            .unwrap_or("—"),
    );

    html! {
        <div class="form-stack">
            <div class="row-actions">
                <StatusLogo status={detail.status.clone()} />
                <strong>{ label_or(&detail.title, detail.effective_id()) }</strong>
                if let Some((mode_text, mode_variant)) = format_fde_mode_pill(detail.mode.as_deref(), lang) {
                    <span
                        class={classes!("metric", "fde-mode-pill", mode_variant)}
                        data-fde-mode={detail.mode.clone().unwrap_or_default()}
                    >
                        { mode_text }
                    </span>
                }
                <small>{ detail.effective_id() }</small>
            </div>
            <p class="row-action-note">{ &detail.goal }</p>
            { render_fde_four_eyes_actor_chain(detail, lang) }
            if let Some(artifact_card) = render_fde_artifact_card(detail, lang, false) {
                { artifact_card }
            }
            if let Some(receipt_panel) = render_fde_execution_receipt_panel(detail, lang, false) {
                { receipt_panel }
            }

            <KeyMetrics values={vec![
                (lang.text("Status", "状态").to_string(), detail.status.clone()),
                (lang.text("FDE Mode", "FDE 模式").to_string(), detail.mode.clone().unwrap_or_else(|| "—".to_string())),
                (
                    lang.text("Artifact / Digest", "产物 / 摘要").to_string(),
                    format_fde_artifact_badge(detail.artifact.as_ref(), detail.artifact_digest.as_deref())
                        .unwrap_or_else(|| "—".to_string()),
                ),
                (
                    lang.text("Verification", "验证回执").to_string(),
                    format_fde_verification_badge(detail.verification_receipt.as_ref())
                        .map(|(text, _)| text)
                        .unwrap_or_else(|| "—".to_string()),
                ),
                (lang.text("Creator", "发起人").to_string(), label_or(&detail.created_by, "—").to_string()),
                (
                    lang.text("Independent Reviewer", "独立审阅人").to_string(),
                    detail.approved_by.clone().unwrap_or_else(|| "—".to_string()),
                ),
                (
                    lang.text("Apply Executor", "落地执行人").to_string(),
                    detail.applied_by.clone().unwrap_or_else(|| "—".to_string()),
                ),
                (lang.text("Four-Eyes State", "四眼审批状态").to_string(), four_eyes_summary),
                (lang.text("Ontology / Release", "本体 / 发布版本").to_string(), ontology_label),
                (lang.text("Matched Targets", "命中目标数").to_string(), detail.impact_plan.matched_targets.len().to_string()),
                (lang.text("Affected RIDs", "影响 RID 数").to_string(), detail.impact_plan.affected_rids.len().to_string()),
            ]} />

            if can_review && self_approval_blocked {
                <p role="alert">
                    { format!(
                        "{} ({}) {}",
                        lang.text(
                            "Four-eyes approval guard: current principal",
                            "四眼审批限制：当前身份",
                        ),
                        viewer_label,
                        lang.text(
                            "created this proposal and cannot self-approve it. Ask a second independent approver to approve (you may still reject or cancel).",
                            "为本提案创建者，不能自行批准。请由另一名具备审批权限的审核人批准（您仍可执行驳回或取消）。",
                        ),
                    ) }
                </p>
            } else if can_review {
                <p class="row-action-note">
                    { format!(
                        "{} {} → {} {}",
                        lang.text("Four-eyes check passed: creator", "四眼校验通过：创建人"),
                        label_or(&detail.created_by, "—"),
                        lang.text("reviewer", "当前审核人"),
                        viewer_label,
                    ) }
                </p>
            }

            if !detail.blocking_reasons.is_empty() {
                <p role="alert">
                    { format!(
                        "{} {}",
                        lang.text("Blocking reasons:", "阻塞原因："),
                        detail.blocking_reasons.join(" · ")
                    ) }
                </p>
            }

            if let Some(approver) = detail.approved_by.as_deref() {
                <p class="row-action-note">
                    { format!(
                        "{} {} ({}){}",
                        lang.text("Approved by", "已由以下人员批准："),
                        approver,
                        detail.approved_at.as_deref().unwrap_or("—"),
                        detail
                            .approval_comment
                            .as_deref()
                            .map(|c| format!(" · {c}"))
                            .unwrap_or_default(),
                    ) }
                </p>
            }
            if let Some(rejector) = detail.rejected_by.as_deref() {
                <p role="alert">
                    { format!(
                        "{} {} ({}){}",
                        lang.text("Rejected by", "已被以下人员驳回："),
                        rejector,
                        detail.rejected_at.as_deref().unwrap_or("—"),
                        detail
                            .rejection_reason
                            .as_deref()
                            .map(|r| format!(" · {r}"))
                            .unwrap_or_default(),
                    ) }
                </p>
            }
            if let Some(canceller) = detail.cancelled_by.as_deref() {
                <p class="row-action-note">
                    { format!(
                        "{} {} ({}){}",
                        lang.text("Cancelled by", "已被以下人员取消："),
                        canceller,
                        detail.cancelled_at.as_deref().unwrap_or("—"),
                        detail
                            .cancel_reason
                            .as_deref()
                            .map(|r| format!(" · {r}"))
                            .unwrap_or_default(),
                    ) }
                </p>
            }

            if can_review {
                <div class="form-stack">
                    <div class="row-actions">
                        <input
                            value={(**approve_comment).clone()}
                            placeholder={lang.text("Approval rationale / comment (optional)", "审批说明 / 备注（可选）")}
                            oninput={{
                                let approve_comment = approve_comment.clone();
                                Callback::from(move |e: InputEvent| {
                                    if let Some(el) = e.target_dyn_into::<HtmlInputElement>() {
                                        approve_comment.set(el.value());
                                    }
                                })
                            }}
                            disabled={busy || self_approval_blocked}
                        />
                        <button
                            type="button"
                            onclick={on_approve}
                            disabled={busy || self_approval_blocked}
                            title={if self_approval_blocked {
                                lang.text(
                                    "Creator cannot self-approve under four-eyes policy",
                                    "四眼原则禁止创建者自行审批",
                                )
                            } else {
                                lang.text("Approve proposal", "批准提案")
                            }}
                        >
                            { lang.text("Approve Proposal", "批准提案") }
                        </button>
                    </div>
                    <div class="row-actions">
                        <input
                            value={(**reject_reason).clone()}
                            placeholder={lang.text("Rejection reason (required to reject)", "驳回原因（驳回时必填）")}
                            oninput={{
                                let reject_reason = reject_reason.clone();
                                Callback::from(move |e: InputEvent| {
                                    if let Some(el) = e.target_dyn_into::<HtmlInputElement>() {
                                        reject_reason.set(el.value());
                                    }
                                })
                            }}
                            disabled={busy}
                        />
                        <button
                            type="button"
                            class="action-danger"
                            onclick={on_reject}
                            disabled={busy || reject_reason.trim().is_empty()}
                        >
                            { lang.text("Reject Proposal", "驳回提案") }
                        </button>
                    </div>
                </div>
            }

            if can_continue {
                <div class="row-actions">
                    <input
                        value={(**continue_note).clone()}
                        placeholder={lang.text("Continuation delivery note (optional)", "继续交付备注（可选）")}
                        oninput={{
                            let continue_note = continue_note.clone();
                            Callback::from(move |e: InputEvent| {
                                if let Some(el) = e.target_dyn_into::<HtmlInputElement>() {
                                    continue_note.set(el.value());
                                }
                            })
                        }}
                        disabled={busy}
                    />
                    <button type="button" onclick={on_continue} disabled={busy}>
                        { lang.text("Continue Approved Proposal", "继续执行已批提案") }
                    </button>
                </div>
            } else if is_workflow_revision
                && matches!(detail.status.as_str(), "approved" | "awaiting_verification")
            {
                <div class="row-actions">
                    <p class="row-action-note">
                        { lang.text(
                            "Generic /continue is disabled for workflow_revision proposals. Publish via Foundry Gateway (manage_definition) and verify publication readback in AIP Evolve.",
                            "workflow_revision 提案禁用通用 /continue。请通过 Foundry Gateway（manage_definition）发布并在 AIP 演进控制台中完成服务端回读验证。",
                        ) }
                    </p>
                    <button type="button" class="secondary" onclick={on_open_aip_evolve}>
                        { lang.text("Open AIP Evolve Apply & Verify Flow", "前往 AIP 演进发布与回读验证") }
                    </button>
                </div>
            }

            if can_cancel {
                <div class="row-actions">
                    <input
                        value={(**cancel_reason).clone()}
                        placeholder={lang.text("Cancellation reason (optional)", "取消原因（可选）")}
                        oninput={{
                            let cancel_reason = cancel_reason.clone();
                            Callback::from(move |e: InputEvent| {
                                if let Some(el) = e.target_dyn_into::<HtmlInputElement>() {
                                    cancel_reason.set(el.value());
                                }
                            })
                        }}
                        disabled={busy}
                    />
                    <button type="button" class="secondary" onclick={on_cancel} disabled={busy}>
                        { lang.text("Cancel Proposal", "取消提案") }
                    </button>
                </div>
            }

            <h3>{ lang.text("Impact Targets", "影响目标") }</h3>
            if detail.impact_plan.matched_targets.is_empty() {
                <p class="empty">
                    { lang.text(
                        "No matched agent/dataset targets recorded for this proposal.",
                        "本提案暂无命中的 Agent / 评测集目标。",
                    ) }
                </p>
            } else {
                <div class="rows">
                    { for detail.impact_plan.matched_targets.iter().map(|target| {
                        let sources = if target.match_sources.is_empty() {
                            "—".to_string()
                        } else {
                            target.match_sources.join(", ")
                        };
                        let reasons = if target.matched_reasons.is_empty() {
                            "—".to_string()
                        } else {
                            target.matched_reasons.join(" · ")
                        };
                        html! {
                            <article class="row" key={format!("{}-{}", target.agent_id, target.dataset_id)}>
                                <div>
                                    <strong>{ format!("{} → {}", label_or(&target.agent_name, &target.agent_id), label_or(&target.dataset_name, &target.dataset_id)) }</strong>
                                    <span>{ format!("source=[{sources}] · reasons: {reasons}") }</span>
                                </div>
                                <small>{ format!("{} RIDs", target.matched_rids.len()) }</small>
                            </article>
                        }
                    }) }
                </div>
            }

            if let Some(diff) = detail.diff_summary.as_ref() {
                <h3>{ lang.text("Structured Diff Summary", "结构化差异摘要") }</h3>
                { render_fde_diff_summary_details(diff, lang, true) }
            }

            if let Some(artifact) = detail.artifact.as_ref() {
                <h3>{ lang.text("Structured Proposal Artifact", "结构化提案产物") }</h3>
                <p class="row-action-note">
                    { format!(
                        "kind={} · digest={}{}{}{}",
                        artifact.kind,
                        detail.artifact_digest.as_deref().unwrap_or("—"),
                        artifact
                            .target_ontology
                            .as_deref()
                            .map(|o| format!(" · ontology={o}"))
                            .unwrap_or_default(),
                        artifact
                            .branch_id
                            .as_deref()
                            .map(|b| format!(" · branch={b}"))
                            .unwrap_or_default(),
                        artifact
                            .pipeline_id
                            .as_deref()
                            .map(|p| format!(" · pipeline={p}"))
                            .unwrap_or_default(),
                    ) }
                </p>
                if let Some(spec) = artifact.spec.as_ref() {
                    <JsonPreview value={spec.clone()} />
                }
            }

            if let Some(receipt) = detail.verification_receipt.as_ref() {
                <h3>{ lang.text("Verification Receipt", "验证回执") }</h3>
                <p class="row-action-note">
                    { format!(
                        "status={}{}{}",
                        receipt.status,
                        receipt
                            .iterations
                            .map(|n| format!(" · iterations={n}"))
                            .unwrap_or_default(),
                        receipt
                            .checked_at
                            .as_deref()
                            .map(|ts| format!(" · checked_at={ts}"))
                            .unwrap_or_default(),
                    ) }
                </p>
                if !receipt.validation_errors.is_empty() {
                    <div class="rows">
                        { for receipt.validation_errors.iter().enumerate().map(|(idx, err)| html! {
                            <article class="row" key={format!("verr-{idx}")}>
                                <span role="alert">{ format_fde_diff_item(err) }</span>
                            </article>
                        }) }
                    </div>
                }
                if let Some(metrics) = receipt.preview_metrics.as_ref() {
                    <JsonPreview value={metrics.clone()} />
                }
            }

            if !detail.generated_changes.is_null() {
                <h3>{ lang.text("Proposed Changes", "拟议变更内容") }</h3>
                <JsonPreview value={detail.generated_changes.clone()} />
            }

            if let Some(readback) = detail.delivery_readback.as_ref() {
                <h3>{ lang.text("Delivery Readback", "交付回读结果") }</h3>
                <JsonPreview value={readback.clone()} />
            }

            <h3>{ lang.text("Audit History", "审计历史") }</h3>
            if detail.audit_history.is_empty() {
                <p class="empty">
                    { format!(
                        "{} {} ({})",
                        lang.text("Created by", "创建人："),
                        label_or(&detail.created_by, "—"),
                        label_or(&detail.created_at, "—"),
                    ) }
                </p>
            } else {
                <div class="rows">
                    { for detail.audit_history.iter().map(|entry| {
                        html! {
                            <article class="row" key={entry.id.clone()}>
                                <div>
                                    <strong>{ &entry.action }</strong>
                                    <span>{ format!("{} · {}", entry.actor_type, entry.created_at) }</span>
                                </div>
                                <small>{ entry.details.to_string() }</small>
                            </article>
                        }
                    }) }
                </div>
            }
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

    #[test]
    fn fde_proposal_artifact_badges_and_diff_summary_render_safely_without_raw_html() {
        fn assert_no_raw_vnode_and_collect_text(
            node: &yew::virtual_dom::VNode,
            out: &mut Vec<String>,
        ) {
            match node {
                yew::virtual_dom::VNode::VRaw(_) => {
                    panic!("unsafe VRaw / innerHTML node detected in FDE proposal rendering");
                }
                yew::virtual_dom::VNode::VText(text) => {
                    out.push(text.text.to_string());
                }
                yew::virtual_dom::VNode::VTag(tag) => {
                    if let Some(children) = tag.children() {
                        assert_no_raw_vnode_and_collect_text(children, out);
                    }
                }
                yew::virtual_dom::VNode::VList(list) => {
                    for child in list.iter() {
                        assert_no_raw_vnode_and_collect_text(child, out);
                    }
                }
                _ => {}
            }
        }

        let xss_payload = "<script>alert('xss')</script><img src=x onerror=alert(1)>";
        assert_eq!(
            format_fde_mode_badge(Some("data_integration")).as_deref(),
            Some("mode: data_integration")
        );
        assert_eq!(format_fde_mode_badge(None), None);
        assert_eq!(format_fde_mode_badge(Some("   ")), None);

        let artifact = FdeProposalArtifactInfo {
            kind: "pipeline_draft".to_string(),
            spec: Some(json!({"nodes": 3})),
            base_release_digest: Some("base123".to_string()),
            branch_id: None,
            pipeline_id: Some("pipe-9".to_string()),
            target_ontology: Some("SupplyChain".to_string()),
            ..Default::default()
        };
        let digest = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
        assert_eq!(
            format_fde_artifact_badge(Some(&artifact), Some(digest)).as_deref(),
            Some("pipeline_draft · 0123456789ab")
        );
        assert_eq!(format_fde_artifact_badge(None, None), None);

        // Finding #9 / A16: workflow_revision proposals must never use generic /continue
        let approved_workflow_rev = FdeChangeProposalReceiptInfo {
            status: "approved".to_string(),
            artifact: Some(FdeProposalArtifactInfo {
                kind: "workflow_revision".to_string(),
                workflow_id: Some("OutreachWorkflow".to_string()),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(!fde_proposal_allows_generic_continue(
            &approved_workflow_rev
        ));
        let approved_pipeline = FdeChangeProposalReceiptInfo {
            status: "approved".to_string(),
            artifact: Some(artifact.clone()),
            ..Default::default()
        };
        assert!(fde_proposal_allows_generic_continue(&approved_pipeline));

        let passed = FdeProposalVerificationReceiptInfo {
            status: "passed".to_string(),
            iterations: Some(3),
            preview_metrics: Some(json!({"rows_out": 42})),
            validation_errors: vec![],
            checked_at: Some("2026-12-08T10:00:00Z".to_string()),
        };
        assert_eq!(
            format_fde_verification_badge(Some(&passed)),
            Some(("verified: passed (3 iters)".to_string(), "good"))
        );
        let failed = FdeProposalVerificationReceiptInfo {
            status: "failed".to_string(),
            iterations: Some(1),
            ..Default::default()
        };
        assert_eq!(
            format_fde_verification_badge(Some(&failed)),
            Some(("verified: failed (1 iters)".to_string(), "bad"))
        );
        let skipped = FdeProposalVerificationReceiptInfo {
            status: "skipped".to_string(),
            iterations: None,
            ..Default::default()
        };
        assert_eq!(
            format_fde_verification_badge(Some(&skipped)),
            Some(("verified: skipped".to_string(), "neutral"))
        );

        let diff = FdeProposalDiffSummaryInfo {
            summary: Some(format!("Transform update {xss_payload}")),
            added: vec![json!({"name": "clean_orders", "detail": xss_payload})],
            modified: vec![json!("pipeline.join_keys")],
            removed: vec![json!({"path": "legacy_drop"})],
        };
        assert_eq!(format_fde_diff_summary_counts(&diff), "+1 / ~1 / -1");
        let rendered = render_fde_diff_summary_details(&diff, UiLang::En, false);
        let mut texts = Vec::new();
        assert_no_raw_vnode_and_collect_text(&rendered, &mut texts);
        let joined = texts.join("\n");
        assert!(joined.contains("Diff summary (+1 / ~1 / -1)"));
        assert!(joined.contains(xss_payload));
        assert!(joined.contains("+ clean_orders:"));
        assert!(joined.contains("~ pipeline.join_keys"));
        assert!(joined.contains("- legacy_drop"));

        // Verify color-coded structured diff classes and ZH labels (+ 新增 / ~ 修改 / - 删除)
        fn assert_no_raw_and_collect_classes_and_text(
            node: &yew::virtual_dom::VNode,
            texts: &mut Vec<String>,
            classes: &mut Vec<String>,
        ) {
            match node {
                yew::virtual_dom::VNode::VRaw(_) => {
                    panic!("unsafe VRaw / innerHTML node detected in FDE proposal rendering");
                }
                yew::virtual_dom::VNode::VText(text) => {
                    texts.push(text.text.to_string());
                }
                yew::virtual_dom::VNode::VTag(tag) => {
                    for (k, v) in tag.attributes.iter() {
                        if k == "class" {
                            classes.push(v.to_string());
                        }
                    }
                    if let Some(children) = tag.children() {
                        assert_no_raw_and_collect_classes_and_text(children, texts, classes);
                    }
                }
                yew::virtual_dom::VNode::VList(list) => {
                    for child in list.iter() {
                        assert_no_raw_and_collect_classes_and_text(child, texts, classes);
                    }
                }
                _ => {}
            }
        }

        let zh_diff = render_fde_diff_summary_details(&diff, UiLang::Zh, true);
        let (mut zh_texts, mut zh_classes) = (Vec::new(), Vec::new());
        assert_no_raw_and_collect_classes_and_text(&zh_diff, &mut zh_texts, &mut zh_classes);
        let zh_joined = zh_texts.join("\n");
        let zh_class_joined = zh_classes.join(" ");
        assert!(zh_joined.contains("+ 新增 (1)"));
        assert!(zh_joined.contains("~ 修改 (1)"));
        assert!(zh_joined.contains("- 删除 (1)"));
        assert!(zh_class_joined.contains("fde-diff-item added"));
        assert!(zh_class_joined.contains("fde-diff-item modified"));
        assert!(zh_class_joined.contains("fde-diff-item removed"));

        // Verify four-eyes actor chain (发起人 -> 独立审阅人 -> 落地执行人) & immutable applied receipt panel
        let applied_proposal = FdeChangeProposalReceiptInfo {
            id: "prop-applied-1".to_string(),
            proposal_id: "prop-applied-1".to_string(),
            title: "Applied Proposal".to_string(),
            goal: "Verify governed apply rendering".to_string(),
            status: "applied".to_string(),
            created_by: format!("alice-{xss_payload}"),
            approved_by: Some("reviewer-bob".to_string()),
            approved_at: Some("2026-12-08T12:05:00Z".to_string()),
            applied_by: Some("executor-carol".to_string()),
            applied_at: Some("2026-12-08T12:10:00Z".to_string()),
            artifact: Some(artifact.clone()),
            artifact_digest: Some(digest.to_string()),
            execution_receipt: Some(FdeProposalExecutionReceiptInfo {
                outcome: "applied".to_string(),
                artifact_digest: Some(digest.to_string()),
                digest_verified: Some(true),
                base_release_digest: Some("base123".to_string()),
                release_digest: Some("rel-998877665544332211".to_string()),
                pipeline_id: Some("pipe-9".to_string()),
                branch_id: Some("br-supply-7".to_string()),
                applied_by: Some("executor-carol".to_string()),
                applied_at: Some("2026-12-08T12:10:00Z".to_string()),
                result: Some(json!({
                    "pipeline_id": "pipe-9",
                    "branch_id": "br-supply-7",
                    "release_digest": "rel-998877665544332211"
                })),
                ..Default::default()
            }),
            ..Default::default()
        };

        let actor_chain_zh = render_fde_four_eyes_actor_chain(&applied_proposal, UiLang::Zh);
        let mut chain_texts = Vec::new();
        assert_no_raw_and_collect_classes_and_text(
            &actor_chain_zh,
            &mut chain_texts,
            &mut Vec::new(),
        );
        let chain_joined = chain_texts.join(" ");
        assert!(chain_joined.contains("发起人"));
        assert!(chain_joined.contains("独立审阅人"));
        assert!(chain_joined.contains("落地执行人"));
        assert!(chain_joined.contains(&format!("alice-{xss_payload}")));
        assert!(chain_joined.contains("reviewer-bob"));
        assert!(chain_joined.contains("executor-carol"));

        let applied_panel =
            render_fde_execution_receipt_panel(&applied_proposal, UiLang::Zh, false)
                .expect("applied receipt panel");
        let (mut receipt_texts, mut receipt_classes) = (Vec::new(), Vec::new());
        assert_no_raw_and_collect_classes_and_text(
            &applied_panel,
            &mut receipt_texts,
            &mut receipt_classes,
        );
        let receipt_joined = receipt_texts.join("\n");
        assert!(receipt_joined.contains("已受控落地 (applied)"));
        assert!(receipt_joined.contains(&format!("artifact_digest: {digest}")));
        assert!(receipt_joined.contains("pipeline_id: pipe-9"));
        assert!(receipt_joined.contains("branch_id: br-supply-7"));
        assert!(receipt_joined.contains("release_digest: rel-998877665544332211"));
        assert!(
            receipt_classes
                .join(" ")
                .contains("fde-execution-receipt good")
        );

        // Verify immutable execution_failed receipt panel renders error safely
        let failed_proposal = FdeChangeProposalReceiptInfo {
            status: "execution_failed".to_string(),
            execution_receipt: Some(FdeProposalExecutionReceiptInfo {
                outcome: "execution_failed".to_string(),
                artifact_digest: Some(digest.to_string()),
                branch_id: Some("br-fail-1".to_string()),
                applied_by: Some("executor-carol".to_string()),
                error: Some(format!("merge conflict {xss_payload}")),
                ..Default::default()
            }),
            ..applied_proposal
        };
        let failed_panel = render_fde_execution_receipt_panel(&failed_proposal, UiLang::Zh, true)
            .expect("failed receipt panel");
        let (mut fail_texts, mut fail_classes) = (Vec::new(), Vec::new());
        assert_no_raw_and_collect_classes_and_text(
            &failed_panel,
            &mut fail_texts,
            &mut fail_classes,
        );
        let fail_joined = fail_texts.join("\n");
        assert!(fail_joined.contains("落地失败 (execution_failed)"));
        assert!(fail_joined.contains("branch_id: br-fail-1"));
        assert!(fail_joined.contains(&format!("merge conflict {xss_payload}")));
        assert!(fail_classes.join(" ").contains("fde-execution-receipt bad"));

        // P2: Verify mode pills, artifact cards, diff, and applied receipts for wasm_function & workshop_view
        assert_eq!(
            format_fde_mode_pill(Some("functions_editing"), UiLang::Zh),
            Some(("函数编写 (wasm_function)".to_string(), "fn"))
        );
        assert_eq!(
            format_fde_mode_pill(Some("workshop_builder"), UiLang::Zh),
            Some(("应用构建 (workshop_view)".to_string(), "workshop"))
        );
        assert_eq!(
            format_fde_mode_pill(Some("functions_editing"), UiLang::En),
            Some(("Functions Editing (wasm_function)".to_string(), "fn"))
        );
        assert_eq!(
            format_fde_mode_pill(Some("workshop_builder"), UiLang::En),
            Some(("Workshop Builder (workshop_view)".to_string(), "workshop"))
        );
        assert_eq!(
            format_fde_mode_pill(Some("ontology_assistant"), UiLang::Zh),
            Some(("本体业务助手 · 日常查改与动作协作".to_string(), "assistant"))
        );
        assert_eq!(
            format_fde_mode_pill(Some("ontology_assistant"), UiLang::En),
            Some(("Ontology Assistant".to_string(), "assistant"))
        );

        let fn_artifact = FdeProposalArtifactInfo {
            kind: "wasm_function".to_string(),
            spec: Some(json!({
                "artifact_kind": "wasm_function",
                "name": format!("normalize_eta_{xss_payload}"),
                "kind": "row_transform",
                "language": "typescript",
                "source": "export function transform(row: { eta: string }) {\n  const clean = row.eta.trim();\n  return { ...row, eta: clean };\n}",
                "test_cases": [
                    { "name": "t1", "input": { "eta": " 1 " }, "expected": { "eta": "1" } },
                    { "name": "t2", "input": { "eta": "2" }, "expected": { "eta": "2" } },
                    { "name": "t3", "input": { "eta": " 3" }, "expected": { "eta": "3" } }
                ]
            })),
            ..Default::default()
        };
        let fn_proposal = FdeChangeProposalReceiptInfo {
            id: "prop-wasm-fn-1".to_string(),
            proposal_id: "prop-wasm-fn-1".to_string(),
            title: "Normalize Shipment ETA Function".to_string(),
            goal: "Author pure sandbox transform function".to_string(),
            mode: Some("functions_editing".to_string()),
            status: "applied".to_string(),
            created_by: "author-alice".to_string(),
            approved_by: Some("reviewer-bob".to_string()),
            applied_by: Some("executor-carol".to_string()),
            artifact: Some(fn_artifact),
            artifact_digest: Some(digest.to_string()),
            verification_receipt: Some(FdeProposalVerificationReceiptInfo {
                status: "passed".to_string(),
                iterations: Some(2),
                preview_metrics: Some(json!({ "sandbox_tests_passed": 3 })),
                ..Default::default()
            }),
            execution_receipt: Some(FdeProposalExecutionReceiptInfo {
                outcome: "applied".to_string(),
                artifact_digest: Some(digest.to_string()),
                digest_verified: Some(true),
                function_name: Some("normalize_eta".to_string()),
                function_id: Some("fn-eta-42".to_string()),
                sandbox_tests_passed: Some(json!(3)),
                release_digest: Some("rel-fn-556677889900".to_string()),
                applied_by: Some("executor-carol".to_string()),
                ..Default::default()
            }),
            ..Default::default()
        };
        let fn_card = render_fde_artifact_card(&fn_proposal, UiLang::Zh, false)
            .expect("wasm_function artifact card");
        let (mut fn_texts, mut fn_classes) = (Vec::new(), Vec::new());
        assert_no_raw_and_collect_classes_and_text(&fn_card, &mut fn_texts, &mut fn_classes);
        let fn_joined = fn_texts.join("\n");
        assert!(fn_joined.contains("函数编写 (wasm_function)"));
        assert!(fn_joined.contains("typescript · row_transform"));
        assert!(fn_joined.contains(&format!("函数: normalize_eta_{xss_payload}")));
        assert!(fn_joined.contains("沙箱测试通过: 3/3"));
        assert!(fn_joined.contains("代码行数: 4 行"));
        assert!(fn_joined.contains("export function transform"));
        assert!(
            fn_classes
                .join(" ")
                .contains("fde-artifact-card wasm-function")
        );

        let fn_receipt_panel = render_fde_execution_receipt_panel(&fn_proposal, UiLang::Zh, false)
            .expect("wasm_function applied receipt panel");
        let mut fn_rcpt_texts = Vec::new();
        assert_no_raw_and_collect_classes_and_text(
            &fn_receipt_panel,
            &mut fn_rcpt_texts,
            &mut Vec::new(),
        );
        let fn_rcpt_joined = fn_rcpt_texts.join("\n");
        assert!(fn_rcpt_joined.contains("function_name: normalize_eta"));
        assert!(fn_rcpt_joined.contains("function_id: fn-eta-42"));
        assert!(fn_rcpt_joined.contains("sandbox_tests_passed: 3"));
        assert!(fn_rcpt_joined.contains("release_digest: rel-fn-556677889900"));

        let ws_artifact = FdeProposalArtifactInfo {
            kind: "workshop_view".to_string(),
            spec: Some(json!({
                "artifact_kind": "workshop_view",
                "view_id": "shipment-control-tower",
                "title": format!("Control Tower {xss_payload}"),
                "object_type": "Shipment",
                "kpis": [{ "id": "k1" }, { "id": "k2" }],
                "columns": [{ "property": "id" }, { "property": "eta" }, { "property": "status" }, { "property": "carrier" }],
                "filters": [{ "property": "status" }],
                "actions": [{ "action_type": "ExpediteShipment" }]
            })),
            ..Default::default()
        };
        let ws_proposal = FdeChangeProposalReceiptInfo {
            id: "prop-workshop-1".to_string(),
            proposal_id: "prop-workshop-1".to_string(),
            title: "Shipment Control Tower View".to_string(),
            goal: "Build grounded operational Workshop view".to_string(),
            mode: Some("workshop_builder".to_string()),
            status: "applied".to_string(),
            created_by: "author-alice".to_string(),
            approved_by: Some("reviewer-bob".to_string()),
            applied_by: Some("executor-carol".to_string()),
            artifact: Some(ws_artifact),
            artifact_digest: Some(digest.to_string()),
            execution_receipt: Some(FdeProposalExecutionReceiptInfo {
                outcome: "applied".to_string(),
                artifact_digest: Some(digest.to_string()),
                digest_verified: Some(true),
                view_id: Some("shipment-control-tower".to_string()),
                installation_id: Some("inst-ws-99".to_string()),
                release_digest: Some("rel-ws-aabbccddeeff".to_string()),
                applied_by: Some("executor-carol".to_string()),
                ..Default::default()
            }),
            ..Default::default()
        };
        let ws_card = render_fde_artifact_card(&ws_proposal, UiLang::Zh, true)
            .expect("workshop_view artifact card");
        let (mut ws_texts, mut ws_classes) = (Vec::new(), Vec::new());
        assert_no_raw_and_collect_classes_and_text(&ws_card, &mut ws_texts, &mut ws_classes);
        let ws_joined = ws_texts.join("\n");
        assert!(ws_joined.contains("应用构建 (workshop_view)"));
        assert!(ws_joined.contains("view_id: shipment-control-tower"));
        assert!(ws_joined.contains(&format!("视图标题: Control Tower {xss_payload}")));
        assert!(ws_joined.contains("绑定对象类型: Shipment"));
        assert!(ws_joined.contains("KPI: 2"));
        assert!(ws_joined.contains("列数: 4"));
        assert!(ws_joined.contains("筛选: 1"));
        assert!(ws_joined.contains("操作: 1"));
        assert!(
            ws_classes
                .join(" ")
                .contains("fde-artifact-card workshop-view")
        );

        let ws_receipt_panel = render_fde_execution_receipt_panel(&ws_proposal, UiLang::Zh, false)
            .expect("workshop_view applied receipt panel");
        let mut ws_rcpt_texts = Vec::new();
        assert_no_raw_and_collect_classes_and_text(
            &ws_receipt_panel,
            &mut ws_rcpt_texts,
            &mut Vec::new(),
        );
        let ws_rcpt_joined = ws_rcpt_texts.join("\n");
        assert!(ws_rcpt_joined.contains("view_id: shipment-control-tower"));
        assert!(ws_rcpt_joined.contains("installation_id: inst-ws-99"));
        assert!(ws_rcpt_joined.contains("release_digest: rel-ws-aabbccddeeff"));
    }
}
