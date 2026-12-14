mod agent_manager_model;
mod api;
mod components;
mod desktop_bridge;
mod notifications;
mod state;
mod views;

use api::*;
use components::*;
use gloo_timers::callback::Interval;
use notifications::*;
use serde_json::{Value, json};
use state::*;
use views::{
    AgentBuilderView, AgentManagerView, AgentsView, AipEvalsView, AipEvolveView, DeployView,
    OverviewView, PacksView, SemanticView, SettingsView, WizardView, WorkflowsView,
};
use wasm_bindgen::{JsCast, closure::Closure};
use wasm_bindgen_futures::spawn_local;
use web_sys::{Event, HtmlInputElement, HtmlSelectElement, HtmlTextAreaElement};
use yew::prelude::*;

const POLL_LIVE_FAST_MS: u32 = 4_000;
const POLL_VIEW_DETAIL_MS: u32 = 8_000;
const POLL_LIVE_RAIL_MS: u32 = 12_000;
const POLL_CATALOG_READINESS_MS: u32 = 15_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct PollSlot {
    interval_ms: u32,
    enabled: bool,
}

impl PollSlot {
    const fn active(interval_ms: u32, enabled: bool) -> Self {
        Self {
            interval_ms,
            enabled,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct ConsolePollingSchedule {
    agents: PollSlot,
    environments: PollSlot,
    sessions: PollSlot,
    approvals: PollSlot,
    execution_jobs: PollSlot,
    session_loop_jobs: PollSlot,
    tool_calls: PollSlot,
    workflow_runs: PollSlot,
    workflow_definitions: PollSlot,
    runtime_adapters: PollSlot,
    task_board: PollSlot,
    work_items: PollSlot,
    manager_plans: PollSlot,
    agent_handoffs: PollSlot,
    agent_handoff_assignments: PollSlot,
    workflow_pack_installations: PollSlot,
    stage2_readiness: PollSlot,
    enterprise_product_readiness: PollSlot,
    native_connector_production_readiness: PollSlot,
    provider_runtime: PollSlot,
    observability: PollSlot,
    capability_discovery: PollSlot,
    usage: PollSlot,
    usage_finance_operations: PollSlot,
    memory_governance: PollSlot,
    memory_writebacks: PollSlot,
    memory_writeback_candidates: PollSlot,
    scheduler_summary: PollSlot,
    deployment_version: PollSlot,
    remote_computer_production_path: PollSlot,
    workflow_pack_marketplace: PollSlot,
    semantic_objects: PollSlot,
    semantic_links: PollSlot,
    semantic_search: PollSlot,
    semantic_graph: PollSlot,
    semantic_workbench: PollSlot,
    semantic_reflection_queue: PollSlot,
    semantic_retrieval_backends: PollSlot,
}

impl ConsolePollingSchedule {
    #[cfg(test)]
    fn enabled_count(&self) -> usize {
        [
            self.agents.enabled,
            self.environments.enabled,
            self.sessions.enabled,
            self.approvals.enabled,
            self.execution_jobs.enabled,
            self.session_loop_jobs.enabled,
            self.tool_calls.enabled,
            self.workflow_runs.enabled,
            self.workflow_definitions.enabled,
            self.runtime_adapters.enabled,
            self.task_board.enabled,
            self.work_items.enabled,
            self.manager_plans.enabled,
            self.agent_handoffs.enabled,
            self.agent_handoff_assignments.enabled,
            self.workflow_pack_installations.enabled,
            self.stage2_readiness.enabled,
            self.enterprise_product_readiness.enabled,
            self.native_connector_production_readiness.enabled,
            self.provider_runtime.enabled,
            self.observability.enabled,
            self.capability_discovery.enabled,
            self.usage.enabled,
            self.usage_finance_operations.enabled,
            self.memory_governance.enabled,
            self.memory_writebacks.enabled,
            self.memory_writeback_candidates.enabled,
            self.scheduler_summary.enabled,
            self.deployment_version.enabled,
            self.remote_computer_production_path.enabled,
            self.workflow_pack_marketplace.enabled,
            self.semantic_objects.enabled,
            self.semantic_links.enabled,
            self.semantic_search.enabled,
            self.semantic_graph.enabled,
            self.semantic_workbench.enabled,
            self.semantic_reflection_queue.enabled,
            self.semantic_retrieval_backends.enabled,
        ]
        .into_iter()
        .filter(|enabled| *enabled)
        .count()
    }
}

fn polling_schedule_for_view(current_view: View, document_visible: bool) -> ConsolePollingSchedule {
    let gate = |active: bool| document_visible && active;
    let is_live_run_view = matches!(
        current_view,
        View::Overview | View::Agents | View::AgentManager | View::Board | View::Workflows
    );
    let rail_interval_ms = if is_live_run_view {
        POLL_LIVE_FAST_MS
    } else {
        POLL_LIVE_RAIL_MS
    };
    let on_agent_setup_or_runs = matches!(
        current_view,
        View::Wizard
            | View::AgentBuilder
            | View::AgentManager
            | View::AipEvals
            | View::AipEvolve
            | View::Agents
            | View::Board
            | View::Workflows
    );
    let on_agent_activity = matches!(
        current_view,
        View::Overview | View::Agents | View::AgentManager
    );
    let on_runs_detail = matches!(
        current_view,
        View::Board | View::Workflows | View::AipEvals | View::AipEvolve
    );
    let on_orchestration = matches!(current_view, View::Agents | View::Board | View::Workflows);
    let on_capabilities = matches!(
        current_view,
        View::Overview | View::Wizard | View::AgentBuilder | View::Packs
    );
    let on_capability_detail = matches!(current_view, View::Packs);
    let on_readiness_surface = matches!(current_view, View::Overview | View::Wizard | View::Deploy);
    let on_semantic_summary = matches!(
        current_view,
        View::Overview | View::Wizard | View::AgentBuilder | View::Semantic
    );
    let on_semantic_detail = matches!(current_view, View::Semantic);
    let on_system_ops = matches!(current_view, View::Deploy);

    ConsolePollingSchedule {
        agents: PollSlot::active(POLL_VIEW_DETAIL_MS, gate(on_agent_setup_or_runs)),
        environments: PollSlot::active(POLL_CATALOG_READINESS_MS, gate(on_agent_setup_or_runs)),
        sessions: PollSlot::active(rail_interval_ms, gate(true)),
        approvals: PollSlot::active(rail_interval_ms, gate(true)),
        execution_jobs: PollSlot::active(rail_interval_ms, gate(true)),
        session_loop_jobs: PollSlot::active(POLL_LIVE_FAST_MS, gate(on_agent_activity)),
        tool_calls: PollSlot::active(POLL_LIVE_FAST_MS, gate(on_agent_activity)),
        workflow_runs: PollSlot::active(
            POLL_LIVE_FAST_MS,
            gate(is_live_run_view || current_view == View::AipEvals),
        ),
        workflow_definitions: PollSlot::active(POLL_VIEW_DETAIL_MS, gate(on_runs_detail)),
        runtime_adapters: PollSlot::active(POLL_CATALOG_READINESS_MS, gate(on_runs_detail)),
        task_board: PollSlot::active(POLL_LIVE_FAST_MS, gate(on_runs_detail)),
        work_items: PollSlot::active(POLL_VIEW_DETAIL_MS, gate(on_runs_detail)),
        manager_plans: PollSlot::active(POLL_VIEW_DETAIL_MS, gate(on_orchestration)),
        agent_handoffs: PollSlot::active(POLL_VIEW_DETAIL_MS, gate(on_orchestration)),
        agent_handoff_assignments: PollSlot::active(POLL_VIEW_DETAIL_MS, gate(on_orchestration)),
        workflow_pack_installations: PollSlot::active(
            POLL_CATALOG_READINESS_MS,
            gate(on_capabilities),
        ),
        stage2_readiness: PollSlot::active(
            POLL_CATALOG_READINESS_MS,
            gate(matches!(current_view, View::Workflows | View::Deploy)),
        ),
        enterprise_product_readiness: PollSlot::active(
            POLL_CATALOG_READINESS_MS,
            gate(on_readiness_surface),
        ),
        native_connector_production_readiness: PollSlot::active(
            POLL_CATALOG_READINESS_MS,
            gate(on_readiness_surface),
        ),
        provider_runtime: PollSlot::active(
            POLL_CATALOG_READINESS_MS,
            gate(on_agent_setup_or_runs || on_system_ops),
        ),
        observability: PollSlot::active(POLL_VIEW_DETAIL_MS, gate(on_system_ops)),
        capability_discovery: PollSlot::active(POLL_VIEW_DETAIL_MS, gate(on_capability_detail)),
        usage: PollSlot::active(POLL_CATALOG_READINESS_MS, gate(on_system_ops)),
        usage_finance_operations: PollSlot::active(POLL_CATALOG_READINESS_MS, gate(on_system_ops)),
        memory_governance: PollSlot::active(POLL_VIEW_DETAIL_MS, gate(on_semantic_detail)),
        memory_writebacks: PollSlot::active(POLL_VIEW_DETAIL_MS, gate(on_semantic_detail)),
        memory_writeback_candidates: PollSlot::active(
            POLL_VIEW_DETAIL_MS,
            gate(on_semantic_detail),
        ),
        scheduler_summary: PollSlot::active(POLL_VIEW_DETAIL_MS, gate(on_runs_detail)),
        deployment_version: PollSlot::active(
            POLL_CATALOG_READINESS_MS,
            gate(matches!(current_view, View::Agents | View::Deploy)),
        ),
        remote_computer_production_path: PollSlot::active(
            POLL_CATALOG_READINESS_MS,
            gate(on_system_ops),
        ),
        workflow_pack_marketplace: PollSlot::active(
            POLL_CATALOG_READINESS_MS,
            gate(on_capabilities),
        ),
        semantic_objects: PollSlot::active(POLL_VIEW_DETAIL_MS, gate(on_semantic_summary)),
        semantic_links: PollSlot::active(POLL_VIEW_DETAIL_MS, gate(on_semantic_detail)),
        semantic_search: PollSlot::active(POLL_VIEW_DETAIL_MS, gate(on_semantic_detail)),
        semantic_graph: PollSlot::active(POLL_VIEW_DETAIL_MS, gate(on_semantic_summary)),
        semantic_workbench: PollSlot::active(POLL_VIEW_DETAIL_MS, gate(on_semantic_detail)),
        semantic_reflection_queue: PollSlot::active(POLL_VIEW_DETAIL_MS, gate(on_semantic_summary)),
        semantic_retrieval_backends: PollSlot::active(
            POLL_CATALOG_READINESS_MS,
            gate(on_semantic_detail),
        ),
    }
}

fn current_document_visible() -> bool {
    web_sys::window()
        .and_then(|window| window.document())
        .map(|document| !document.hidden())
        .unwrap_or(true)
}

#[hook]
fn use_document_visible() -> bool {
    let visible = use_state(current_document_visible);
    {
        let visible = visible.clone();
        use_effect_with((), move |_| {
            let document = web_sys::window().and_then(|window| window.document());
            let listener = document.as_ref().map(|doc| {
                let visible = visible.clone();
                let doc_clone = doc.clone();
                let callback = Closure::<dyn FnMut(Event)>::new(move |_event: Event| {
                    visible.set(!doc_clone.hidden());
                });
                let _ = doc.add_event_listener_with_callback(
                    "visibilitychange",
                    callback.as_ref().unchecked_ref(),
                );
                (doc.clone(), callback)
            });
            move || {
                if let Some((doc, callback)) = listener {
                    let _ = doc.remove_event_listener_with_callback(
                        "visibilitychange",
                        callback.as_ref().unchecked_ref(),
                    );
                }
            }
        });
    }
    *visible
}

const APPROVAL_APPROVE_ROUTE: &str = "/api/approvals/{approval_id}/approve";
const APPROVAL_REJECT_ROUTE: &str = "/api/approvals/{approval_id}/reject";

#[component]
fn App() -> Html {
    let active_view = use_state(initial_active_view);
    let ui_lang = use_state(initial_ui_lang);
    let mutation_status = use_state(String::new);
    let task_title = use_state(|| "Smoke run: fetch a public webpage title".to_string());
    let task_message = use_state(|| {
        "Open https://example.com, read the page title, and return a short final answer with the title and source URL.".to_string()
    });
    let task_agent_id = use_state(String::new);
    let task_environment_id = use_state(String::new);
    let context_packet_id = use_state(String::new);
    let rendered_context = use_state(|| None::<RenderedExecutionContext>);
    let critical_notifications_muted = use_state(initial_critical_notifications_muted);
    let current_view = *active_view;
    let document_visible = use_document_visible();
    let schedule = polling_schedule_for_view(current_view, document_visible);

    let data = ConsoleData {
        agents: use_polling::<Vec<Agent>>(
            "/api/agents",
            schedule.agents.interval_ms,
            schedule.agents.enabled,
        ),
        environments: use_polling::<Vec<Environment>>(
            "/api/environments",
            schedule.environments.interval_ms,
            schedule.environments.enabled,
        ),
        sessions: use_polling::<Vec<Session>>(
            "/api/sessions",
            schedule.sessions.interval_ms,
            schedule.sessions.enabled,
        ),
        approvals: use_polling::<Vec<Approval>>(
            "/api/approvals",
            schedule.approvals.interval_ms,
            schedule.approvals.enabled,
        ),
        execution_jobs: use_polling::<Vec<WorkerJob>>(
            "/api/execution-jobs",
            schedule.execution_jobs.interval_ms,
            schedule.execution_jobs.enabled,
        ),
        session_loop_jobs: use_polling::<Vec<WorkerJob>>(
            "/api/session-loop-jobs",
            schedule.session_loop_jobs.interval_ms,
            schedule.session_loop_jobs.enabled,
        ),
        tool_calls: use_polling::<Vec<ToolCall>>(
            "/api/tool-calls",
            schedule.tool_calls.interval_ms,
            schedule.tool_calls.enabled,
        ),
        workflow_runs: use_polling::<Vec<WorkflowRun>>(
            "/api/workflow-runs",
            schedule.workflow_runs.interval_ms,
            schedule.workflow_runs.enabled,
        ),
        workflow_definitions: use_polling::<Vec<WorkflowDefinition>>(
            "/api/workflow-definitions",
            schedule.workflow_definitions.interval_ms,
            schedule.workflow_definitions.enabled,
        ),
        runtime_adapters: use_polling::<Vec<RuntimeAdapterInfo>>(
            "/api/runtime-adapters",
            schedule.runtime_adapters.interval_ms,
            schedule.runtime_adapters.enabled,
        ),
        task_board: use_polling::<TaskBoardSnapshot>(
            "/api/task-board",
            schedule.task_board.interval_ms,
            schedule.task_board.enabled,
        ),
        work_items: use_polling::<Vec<WorkItem>>(
            "/api/work-items",
            schedule.work_items.interval_ms,
            schedule.work_items.enabled,
        ),
        manager_plans: use_polling::<Vec<Value>>(
            "/api/manager-plans",
            schedule.manager_plans.interval_ms,
            schedule.manager_plans.enabled,
        ),
        agent_handoffs: use_polling::<Vec<Value>>(
            "/api/agent-handoffs",
            schedule.agent_handoffs.interval_ms,
            schedule.agent_handoffs.enabled,
        ),
        agent_handoff_assignments: use_polling::<Vec<Value>>(
            "/api/agent-handoff-assignments",
            schedule.agent_handoff_assignments.interval_ms,
            schedule.agent_handoff_assignments.enabled,
        ),
        workflow_pack_installations: use_polling::<Vec<WorkflowPackInstallation>>(
            "/api/workflow-packs/installations",
            schedule.workflow_pack_installations.interval_ms,
            schedule.workflow_pack_installations.enabled,
        ),
        stage2_readiness: use_polling::<Stage2Readiness>(
            "/api/stage2/readiness",
            schedule.stage2_readiness.interval_ms,
            schedule.stage2_readiness.enabled,
        ),
        enterprise_product_readiness: use_polling::<EnterpriseProductReadiness>(
            "/api/enterprise-product/readiness",
            schedule.enterprise_product_readiness.interval_ms,
            schedule.enterprise_product_readiness.enabled,
        ),
        native_connector_production_readiness: use_polling::<Value>(
            "/api/native-connectors/production-readiness",
            schedule.native_connector_production_readiness.interval_ms,
            schedule.native_connector_production_readiness.enabled,
        ),
        provider_runtime: use_polling::<Value>(
            "/api/providers/runtime",
            schedule.provider_runtime.interval_ms,
            schedule.provider_runtime.enabled,
        ),
        observability: use_polling::<ObservabilitySummary>(
            "/api/observability",
            schedule.observability.interval_ms,
            schedule.observability.enabled,
        ),
        capability_discovery: use_polling::<CapabilityDiscovery>(
            "/api/capability-discovery",
            schedule.capability_discovery.interval_ms,
            schedule.capability_discovery.enabled,
        ),
        usage: use_polling::<Value>(
            "/api/usage",
            schedule.usage.interval_ms,
            schedule.usage.enabled,
        ),
        usage_finance_operations: use_polling::<Value>(
            "/api/usage/finance-operations/summary",
            schedule.usage_finance_operations.interval_ms,
            schedule.usage_finance_operations.enabled,
        ),
        memory_governance: use_polling::<Value>(
            "/api/memory-governance/summary",
            schedule.memory_governance.interval_ms,
            schedule.memory_governance.enabled,
        ),
        memory_writebacks: use_polling::<Value>(
            "/api/memory-governance/writebacks?limit=50&status=pending",
            schedule.memory_writebacks.interval_ms,
            schedule.memory_writebacks.enabled,
        ),
        memory_writeback_candidates: use_polling::<Value>(
            "/api/memory-writeback-candidates",
            schedule.memory_writeback_candidates.interval_ms,
            schedule.memory_writeback_candidates.enabled,
        ),
        scheduler_summary: use_polling::<Value>(
            "/api/scheduler/summary",
            schedule.scheduler_summary.interval_ms,
            schedule.scheduler_summary.enabled,
        ),
        deployment_version: use_polling::<DeploymentVersion>(
            "/api/deployment/version",
            schedule.deployment_version.interval_ms,
            schedule.deployment_version.enabled,
        ),
        remote_computer_production_path: use_polling::<Value>(
            "/api/remote-computers/production-path",
            schedule.remote_computer_production_path.interval_ms,
            schedule.remote_computer_production_path.enabled,
        ),
        workflow_pack_marketplace: use_polling::<WorkflowPackMarketplace>(
            "/api/workflow-packs/marketplace",
            schedule.workflow_pack_marketplace.interval_ms,
            schedule.workflow_pack_marketplace.enabled,
        ),
        semantic_objects: use_polling::<Vec<SemanticObject>>(
            "/api/semantic-objects",
            schedule.semantic_objects.interval_ms,
            schedule.semantic_objects.enabled,
        ),
        semantic_links: use_polling::<Vec<Value>>(
            "/api/semantic-links",
            schedule.semantic_links.interval_ms,
            schedule.semantic_links.enabled,
        ),
        semantic_search: use_polling::<Value>(
            "/api/semantic-search",
            schedule.semantic_search.interval_ms,
            schedule.semantic_search.enabled,
        ),
        semantic_graph: use_polling::<SemanticGraphSnapshot>(
            "/api/semantic-graph",
            schedule.semantic_graph.interval_ms,
            schedule.semantic_graph.enabled,
        ),
        semantic_workbench: use_polling_dynamic::<Value>(
            semantic_workbench_path_from_storage(),
            schedule.semantic_workbench.interval_ms,
            schedule.semantic_workbench.enabled,
        ),
        semantic_reflection_queue: use_polling::<SemanticReflectionQueue>(
            "/api/semantic-reflection/queue",
            schedule.semantic_reflection_queue.interval_ms,
            schedule.semantic_reflection_queue.enabled,
        ),
        semantic_retrieval_backends: use_polling::<Value>(
            "/api/semantic-retrieval/backends",
            schedule.semantic_retrieval_backends.interval_ms,
            schedule.semantic_retrieval_backends.enabled,
        ),
    };

    let fetching_count = count_loading(&data);
    let error_count = count_errors(&data);
    let running_agents = data
        .sessions
        .data
        .iter()
        .filter(|session| is_active_status(&session.status))
        .count();
    let pending_approvals = data
        .approvals
        .data
        .iter()
        .filter(|approval| approval.status == "pending" || approval.status == "requires_action")
        .count();

    let render_context = {
        let sessions = data.sessions.data.clone();
        let context_packet_id = context_packet_id.clone();
        let rendered_context = rendered_context.clone();
        let mutation_status = mutation_status.clone();
        Callback::from(move |_| {
            let requested_packet_id = (*context_packet_id).trim().to_string();
            let sessions = sessions.clone();
            let context_packet_id = context_packet_id.clone();
            let rendered_context = rendered_context.clone();
            let mutation_status = mutation_status.clone();
            spawn_local(async move {
                mutation_status.set("Rendering execution context...".to_string());
                let packet_id = if requested_packet_id.is_empty() {
                    let Some(session) = sessions.first() else {
                        mutation_status
                            .set("Context render failed: no session is available.".to_string());
                        return;
                    };
                    let path = format!("/api/sessions/{}/context-packet", session.id);
                    match api_post::<ContextPacket, _>(&path, &json!({})).await {
                        Ok(packet) => {
                            context_packet_id.set(packet.id.clone());
                            packet.id
                        }
                        Err(error) => {
                            mutation_status.set(format!("Context packet creation failed: {error}"));
                            return;
                        }
                    }
                } else {
                    requested_packet_id
                };
                let body = render_context_body(1_500, 5, 280, 3);
                let path = format!("/api/context-packets/{packet_id}/render");
                match api_post::<RenderedExecutionContext, _>(&path, &body).await {
                    Ok(rendered) => {
                        mutation_status.set(format!(
                            "Context rendered: {} objects, {} fetchable.",
                            rendered.relevant_objects.len(),
                            rendered.fetchable_object_ids.len()
                        ));
                        rendered_context.set(Some(rendered));
                    }
                    Err(error) => mutation_status.set(format!("Context render failed: {error}")),
                }
            });
        })
    };

    let verify_deploy = {
        let version = data.deployment_version.data.clone();
        let mutation_status = mutation_status.clone();
        Callback::from(move |_| {
            let version = version.clone();
            let mutation_status = mutation_status.clone();
            spawn_local(async move {
                mutation_status.set("Verifying deployed version...".to_string());
                let target = deployment_target_from_storage();
                let body = json!({
                    "expected_git_sha": version.git_sha,
                    "expected_image_tag": version.image_tag,
                    "target": target,
                    "require_match": true
                });
                match api_post::<Value, _>("/api/deployment/production/verify", &body).await {
                    Ok(payload) => mutation_status
                        .set(format!("Deployment verify: {}", compact_json(&payload))),
                    Err(error) => mutation_status.set(format!("Deployment verify failed: {error}")),
                }
            });
        })
    };

    let toggle_critical_notifications = {
        let critical_notifications_muted = critical_notifications_muted.clone();
        Callback::from(move |_| {
            let next_value = !*critical_notifications_muted;
            storage_set(
                "mdn-agents.criticalNotificationsMuted",
                if next_value { "1" } else { "0" },
            );
            critical_notifications_muted.set(next_value);
        })
    };

    let set_lang_en = {
        let ui_lang = ui_lang.clone();
        Callback::from(move |_| {
            storage_set("mdn-agents.uiLang", UiLang::En.id());
            ui_lang.set(UiLang::En);
        })
    };
    let set_lang_zh = {
        let ui_lang = ui_lang.clone();
        Callback::from(move |_| {
            storage_set("mdn-agents.uiLang", UiLang::Zh.id());
            ui_lang.set(UiLang::Zh);
        })
    };

    let start_task = {
        let active_view = active_view.clone();
        let agents = data.agents.data.clone();
        let environments = data.environments.data.clone();
        let agent_release_environment = data.agent_release_environment().map(str::to_string);
        let direct_session_launch_allowed = data.direct_session_launch_allowed();
        let task_title = task_title.clone();
        let task_message = task_message.clone();
        let task_agent_id = task_agent_id.clone();
        let task_environment_id = task_environment_id.clone();
        let mutation_status = mutation_status.clone();
        Callback::from(move |_| {
            if !direct_session_launch_allowed {
                persist_active_view(View::Workflows);
                active_view.set(View::Workflows);
                return;
            }
            let selected_agent_id = agents
                .iter()
                .find(|agent| agent.is_runnable() && agent.id == *task_agent_id)
                .or_else(|| agents.iter().find(|agent| agent.is_runnable()))
                .map(|agent| agent.id.clone())
                .unwrap_or_default();
            if selected_agent_id.trim().is_empty() {
                mutation_status.set("Start task failed: no agent is available.".to_string());
                return;
            }
            let environment_id = environments
                .iter()
                .find(|environment| {
                    environment.is_runnable_for_release(agent_release_environment.as_deref())
                        && environment.id == *task_environment_id
                })
                .map(|environment| environment.id.as_str());
            let body = create_session_body(
                &selected_agent_id,
                environment_id,
                &task_title,
                &task_message,
            );
            let mutation_status = mutation_status.clone();
            spawn_local(async move {
                mutation_status.set("Starting task session...".to_string());
                match api_post::<Session, _>("/api/sessions", &body).await {
                    Ok(session) => mutation_status.set(format!(
                        "Started task {}: {}",
                        short_id(&session.id),
                        session_title(&session)
                    )),
                    Err(error) => mutation_status.set(format!("Start task failed: {error}")),
                }
            });
        })
    };

    let approve_approval = {
        let mutation_status = mutation_status.clone();
        Callback::from(move |approval_id: String| {
            let mutation_status = mutation_status.clone();
            spawn_local(async move {
                let path = APPROVAL_APPROVE_ROUTE.replace("{approval_id}", &approval_id);
                match api_post::<Value, _>(&path, &json!({})).await {
                    Ok(_) => mutation_status
                        .set(format!("Approval {} approved.", short_id(&approval_id))),
                    Err(error) => mutation_status.set(format!("Approval approve failed: {error}")),
                }
            });
        })
    };

    let reject_approval = {
        let mutation_status = mutation_status.clone();
        Callback::from(move |approval_id: String| {
            let mutation_status = mutation_status.clone();
            spawn_local(async move {
                let path = APPROVAL_REJECT_ROUTE.replace("{approval_id}", &approval_id);
                match api_post::<Value, _>(&path, &json!({})).await {
                    Ok(_) => mutation_status
                        .set(format!("Approval {} rejected.", short_id(&approval_id))),
                    Err(error) => mutation_status.set(format!("Approval reject failed: {error}")),
                }
            });
        })
    };

    let notifications = use_memo((data.clone(), *ui_lang), |(data, lang)| {
        console_notifications(data, *lang)
    });
    let notification_count = notifications.len();
    let critical_notification_count = notifications
        .iter()
        .filter(|notification| notification.severity == "critical")
        .count();
    {
        let notifications = (*notifications).clone();
        let critical_notifications_muted = *critical_notifications_muted;
        use_effect_with(
            (notifications, critical_notifications_muted),
            |(notifications, muted)| {
                if !*muted {
                    forward_critical_notifications_to_desktop(notifications);
                }
                || ()
            },
        );
    }
    let notifications = (*notifications).clone();

    html! {
        <main class="console-shell">
            <aside class="command-rail" aria-label={(*ui_lang).text("Control plane navigation", "控制平面导航")}>
                <div class="rail-brand">
                    <span>{ "MF" }</span>
                    <div>
                        <strong>{ "MDN Agents Co-Work" }</strong>
                        <small>{ (*ui_lang).text("Agent OS Kernel", "Agent OS Kernel") }</small>
                    </div>
                </div>

                <nav class="tabs">
                    { for View::PRIMARY_NAV.into_iter().map(|view| {
                        let active_view = active_view.clone();
                        let is_active = *active_view == view;
                        html! {
                            <button
                                class={classes!("tab", is_active.then_some("active"))}
                                onclick={Callback::from(move |_| {
                                    persist_active_view(view);
                                    active_view.set(view);
                                })}
                            >
                                <span class="tab-glyph">{ view_nav_glyph(view) }</span>
                                <span>{ view.label(*ui_lang) }</span>
                                <small>{ view_nav_hint(view, *ui_lang) }</small>
                            </button>
                        }
                    })}
                </nav>

                <div class="rail-tools">
                    <button
                        class={classes!("utility-nav-button", (*active_view == View::Wizard).then_some("active"))}
                        onclick={{
                            let active_view = active_view.clone();
                            Callback::from(move |_| {
                                persist_active_view(View::Wizard);
                                active_view.set(View::Wizard);
                            })
                        }}
                    >
                        { (*ui_lang).text("Setup", "设置向导") }
                    </button>
                    <button
                        class={classes!("utility-nav-button", (*active_view == View::Settings).then_some("active"))}
                        onclick={{
                            let active_view = active_view.clone();
                            Callback::from(move |_| {
                                persist_active_view(View::Settings);
                                active_view.set(View::Settings);
                            })
                        }}
                    >
                        { (*ui_lang).text("Settings", "系统设置") }
                    </button>
                </div>

                <div class="rail-status">
                    <Metric label={(*ui_lang).text("Agents", "智能体")} value={running_agents.to_string()} tone="good" />
                    <Metric label={(*ui_lang).text("Queue", "队列")} value={active_job_count(&data.execution_jobs.data).to_string()} tone="good" />
                    <Metric label={(*ui_lang).text("Approvals", "审批")} value={pending_approvals.to_string()} tone={if pending_approvals > 0 { "warn" } else { "good" }} />
                    <Metric label={(*ui_lang).text("Errors", "错误")} value={error_count.to_string()} tone={if error_count > 0 { "bad" } else { "good" }} />
                </div>

                <div class="language-toggle" aria-label="Console language">
                    <button class={classes!((*ui_lang == UiLang::En).then_some("active"))} onclick={set_lang_en.clone()}>{ "EN" }</button>
                    <button class={classes!((*ui_lang == UiLang::Zh).then_some("active"))} onclick={set_lang_zh.clone()}>{ "中文" }</button>
                </div>
            </aside>

            <section class="control-plane">
                <header class="topbar">
                    <div>
                        <p class="eyebrow">{ (*ui_lang).text("Managed agent command surface", "托管智能体指挥面") }</p>
                        <h1>{ (*active_view).title(*ui_lang) }</h1>
                    </div>
                    <div class="status-strip">
                        <Metric label={(*ui_lang).text("Refreshing", "刷新中")} value={fetching_count.to_string()} tone="neutral" />
                        <Metric label={(*ui_lang).text("Active runs", "活跃运行")} value={running_agents.to_string()} tone="good" />
                        <Metric label={(*ui_lang).text("Human gates", "人工闸门")} value={pending_approvals.to_string()} tone={if pending_approvals > 0 { "warn" } else { "good" }} />
                    </div>
                </header>

                <NotificationCenter
                    notifications={notifications}
                    lang={*ui_lang}
                    critical_muted={*critical_notifications_muted}
                    on_toggle_critical={toggle_critical_notifications.clone()}
                    on_view={{
                        let active_view = active_view.clone();
                        Callback::from(move |view: View| {
                            persist_active_view(view);
                            active_view.set(view);
                        })
                    }}
                />

                {
                    if matches!(*active_view, View::Workflows) {
                        html! { <details><summary>{ (*ui_lang).text("Operations overview", "运行概览") }</summary><VisualCommandDeck data={data.clone()} view={*active_view} lang={*ui_lang} /></details> }
                    } else {
                        html! {}
                    }
                }

                <section class="workspace">
                {
                    match *active_view {
                        View::Overview => html! {
                            <OverviewView
                                data={data.clone()}
                                lang={*ui_lang}
                                on_view={{
                                    let active_view = active_view.clone();
                                    Callback::from(move |view: View| {
                                        persist_active_view(view);
                                        active_view.set(view);
                                    })
                                }}
                            />
                        },
                        View::Wizard => html! {
                            <WizardView
                                data={data.clone()}
                                on_status={{
                                    let mutation_status = mutation_status.clone();
                                    Callback::from(move |message: String| mutation_status.set(message))
                                }}
                                on_view={{
                                    let active_view = active_view.clone();
                                    Callback::from(move |view: View| {
                                        persist_active_view(view);
                                        active_view.set(view);
                                    })
                                }}
                            />
                        },
                        View::AgentBuilder => html! {
                            <AgentBuilderView
                                data={data.clone()}
                                lang={*ui_lang}
                                on_approve_approval={approve_approval.clone()}
                                on_reject_approval={reject_approval.clone()}
                                on_status={{
                                    let mutation_status = mutation_status.clone();
                                    Callback::from(move |message: String| mutation_status.set(message))
                                }}
                            />
                        },
                        View::AgentManager => html! {
                            <AgentManagerView
                                data={data.clone()}
                                lang={*ui_lang}
                                on_approve_approval={approve_approval.clone()}
                                on_reject_approval={reject_approval.clone()}
                                on_status={{
                                    let mutation_status = mutation_status.clone();
                                    Callback::from(move |message: String| mutation_status.set(message))
                                }}
                            />
                        },
                        View::AipEvals => html! {
                            <AipEvalsView
                                data={data.clone()}
                                lang={*ui_lang}
                                on_status={{
                                    let mutation_status = mutation_status.clone();
                                    Callback::from(move |message: String| mutation_status.set(message))
                                }}
                            />
                        },
                        View::AipEvolve => html! {
                            <AipEvolveView
                                data={data.clone()}
                                lang={*ui_lang}
                                on_status={{
                                    let mutation_status = mutation_status.clone();
                                    Callback::from(move |message: String| mutation_status.set(message))
                                }}
                                on_view={{
                                    let active_view = active_view.clone();
                                    Callback::from(move |view: View| {
                                        persist_active_view(view);
                                        active_view.set(view);
                                    })
                                }}
                            />
                        },
                        View::Agents => html! {
                            <AgentsView
                                data={data.clone()}
                                lang={*ui_lang}
                                on_approve_approval={approve_approval.clone()}
                                on_reject_approval={reject_approval.clone()}
                                task_title={(*task_title).clone()}
                                task_message={(*task_message).clone()}
                                selected_agent_id={(*task_agent_id).clone()}
                                selected_environment_id={(*task_environment_id).clone()}
                                on_task_title={state_input(task_title.clone())}
                                on_task_message={state_textarea(task_message.clone())}
                                on_agent={state_select(task_agent_id.clone())}
                                on_environment={state_select(task_environment_id.clone())}
                                on_start_task={start_task.clone()}
                            />
                        },
                        View::Board | View::Workflows => html! {
                            <WorkflowsView
                                data={data.clone()}
                                lang={*ui_lang}
                                on_approve_approval={approve_approval.clone()}
                                on_reject_approval={reject_approval.clone()}
                                on_view={{
                                    let active_view = active_view.clone();
                                    Callback::from(move |view: View| {
                                        persist_active_view(view);
                                        active_view.set(view);
                                    })
                                }}
                            />
                        },
                        View::Semantic => html! {
                            <SemanticView
                                data={data.clone()}
                                lang={*ui_lang}
                                context_packet_id={(*context_packet_id).clone()}
                                rendered_context={(*rendered_context).clone()}
                                on_context_packet_id={state_input(context_packet_id.clone())}
                                on_render_context={render_context.clone()}
                            />
                        },
                        View::Packs => html! { <PacksView data={data.clone()} lang={*ui_lang} /> },
                        View::Deploy => html! { <DeployView data={data.clone()} lang={*ui_lang} on_verify={verify_deploy.clone()} /> },
                        View::Settings => html! {
                            <SettingsView
                                data={data.clone()}
                                lang={*ui_lang}
                                critical_muted={*critical_notifications_muted}
                                notification_count={notification_count}
                                critical_notification_count={critical_notification_count}
                                on_toggle_critical={toggle_critical_notifications.clone()}
                            />
                        },
                    }
                }
                </section>

                <footer class="live-log">
                    <strong>{ (*ui_lang).text("Live operation log", "实时操作日志") }</strong>
                    <span>{ if mutation_status.is_empty() { (*ui_lang).text("No backend action has been triggered in this browser session.", "本轮浏览器操作还没有触发后台动作。") } else { mutation_status.as_str() } }</span>
                </footer>
            </section>
        </main>
    }
}

fn view_nav_glyph(view: View) -> &'static str {
    match view {
        View::Overview => "⌂",
        View::AgentBuilder => "✦",
        View::AgentManager => "◷",
        View::AipEvals => "◈",
        View::AipEvolve => "⟁",
        View::Agents => "◎",
        View::Workflows => "↔",
        View::Semantic => "◌",
        View::Packs => "□",
        View::Deploy => "△",
        _ => "•",
    }
}

fn view_nav_hint(view: View, lang: UiLang) -> &'static str {
    match view {
        View::Overview => lang.text("health and attention", "健康与注意项"),
        View::AgentBuilder => lang.text("author, sandbox, evals", "构建、沙箱、评测"),
        View::AgentManager => lang.text("sessions, replay, ops", "会话、回放、控制"),
        View::AipEvals => lang.text("suites, compare, traces", "套件、对比、追踪"),
        View::AipEvolve => lang.text("fleet graph & ML jobs", "演进集群与任务"),
        View::Agents => lang.text("fleet and approvals", "队列与审批"),
        View::Workflows => lang.text("runs, plans, board", "运行、计划、任务板"),
        View::Semantic => lang.text("context and memory", "上下文与记忆"),
        View::Packs => lang.text("packs and connectors", "包与连接器"),
        View::Deploy => lang.text("evidence gates", "证据闸门"),
        _ => "",
    }
}

#[derive(Properties, Clone, PartialEq)]
struct VisualCommandDeckProps {
    data: ConsoleData,
    view: View,
    lang: UiLang,
}

#[component]
fn VisualCommandDeck(props: &VisualCommandDeckProps) -> Html {
    let data = &props.data;
    let active_jobs = active_job_count(&data.execution_jobs.data)
        + active_job_count(&data.session_loop_jobs.data);
    let pending_approvals = data
        .approvals
        .data
        .iter()
        .filter(|approval| approval.status == "pending" || approval.status == "requires_action")
        .count();
    let readiness = data
        .stage2_readiness
        .data
        .readiness_score
        .unwrap_or_else(|| readiness_from_status(&data.stage2_readiness.data.status));
    let workflow_activity = data.workflow_runs.data.len();
    let semantic_mass = data.semantic_graph.data.node_count + data.semantic_graph.data.edge_count;
    let enterprise_blocked = data.enterprise_product_readiness.data.blocked_lane_count;

    html! {
        <section class="visual-command-deck">
            <div class="deck-copy">
                <span>{ props.view.label(props.lang) }</span>
                <strong>{ props.lang.text("Governed execution status", "治理执行状态") }</strong>
                <small>{ props.lang.text(
                    "Live workflow activity, active work, approvals, and gate pressure from the MDN Agents control plane.",
                    "展示工作流活动、活跃任务、审批和控制平面的闸门压力。"
                ) }</small>
            </div>
            <div class="deck-bars">
                <FlowMeter label={props.lang.text("Active work", "活跃任务")} value={active_jobs} max={active_jobs.max(data.sessions.data.len()).max(1)} tone="info" />
                <FlowMeter label={props.lang.text("Approvals", "审批")} value={pending_approvals} max={pending_approvals.max(data.approvals.data.len()).max(1)} tone={if pending_approvals > 0 { "warn" } else { "good" }} />
                <FlowMeter label={props.lang.text("Workflow graph", "运行图")} value={workflow_activity} max={workflow_activity.max(1)} tone="neutral" />
            </div>
            <div class="deck-gauge">
                <div class="radial-gauge" style={gauge_style(readiness)}>
                    <span>{ format!("{:.0}%", readiness * 100.0) }</span>
                </div>
                <div>
                    <strong>{ label_or(&data.enterprise_product_readiness.data.status, "readiness") }</strong>
                    <small>{ format!("{enterprise_blocked} enterprise blockers / {semantic_mass} semantic signals") }</small>
                </div>
            </div>
        </section>
    }
}

fn storage_value_or(key: &str, default: &str) -> String {
    storage_get(key)
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| default.to_string())
}

fn deployment_target_from_storage() -> String {
    storage_value_or(DEPLOYMENT_TARGET_KEY, DEFAULT_DEPLOYMENT_TARGET)
}

fn semantic_workbench_path_from_storage() -> String {
    let domain_scope = storage_value_or(SEMANTIC_DOMAIN_SCOPE_KEY, DEFAULT_SEMANTIC_DOMAIN_SCOPE);
    let workflow_scope =
        storage_value_or(SEMANTIC_WORKFLOW_SCOPE_KEY, DEFAULT_SEMANTIC_WORKFLOW_SCOPE);
    format!(
        "/api/semantic-workbench?domain_scope={}&workflow_scope={}",
        url_component(&domain_scope),
        url_component(&workflow_scope)
    )
}

fn url_component(value: &str) -> String {
    js_sys::encode_uri_component(value)
        .as_string()
        .unwrap_or_default()
}

pub enum PollAction<T> {
    Reset,
    Start,
    Ready(T, f64, f64),
    Error(String, f64),
}

impl<T: Clone + Default> Reducible for ApiState<T> {
    type Action = PollAction<T>;

    fn reduce(self: std::rc::Rc<Self>, action: Self::Action) -> std::rc::Rc<Self> {
        match action {
            PollAction::Reset => std::rc::Rc::new(ApiState::default()),
            PollAction::Start => std::rc::Rc::new(ApiState {
                data: self.data.clone(),
                status: LoadStatus::Loading,
                error: None,
                updated_at_ms: self.updated_at_ms,
                last_started_at_ms: self.last_started_at_ms,
                loaded: self.loaded,
                in_flight: true,
            }),
            PollAction::Ready(data, last_started_at_ms, updated_at_ms) => {
                std::rc::Rc::new(ApiState {
                    data,
                    status: LoadStatus::Ready,
                    error: None,
                    updated_at_ms,
                    last_started_at_ms,
                    loaded: true,
                    in_flight: false,
                })
            }
            PollAction::Error(error, updated_at_ms) => std::rc::Rc::new(ApiState {
                data: self.data.clone(),
                status: LoadStatus::Error,
                error: Some(error),
                updated_at_ms,
                last_started_at_ms: self.last_started_at_ms,
                loaded: self.loaded,
                in_flight: false,
            }),
        }
    }
}

#[derive(Default)]
struct PollControl {
    in_flight: bool,
    generation: u64,
    last_path: Option<String>,
    was_enabled: bool,
}

#[hook]
pub(crate) fn use_polling<T>(path: &'static str, interval_ms: u32, enabled: bool) -> ApiState<T>
where
    T: Clone + Default + PartialEq + for<'de> serde::Deserialize<'de> + 'static,
{
    use_polling_dynamic(path.to_string(), interval_ms, enabled)
}

#[hook]
fn use_polling_dynamic<T>(path: String, interval_ms: u32, enabled: bool) -> ApiState<T>
where
    T: Clone + Default + PartialEq + for<'de> serde::Deserialize<'de> + 'static,
{
    let state = use_reducer(ApiState::<T>::default);
    let control = use_mut_ref(PollControl::default);
    {
        let state = state.clone();
        let control = control.clone();
        use_effect_with(
            (path, interval_ms, enabled),
            move |(path, interval_ms, enabled)| {
                let should_fetch_immediately = {
                    let mut ctrl = control.borrow_mut();
                    let path_changed = ctrl.last_path.as_deref() != Some(path.as_str());
                    if path_changed {
                        ctrl.last_path = Some(path.clone());
                        ctrl.generation = ctrl.generation.wrapping_add(1);
                        ctrl.in_flight = false;
                        state.dispatch(PollAction::Reset);
                    }
                    let became_enabled = *enabled && !ctrl.was_enabled;
                    ctrl.was_enabled = *enabled;
                    *enabled && (path_changed || became_enabled || !state.loaded)
                };
                let interval = if *enabled {
                    if should_fetch_immediately {
                        fetch_into_reducer(path.clone(), state.clone(), control.clone());
                    }
                    let path = path.clone();
                    let state = state.clone();
                    let control = control.clone();
                    Some(Interval::new(*interval_ms, move || {
                        fetch_into_reducer(path.clone(), state.clone(), control.clone())
                    }))
                } else {
                    None
                };
                move || {
                    drop(interval);
                    let mut ctrl = control.borrow_mut();
                    ctrl.generation = ctrl.generation.wrapping_add(1);
                    ctrl.in_flight = false;
                }
            },
        );
    }
    (*state).clone()
}

fn fetch_into_reducer<T>(
    path: String,
    state: UseReducerHandle<ApiState<T>>,
    control: std::rc::Rc<std::cell::RefCell<PollControl>>,
) where
    T: Clone + Default + PartialEq + for<'de> serde::Deserialize<'de> + 'static,
{
    let request_gen = {
        let mut ctrl = control.borrow_mut();
        if ctrl.in_flight {
            return;
        }
        ctrl.in_flight = true;
        ctrl.generation
    };
    let started_at_ms = now_ms();
    state.dispatch(PollAction::Start);
    spawn_local(async move {
        let result = api_get::<T>(&path).await;
        {
            let mut ctrl = control.borrow_mut();
            if ctrl.generation != request_gen {
                return;
            }
            ctrl.in_flight = false;
        }
        match result {
            Ok(data) => state.dispatch(PollAction::Ready(data, started_at_ms, now_ms())),
            Err(error) => state.dispatch(PollAction::Error(error, now_ms())),
        }
    });
}

fn count_loading(data: &ConsoleData) -> usize {
    [
        data.agents.status,
        data.sessions.status,
        data.approvals.status,
        data.execution_jobs.status,
        data.workflow_runs.status,
        data.task_board.status,
        data.deployment_version.status,
        data.enterprise_product_readiness.status,
        data.native_connector_production_readiness.status,
        data.provider_runtime.status,
        data.usage_finance_operations.status,
    ]
    .into_iter()
    .filter(|status| *status == LoadStatus::Loading)
    .count()
}

fn count_errors(data: &ConsoleData) -> usize {
    [
        data.agents.status,
        data.sessions.status,
        data.approvals.status,
        data.execution_jobs.status,
        data.workflow_runs.status,
        data.task_board.status,
        data.deployment_version.status,
        data.enterprise_product_readiness.status,
        data.native_connector_production_readiness.status,
        data.provider_runtime.status,
        data.usage_finance_operations.status,
    ]
    .into_iter()
    .filter(|status| *status == LoadStatus::Error)
    .count()
}

pub(crate) fn active_job_count(jobs: &[WorkerJob]) -> usize {
    jobs.iter()
        .filter(|job| is_active_status(&job.status))
        .count()
}

pub(crate) fn pending_approval_count(approvals: &[Approval]) -> usize {
    approvals
        .iter()
        .filter(|approval| approval.status == "pending" || approval.status == "requires_action")
        .count()
}

pub(crate) fn failed_job_count(jobs: &[WorkerJob]) -> usize {
    jobs.iter()
        .filter(|job| status_tone(&job.status) == "bad" || job.last_error.is_some())
        .count()
}

pub(crate) fn ready_pack_count(packs: &[WorkflowPackInstallation]) -> usize {
    packs
        .iter()
        .filter(|pack| matches!(pack.status.as_str(), "released" | "ready" | "active"))
        .count()
}

pub(crate) fn blocked_pack_count(packs: &[WorkflowPackInstallation]) -> usize {
    packs
        .iter()
        .filter(|pack| status_tone(&pack.status) == "bad" || pack.status == "blocked")
        .count()
}

pub(crate) fn json_status(value: &Value) -> String {
    value
        .get("status")
        .and_then(Value::as_str)
        .or_else(|| value.get("readiness").and_then(Value::as_str))
        .map(|status| label_or(status, "not reported").to_string())
        .unwrap_or_else(|| {
            if value.is_null() {
                "not reported".to_string()
            } else {
                "reported".to_string()
            }
        })
}

pub(crate) fn json_gate_tone(value: &Value) -> &'static str {
    let status = value
        .get("status")
        .and_then(Value::as_str)
        .or_else(|| value.get("readiness").and_then(Value::as_str))
        .unwrap_or("");
    if status.trim().is_empty() {
        if value.is_null() { "warn" } else { "info" }
    } else {
        status_tone(status)
    }
}

pub(crate) fn first_lane_blocker(readiness: &EnterpriseProductReadiness) -> Option<String> {
    readiness.lanes.iter().find_map(|lane| {
        lane.blockers
            .first()
            .or_else(|| lane.next_actions.first())
            .cloned()
    })
}

pub(crate) fn worker_issue_rows(
    execution_jobs: &[WorkerJob],
    session_loop_jobs: &[WorkerJob],
) -> Vec<(String, String, String)> {
    execution_jobs
        .iter()
        .chain(session_loop_jobs.iter())
        .filter(|job| status_tone(&job.status) == "bad" || job.last_error.is_some())
        .take(6)
        .map(|job| {
            (
                job.status.clone(),
                short_id(&job.id),
                job.last_error
                    .clone()
                    .unwrap_or_else(|| label_or(&job.updated_at, "worker issue").to_string()),
            )
        })
        .collect()
}

pub(crate) fn pack_overview_rows(
    installations: &[WorkflowPackInstallation],
    marketplace: &WorkflowPackMarketplace,
) -> Vec<(String, String, String)> {
    let installation_rows = installations.iter().take(6).map(|pack| {
        (
            pack.status.clone(),
            label_or(&pack.pack_id, "pack").to_string(),
            format!(
                "{} / {} / {}",
                label_or(&pack.kind, "kind"),
                label_or(&pack.version, "version"),
                semantic_scope_summary(&pack.manifest["semantic_scopes"])
            ),
        )
    });
    let marketplace_rows = marketplace.packs.iter().take(6).map(|pack| {
        (
            pack.status.clone(),
            label_or(&pack.name, &pack.id).to_string(),
            format!(
                "{} / {} / {}",
                label_or(&pack.kind, "kind"),
                label_or(&pack.version, "version"),
                label_or(&pack.description, "marketplace pack")
            ),
        )
    });
    installation_rows.chain(marketplace_rows).take(8).collect()
}

pub(crate) fn pack_card_models(
    installations: &[WorkflowPackInstallation],
    marketplace: &WorkflowPackMarketplace,
) -> Vec<PackCardModel> {
    let mut cards = installations
        .iter()
        .map(|pack| {
            let manifest = pack.manifest.clone();
            PackCardModel {
                id: pack.pack_id.clone(),
                name: json_string(&manifest, "name")
                    .unwrap_or_else(|| label_or(&pack.pack_id, "pack").to_string()),
                kind: label_or(&pack.kind, "WorkflowPack").to_string(),
                version: label_or(&pack.version, "version").to_string(),
                description: json_string(&manifest, "description").unwrap_or_default(),
                status: label_or(&pack.status, "installed").to_string(),
                source: "installed".to_string(),
                manifest,
            }
        })
        .collect::<Vec<_>>();
    for pack in &marketplace.packs {
        if cards.iter().any(|card| card.id == pack.id) {
            continue;
        }
        let manifest = if pack.manifest_summary.is_null()
            || pack
                .manifest_summary
                .as_object()
                .is_some_and(|object| object.is_empty())
        {
            pack.validation.clone()
        } else {
            pack.manifest_summary.clone()
        };
        cards.push(PackCardModel {
            id: pack.id.clone(),
            name: label_or(&pack.name, &pack.id).to_string(),
            kind: label_or(&pack.kind, "WorkflowPack").to_string(),
            version: label_or(&pack.version, "version").to_string(),
            description: pack.description.clone(),
            status: label_or(&pack.status, "available").to_string(),
            source: "marketplace".to_string(),
            manifest,
        });
    }
    cards.sort_by(|a, b| {
        pack_sort_weight(&a.id)
            .cmp(&pack_sort_weight(&b.id))
            .then_with(|| a.name.cmp(&b.name))
    });
    cards
}

fn pack_sort_weight(id: &str) -> usize {
    match id {
        "ecommerce-tmall" => 0,
        "ecommerce-xiaohongshu" => 1,
        "ecommerce-taobao" => 2,
        "ecommerce-tiktok-shop" => 3,
        "ecommerce-amazon" => 4,
        "ecommerce-core" => 5,
        "legal" => 6,
        "ai-governance" => 7,
        _ => 20,
    }
}

fn json_string(value: &Value, key: &str) -> Option<String> {
    value
        .get(key)
        .and_then(Value::as_str)
        .filter(|value| !value.trim().is_empty())
        .map(ToString::to_string)
}

pub(crate) fn json_array_len(value: &Value) -> usize {
    value.as_array().map(Vec::len).unwrap_or(0)
}

pub(crate) fn pack_metric_count(
    manifest: &Value,
    array_key: &str,
    fallback_count_key: &str,
) -> usize {
    json_array_len(&manifest[array_key]).max(
        manifest
            .get(fallback_count_key)
            .and_then(Value::as_u64)
            .map(|count| count as usize)
            .unwrap_or(0),
    )
}

pub(crate) fn pack_string_list(manifest: &Value, key: &str, limit: usize) -> Vec<String> {
    manifest
        .get(key)
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(|item| item.as_str().map(ToString::to_string))
                .take(limit)
                .collect()
        })
        .unwrap_or_default()
}

pub(crate) fn pack_connector_rows(manifest: &Value) -> Vec<(String, String)> {
    let rows = manifest
        .get("connectors")
        .and_then(Value::as_array)
        .map(|connectors| {
            connectors
                .iter()
                .take(3)
                .filter_map(|connector| {
                    let id = connector.get("id").and_then(Value::as_str)?;
                    let kind = connector
                        .get("kind")
                        .and_then(Value::as_str)
                        .unwrap_or("connector");
                    let write_label = connector
                        .get("writes")
                        .and_then(|writes| writes.get("enabled"))
                        .and_then(Value::as_bool)
                        .map(|enabled| if enabled { "writes gated" } else { "read only" })
                        .unwrap_or("readiness gated");
                    let quality = connector
                        .get("data_quality")
                        .and_then(|quality| quality.get("min_sample_count"))
                        .and_then(Value::as_u64)
                        .map(|count| format!("{count} samples"))
                        .unwrap_or_else(|| "sample gate not declared".to_string());
                    Some((
                        id.to_string(),
                        format!("{kind} / {write_label} / {quality}"),
                    ))
                })
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    if rows.is_empty() {
        vec![(
            "connector contract".to_string(),
            "No connector declared in this card payload.".to_string(),
        )]
    } else {
        rows
    }
}

pub(crate) fn pack_has_external_writes(manifest: &Value) -> bool {
    let connector_write = manifest
        .get("connectors")
        .and_then(Value::as_array)
        .map(|connectors| {
            connectors.iter().any(|connector| {
                connector
                    .get("writes")
                    .and_then(|writes| writes.get("enabled"))
                    .and_then(Value::as_bool)
                    .unwrap_or(false)
            })
        })
        .unwrap_or(false);
    let agent_external_write = manifest
        .get("agents")
        .and_then(Value::as_array)
        .map(|agents| {
            agents.iter().any(|agent| {
                agent
                    .get("tool_scope")
                    .and_then(|scope| scope.get("external_write"))
                    .and_then(Value::as_array)
                    .is_some_and(|writes| !writes.is_empty())
                    || agent
                        .get("external_write_count")
                        .and_then(Value::as_u64)
                        .is_some_and(|count| count > 0)
            })
        })
        .unwrap_or(false);
    connector_write || agent_external_write
}

pub(crate) fn pack_requires_approval(manifest: &Value) -> bool {
    let connector_approval = manifest
        .get("connectors")
        .and_then(Value::as_array)
        .map(|connectors| {
            connectors.iter().any(|connector| {
                connector
                    .get("writes")
                    .and_then(|writes| writes.get("approval_required"))
                    .and_then(Value::as_bool)
                    .unwrap_or(false)
            })
        })
        .unwrap_or(false);
    let handoff_approval = manifest
        .get("agents")
        .and_then(Value::as_array)
        .map(|agents| {
            agents.iter().any(|agent| {
                agent
                    .get("handoffs")
                    .and_then(Value::as_array)
                    .map(|handoffs| {
                        handoffs.iter().any(|handoff| {
                            handoff
                                .get("approval_required")
                                .and_then(Value::as_bool)
                                .unwrap_or(false)
                        })
                    })
                    .unwrap_or(false)
                    || agent
                        .get("approval_handoff_count")
                        .and_then(Value::as_u64)
                        .is_some_and(|count| count > 0)
            })
        })
        .unwrap_or(false);
    connector_approval || handoff_approval
}

pub(crate) fn pack_lifecycle_steps(
    status: &str,
    source: &str,
) -> Vec<(&'static str, &'static str)> {
    let order = [
        ("Install", "installed"),
        ("Stage", "staged"),
        ("Onboard", "onboarding"),
        ("Quality", "quality"),
        ("Release", "released"),
        ("Rollback", "rolled_back"),
    ];
    if source == "marketplace" {
        return order
            .into_iter()
            .map(|(label, _)| {
                (
                    label,
                    if label == "Install" {
                        "warn"
                    } else {
                        "neutral"
                    },
                )
            })
            .collect();
    }
    order
        .into_iter()
        .map(|(label, step_status)| {
            let tone = if status == step_status {
                "info"
            } else if lifecycle_step_passed(status, step_status) {
                "good"
            } else if status_tone(status) == "bad" {
                "bad"
            } else {
                "neutral"
            };
            (label, tone)
        })
        .collect()
}

fn lifecycle_step_passed(status: &str, step: &str) -> bool {
    let rank = |value: &str| match value {
        "installed" => 1,
        "staged" => 2,
        "onboarding" => 3,
        "quality" => 4,
        "released" => 5,
        "rolled_back" => 6,
        "archived" => 7,
        _ => 0,
    };
    rank(status) > rank(step)
}

pub(crate) fn pack_blocker_summary(
    card: &PackCardModel,
    external_writes: bool,
    release_gate_count: usize,
) -> String {
    if card.source == "marketplace" {
        return "Available pack. Install creates a draft version before staging or release."
            .to_string();
    }
    match card.status.as_str() {
        "released" if external_writes => {
            "Released, but buyer-facing writes remain approval-gated and connector-quality-bound."
                .to_string()
        }
        "released" => "Released pack with read/draft governed runtime surfaces.".to_string(),
        "rolled_back" => {
            "Rolled back; historical release evidence remains audit-visible.".to_string()
        }
        "archived" => {
            "Archived; hidden from active tenant behavior without deleting evidence.".to_string()
        }
        status if status_tone(status) == "bad" => {
            "Blocked pack. Inspect lifecycle gate evidence before demo or release.".to_string()
        }
        _ if release_gate_count > 0 => {
            "Not released yet. Eval, policy, connector, and approval gates must pass first."
                .to_string()
        }
        _ => "Draft package shape is visible; lifecycle gates are not complete yet.".to_string(),
    }
}

pub(crate) fn operator_queue_rows(data: &ConsoleData) -> Vec<(String, String, String)> {
    let approval_rows = data.approvals.data.iter().filter_map(|approval| {
        if approval.status == "pending" || approval.status == "requires_action" {
            Some((
                approval.status.clone(),
                label_or(&approval.kind, "approval").to_string(),
                label_or(&approval.reason, &approval.id).to_string(),
            ))
        } else {
            None
        }
    });
    let job_rows = data
        .execution_jobs
        .data
        .iter()
        .chain(data.session_loop_jobs.data.iter())
        .filter_map(|job| {
            if status_tone(&job.status) == "bad" || job.last_error.is_some() {
                Some((
                    job.status.clone(),
                    short_id(&job.id),
                    job.last_error
                        .clone()
                        .unwrap_or_else(|| label_or(&job.updated_at, "worker issue").to_string()),
                ))
            } else {
                None
            }
        });
    let lane_rows = data
        .enterprise_product_readiness
        .data
        .lanes
        .iter()
        .filter_map(|lane| {
            lane.blockers.first().map(|blocker| {
                (
                    lane.status.clone(),
                    label_or(&lane.title, &lane.id).to_string(),
                    blocker.clone(),
                )
            })
        });
    approval_rows
        .chain(job_rows)
        .chain(lane_rows)
        .take(10)
        .collect()
}

pub(crate) fn is_active_status(status: &str) -> bool {
    matches!(
        status,
        "running"
            | "executing"
            | "finalizing"
            | "cancel_requested"
            | "waiting_approval"
            | "resumable"
            | "submitted"
            | "queued"
            | "claimed"
            | "in_progress"
            | "requires_action"
    )
}

pub(crate) fn board_column(status: &str) -> &'static str {
    match status {
        "ready" | "queued" | "claimable" | "resumable" | "submitted" => "ready",
        "running" | "executing" | "finalizing" | "claimed" | "in_progress" => "running",
        "review" | "requires_review" | "requires_action" | "pending_approval"
        | "waiting_approval" | "cancel_requested" => "review",
        "blocked" | "failed" | "outcome_unknown" | "canceled" | "cancelled" => "blocked",
        "completed" | "done" | "succeeded" => "done",
        _ => "backlog",
    }
}

pub(crate) fn status_tone(status: &str) -> &'static str {
    match status {
        "ready"
        | "completed"
        | "continued"
        | "applied"
        | "succeeded"
        | "active"
        | "approved"
        | "verified"
        | "promoted"
        | "released"
        | "enterprise_product_complete" => "good",
        "running" | "executing" | "finalizing" | "queued" | "claimed" | "in_progress"
        | "resumable" | "submitted" | "draft" | "installed" | "staged" => "info",
        "pending"
        | "requires_action"
        | "waiting_approval"
        | "awaiting_human_approval"
        | "cancel_requested"
        | "review"
        | "warning"
        | "attention"
        | "pilot_ready" => "warn",
        "active_trigger_failed" => "warn",
        "failed" | "execution_failed" | "outcome_unknown" | "blocked" | "blocked_by_gate"
        | "gate_blocked" | "critical" | "canceled" | "cancelled" | "revoked" | "expired"
        | "denied" | "rejected" | "rejected_by_gate" | "rolled_back" => "bad",
        _ => "neutral",
    }
}

pub(crate) fn label_or<'a>(value: &'a str, fallback: &'a str) -> &'a str {
    if value.trim().is_empty() {
        fallback
    } else {
        value
    }
}

pub(crate) fn short_id(id: &str) -> String {
    id.chars().take(8).collect()
}

pub(crate) fn compact_json(value: &Value) -> String {
    serde_json::to_string(value).unwrap_or_else(|_| "unserializable".to_string())
}

pub(crate) fn semantic_scope_summary(scopes: &Value) -> String {
    let Some(object) = scopes.as_object() else {
        return "unscoped".to_string();
    };
    let parts = [
        "domain_scope",
        "workflow_scope",
        "lane_scope",
        "share_policy",
        "memory_scope",
    ]
    .into_iter()
    .filter_map(|key| {
        object
            .get(key)
            .and_then(Value::as_str)
            .filter(|value| !value.trim().is_empty())
            .map(|value| value.to_string())
    })
    .collect::<Vec<_>>();
    if parts.is_empty() {
        "unscoped".to_string()
    } else {
        parts.join(" / ")
    }
}

pub(crate) fn pretty_json(value: &Value) -> String {
    serde_json::to_string_pretty(value).unwrap_or_else(|_| "unserializable".to_string())
}

fn state_input(handle: UseStateHandle<String>) -> Callback<InputEvent> {
    Callback::from(move |event: InputEvent| {
        let input: HtmlInputElement = event.target_unchecked_into();
        handle.set(input.value());
    })
}

fn state_textarea(handle: UseStateHandle<String>) -> Callback<InputEvent> {
    Callback::from(move |event: InputEvent| {
        let input: HtmlTextAreaElement = event.target_unchecked_into();
        handle.set(input.value());
    })
}

fn state_select(handle: UseStateHandle<String>) -> Callback<Event> {
    Callback::from(move |event: Event| {
        let input: HtmlSelectElement = event.target_unchecked_into();
        handle.set(input.value());
    })
}

pub(crate) fn session_title(session: &Session) -> String {
    if !session.title.trim().is_empty() {
        session.title.clone()
    } else if !session.objective.trim().is_empty() {
        session.objective.clone()
    } else {
        "Untitled session".to_string()
    }
}

pub(crate) fn gauge_style(score: f64) -> String {
    let pct = score.clamp(0.0, 1.0) * 100.0;
    format!("--gauge: {:.1}%;", pct)
}

pub(crate) fn position_style(x: f64, y: f64) -> String {
    format!("left: {:.2}%; top: {:.2}%;", x, y)
}

pub(crate) fn orbit_point(index: usize, total: usize, cx: f64, cy: f64, radius: f64) -> (f64, f64) {
    let total = total.max(1) as f64;
    let angle = (index as f64 / total) * std::f64::consts::TAU - std::f64::consts::FRAC_PI_2;
    (cx + radius * angle.cos(), cy + radius * angle.sin())
}

pub(crate) fn readiness_from_status(status: &str) -> f64 {
    match status_tone(status) {
        "good" => 0.92,
        "info" => 0.72,
        "warn" => 0.48,
        "bad" => 0.2,
        _ => 0.0,
    }
}

pub(crate) fn json_object_count(value: &Value) -> usize {
    match value {
        Value::Array(items) => items.len(),
        Value::Object(map) => map.len(),
        Value::Null => 0,
        _ => 1,
    }
}

fn main() {
    yew::Renderer::<App>::new().render();
}

#[cfg(test)]
mod poll_reducer_tests {
    use super::*;
    use std::rc::Rc;

    #[test]
    fn poll_reducer_preserves_loaded_flag_and_started_timestamp_across_refreshes() {
        let initial = Rc::new(ApiState::<Vec<String>>::default());
        assert!(!initial.loaded);

        let loading = initial.reduce(PollAction::Start);
        assert!(!loading.loaded);
        assert_eq!(loading.status, LoadStatus::Loading);

        let ready = loading.reduce(PollAction::Ready(vec!["a".to_string()], 1000.0, 1050.0));
        assert!(ready.loaded);
        assert_eq!(ready.last_started_at_ms, 1000.0);
        assert_eq!(ready.updated_at_ms, 1050.0);

        // Background poll start must keep loaded=true so active panels/inputs do not unmount.
        let refreshing = ready.reduce(PollAction::Start);
        assert!(refreshing.loaded);
        assert_eq!(refreshing.status, LoadStatus::Loading);
        assert_eq!(refreshing.last_started_at_ms, 1000.0);
        assert_eq!(refreshing.data, vec!["a".to_string()]);

        // Transient error preserves loaded=true; Reset clears loaded=false.
        let errored = refreshing.reduce(PollAction::Error("500: boom".to_string(), 1100.0));
        assert!(errored.loaded);
        assert_eq!(errored.status, LoadStatus::Error);

        let reset = errored.reduce(PollAction::Reset);
        assert!(!reset.loaded);
        assert_eq!(reset.last_started_at_ms, 0.0);
    }

    #[test]
    fn polling_schedule_pauses_all_timers_when_document_hidden() {
        for view in View::ALL {
            let hidden_schedule = polling_schedule_for_view(view, false);
            assert_eq!(
                hidden_schedule.enabled_count(),
                0,
                "all background polling must stop when document.hidden on {view:?}"
            );
        }
    }

    #[test]
    fn polling_schedule_gates_endpoints_strictly_by_active_view() {
        let settings = polling_schedule_for_view(View::Settings, true);
        assert_eq!(settings.enabled_count(), 3);
        assert!(settings.sessions.enabled);
        assert!(settings.approvals.enabled);
        assert!(settings.execution_jobs.enabled);
        assert_eq!(settings.sessions.interval_ms, POLL_LIVE_RAIL_MS);
        assert!(!settings.enterprise_product_readiness.enabled);
        assert!(!settings.native_connector_production_readiness.enabled);
        assert!(!settings.agents.enabled);

        let packs = polling_schedule_for_view(View::Packs, true);
        assert!(packs.capability_discovery.enabled);
        assert!(packs.workflow_pack_installations.enabled);
        assert!(packs.workflow_pack_marketplace.enabled);
        assert!(!packs.semantic_objects.enabled);
        assert!(!packs.observability.enabled);
        assert!(!packs.enterprise_product_readiness.enabled);

        let semantic = polling_schedule_for_view(View::Semantic, true);
        assert!(semantic.semantic_objects.enabled);
        assert!(semantic.semantic_workbench.enabled);
        assert!(semantic.memory_governance.enabled);
        assert!(!semantic.workflow_pack_marketplace.enabled);
        assert!(!semantic.observability.enabled);
        assert!(!semantic.task_board.enabled);

        let deploy = polling_schedule_for_view(View::Deploy, true);
        assert!(deploy.enterprise_product_readiness.enabled);
        assert!(deploy.native_connector_production_readiness.enabled);
        assert!(deploy.observability.enabled);
        assert!(deploy.remote_computer_production_path.enabled);
        assert!(!deploy.semantic_objects.enabled);
        assert!(!deploy.task_board.enabled);
    }
}
