use crate::api::*;
use serde_json::Value;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum UiLang {
    En,
    Zh,
}

impl UiLang {
    pub(crate) fn text(self, en: &'static str, zh: &'static str) -> &'static str {
        match self {
            UiLang::En => en,
            UiLang::Zh => zh,
        }
    }

    pub(crate) fn id(self) -> &'static str {
        match self {
            UiLang::En => "en",
            UiLang::Zh => "zh",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum View {
    Overview,
    Wizard,
    AgentBuilder,
    AgentManager,
    AipEvals,
    AipEvolve,
    Agents,
    Board,
    Workflows,
    Semantic,
    Packs,
    Deploy,
    Settings,
}

impl View {
    pub(crate) const ALL: [View; 13] = [
        View::Overview,
        View::Wizard,
        View::AgentBuilder,
        View::AgentManager,
        View::AipEvals,
        View::AipEvolve,
        View::Agents,
        View::Board,
        View::Workflows,
        View::Semantic,
        View::Packs,
        View::Deploy,
        View::Settings,
    ];

    pub(crate) const PRIMARY_NAV: [View; 10] = [
        View::Overview,
        View::AgentBuilder,
        View::AgentManager,
        View::AipEvals,
        View::AipEvolve,
        View::Agents,
        View::Workflows,
        View::Semantic,
        View::Packs,
        View::Deploy,
    ];

    pub(crate) fn id(self) -> &'static str {
        match self {
            View::Overview => "overview",
            View::Wizard => "wizard",
            View::AgentBuilder => "agent-builder",
            View::AgentManager => "agent-manager",
            View::AipEvals => "aip-evals",
            View::AipEvolve => "aip-evolve",
            View::Agents => "agents",
            View::Board => "board",
            View::Workflows => "workflows",
            View::Semantic => "semantic",
            View::Packs => "packs",
            View::Deploy => "deploy",
            View::Settings => "settings",
        }
    }

    pub(crate) fn label(self, lang: UiLang) -> &'static str {
        match lang {
            UiLang::En => match self {
                View::Overview => "Overview",
                View::Wizard => "Setup",
                View::AgentBuilder => "Agent Builder",
                View::AgentManager => "Agent Manager",
                View::AipEvals => "AIP Evals",
                View::AipEvolve => "AIP Evolve",
                View::Agents => "Managed Agents",
                View::Board => "Task Board",
                View::Workflows => "Runs & Tasks",
                View::Semantic => "Semantic",
                View::Packs => "Capabilities",
                View::Deploy => "System Ops",
                View::Settings => "Settings",
            },
            UiLang::Zh => match self {
                View::Overview => "总览",
                View::Wizard => "系统设置",
                View::AgentBuilder => "智能体构建器",
                View::AgentManager => "智能体管理器",
                View::AipEvals => "AIP 评测",
                View::AipEvolve => "AIP 演进",
                View::Agents => "托管智能体",
                View::Board => "任务板",
                View::Workflows => "运行与任务",
                View::Semantic => "语义与记忆",
                View::Packs => "能力包",
                View::Deploy => "系统运维",
                View::Settings => "系统设置",
            },
        }
    }

    pub(crate) fn title(self, lang: UiLang) -> &'static str {
        match lang {
            UiLang::En => match self {
                View::Overview => "Overview / 总览",
                View::Wizard => "Setup / 系统设置",
                View::AgentBuilder => "Agent Builder / 智能体构建器",
                View::AgentManager => "Agent Manager / 智能体管理器",
                View::AipEvals => "AIP Evals Workbench / AIP 评测工作台",
                View::AipEvolve => "AIP Evolve Console / AIP 演进控制台",
                View::Agents => "Managed Agents / 托管智能体",
                View::Board => "Task Board / 任务板",
                View::Workflows => "Runs & Tasks / 运行与任务",
                View::Semantic => "Semantic & Memory / 语义与记忆",
                View::Packs => "Capabilities / 能力包",
                View::Deploy => "System Ops / 系统运维",
                View::Settings => "Settings / 系统设置",
            },
            UiLang::Zh => match self {
                View::Overview => "总览 / Overview",
                View::Wizard => "系统设置 / Setup",
                View::AgentBuilder => "智能体构建器 / Agent Builder",
                View::AgentManager => "智能体管理器 / Agent Manager",
                View::AipEvals => "AIP 评测工作台 / AIP Evals Workbench",
                View::AipEvolve => "AIP 演进控制台 / AIP Evolve Console",
                View::Agents => "托管智能体 / Managed Agents",
                View::Board => "任务板 / Task Board",
                View::Workflows => "运行与任务 / Runs & Tasks",
                View::Semantic => "语义与记忆 / Semantic & Memory",
                View::Packs => "能力包 / Capabilities",
                View::Deploy => "系统运维 / System Ops",
                View::Settings => "系统设置 / Settings",
            },
        }
    }

    pub(crate) fn from_id(value: &str) -> View {
        debug_assert!(Self::ALL.contains(&View::Overview));
        match value {
            "agent-builder" | "builder" => View::AgentBuilder,
            "agent-manager" | "manager" => View::AgentManager,
            "aip-evals" | "evals" => View::AipEvals,
            "aip-evolve" | "evolve" => View::AipEvolve,
            "managed-agents" | "agents" => View::Agents,
            "runs-tasks" | "runs" | "tasks" | "workflows" => View::Workflows,
            "board" => View::Board,
            "semantic" | "memory" => View::Semantic,
            "capabilities" | "packs" => View::Packs,
            "system-ops" | "deploy" => View::Deploy,
            "settings" => View::Settings,
            "wizard" => View::Wizard,
            "overview" => View::Overview,
            _ => View::Overview,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
#[cfg_attr(test, derive(Default))]
pub(crate) struct ConsoleData {
    pub(crate) agents: ApiState<Vec<Agent>>,
    pub(crate) environments: ApiState<Vec<Environment>>,
    pub(crate) sessions: ApiState<Vec<Session>>,
    pub(crate) approvals: ApiState<Vec<Approval>>,
    pub(crate) execution_jobs: ApiState<Vec<WorkerJob>>,
    pub(crate) session_loop_jobs: ApiState<Vec<WorkerJob>>,
    pub(crate) tool_calls: ApiState<Vec<ToolCall>>,
    pub(crate) workflow_runs: ApiState<Vec<WorkflowRun>>,
    pub(crate) workflow_definitions: ApiState<Vec<WorkflowDefinition>>,
    pub(crate) runtime_adapters: ApiState<Vec<RuntimeAdapterInfo>>,
    pub(crate) task_board: ApiState<TaskBoardSnapshot>,
    pub(crate) work_items: ApiState<Vec<WorkItem>>,
    pub(crate) manager_plans: ApiState<Vec<Value>>,
    pub(crate) agent_handoffs: ApiState<Vec<Value>>,
    pub(crate) agent_handoff_assignments: ApiState<Vec<Value>>,
    pub(crate) workflow_pack_installations: ApiState<Vec<WorkflowPackInstallation>>,
    pub(crate) stage2_readiness: ApiState<Stage2Readiness>,
    pub(crate) enterprise_product_readiness: ApiState<EnterpriseProductReadiness>,
    pub(crate) native_connector_production_readiness: ApiState<Value>,
    pub(crate) provider_runtime: ApiState<Value>,
    pub(crate) observability: ApiState<ObservabilitySummary>,
    pub(crate) capability_discovery: ApiState<CapabilityDiscovery>,
    pub(crate) usage: ApiState<Value>,
    pub(crate) usage_finance_operations: ApiState<Value>,
    pub(crate) memory_governance: ApiState<Value>,
    pub(crate) memory_writebacks: ApiState<Value>,
    pub(crate) memory_writeback_candidates: ApiState<Value>,
    pub(crate) scheduler_summary: ApiState<Value>,
    pub(crate) deployment_version: ApiState<DeploymentVersion>,
    pub(crate) remote_computer_production_path: ApiState<Value>,
    pub(crate) workflow_pack_marketplace: ApiState<WorkflowPackMarketplace>,
    pub(crate) semantic_objects: ApiState<Vec<SemanticObject>>,
    pub(crate) semantic_links: ApiState<Vec<Value>>,
    pub(crate) semantic_search: ApiState<Value>,
    pub(crate) semantic_graph: ApiState<SemanticGraphSnapshot>,
    pub(crate) semantic_workbench: ApiState<Value>,
    pub(crate) semantic_reflection_queue: ApiState<SemanticReflectionQueue>,
    pub(crate) semantic_retrieval_backends: ApiState<Value>,
}

impl ConsoleData {
    pub(crate) fn agent_release_environment(&self) -> Option<&str> {
        (self.provider_runtime.data["agent_release_enforcement_required"].as_bool() == Some(true))
            .then(|| self.provider_runtime.data["agent_release_environment"].as_str())
            .flatten()
    }

    pub(crate) fn direct_session_launch_allowed(&self) -> bool {
        self.provider_runtime.status == LoadStatus::Ready
            && self.provider_runtime.data["agent_release_enforcement_required"].as_bool()
                != Some(true)
    }
}

pub(crate) fn storage_get(key: &str) -> Option<String> {
    web_sys::window()
        .and_then(|window| window.local_storage().ok().flatten())
        .and_then(|storage| storage.get_item(key).ok().flatten())
}

pub(crate) fn initial_active_view() -> View {
    if let Some(hash_view) = location_hash_view() {
        storage_set("mdn-agents.activeView", hash_view.id());
        return hash_view;
    }

    let stored = storage_get("mdn-agents.activeView");
    let migrated = storage_get("mdn-agents.overviewDefaultMigrated").is_some();
    if stored.as_deref() == Some("agents") && !migrated {
        persist_active_view(View::Overview);
        storage_set("mdn-agents.overviewDefaultMigrated", "1");
        return View::Overview;
    }
    stored
        .as_deref()
        .map(View::from_id)
        .unwrap_or(View::Overview)
}

fn location_hash_view() -> Option<View> {
    let hash = web_sys::window()
        .and_then(|window| window.location().hash().ok())
        .unwrap_or_default();
    let id = hash.trim_start_matches('#').trim();
    if id.is_empty() {
        None
    } else {
        Some(View::from_id(id))
    }
}

pub(crate) fn initial_critical_notifications_muted() -> bool {
    matches!(
        storage_get("mdn-agents.criticalNotificationsMuted").as_deref(),
        Some("1" | "true" | "muted")
    )
}

pub(crate) fn initial_ui_lang() -> UiLang {
    match storage_get("mdn-agents.uiLang").as_deref() {
        Some("zh" | "zh-CN" | "中文") => UiLang::Zh,
        _ => UiLang::En,
    }
}

pub(crate) fn storage_set(key: &str, value: &str) {
    if let Some(storage) =
        web_sys::window().and_then(|window| window.local_storage().ok().flatten())
    {
        let _ = storage.set_item(key, value);
    }
}

pub(crate) fn persist_active_view(view: View) {
    storage_set("mdn-agents.activeView", view.id());
    if let Some(window) = web_sys::window() {
        let _ = window.location().set_hash(view.id());
    }
}

#[cfg(test)]
mod direct_session_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn production_launch_requires_a_ready_matching_environment() {
        let mut data = ConsoleData::default();
        data.provider_runtime.data = json!({
            "agent_release_enforcement_required":true,
            "agent_release_environment":"production"
        });
        assert!(!data.direct_session_launch_allowed());
        data.provider_runtime.status = LoadStatus::Ready;
        data.environments.status = LoadStatus::Ready;
        assert!(!data.direct_session_launch_allowed());
        data.environments.data.push(Environment {
            status: "enabled".into(),
            release_state: "active".into(),
            worker_queue_binding: json!({"release_environment":"test"}),
            ..Default::default()
        });
        assert!(!data.direct_session_launch_allowed());
        data.environments.data[0].worker_queue_binding["release_environment"] = json!("Production");
        assert!(data.direct_session_launch_allowed());
        data.environments.data[0].status = "disabled".into();
        assert!(!data.direct_session_launch_allowed());
        data.environments.data[0].status = "enabled".into();
        data.environments.data[0].release_state = "staged".into();
        assert!(!data.direct_session_launch_allowed());
        data.provider_runtime.data["agent_release_enforcement_required"] = json!(false);
        assert!(data.direct_session_launch_allowed());
    }
}
