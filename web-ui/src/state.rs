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

pub(crate) struct DirectSessionOptions<'a> {
    pub(crate) agents: Vec<&'a Agent>,
    pub(crate) environments: Vec<&'a Environment>,
    pub(crate) agent_id: &'a str,
    pub(crate) environment_id: Option<&'a str>,
    pub(crate) needs_environment_choice: bool,
    pub(crate) enforced: bool,
    pub(crate) allowed: bool,
    pub(crate) can_start: bool,
}

impl DirectSessionOptions<'_> {
    pub(crate) fn request(&self, title: &str, message: &str) -> Option<CreateSessionRequest> {
        self.can_start
            .then(|| create_session_body(self.agent_id, self.environment_id, title, message))
    }
}

impl ConsoleData {
    fn release_enforced(&self) -> bool {
        self.provider_runtime.data["agent_release_enforcement_required"].as_bool() == Some(true)
    }

    pub(crate) fn agent_release_environment(&self) -> Option<&str> {
        self.release_enforced()
            .then(|| self.provider_runtime.data["agent_release_environment"].as_str())
            .flatten()
            .map(str::trim)
            .filter(|target| !target.is_empty())
    }

    fn runnable_environments(&self) -> impl Iterator<Item = &Environment> {
        let target = self.agent_release_environment();
        self.environments
            .data
            .iter()
            .filter(move |environment| environment.is_runnable_for_release(target))
    }

    pub(crate) fn direct_session_launch_allowed(&self) -> bool {
        self.provider_runtime.status == LoadStatus::Ready
            && (!self.release_enforced()
                || (self.agent_release_environment().is_some()
                    && self.environments.status == LoadStatus::Ready
                    && self.runnable_environments().next().is_some()))
    }

    pub(crate) fn direct_session_options(
        &self,
        view: View,
        selected_agent: &str,
        selected_environment: &str,
    ) -> DirectSessionOptions<'_> {
        let enforced = self.release_enforced();
        let allowed = self.direct_session_launch_allowed();
        let preview = view == View::AgentBuilder;
        let agents = self
            .agents
            .data
            .iter()
            .filter(|agent| {
                agent.is_runnable()
                    || (preview
                        && !enforced
                        && matches!(agent.release_state.as_str(), "draft" | "staged"))
            })
            .collect::<Vec<_>>();
        // Defaults apply only until the user has made a choice. A refresh
        // can remove either selection while the form still contains a message.
        let agent_id = agents
            .iter()
            .find(|agent| agent.id == selected_agent)
            .or_else(|| {
                if !preview && selected_agent.is_empty() {
                    agents.first()
                } else {
                    None
                }
            })
            .map(|agent| agent.id.as_str())
            .unwrap_or_default();
        let environments = self.runnable_environments().collect::<Vec<_>>();
        let environment_id = environments
            .iter()
            .find(|environment| environment.id == selected_environment)
            .or_else(|| {
                if selected_environment.is_empty()
                    && ((enforced && environments.len() == 1)
                        || (!enforced && view == View::Wizard))
                {
                    environments.first()
                } else {
                    None
                }
            })
            .map(|environment| environment.id.as_str());
        let needs_environment_choice = environment_id.is_none()
            && (enforced || view == View::Wizard || !selected_environment.is_empty());
        let can_start = allowed && !agent_id.is_empty() && !needs_environment_choice;
        DirectSessionOptions {
            agents,
            environments,
            agent_id,
            environment_id,
            needs_environment_choice,
            enforced,
            allowed,
            can_start,
        }
    }

    pub(crate) fn direct_session_unavailable_reason(&self, lang: UiLang) -> &str {
        if self.provider_runtime.status != LoadStatus::Ready {
            self.provider_runtime.error.as_deref().unwrap_or_else(|| {
                lang.text(
                    "Waiting for the runtime configuration.",
                    "正在等待运行时配置。",
                )
            })
        } else if self.agent_release_environment().is_none() {
            lang.text(
                "Configure a release environment to start a session.",
                "请先配置发布环境。",
            )
        } else if self.environments.status != LoadStatus::Ready {
            self.environments.error.as_deref().unwrap_or_else(|| {
                lang.text(
                    "Waiting for the environment list.",
                    "正在等待运行环境列表。",
                )
            })
        } else {
            lang.text(
                "No enabled, active environment matches the configured release environment.",
                "没有已启用且处于活动状态的环境匹配当前发布环境。",
            )
        }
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

    fn launch_data(enforced: bool) -> ConsoleData {
        let mut data = ConsoleData::default();
        data.provider_runtime.status = LoadStatus::Ready;
        data.provider_runtime.data = json!({
            "agent_release_enforcement_required": enforced,
            "agent_release_environment": "production"
        });
        data.agents.status = LoadStatus::Ready;
        data.agents.data = ["draft", "disabled", "staged", "active"]
            .map(|state| Agent {
                id: state.into(),
                release_state: state.into(),
                ..Default::default()
            })
            .into();
        data.environments.status = LoadStatus::Ready;
        data.environments.data = ["test", "production"]
            .map(|target| Environment {
                id: target.into(),
                status: "enabled".into(),
                release_state: "active".into(),
                worker_queue_binding: json!({"release_environment":target}),
                ..Default::default()
            })
            .into();
        data
    }

    #[test]
    fn launcher_manager_and_wizard_offer_active_agents_and_submit_the_displayed_environment() {
        for enforced in [true, false] {
            let data = launch_data(enforced);
            for view in [View::Agents, View::AgentManager, View::Wizard] {
                let launch = data.direct_session_options(view, "", "");
                assert_eq!(launch.agents.len(), 1);
                assert_eq!(launch.agents[0].id, "active");
                assert_eq!(launch.environments.len(), if enforced { 1 } else { 2 });
                let request = launch.request("Demo", "Hello").unwrap();
                assert_eq!(request.agent_id, "active");
                let expected = match (enforced, view) {
                    (true, _) => Some("production"),
                    (false, View::Wizard) => Some("test"),
                    _ => None,
                };
                assert_eq!(request.environment_id.as_deref(), expected);
                let selected = if enforced { "production" } else { "test" };
                let choice = data.direct_session_options(view, "active", selected);
                assert_eq!(choice.environment_id, Some(selected));
            }
        }
    }

    #[test]
    fn a_removed_agent_requires_a_new_selection() {
        for enforced in [true, false] {
            let mut data = launch_data(enforced);
            let mut other = data.agents.data.last().unwrap().clone();
            other.id = "other".into();
            data.agents.data.push(other);
            for view in [View::Agents, View::AgentManager, View::AgentBuilder] {
                assert_eq!(
                    data.direct_session_options(view, "other", "production")
                        .agent_id,
                    "other"
                );
            }
            data.agents.data.pop();
            for view in [View::Agents, View::AgentManager, View::AgentBuilder] {
                let stale = data.direct_session_options(view, "other", "production");
                assert_eq!(stale.agent_id, "");
                assert_eq!(stale.environment_id, Some("production"));
                assert!(stale.request("Demo", "Keep my text").is_none());
                let selected = data.direct_session_options(view, "active", "production");
                assert_eq!(
                    selected.request("Demo", "Keep my text").unwrap().agent_id,
                    "active"
                );
            }
        }
    }

    #[test]
    fn a_removed_environment_requires_a_new_selection() {
        for enforced in [true, false] {
            let mut data = launch_data(enforced);
            let mut other = data.environments.data.last().unwrap().clone();
            other.id = "other".into();
            data.environments.data.push(other);
            let views = [
                View::Agents,
                View::AgentManager,
                View::AgentBuilder,
                View::Wizard,
            ];
            for view in views {
                assert_eq!(
                    data.direct_session_options(view, "active", "other")
                        .environment_id,
                    Some("other")
                );
            }
            data.environments.data.pop();
            for view in views {
                let stale = data.direct_session_options(view, "active", "other");
                assert_eq!(stale.environment_id, None);
                assert!(stale.needs_environment_choice);
                assert_eq!(stale.agent_id, "active");
                assert!(stale.request("Demo", "Keep my text").is_none());
                let selected = data.direct_session_options(view, "active", "production");
                assert_eq!(
                    selected
                        .request("Demo", "Keep my text")
                        .unwrap()
                        .environment_id
                        .as_deref(),
                    Some("production")
                );
            }
        }
    }

    #[test]
    fn builder_previews_the_selected_draft_only_with_enforcement_off() {
        for enforced in [true, false] {
            let data = launch_data(enforced);
            for state in ["draft", "staged", "disabled", "active", ""] {
                let preview = data.direct_session_options(View::AgentBuilder, state, "");
                assert_eq!(preview.enforced, enforced);
                let request = preview.request("Preview", "");
                if state == "active" || (!enforced && matches!(state, "draft" | "staged")) {
                    let request = request.unwrap();
                    assert_eq!(request.agent_id, state);
                    assert_eq!(
                        request.environment_id.as_deref(),
                        enforced.then_some("production")
                    );
                } else {
                    assert!(request.is_none());
                    assert!(preview.agent_id.is_empty());
                }
            }
        }
    }

    #[test]
    fn every_production_launcher_waits_for_a_choice_when_two_environments_match() {
        let mut data = launch_data(true);
        data.environments.data[0].worker_queue_binding["release_environment"] =
            json!(" Production ");
        for view in [
            View::Agents,
            View::AgentManager,
            View::Wizard,
            View::AgentBuilder,
        ] {
            let launch = data.direct_session_options(view, "active", "");
            assert!(launch.allowed);
            assert!(launch.request("Demo", "").is_none());
            let selected = data.direct_session_options(view, "active", "test");
            let request = selected.request("Demo", "").unwrap();
            assert_eq!(request.environment_id.as_deref(), Some("test"));
        }
        data.provider_runtime.data["agent_release_environment"] = Value::Null;
        assert!(!data.direct_session_launch_allowed());
        assert!(
            data.direct_session_unavailable_reason(UiLang::En)
                .contains("Configure")
        );
    }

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
        data.environments.status = LoadStatus::Error;
        data.environments.error = Some("Environment list unavailable".into());
        assert!(!data.direct_session_launch_allowed());
        assert_eq!(
            data.direct_session_unavailable_reason(UiLang::En),
            "Environment list unavailable"
        );
        data.environments.status = LoadStatus::Ready;
        data.environments.data[0].status = "disabled".into();
        assert!(!data.direct_session_launch_allowed());
        data.environments.data[0].status = "enabled".into();
        data.environments.data[0].release_state = "staged".into();
        assert!(!data.direct_session_launch_allowed());
        data.provider_runtime.data["agent_release_enforcement_required"] = json!(false);
        assert!(data.direct_session_launch_allowed());
    }
}
