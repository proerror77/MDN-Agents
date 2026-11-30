use crate::api::{
    EnterpriseProductReadiness, LoadStatus, ObservabilitySummary, PolicyRevisionGateInfo,
    PolicyRevisionInfo, PolicyRollbackResultInfo, PolicyRuntimeStatusInfo, Stage2Readiness,
    api_get, api_post, parse_canary_rollout_percent,
};
use crate::components::{
    EnterpriseReadinessPanel, FlowMeter, JsonPreview, KeyMetrics, Panel, Rows, VersionBlock,
};
use crate::state::{ConsoleData, UiLang};
use crate::{
    compact_json, gauge_style, json_object_count, label_or, readiness_from_status, short_id,
    status_tone,
};
use serde_json::{Value, json};
use wasm_bindgen_futures::spawn_local;
use web_sys::HtmlInputElement;
use yew::prelude::*;

#[derive(Properties, Clone, PartialEq)]
pub(crate) struct DeployProps {
    pub(crate) data: ConsoleData,
    pub(crate) lang: UiLang,
    pub(crate) on_verify: Callback<MouseEvent>,
}

#[component]
pub(crate) fn DeployView(props: &DeployProps) -> Html {
    html! {
        <div class="page-stack">
            <section class="page-purpose">
                <p class="eyebrow">{ props.lang.text("System Ops / 系统运维", "系统运维 / System Ops") }</p>
                <h2>{ props.lang.text("Prove the platform can run safely; do not configure customer business workflows here.", "这里检查平台自身是否能上线，不承载客户业务流程配置。") }</h2>
                <p>{ props.lang.text(
                    "System Ops gathers deployment version, desktop and connector security, audit evidence, usage, finance, and enterprise readiness. Business actions are defined by Workflow Packs and external MCP/Tool contracts, then executed by Managed Agents.",
                    "System Ops 汇总部署版本、桌面端/连接器安全、审计证据、使用量、成本和企业级 readiness。业务动作由能力包与外部 MCP/Tool 契约定义，再由托管智能体受控执行。"
                ) }</p>
            </section>
            <div class="page-grid">
                <Panel title={props.lang.text("Latest Deployment", "最新部署")}>
                    <VersionBlock version={props.data.deployment_version.data.clone()} />
                    <button onclick={props.on_verify.clone()}>{ props.lang.text("Verify deployed version", "验证部署版本") }</button>
                </Panel>
                <Panel title={props.lang.text("Stage 2 Readiness", "Stage 2 就绪状态")}>
                    <ReadinessRadar readiness={props.data.stage2_readiness.data.clone()} observability={props.data.observability.data.clone()} lang={props.lang} />
                </Panel>
                <Panel title={props.lang.text("Enterprise Product Readiness", "企业产品就绪状态")}>
                    <EnterpriseReadinessPanel readiness={props.data.enterprise_product_readiness.data.clone()} />
                </Panel>
                <Panel title={props.lang.text("Customer-grade Evidence Closure", "客户级证据闭环")}>
                    <KeyMetrics values={vec![
                        (props.lang.text("Required evidence", "所需证据").to_string(), label_or(&props.data.enterprise_product_readiness.data.required_evidence_class, "customer_grade").to_string()),
                        (props.lang.text("Completion blocked", "完成被阻塞").to_string(), props.data.enterprise_product_readiness.data.completion_blocked.to_string()),
                        (props.lang.text("Blocked lanes", "阻塞面").to_string(), props.data.enterprise_product_readiness.data.blocked_lane_count.to_string()),
                        (props.lang.text("Ready lanes", "就绪面").to_string(), props.data.enterprise_product_readiness.data.ready_lane_count.to_string()),
                    ]} />
                    <Rows empty={props.lang.text("No customer-grade evidence requirements.", "没有客户级证据要求。")} rows={customer_grade_evidence_rows(
                        props.lang,
                        &props.data.enterprise_product_readiness.data,
                        &props.data.native_connector_production_readiness.data,
                        &props.data.provider_runtime.data,
                        &props.data.remote_computer_production_path.data,
                        &props.data.usage.data,
                        &props.data.usage_finance_operations.data,
                    )} />
                </Panel>
                <Panel title={props.lang.text("Production Launch Safety", "生产启动安全")}>
                    <Rows empty={props.lang.text("No production launch safety artifacts.", "没有生产启动安全产物。")} rows={production_launch_safety_rows(props.lang)} />
                </Panel>
                <Panel title={props.lang.text("Provider Runtime", "Provider 运行时")}>
                    <JsonPreview value={props.data.provider_runtime.data.clone()} />
                </Panel>
                <Panel title={props.lang.text("Live Connector Production", "真实连接器生产状态")}>
                    <JsonPreview value={props.data.native_connector_production_readiness.data.clone()} />
                </Panel>
                <Panel title={props.lang.text("Remote Computer Path", "远程电脑路径")}>
                    <JsonPreview value={props.data.remote_computer_production_path.data.clone()} />
                </Panel>
                <Panel title={props.lang.text("Usage and Finance", "用量与成本")}>
                    <JsonPreview value={props.data.usage.data.clone()} />
                </Panel>
                <Panel title={props.lang.text("Finance Operations", "财务运营")}>
                    <JsonPreview value={props.data.usage_finance_operations.data.clone()} />
                </Panel>
            </div>
            <PolicyRuntimePanel lang={props.lang} />
        </div>
    }
}

#[derive(Properties, Clone, PartialEq)]
struct PolicyRuntimePanelProps {
    lang: UiLang,
}

fn is_policy_admin_auth_error(error: Option<&str>) -> bool {
    error.is_some_and(|msg| msg.starts_with("401:") || msg.starts_with("403:"))
}

fn revision_gated_rollout_percent(revision: &PolicyRevisionInfo) -> Option<u8> {
    revision
        .gate_result
        .get("rollout_percent")
        .and_then(Value::as_u64)
        .and_then(|v| u8::try_from(v).ok())
        .filter(|pct| (0..=100).contains(pct))
}

fn policy_revision_can_activate(
    revision: &PolicyRevisionInfo,
    runtime: &PolicyRuntimeStatusInfo,
) -> bool {
    if revision.gate_status.as_deref() != Some("passed") {
        return false;
    }
    let gated_pct = revision_gated_rollout_percent(revision).unwrap_or(100);
    if runtime.active_revision_id.as_deref() == Some(revision.id.as_str())
        && !runtime.rollout_active
    {
        return false;
    }
    if runtime.rollout_active && runtime.staged_revision_id.as_deref() == Some(revision.id.as_str())
    {
        return runtime.staged_rollout_percent != Some(gated_pct);
    }
    revision.status != "active"
}

fn policy_rollback_allowed(runtime: &PolicyRuntimeStatusInfo) -> bool {
    !runtime.rollout_active && runtime.active_revision_id.is_some()
}

#[component]
fn PolicyRuntimePanel(props: &PolicyRuntimePanelProps) -> Html {
    let lang = props.lang;
    let polling_enabled = use_state(|| true);
    let runtime_status = crate::use_polling::<PolicyRuntimeStatusInfo>(
        "/api/policy/runtime",
        10_000,
        *polling_enabled,
    );
    let revisions = crate::use_polling::<Vec<PolicyRevisionInfo>>(
        "/api/policy/revisions",
        10_000,
        *polling_enabled,
    );

    let fresh_runtime = use_state(|| None::<(f64, PolicyRuntimeStatusInfo)>);
    let fresh_revisions = use_state(|| None::<(f64, Vec<PolicyRevisionInfo>)>);
    let canary_percent_input = use_state(|| "100".to_string());
    let canary_percent_edited = use_state(|| false);
    let policy_feedback = use_state(String::new);
    let policy_busy = use_state(|| false);
    let policy_pending = use_mut_ref(|| false);

    {
        let polling_enabled = polling_enabled.clone();
        let fresh_runtime = fresh_runtime.clone();
        let fresh_revisions = fresh_revisions.clone();
        let auth_denied = is_policy_admin_auth_error(runtime_status.error.as_deref())
            || is_policy_admin_auth_error(revisions.error.as_deref());
        use_effect_with(auth_denied, move |denied| {
            if *denied {
                if *polling_enabled {
                    polling_enabled.set(false);
                }
                if fresh_runtime.is_some() {
                    fresh_runtime.set(None);
                }
                if fresh_revisions.is_some() {
                    fresh_revisions.set(None);
                }
            }
            || ()
        });
    }

    {
        let fresh_runtime = fresh_runtime.clone();
        use_effect_with(
            (
                runtime_status.status,
                runtime_status.last_started_at_ms.to_bits(),
            ),
            move |(status, ts_bits)| {
                let started_at_ms = f64::from_bits(*ts_bits);
                if *status == LoadStatus::Ready
                    && let Some((ts, _)) = fresh_runtime.as_ref()
                    && started_at_ms > *ts
                {
                    fresh_runtime.set(None);
                }
                || ()
            },
        );
    }
    {
        let fresh_revisions = fresh_revisions.clone();
        use_effect_with(
            (revisions.status, revisions.last_started_at_ms.to_bits()),
            move |(status, ts_bits)| {
                let started_at_ms = f64::from_bits(*ts_bits);
                if *status == LoadStatus::Ready
                    && let Some((ts, _)) = fresh_revisions.as_ref()
                    && started_at_ms > *ts
                {
                    fresh_revisions.set(None);
                }
                || ()
            },
        );
    }

    let runtime_ready = fresh_runtime.is_some() || runtime_status.loaded;
    let revisions_ready = fresh_revisions.is_some() || revisions.loaded;

    let active_runtime = fresh_runtime
        .as_ref()
        .map(|(_, data)| data.clone())
        .unwrap_or_else(|| runtime_status.data.clone());
    let visible_revisions: Vec<PolicyRevisionInfo> = fresh_revisions
        .as_ref()
        .map(|(_, data)| data.clone())
        .unwrap_or_else(|| revisions.data.clone());

    let on_retry_auth = {
        let polling_enabled = polling_enabled.clone();
        let fresh_runtime = fresh_runtime.clone();
        let fresh_revisions = fresh_revisions.clone();
        Callback::from(move |_| {
            fresh_runtime.set(None);
            fresh_revisions.set(None);
            polling_enabled.set(true);
        })
    };

    let on_cancel_rollout = {
        let policy_feedback = policy_feedback.clone();
        let policy_busy = policy_busy.clone();
        let policy_pending = policy_pending.clone();
        let fresh_runtime = fresh_runtime.clone();
        let fresh_revisions = fresh_revisions.clone();
        Callback::from(move |_| {
            if *policy_pending.borrow() {
                return;
            }
            *policy_pending.borrow_mut() = true;
            policy_busy.set(true);
            policy_feedback.set(
                lang.text("Canceling canary policy rollout…", "正在取消灰度策略发布…")
                    .to_string(),
            );
            let policy_feedback = policy_feedback.clone();
            let policy_busy = policy_busy.clone();
            let policy_pending = policy_pending.clone();
            let fresh_runtime = fresh_runtime.clone();
            let fresh_revisions = fresh_revisions.clone();
            spawn_local(async move {
                match api_post::<PolicyRuntimeStatusInfo, _>(
                    "/api/policy/rollout/cancel",
                    &json!({}),
                )
                .await
                {
                    Ok(status) => {
                        let refresh_ts = crate::api::now_ms();
                        fresh_runtime.set(Some((refresh_ts, status)));
                        if let Ok(revs) =
                            api_get::<Vec<PolicyRevisionInfo>>("/api/policy/revisions").await
                        {
                            fresh_revisions.set(Some((refresh_ts, revs)));
                        }
                        policy_feedback.set(
                            lang.text(
                                "Canary rollout cancellation confirmed by API.",
                                "API 已确认取消灰度发布。",
                            )
                            .to_string(),
                        );
                    }
                    Err(error) => policy_feedback.set(format!(
                        "{} {error}",
                        lang.text("Cancel rollout not confirmed:", "未确认取消灰度发布：")
                    )),
                }
                *policy_pending.borrow_mut() = false;
                policy_busy.set(false);
            });
        })
    };

    let on_rollback_policy = {
        let policy_feedback = policy_feedback.clone();
        let policy_busy = policy_busy.clone();
        let policy_pending = policy_pending.clone();
        let fresh_runtime = fresh_runtime.clone();
        let fresh_revisions = fresh_revisions.clone();
        Callback::from(move |_| {
            if *policy_pending.borrow() {
                return;
            }
            *policy_pending.borrow_mut() = true;
            policy_busy.set(true);
            policy_feedback.set(
                lang.text(
                    "Rolling back active tenant policy…",
                    "正在回滚当前租户生效策略…",
                )
                .to_string(),
            );
            let policy_feedback = policy_feedback.clone();
            let policy_busy = policy_busy.clone();
            let policy_pending = policy_pending.clone();
            let fresh_runtime = fresh_runtime.clone();
            let fresh_revisions = fresh_revisions.clone();
            spawn_local(async move {
                match api_post::<PolicyRollbackResultInfo, _>(
                    "/api/policy/rollout/rollback",
                    &json!({}),
                )
                .await
                {
                    Ok(result) => {
                        let refresh_ts = crate::api::now_ms();
                        if let Ok(rt) =
                            api_get::<PolicyRuntimeStatusInfo>("/api/policy/runtime").await
                        {
                            fresh_runtime.set(Some((refresh_ts, rt)));
                        } else {
                            fresh_runtime.set(Some((
                                refresh_ts,
                                PolicyRuntimeStatusInfo {
                                    active_revision_id: Some(result.active_revision_id.clone()),
                                    staged_revision_id: None,
                                    staged_rollout_percent: None,
                                    rollout_active: false,
                                },
                            )));
                        }
                        if let Ok(revs) =
                            api_get::<Vec<PolicyRevisionInfo>>("/api/policy/revisions").await
                        {
                            fresh_revisions.set(Some((refresh_ts, revs)));
                        }
                        policy_feedback.set(format!(
                            "{} {} -> {}",
                            lang.text("Policy rollback confirmed:", "API 已确认策略回滚："),
                            short_id(&result.rolled_back_from_revision_id),
                            short_id(&result.active_revision_id)
                        ));
                    }
                    Err(error) => policy_feedback.set(format!(
                        "{} {error}",
                        lang.text("Rollback not confirmed:", "未确认回滚成功：")
                    )),
                }
                *policy_pending.borrow_mut() = false;
                policy_busy.set(false);
            });
        })
    };

    let admin_restricted = !*polling_enabled
        || is_policy_admin_auth_error(runtime_status.error.as_deref())
        || is_policy_admin_auth_error(revisions.error.as_deref());
    let non_auth_error = if !admin_restricted {
        runtime_status
            .error
            .clone()
            .or_else(|| revisions.error.clone())
    } else {
        None
    };

    html! {
        <Panel title={lang.text("Tenant Policy Runtime & Canary Rollout", "租户策略运行时与灰度发布")}>
            if admin_restricted {
                <div class="form-stack">
                    <p class="empty">{ lang.text(
                        "Admin authorization is required to inspect or change tenant policy runtime revisions.",
                        "查看或变更租户策略运行时版本需要管理员权限。"
                    ) }</p>
                    <button class="secondary" onclick={on_retry_auth}>
                        { lang.text("Retry", "重试") }
                    </button>
                </div>
            } else {
                <div class="form-stack">
                    if let Some(error) = non_auth_error.as_ref() {
                        <p role="alert">{ format!(
                            "{} {error}",
                            lang.text("Policy runtime readback error:", "策略运行时读取失败：")
                        ) }</p>
                    }

                    if runtime_ready {
                        <KeyMetrics values={vec![
                            (
                                lang.text("Active revision", "生效策略版本").to_string(),
                                active_runtime
                                    .active_revision_id
                                    .as_deref()
                                    .map(short_id)
                                    .unwrap_or_else(|| "baseline".to_string()),
                            ),
                            (
                                lang.text("Canary rollout active", "灰度进行中").to_string(),
                                active_runtime.rollout_active.to_string(),
                            ),
                            (
                                lang.text("Staged revision", "灰度版本").to_string(),
                                active_runtime
                                    .staged_revision_id
                                    .as_deref()
                                    .map(short_id)
                                    .unwrap_or_else(|| "none".to_string()),
                            ),
                            (
                                lang.text("Canary percent", "灰度比例").to_string(),
                                active_runtime
                                    .staged_rollout_percent
                                    .map(|pct| format!("{pct}%"))
                                    .unwrap_or_else(|| "-".to_string()),
                            ),
                        ]} />
                    } else if non_auth_error.is_none() {
                        <p class="empty">{ lang.text("Loading tenant policy runtime state…", "正在加载租户策略运行时状态…") }</p>
                    }

                    <div class="row-actions">
                        <label for="policy-canary-percent">
                            { lang.text("Gate rollout % (1-100):", "门禁灰度比例 (1-100)：") }
                        </label>
                        <input
                            id="policy-canary-percent"
                            aria-label={lang.text("Gate rollout percent (1-100)", "门禁灰度比例（1-100）")}
                            value={(*canary_percent_input).clone()}
                            placeholder="100"
                            oninput={{
                                let canary_percent_input = canary_percent_input.clone();
                                let canary_percent_edited = canary_percent_edited.clone();
                                Callback::from(move |e: InputEvent| {
                                    if let Some(el) = e.target_dyn_into::<HtmlInputElement>() {
                                        canary_percent_input.set(el.value());
                                        canary_percent_edited.set(true);
                                    }
                                })
                            }}
                            disabled={*policy_busy}
                        />
                        <button
                            class="secondary"
                            disabled={*policy_busy || !runtime_ready || !active_runtime.rollout_active}
                            onclick={on_cancel_rollout}
                        >
                            { lang.text("Cancel Canary Rollout", "取消灰度发布") }
                        </button>
                        <button
                            class="action-danger"
                            disabled={*policy_busy || !runtime_ready || !policy_rollback_allowed(&active_runtime)}
                            onclick={on_rollback_policy}
                        >
                            { lang.text("Rollback Active Policy", "回滚生效策略") }
                        </button>
                    </div>

                    if !policy_feedback.is_empty() {
                        <p role="status" aria-live="polite">{ &*policy_feedback }</p>
                    }

                    if !revisions_ready && non_auth_error.is_none() {
                        <p class="empty">{ lang.text("Loading tenant policy revisions…", "正在加载租户策略版本…") }</p>
                    } else if revisions_ready && visible_revisions.is_empty() {
                        <p class="empty">{ lang.text("No tenant policy revisions recorded yet.", "当前租户尚无策略版本记录。") }</p>
                    } else if revisions_ready {
                        <div class="rows">
                            { for visible_revisions.iter().map(|rev| {
                                let rev_id_gate = rev.id.clone();
                                let rev_id_activate = rev.id.clone();
                                let gated_pct = revision_gated_rollout_percent(rev);
                                let can_activate =
                                    runtime_ready && policy_revision_can_activate(rev, &active_runtime);
                                let is_staged = active_runtime.rollout_active
                                    && active_runtime.staged_revision_id.as_deref()
                                        == Some(rev.id.as_str());
                                let activate_label = match gated_pct {
                                    Some(pct) if pct < 100 => {
                                        if lang == UiLang::Zh {
                                            format!("灰度发布 ({pct}%)")
                                        } else {
                                            format!("Stage Canary ({pct}%)")
                                        }
                                    }
                                    Some(100) => {
                                        if is_staged {
                                            lang.text("Promote to 100%", "全量提升 (100%)").to_string()
                                        } else {
                                            lang.text("Activate (100%)", "全量激活 (100%)").to_string()
                                        }
                                    }
                                    _ => lang.text("Activate (100%)", "全量激活 (100%)").to_string(),
                                };

                                let on_gate = {
                                    let canary_percent_input = canary_percent_input.clone();
                                    let canary_percent_edited = canary_percent_edited.clone();
                                    let policy_feedback = policy_feedback.clone();
                                    let policy_busy = policy_busy.clone();
                                    let policy_pending = policy_pending.clone();
                                    let fresh_revisions = fresh_revisions.clone();
                                    Callback::from(move |_| {
                                        if *policy_pending.borrow() {
                                            return;
                                        }
                                        let pct = match parse_canary_rollout_percent(&canary_percent_input) {
                                            Ok(pct) => pct,
                                            Err(error) => {
                                                policy_feedback.set(error);
                                                return;
                                            }
                                        };
                                        *policy_pending.borrow_mut() = true;
                                        policy_busy.set(true);
                                        policy_feedback.set(
                                            lang.text("Running policy revision gate…", "正在执行策略门禁检查…")
                                                .to_string(),
                                        );
                                        let path = "/api/policy/revisions/{id}/gate"
                                            .replace("{id}", &rev_id_gate);
                                        let body = json!({ "rollout_percent": pct });
                                        let canary_percent_edited = canary_percent_edited.clone();
                                        let policy_feedback = policy_feedback.clone();
                                        let policy_busy = policy_busy.clone();
                                        let policy_pending = policy_pending.clone();
                                        let fresh_revisions = fresh_revisions.clone();
                                        spawn_local(async move {
                                            match api_post::<PolicyRevisionGateInfo, _>(&path, &body).await {
                                                Ok(gate) => {
                                                    canary_percent_edited.set(false);
                                                    let refresh_ts = crate::api::now_ms();
                                                    if let Ok(revs) = api_get::<Vec<PolicyRevisionInfo>>(
                                                        "/api/policy/revisions",
                                                    )
                                                    .await
                                                    {
                                                        fresh_revisions
                                                            .set(Some((refresh_ts, revs)));
                                                    }
                                                    policy_feedback.set(format!(
                                                        "{} {} -> {} ({}%)",
                                                        lang.text("Policy gate confirmed:", "API 已确认策略门禁结果："),
                                                        short_id(&gate.revision_id),
                                                        gate.status,
                                                        gate.rollout_percent
                                                    ));
                                                }
                                                Err(error) => policy_feedback.set(format!(
                                                    "{} {error}",
                                                    lang.text("Policy gate not confirmed:", "未确认策略门禁通过：")
                                                )),
                                            }
                                            *policy_pending.borrow_mut() = false;
                                            policy_busy.set(false);
                                        });
                                    })
                                };

                                let on_activate = {
                                    let canary_percent_input = canary_percent_input.clone();
                                    let canary_percent_edited = canary_percent_edited.clone();
                                    let policy_feedback = policy_feedback.clone();
                                    let policy_busy = policy_busy.clone();
                                    let policy_pending = policy_pending.clone();
                                    let fresh_runtime = fresh_runtime.clone();
                                    let fresh_revisions = fresh_revisions.clone();
                                    let expected_pct = gated_pct.unwrap_or(100);
                                    Callback::from(move |_| {
                                        if *policy_pending.borrow() {
                                            return;
                                        }
                                        if *canary_percent_edited {
                                            match parse_canary_rollout_percent(&canary_percent_input) {
                                                Ok(typed_pct) if typed_pct == expected_pct => {}
                                                Ok(typed_pct) => {
                                                    policy_feedback.set(if lang == UiLang::Zh {
                                                        format!(
                                                            "你已修改门禁比例输入框为 {typed_pct}%，与该版本已通过门禁的比例 {expected_pct}% 不一致；请先点击「运行门禁」更新比例，或将输入框改回 {expected_pct}% 后再激活。"
                                                        )
                                                    } else {
                                                        format!(
                                                            "Edited rollout input ({typed_pct}%) differs from this revision's gated {expected_pct}%; run Gate for {typed_pct}% or set the input back to {expected_pct}% before activating."
                                                        )
                                                    });
                                                    return;
                                                }
                                                Err(error) => {
                                                    policy_feedback.set(error);
                                                    return;
                                                }
                                            }
                                        }
                                        *policy_pending.borrow_mut() = true;
                                        policy_busy.set(true);
                                        policy_feedback.set(
                                            lang.text("Activating / launching policy revision…", "正在激活/发布策略版本…")
                                                .to_string(),
                                        );
                                        let path = "/api/policy/revisions/{id}/activate"
                                            .replace("{id}", &rev_id_activate);
                                        let policy_feedback = policy_feedback.clone();
                                        let policy_busy = policy_busy.clone();
                                        let policy_pending = policy_pending.clone();
                                        let fresh_runtime = fresh_runtime.clone();
                                        let fresh_revisions = fresh_revisions.clone();
                                        spawn_local(async move {
                                            match api_post::<PolicyRevisionInfo, _>(&path, &json!({})).await {
                                                Ok(updated) => {
                                                    let confirmed_pct =
                                                        revision_gated_rollout_percent(&updated)
                                                            .unwrap_or(expected_pct);
                                                    let refresh_ts = crate::api::now_ms();
                                                    if let Ok(rt) = api_get::<PolicyRuntimeStatusInfo>(
                                                        "/api/policy/runtime",
                                                    )
                                                    .await
                                                    {
                                                        fresh_runtime
                                                            .set(Some((refresh_ts, rt)));
                                                    }
                                                    if let Ok(revs) = api_get::<Vec<PolicyRevisionInfo>>(
                                                        "/api/policy/revisions",
                                                    )
                                                    .await
                                                    {
                                                        fresh_revisions
                                                            .set(Some((refresh_ts, revs)));
                                                    }
                                                    policy_feedback.set(format!(
                                                        "{} {} -> {} ({}%)",
                                                        lang.text("Activation confirmed:", "API 已确认策略激活/发布："),
                                                        short_id(&updated.id),
                                                        updated.status,
                                                        confirmed_pct
                                                    ));
                                                }
                                                Err(error) => policy_feedback.set(format!(
                                                    "{} {error}",
                                                    lang.text("Activation not confirmed:", "未确认激活成功：")
                                                )),
                                            }
                                            *policy_pending.borrow_mut() = false;
                                            policy_busy.set(false);
                                        });
                                    })
                                };

                                html! {
                                    <article class="row" key={rev.id.clone()}>
                                        <div>
                                            <strong>{ format!("{} · {}", label_or(&rev.name, "revision"), short_id(&rev.id)) }</strong>
                                            <span>{ format!(
                                                "gate: {} ({}) · created_by: {}",
                                                rev.gate_status.as_deref().unwrap_or("untested"),
                                                gated_pct.map(|p| format!("{p}%")).unwrap_or_else(|| "-".to_string()),
                                                rev.created_by.as_deref().unwrap_or("-")
                                            ) }</span>
                                        </div>
                                        <small>{ if is_staged { "canary".to_string() } else { rev.status.clone() } }</small>
                                        <div class="row-actions">
                                            <button class="secondary" disabled={*policy_busy} onclick={on_gate}>
                                                { lang.text("Run Gate", "运行门禁") }
                                            </button>
                                            <button class="action-success" disabled={*policy_busy || !can_activate} onclick={on_activate}>
                                                { activate_label }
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
    }
}

#[derive(Properties, Clone, PartialEq)]
struct ReadinessRadarProps {
    readiness: Stage2Readiness,
    observability: ObservabilitySummary,
    lang: UiLang,
}

#[component]
fn ReadinessRadar(props: &ReadinessRadarProps) -> Html {
    let score = props
        .readiness
        .readiness_score
        .unwrap_or_else(|| readiness_from_status(&props.readiness.status));
    let category_count = json_object_count(&props.readiness.categories);
    let signal_count = json_object_count(&props.observability.signals);
    html! {
        <div class="readiness-radar">
            <div class="radar-dial" style={gauge_style(score)}>
                <span>{ format!("{:.0}", score * 100.0) }</span>
                <small>{ props.lang.text("score", "分数") }</small>
            </div>
            <div class="radar-bars">
                <FlowMeter label={props.lang.text("Categories", "类别")} value={category_count} max={category_count.max(1)} tone="info" />
                <FlowMeter label={props.lang.text("Signals", "信号")} value={signal_count} max={signal_count.max(1)} tone="good" />
                <FlowMeter label={props.lang.text("Observability", "可观测性")} value={usize::from(status_tone(&props.observability.status) == "good")} max={1} tone={status_tone(&props.observability.status)} />
            </div>
        </div>
    }
}

fn customer_grade_evidence_rows(
    lang: UiLang,
    readiness: &EnterpriseProductReadiness,
    connector_readiness: &Value,
    provider_runtime: &Value,
    remote_path: &Value,
    usage: &Value,
    finance_operations: &Value,
) -> Vec<(String, String, String)> {
    let evidence_text = [
        readiness_text(readiness),
        compact_json(connector_readiness),
        compact_json(provider_runtime),
        compact_json(remote_path),
        compact_json(usage),
        compact_json(finance_operations),
    ]
    .join("\n")
    .to_ascii_lowercase();

    [
        EvidenceRequirement {
            title: "Real platform credentials",
            zh_title: "真实平台凭证",
            keywords: &["credential", "oauth", "secret", "sandbox", "live"],
            fallback: "Need real live/sandbox credential evidence, expiry posture, and secret safety.",
            zh_fallback: "需要真实 live/sandbox 凭证证据、过期姿态和密钥安全证明。",
        },
        EvidenceRequirement {
            title: "Token refresh and rotation",
            zh_title: "Token 刷新与轮换",
            keywords: &["token refresh", "refresh", "rotation", "expiry", "lwa token"],
            fallback: "Need provider-specific token refresh, rotation, and expiry failure evidence.",
            zh_fallback: "需要供应商特定的 token 刷新、轮换和过期失败证据。",
        },
        EvidenceRequirement {
            title: "Reconciliation and idempotency",
            zh_title: "对账与幂等",
            keywords: &["reconciliation", "idempotency", "idempotent", "duplicate"],
            fallback: "Need replay-safe write evidence, reconciliation reports, and duplicate protection.",
            zh_fallback: "需要可重放安全写入证据、对账报告和重复保护。",
        },
        EvidenceRequirement {
            title: "Webhook or polling delivery",
            zh_title: "Webhook 或轮询交付",
            keywords: &["webhook", "polling", "delivery", "retry"],
            fallback: "Need delivery, retry, backoff, and dead-letter evidence for live platform callbacks.",
            zh_fallback: "需要真实平台回调的交付、重试、退避和死信证据。",
        },
        EvidenceRequirement {
            title: "Compensation policy",
            zh_title: "补偿策略",
            keywords: &["compensation", "rollback", "repair", "remediation"],
            fallback: "Need compensation/repair policy for partial external writes and failed workflows.",
            zh_fallback: "需要部分外部写入和失败流程的补偿/修复策略。",
        },
        EvidenceRequirement {
            title: "Archived deployment evidence",
            zh_title: "已归档部署证据",
            keywords: &["archive", "archived", "deployment evidence", "evidence archive"],
            fallback: "Need immutable customer-grade deployment archive with version, target, logs, and owner.",
            zh_fallback: "需要包含版本、目标、日志和 owner 的不可变客户级部署归档。",
        },
    ]
    .into_iter()
    .map(|requirement| requirement.to_row(lang, &evidence_text))
    .collect()
}

struct EvidenceRequirement {
    title: &'static str,
    zh_title: &'static str,
    keywords: &'static [&'static str],
    fallback: &'static str,
    zh_fallback: &'static str,
}

impl EvidenceRequirement {
    fn to_row(&self, lang: UiLang, evidence_text: &str) -> (String, String, String) {
        let matched = self
            .keywords
            .iter()
            .find(|keyword| evidence_text.contains(**keyword));
        match matched {
            Some(keyword) => (
                "pilot_ready".to_string(),
                lang.text(self.title, self.zh_title).to_string(),
                if lang == UiLang::En {
                    format!(
                        "Mentioned in current evidence (`{keyword}`), but not accepted as customer-grade evidence yet."
                    )
                } else {
                    format!("当前证据提到 `{keyword}`，但还没有证明达到客户级就绪。")
                },
            ),
            None => (
                "blocked".to_string(),
                lang.text(self.title, self.zh_title).to_string(),
                lang.text(self.fallback, self.zh_fallback).to_string(),
            ),
        }
    }
}

// Returns static rows representing the existence of production-launch safety artifacts on disk.
// Status is hardcoded to "ready" because this panel only confirms the files are present in the
// repository — it does NOT reflect runtime state (e.g. whether the PVC is bound or preflight
// passed in the target cluster). A future /api/deployment/launch-safety endpoint should drive
// these rows dynamically.
fn production_launch_safety_rows(lang: UiLang) -> Vec<(String, String, String)> {
    vec![
        (
            "ready".to_string(),
            lang.text("Secret delivery contract", "密钥交付契约").to_string(),
            lang.text(
                "deploy/k8s/secret-delivery-contract.yaml — declares how secrets are delivered to the pod at runtime via projected volumes.",
                "deploy/k8s/secret-delivery-contract.yaml — 声明密钥在运行时通过 projected volumes 交付到 Pod 的方式。",
            ).to_string(),
        ),
        (
            "ready".to_string(),
            lang.text("Workspace PVC", "工作区持久卷").to_string(),
            lang.text(
                "deploy/k8s/workspace-pvc.yaml — persistent volume claim for agent workspace storage; required by remote computer pods.",
                "deploy/k8s/workspace-pvc.yaml — 代理工作区存储的持久卷声明，远程电脑 Pod 必须依赖此资源。",
            ).to_string(),
        ),
        (
            "ready".to_string(),
            lang.text("Production launch preflight", "生产启动预检").to_string(),
            lang.text(
                "scripts/production-launch-preflight.sh — gates production launch by verifying secrets, PVC, manifests, and readiness endpoints before any customer-facing rollout.",
                "scripts/production-launch-preflight.sh — 在任何面向客户的发布前，通过验证密钥、PVC、清单和就绪端点来把关生产启动。",
            ).to_string(),
        ),
    ]
}

fn readiness_text(readiness: &EnterpriseProductReadiness) -> String {
    let mut parts = vec![
        readiness.status.clone(),
        readiness.required_evidence_class.clone(),
        readiness.message.clone(),
    ];
    parts.extend(readiness.next_actions.clone());
    for lane in &readiness.lanes {
        parts.push(lane.id.clone());
        parts.push(lane.title.clone());
        parts.push(lane.status.clone());
        parts.push(lane.current_evidence_class.clone());
        parts.push(lane.required_evidence_class.clone());
        parts.push(lane.production_target.clone());
        parts.push(lane.current_boundary.clone());
        parts.extend(lane.readiness_endpoints.clone());
        parts.extend(lane.evidence_scripts.clone());
        parts.extend(lane.required_evidence.clone());
        parts.extend(lane.blockers.clone());
        parts.extend(lane.next_actions.clone());
    }
    parts.join("\n")
}

#[cfg(test)]
mod policy_runtime_panel_tests {
    use super::*;

    #[test]
    fn policy_canary_promotion_and_rollback_guards_match_backend_rules() {
        let staged_25 = PolicyRevisionInfo {
            id: "rev-2".to_string(),
            name: "canary-v2".to_string(),
            status: "active".to_string(),
            gate_status: Some("passed".to_string()),
            gate_result: json!({"rollout_percent": 25}),
            ..Default::default()
        };
        let rt_canary = PolicyRuntimeStatusInfo {
            active_revision_id: Some("rev-1".to_string()),
            staged_revision_id: Some("rev-2".to_string()),
            staged_rollout_percent: Some(25),
            rollout_active: true,
        };
        assert_eq!(revision_gated_rollout_percent(&staged_25), Some(25));
        // Already staged at 25% -> disabled until re-gated at a new percentage.
        assert!(!policy_revision_can_activate(&staged_25, &rt_canary));
        // Rollback blocked while a canary rollout is active.
        assert!(!policy_rollback_allowed(&rt_canary));

        // After re-gating the active canary at 100%, promotion MUST be enabled even though status=="active".
        let regated_100 = PolicyRevisionInfo {
            gate_result: json!({"rollout_percent": 100}),
            ..staged_25
        };
        assert!(policy_revision_can_activate(&regated_100, &rt_canary));

        // Once fully active (rollout_active == false), re-activating active revision is disabled, rollback allowed.
        let rt_full = PolicyRuntimeStatusInfo {
            active_revision_id: Some("rev-2".to_string()),
            staged_revision_id: None,
            staged_rollout_percent: None,
            rollout_active: false,
        };
        assert!(!policy_revision_can_activate(&regated_100, &rt_full));
        assert!(policy_rollback_allowed(&rt_full));

        // 0% shadow canary is valid per backend policy_rollout_runtime.rs (0..=100).
        let shadow_0 = PolicyRevisionInfo {
            id: "rev-3".to_string(),
            name: "shadow-v3".to_string(),
            status: "draft".to_string(),
            gate_status: Some("passed".to_string()),
            gate_result: json!({"rollout_percent": 0}),
            ..Default::default()
        };
        assert_eq!(revision_gated_rollout_percent(&shadow_0), Some(0));
        assert!(policy_revision_can_activate(&shadow_0, &rt_full));

        assert!(is_policy_admin_auth_error(Some("403: forbidden")));
        assert!(!is_policy_admin_auth_error(Some("500: db error")));
    }
}
