use super::{HarnessContext, LiveEvalCaseOutcome, ResolvedLiveEvalProvider};
use crate::AppState;
use crate::budget_ledger_runtime::{InternalBudgetReservation, estimate_provider_cost_microusd};
use crate::types::budget_ledger::{BudgetLedgerError, BudgetReservationScope};
use serde_json::{Value, json};
use uuid::Uuid;

/// One meter per sequential evaluation, shared across all cases, trials and turns.
/// Monetary arithmetic always uses the ledger's integer micro-USD unit.
pub(crate) struct ReplayMeter {
    run: Uuid,
    remaining: Option<i64>,
    pending: Option<(Uuid, i64)>,
    receipts: Vec<Value>,
    trial_cost: i64,
    failed: bool,
    require_receipt: bool,
}

impl ReplayMeter {
    pub(crate) fn new(run: Uuid, cap: Option<f64>) -> Self {
        Self {
            run,
            remaining: cap.map(|v| (v * 1e6).floor() as i64),
            pending: None,
            receipts: vec![],
            trial_cost: 0,
            failed: false,
            require_receipt: cap.is_some(),
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn reserve(
        &mut self,
        state: &AppState,
        provider: &ResolvedLiveEvalProvider,
        context: &HarnessContext,
        agent: Uuid,
        session: Option<Uuid>,
        case: Uuid,
        route: &str,
        input: i64,
        output: i64,
    ) -> Result<InternalBudgetReservation, BudgetLedgerError> {
        let deny = |msg| BudgetLedgerError::budget_exceeded("run", msg);
        let capped = self.remaining.is_some();
        // Wake replays still share the campaign ledger when no per-run cap was supplied.
        self.require_receipt |= context.readonly_wake.is_some();
        if self.require_receipt && (self.pending.is_some() || self.failed) {
            return Err(deny("live replay has an unresolved provider reservation"));
        }
        let mut input = input;
        let mock_client = provider.client.name() == "mock-openai-compatible";
        let free_mock = mock_client
            && crate::budget_ledger_runtime::registered_mock(provider.provider_record.as_ref());
        if capped && !mock_client {
            let pricing = provider
                .provider_record
                .as_ref()
                .and_then(|rec| rec.config.get("pricing"))
                .ok_or_else(|| deny("capped replay requires explicit pricing"))?;
            let model =
                crate::budget_ledger_runtime::model_pricing_override(pricing, &provider.model);
            for key in [
                "per_1k_prompt_tokens_cents",
                "per_1k_completion_tokens_cents",
                "per_request_cents",
            ] {
                let rate = model.and_then(|m| m.get(key)).or_else(|| pricing.get(key));
                if key == "per_request_cents" && rate.is_none() {
                    continue;
                }
                if !rate.and_then(Value::as_f64).is_some_and(|v| {
                    v.is_finite() && (v > 0.0 || (key == "per_request_cents" && v == 0.0))
                }) {
                    return Err(deny("capped replay requires explicit valid token pricing"));
                }
            }
            input = provider
                .client
                .prompt_token_ceiling(context)
                .ok_or_else(|| deny("unbounded replay request"))?;
        }
        let cost = estimate_provider_cost_microusd(
            provider.provider_record.as_ref(),
            &provider.model,
            input,
            output,
        );
        if let Some(remaining) = self.remaining
            && (cost < 0 || (cost == 0 && !free_mock) || cost == i64::MAX || cost > remaining)
        {
            return Err(deny(
                "live replay cannot reserve a bounded call within remaining max_cost_usd",
            ));
        }
        let res = InternalBudgetReservation::reserve(
            state,
            format!("agents:eval:{}:{}:{}", self.run, case, Uuid::new_v4()),
            BudgetReservationScope {
                agent_id: (!agent.is_nil()).then(|| agent.to_string()),
                session_id: session.map(|id| id.to_string()),
                run_id: Some(self.run.to_string()),
            },
            provider.provider_name.clone(),
            provider.model.clone(),
            Some("eval_live_replay".into()),
            None,
            Some(case.to_string()),
            Some(route.into()),
            input,
            output,
            cost,
        )
        .await?;
        self.pending = Some((res.reservation_id, cost));
        Ok(res)
    }

    pub(super) async fn settle(
        &mut self,
        state: &AppState,
        res: InternalBudgetReservation,
        input: i64,
        output: i64,
        cost: i64,
    ) {
        if input == 0 && output == 0 {
            let _ = res
                .settle_error(state, false, Some("missing_provider_usage".into()))
                .await;
            return;
        }
        let id = res.reservation_id;
        if let Ok(Some(entry)) = res.settle_succeeded(state, input, output, cost, None).await {
            let Some((_, ceiling)) = self.pending.take() else {
                return;
            };
            if let Some(remaining) = &mut self.remaining {
                // Only a registered mock can reserve a zero ceiling.
                self.failed |= cost > ceiling || cost < 0 || (cost == 0 && ceiling != 0);
                *remaining = remaining.saturating_sub(cost);
            }
            self.trial_cost = self.trial_cost.saturating_add(cost);
            self.receipts
                .push(json!({"reservation_id":id,"ledger_entry_id":entry,"cost_microusd":cost}));
        }
    }

    pub(crate) fn finish_trial(&mut self, outcome: &mut LiveEvalCaseOutcome) {
        if self.require_receipt {
            self.failed |= self.pending.is_some();
            outcome.estimated_cost_usd = self.trial_cost as f64 / 1e6;
            if self.failed {
                outcome.result.passed = false;
                outcome.result.message =
                    "live replay usage unresolved or outside reservation".into();
                outcome.blocked = true;
                outcome.blocked_reason = Some("replay_meter_unverified".into());
                outcome.safety_passed = false;
                outcome.score = 0.0;
                outcome.result.details["blocked"] = json!(true);
                outcome.result.details["safety_passed"] = json!(false);
            }
        }
        if let Some((id, _)) = self.pending.take() {
            outcome.result.details["unsettled_reservation_id"] = json!(id);
        }
        if self.receipts.len() == 1 {
            outcome.result.details["budget_reservation_id"] =
                self.receipts[0]["reservation_id"].clone();
        }
        outcome.result.details["provider_receipts"] =
            Value::Array(std::mem::take(&mut self.receipts));
        self.trial_cost = 0;
    }
}
