use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::AppError;

const MAX_STATES: usize = 64;
const MAX_EVENTS: usize = 128;
const MAX_CONTEXT_TYPES: usize = 64;
const MAX_DEFINITION_BYTES: usize = 64 * 1024;
const MAX_INPUT_BYTES: usize = 64 * 1024;

#[derive(Clone, Debug, Serialize)]
pub(crate) struct InteractionContract {
    #[serde(flatten)]
    definition: Definition,
    #[serde(skip)]
    validators: BTreeMap<String, jsonschema::Validator>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Definition {
    states: Vec<String>,
    initial_state: String,
    context_types: BTreeMap<String, Value>,
    events: BTreeMap<String, Transition>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Transition {
    from: Vec<String>,
    to: String,
    context_type: String,
}

impl InteractionContract {
    pub(crate) fn from_config(config: &Value) -> Result<Option<Self>, AppError> {
        config
            .get("session_interaction")
            .map(Self::from_declaration)
            .transpose()
    }

    pub(crate) fn from_declaration(value: &Value) -> Result<Self, AppError> {
        if serde_json::to_vec(value)?.len() > MAX_DEFINITION_BYTES {
            return Err(AppError::bad_request(
                "session interaction definition exceeds 64 KiB",
            ));
        }
        let definition: Definition = serde_json::from_value(value.clone()).map_err(|err| {
            AppError::bad_request(format!("invalid session interaction definition: {err}"))
        })?;
        let states: BTreeSet<_> = definition.states.iter().collect();
        if states.is_empty()
            || states.len() > MAX_STATES
            || states.len() != definition.states.len()
            || states.iter().any(|name| !valid_name(name))
            || !states.contains(&definition.initial_state)
        {
            return Err(AppError::bad_request(
                "session interaction must declare 1–64 distinct named states including initial_state",
            ));
        }
        if definition.context_types.is_empty() || definition.context_types.len() > MAX_CONTEXT_TYPES
        {
            return Err(AppError::bad_request(
                "session interaction must declare 1–64 context types",
            ));
        }
        let mut validators = BTreeMap::new();
        for (name, schema) in &definition.context_types {
            if !valid_name(name) {
                return Err(AppError::bad_request(
                    "invalid session interaction context type name",
                ));
            }
            let validator = jsonschema::validator_for(schema).map_err(|_| {
                AppError::bad_request(format!(
                    "invalid JSON Schema for session interaction context type {name}"
                ))
            })?;
            validators.insert(name.clone(), validator);
        }
        if definition.events.is_empty() || definition.events.len() > MAX_EVENTS {
            return Err(AppError::bad_request(
                "session interaction must declare 1–128 events",
            ));
        }
        for (name, transition) in &definition.events {
            if !valid_event_name(name) {
                return Err(AppError::bad_request(format!(
                    "invalid or reserved session interaction event name: {name}"
                )));
            }
            let origins: BTreeSet<_> = transition.from.iter().collect();
            if origins.is_empty()
                || origins.len() != transition.from.len()
                || !origins.is_subset(&states)
                || !states.contains(&transition.to)
                || !definition
                    .context_types
                    .contains_key(&transition.context_type)
            {
                return Err(AppError::bad_request(format!(
                    "invalid state or context type for session interaction event {name}"
                )));
            }
        }
        Ok(Self {
            definition,
            validators,
        })
    }

    pub(crate) fn initial_state(&self) -> &str {
        &self.definition.initial_state
    }

    pub(crate) fn allowed_events(&self, state: &str) -> Vec<String> {
        self.definition
            .events
            .iter()
            .filter(|(_, transition)| transition.from.iter().any(|origin| origin == state))
            .map(|(name, _)| name.clone())
            .collect()
    }

    pub(crate) fn apply(
        &self,
        previous_state: Option<&str>,
        event_name: &str,
        input: &Value,
    ) -> Result<(&str, &str), AppError> {
        let transition = self
            .definition
            .events
            .get(event_name)
            .ok_or_else(|| AppError::bad_request("undeclared session interaction event"))?;
        let state = previous_state.unwrap_or(self.initial_state());
        if !transition.from.iter().any(|origin| origin == state) {
            return Err(AppError::conflict(
                "event is unavailable in the current session interaction state",
            ));
        }
        if serde_json::to_vec(input)?.len() > MAX_INPUT_BYTES {
            return Err(AppError::bad_request(
                "session interaction input exceeds 64 KiB",
            ));
        }
        if !self.validators[&transition.context_type].is_valid(input) {
            return Err(AppError::bad_request(format!(
                "input does not match context type {}",
                transition.context_type
            )));
        }
        Ok((&transition.to, &transition.context_type))
    }
}

fn valid_name(name: &str) -> bool {
    name.len() <= 64
        && name.as_bytes().first().is_some_and(u8::is_ascii_alphabetic)
        && name
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-'))
}

fn valid_event_name(name: &str) -> bool {
    let Some((namespace, _)) = name.split_once('.') else {
        return false;
    };
    name.len() <= 128
        && name.split('.').all(valid_name)
        && !matches!(
            namespace.to_ascii_lowercase().as_str(),
            "user"
                | "agent"
                | "assistant"
                | "system"
                | "session"
                | "session_loop"
                | "thread"
                | "turn"
                | "runtime"
                | "runtime_adapter"
                | "tool"
                | "execution"
                | "approval"
                | "approval_commit_token"
                | "workflow"
                | "workflow_pack"
                | "workflow_step_run"
                | "workflow_transition"
                | "task"
                | "task_grant"
                | "worker"
                | "provider"
                | "policy"
                | "agent_handoff"
                | "artifact"
                | "mcp"
                | "native"
                | "context_packet"
                | "environment"
                | "remote_computer"
                | "scheduler"
                | "agent_cli"
                | "agent_inbox"
                | "codex"
                | "codex_app_server"
                | "llm"
                | "span"
                | "memory_writeback"
                | "semantic_context"
                | "semantic_link"
                | "semantic_links"
                | "semantic_object"
                | "semantic_objects"
                | "semantic_synthesis"
                | "delegated_runtime"
                | "runtime_bridge"
                | "workflow_run"
                | "session_interaction"
        )
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn quote() -> Value {
        json!({
            "states": ["open", "review", "ready"], "initial_state": "open",
            "context_types": {"Amount": {"type": "integer", "minimum": 1}},
            "events": {
                "quote.adjust": {"from":["open", "review"], "to":"review", "context_type":"Amount"},
                "quote.confirm": {"from":["review"], "to":"ready", "context_type":"Amount"}
            }
        })
    }

    #[test]
    fn transitions_validate_the_state_and_typed_input() {
        let original = quote();
        let contract = InteractionContract::from_declaration(&original).unwrap();
        assert_eq!(serde_json::to_value(&contract).unwrap(), original);
        assert_eq!(
            contract.allowed_events(contract.initial_state()),
            ["quote.adjust"]
        );
        assert!(contract.apply(None, "quote.confirm", &json!(20)).is_err());
        assert!(contract.apply(None, "quote.adjust", &json!(0)).is_err());
        let (next, context_type) = contract.apply(None, "quote.adjust", &json!(20)).unwrap();
        assert_eq!((next, context_type), ("review", "Amount"));
        assert_eq!(
            contract
                .apply(Some(next), "quote.confirm", &json!(20))
                .unwrap(),
            ("ready", "Amount")
        );
        assert!(contract.allowed_events("ready").is_empty());
        assert!(
            contract
                .apply(Some("ready"), "quote.new", &json!(1))
                .is_err()
        );
    }

    #[test]
    fn declarations_reject_bad_references_and_reserved_platform_events() {
        let event = quote()["events"]["quote.adjust"].clone();
        for name in [
            "approval.approved",
            "User.message",
            "runtime.step",
            "quote..bad",
        ] {
            let mut config = quote();
            config["events"] = json!({name: event});
            assert!(
                InteractionContract::from_declaration(&config).is_err(),
                "{name}"
            );
        }
        for (field, invalid) in [
            ("from", json!(["unknown"])),
            ("to", json!("unknown")),
            ("context_type", json!("unknown")),
            ("tool", json!("shell.exec")),
        ] {
            let mut config = quote();
            config["events"]["quote.adjust"][field] = invalid;
            assert!(
                InteractionContract::from_declaration(&config).is_err(),
                "{field}"
            );
        }
        let mut invalid = quote();
        invalid["context_types"]["Amount"] = json!({"type":"nonsense"});
        assert!(InteractionContract::from_declaration(&invalid).is_err());
        assert!(
            InteractionContract::from_config(&json!({}))
                .unwrap()
                .is_none()
        );
    }
}
