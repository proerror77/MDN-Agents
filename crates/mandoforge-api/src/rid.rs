use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::AppError;

pub(crate) const MDN_RID_PREFIX: &str = "rid.mdn";
pub(crate) const DEFAULT_RID_INSTANCE: &str = "main";

pub(crate) const FOUNDRY_RID_TYPES: &[&str] = &[
    "ontology",
    "object-type",
    "property",
    "derived-property",
    "interface",
    "data-source",
    "data-connection",
    "pipeline",
    "compute-endpoint",
    "function",
    "action",
    "agent-profile",
    "process",
    "decision-policy",
    "automation-rule",
    "candidate-bundle",
    "solution-installation",
];

pub(crate) const AGENTS_RID_TYPES: &[&str] = &[
    "agent",
    "agent-version",
    "eval-dataset",
    "eval-run",
    "evolve-proposal",
    "workflow-definition",
    "workflow-run",
    "mcp-server",
    "policy-revision",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum MdnRidService {
    Foundry,
    Agents,
}

impl MdnRidService {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Foundry => "foundry",
            Self::Agents => "agents",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ParsedMdnRid {
    pub(crate) rid: String,
    pub(crate) service: MdnRidService,
    pub(crate) instance: String,
    pub(crate) resource_type: String,
    pub(crate) locator: String,
}

fn is_valid_instance(value: &str) -> bool {
    let bytes = value.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 32
        && (bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit())
        && bytes
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-')
}

fn is_valid_locator(value: &str) -> bool {
    let bytes = value.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 240
        && bytes[0].is_ascii_alphanumeric()
        && !value.contains("..")
        && bytes
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || matches!(*b, b'_' | b'.' | b':' | b'-'))
}

fn is_valid_segment(value: &str) -> bool {
    !value.contains('.') && is_valid_locator(value)
}

pub(crate) fn build_mdn_rid(
    service: MdnRidService,
    instance: Option<&str>,
    resource_type: &str,
    locator: &str,
) -> Result<String, AppError> {
    let instance = instance
        .unwrap_or(DEFAULT_RID_INSTANCE)
        .trim()
        .to_ascii_lowercase();
    if !is_valid_instance(&instance) {
        return Err(AppError::bad_request(format!(
            "invalid MDN RID instance '{instance}'"
        )));
    }
    let valid_types = match service {
        MdnRidService::Foundry => FOUNDRY_RID_TYPES,
        MdnRidService::Agents => AGENTS_RID_TYPES,
    };
    if !valid_types.contains(&resource_type) {
        return Err(AppError::bad_request(format!(
            "invalid {} MDN RID type '{resource_type}'",
            service.as_str()
        )));
    }
    let locator = locator.trim();
    if !is_valid_locator(locator) {
        return Err(AppError::bad_request(format!(
            "invalid MDN RID locator '{locator}'"
        )));
    }
    Ok(format!(
        "{MDN_RID_PREFIX}.{}.{instance}.{resource_type}.{locator}",
        service.as_str()
    ))
}

pub(crate) fn parse_mdn_rid(raw: &str) -> Option<ParsedMdnRid> {
    let trimmed = raw.trim();
    let rest = trimmed.strip_prefix("rid.mdn.")?;
    let (service_str, after_service) = rest.split_once('.')?;
    let service = match service_str {
        "foundry" => MdnRidService::Foundry,
        "agents" => MdnRidService::Agents,
        _ => return None,
    };
    let (instance, after_instance) = after_service.split_once('.')?;
    if !is_valid_instance(instance) {
        return None;
    }
    let (resource_type, locator) = after_instance.split_once('.')?;
    let valid_types = match service {
        MdnRidService::Foundry => FOUNDRY_RID_TYPES,
        MdnRidService::Agents => AGENTS_RID_TYPES,
    };
    if !valid_types.contains(&resource_type) || !is_valid_locator(locator) {
        return None;
    }
    Some(ParsedMdnRid {
        rid: trimmed.to_string(),
        service,
        instance: instance.to_string(),
        resource_type: resource_type.to_string(),
        locator: locator.to_string(),
    })
}

#[allow(dead_code)]
pub(crate) fn is_valid_mdn_rid(raw: &str) -> bool {
    parse_mdn_rid(raw).is_some()
}

pub(crate) fn agents_agent_rid(agent_id: Uuid) -> String {
    format!("{MDN_RID_PREFIX}.agents.{DEFAULT_RID_INSTANCE}.agent.{agent_id}")
}

pub(crate) fn agents_agent_version_rid(version_id: Uuid) -> String {
    format!("{MDN_RID_PREFIX}.agents.{DEFAULT_RID_INSTANCE}.agent-version.{version_id}")
}

pub(crate) fn agents_policy_revision_rid(policy_revision_id: Uuid) -> String {
    format!("{MDN_RID_PREFIX}.agents.{DEFAULT_RID_INSTANCE}.policy-revision.{policy_revision_id}")
}

pub(crate) fn foundry_candidate_bundle_rid(bundle_digest: &str) -> Option<String> {
    foundry_id_rid("candidate-bundle", bundle_digest)
}

pub(crate) fn agents_eval_dataset_rid(dataset_id: Uuid) -> String {
    format!("{MDN_RID_PREFIX}.agents.{DEFAULT_RID_INSTANCE}.eval-dataset.{dataset_id}")
}

pub(crate) fn agents_eval_run_rid(eval_run_id: Uuid) -> String {
    format!("{MDN_RID_PREFIX}.agents.{DEFAULT_RID_INSTANCE}.eval-run.{eval_run_id}")
}

pub(crate) fn agents_workflow_definition_rid(workflow_definition_id: Uuid) -> String {
    format!(
        "{MDN_RID_PREFIX}.agents.{DEFAULT_RID_INSTANCE}.workflow-definition.{workflow_definition_id}"
    )
}

pub(crate) fn agents_mcp_server_rid(server_id: Uuid) -> String {
    format!("{MDN_RID_PREFIX}.agents.{DEFAULT_RID_INSTANCE}.mcp-server.{server_id}")
}

pub(crate) fn foundry_scoped_rid(
    resource_type: &str,
    ontology: &str,
    name: &str,
) -> Option<String> {
    let ontology = ontology.trim();
    let name = name.trim();
    if !is_valid_segment(ontology) || !is_valid_segment(name) {
        return None;
    }
    build_mdn_rid(
        MdnRidService::Foundry,
        None,
        resource_type,
        &format!("{ontology}.{name}"),
    )
    .ok()
}

pub(crate) fn foundry_property_rid(
    resource_type: &str,
    ontology: &str,
    object_type: &str,
    property: &str,
) -> Option<String> {
    let ontology = ontology.trim();
    let object_type = object_type.trim();
    let property = property.trim();
    if !is_valid_segment(ontology) || !is_valid_segment(object_type) || !is_valid_segment(property)
    {
        return None;
    }
    build_mdn_rid(
        MdnRidService::Foundry,
        None,
        resource_type,
        &format!("{ontology}.{object_type}.{property}"),
    )
    .ok()
}

pub(crate) fn foundry_id_rid(resource_type: &str, id: &str) -> Option<String> {
    let id = id.trim();
    if !is_valid_segment(id) {
        return None;
    }
    build_mdn_rid(MdnRidService::Foundry, None, resource_type, id).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mdn_rid_matches_foundry_format_and_rejects_malformed() {
        let fn_rid = foundry_scoped_rid("function", "CatalogOps", "ScoreDelayRisk").unwrap();
        assert_eq!(
            fn_rid,
            "rid.mdn.foundry.main.function.CatalogOps.ScoreDelayRisk"
        );
        let parsed = parse_mdn_rid(&fn_rid).unwrap();
        assert_eq!(parsed.service, MdnRidService::Foundry);
        assert_eq!(parsed.instance, "main");
        assert_eq!(parsed.resource_type, "function");
        assert_eq!(parsed.locator, "CatalogOps.ScoreDelayRisk");

        let agent_id = Uuid::parse_str("00000000-0000-4000-8000-000000000001").unwrap();
        let agent_rid = agents_agent_rid(agent_id);
        assert_eq!(
            agent_rid,
            "rid.mdn.agents.main.agent.00000000-0000-4000-8000-000000000001"
        );
        assert_eq!(
            parse_mdn_rid(&agent_rid).unwrap().service,
            MdnRidService::Agents
        );

        assert!(!is_valid_mdn_rid("rid.mdn.foundry.main.agent.abc"));
        assert!(!is_valid_mdn_rid(
            "rid.mdn.agents.main.function.CatalogOps.Fn"
        ));
        assert!(!is_valid_mdn_rid(
            "rid.mdn.forge.main.agent.00000000-0000-4000-8000-000000000001"
        ));
        assert!(!is_valid_mdn_rid(
            "rid.mdn.foundry.main.function.CatalogOps..Bad"
        ));
        assert!(!is_valid_mdn_rid(
            "rid.mdn.foundry.main.function.CatalogOps/Bad"
        ));
    }
}
