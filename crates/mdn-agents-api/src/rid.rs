#[allow(unused_imports)]
pub(crate) use mdn_agents_types::rid::{
    AGENTS_RID_TYPES, DEFAULT_RID_INSTANCE, FOUNDRY_RID_TYPES, MDN_RID_PREFIX, MdnRidService,
    ParsedMdnRid, agents_agent_rid, agents_agent_version_rid, agents_eval_dataset_rid,
    agents_eval_run_rid, agents_evolve_job_rid, agents_mcp_server_rid, agents_policy_revision_rid,
    agents_workflow_definition_rid, foundry_candidate_bundle_rid, foundry_compute_endpoint_rid,
    foundry_endpoint_model_binding_rid, foundry_id_rid, foundry_model_artifact_rid,
    foundry_property_rid, foundry_scoped_rid, foundry_training_run_rid,
    is_foundry_wire_accepted_rid, is_valid_mdn_rid, parse_mdn_rid,
};

use crate::AppError;

#[allow(dead_code)]
pub(crate) fn build_mdn_rid(
    service: MdnRidService,
    instance: Option<&str>,
    resource_type: &str,
    locator: &str,
) -> Result<String, AppError> {
    mdn_agents_types::rid::build_mdn_rid_checked(service, instance, resource_type, locator)
        .map_err(AppError::bad_request)
}
