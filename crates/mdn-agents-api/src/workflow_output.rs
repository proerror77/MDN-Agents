use std::path::Path;

use serde_json::{Value, json};
use uuid::Uuid;

use crate::{AppError, AppState, WorkflowPackBinding, WorkflowStepRun, normalized_json_sha256};

fn compile(schema: &Value) -> Result<jsonschema::Validator, AppError> {
    jsonschema::validator_for(schema).map_err(|error| {
        AppError::bad_request(format!("invalid workflow step output_schema: {error}"))
    })
}

pub(crate) fn validate_schema(schema: &Value) -> Result<(), AppError> {
    compile(schema).map(drop)
}

pub(crate) fn validate_step_output(schema: &Value, output: Option<&Value>) -> Result<(), AppError> {
    let output =
        output.ok_or_else(|| AppError::bad_request("typed workflow step requires a result"))?;
    compile(schema)?.validate(output).map_err(|error| {
        // A validation error can contain the entire submitted document. Return locations only.
        AppError::bad_request(format!(
            "workflow step result at '{}' does not satisfy output_schema at '{}'",
            error.instance_path(),
            error.schema_path(),
        ))
    })
}

pub(crate) fn load_pack_output_schema(
    package_dir: &Path,
    bindings: &[WorkflowPackBinding],
    name: &str,
) -> Result<Value, AppError> {
    let binding = bindings
        .iter()
        .find(|binding| binding.binding_type == "schema" && binding.binding_key == name)
        .ok_or_else(|| {
            AppError::bad_request(format!(
                "workflow pack has no output schema binding for {name}"
            ))
        })?;
    let path = binding.source_path.as_deref().ok_or_else(|| {
        AppError::bad_request("workflow output schema binding has no source path")
    })?;
    let path = package_dir
        .join(path)
        .canonicalize()
        .map_err(|_| AppError::bad_request("workflow output schema source is unavailable"))?;
    if !path.starts_with(package_dir.canonicalize()?) {
        return Err(AppError::bad_request(
            "workflow output schema path escapes its package",
        ));
    }
    let source = std::fs::read_to_string(path)?;
    let expected_digest = binding.materialized_payload["source_digest"]
        .as_str()
        .ok_or_else(|| {
            AppError::bad_request("workflow output schema binding has no source digest")
        })?;
    if normalized_json_sha256(&json!(source)) != expected_digest {
        return Err(AppError::bad_request(format!(
            "workflow output schema {name} differs from its installed digest"
        )));
    }
    let schema: Value = serde_json::from_str(&source)?;
    compile(&schema)?;
    Ok(schema)
}

async fn resolve_output_schema(
    state: &AppState,
    installation_id: Option<Uuid>,
    declaration: &Value,
) -> Result<Value, AppError> {
    if let Some(name) = declaration.as_str() {
        let id = installation_id.ok_or_else(|| {
            AppError::bad_request("a named workflow output schema requires a pack installation")
        })?;
        let installation = state.get_workflow_pack_installation(id).await?;
        let (_, package_dir) =
            crate::workflow_pack_manifest_and_dir_from_installation(&installation)?;
        let bindings = state.list_workflow_pack_bindings(id).await?;
        return load_pack_output_schema(&package_dir, &bindings, name);
    }
    compile(declaration)?;
    Ok(declaration.clone())
}

pub(crate) async fn pin_graph_step_schema(
    state: &AppState,
    installation_id: Option<Uuid>,
    graph_step: &mut Value,
) -> Result<(), AppError> {
    if let Some(declaration) = graph_step.get("output_schema") {
        graph_step["output_schema"] =
            resolve_output_schema(state, installation_id, declaration).await?;
    }
    Ok(())
}

pub(crate) async fn pin_definition_schemas(
    state: &AppState,
    installation_id: Option<Uuid>,
    graph: &mut Value,
) -> Result<(), AppError> {
    if let Some(steps) = graph.get_mut("steps").and_then(Value::as_array_mut) {
        for step in steps {
            if step.get("output_schema").is_some_and(Value::is_string) {
                pin_graph_step_schema(state, installation_id, step).await?;
            }
        }
    }
    Ok(())
}

pub(crate) async fn step_output_schema(
    state: &AppState,
    step: &WorkflowStepRun,
) -> Result<Option<Value>, AppError> {
    let Some(declaration) = step.input_payload.pointer("/graph_step/output_schema") else {
        return Ok(None);
    };
    if !declaration.is_string() {
        compile(declaration)?;
        return Ok(Some(declaration.clone()));
    }
    // Older pack steps stored the schema name. Resolve only the original installation binding.
    let run = state.get_workflow_run(step.workflow_run_id).await?;
    resolve_output_schema(state, run.pack_installation_id, declaration)
        .await
        .map(Some)
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;

    #[test]
    fn named_output_schema_uses_the_bytes_bound_at_installation() {
        let package = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../packs/aip-evolve");
        let path = "schemas/evolve_run_input.schema.json";
        let source = std::fs::read_to_string(package.join(path)).unwrap();
        let now = Utc::now();
        let mut binding = WorkflowPackBinding {
            id: Uuid::new_v4(),
            installation_id: Uuid::new_v4(),
            pack_id: "aip-evolve".into(),
            pack_version: "1".into(),
            binding_type: "schema".into(),
            binding_key: "evolve-run-input".into(),
            source_path: Some(path.into()),
            target_kind: "schema_contract".into(),
            target_id: None,
            status: "released".into(),
            materialized_payload: json!({"source_digest": normalized_json_sha256(&json!(source))}),
            created_at: now,
            updated_at: now,
        };
        let schema =
            load_pack_output_schema(&package, std::slice::from_ref(&binding), "evolve-run-input")
                .unwrap();
        assert_eq!(schema, serde_json::from_str::<Value>(&source).unwrap());
        binding.materialized_payload["source_digest"] = json!("sha256:changed");
        assert!(
            load_pack_output_schema(&package, &[binding], "evolve-run-input")
                .unwrap_err()
                .message
                .contains("digest")
        );
    }

    #[test]
    fn typed_outputs_require_an_executor_that_reports_business_results() {
        let native =
            json!({"key": "decision", "type": "agent", "output_schema": {"type": "boolean"}});
        let typed = json!({"steps": [native]});
        let binding = |strategy: &str, graph: &Value| {
            crate::validate_workflow_execution_binding(
                strategy,
                Some("codex_cli"),
                &json!({}),
                graph,
            )
        };
        assert!(binding("native_steps", &typed).is_ok());
        assert!(
            binding("delegated_runtime", &typed)
                .unwrap_err()
                .message
                .contains("output_schema")
        );
        let delegated_step =
            json!({"steps":[{"key":"decision","type":"delegated_runtime","output_schema":true}]});
        assert!(binding("native_steps", &delegated_step).is_err());
        let mut compensation = json!({"steps":[{"key":"restore","type":"rollback_adapter","on_failure_of":"job","output_schema":true}]});
        assert!(binding("native_steps", &compensation).is_err());
        compensation["steps"][0]
            .as_object_mut()
            .unwrap()
            .remove("output_schema");
        assert!(binding("native_steps", &compensation).is_ok());
        assert!(binding("delegated_runtime", &json!({"steps":[{"type":"agent"}]})).is_ok());
    }

    #[test]
    fn missing_output_differs_from_a_declared_json_null() {
        let schema = json!({"type": "null"});
        assert!(validate_step_output(&schema, None).is_err());
        assert!(validate_step_output(&schema, Some(&Value::Null)).is_ok());
        assert!(validate_step_output(&json!({"type":"invalid"}), Some(&Value::Null)).is_err());
    }
}
