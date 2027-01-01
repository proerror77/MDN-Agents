use super::session_creator_tests::{ALICE, create_agent, created};
use super::*;

async fn check_direct_session_start(state: AppState) {
    let app = build_router(state.clone());
    let agent = create_agent(&app, json!({})).await;
    let session = created(
        &app,
        "/api/sessions",
        json!({"agent_id":agent["id"],"title":"Direct conversation","message":"Read the brief"}),
        ALICE,
    )
    .await;
    let id: Uuid = serde_json::from_value(session["id"].clone()).unwrap();
    let (run, grant) = crate::workflow_task_grants::active_task_grant_for_session(&state, id)
        .await
        .unwrap()
        .expect("direct session must have a run and an active root grant");
    assert_eq!(run.primary_session_id, id);
    assert_eq!(run.root_task_grant_id, Some(grant.id));
    assert_eq!(run.execution_strategy, "native_steps");
    assert!(json!(run)["workflow_definition_id"].is_null());
    let events = state.list_events(id).await.unwrap();
    let issued = events
        .iter()
        .find(|e| e.event_type == "task_grant.issued")
        .unwrap();
    assert_eq!(issued.payload["task_grant_id"], json!(grant.id));
    let mut messages = events.iter().filter(|e| e.event_type == "user.message");
    assert!(issued.seq < messages.next().unwrap().seq);
    assert!(messages.next().is_none());
}

#[tokio::test]
async fn direct_session_has_a_grant_before_its_first_message() {
    Box::pin(check_direct_session_start(test_state_with_worker(
        Arc::new(InlineExecutionWorker),
    )))
    .await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_direct_session_has_a_grant_before_its_first_message() {
    let state = workflow_store_postgres_tests::postgres_workflow_store_state().await;
    Box::pin(check_direct_session_start(state)).await;
}
