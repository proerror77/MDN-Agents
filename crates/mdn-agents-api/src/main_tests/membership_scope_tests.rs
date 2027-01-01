use super::session_creator_tests::{created, send};
use super::*;

#[path = "work_item_scope_tests.rs"]
mod work_item_scope_tests;

const RUNS: &str = "/api/workflow-runs";
const TOOL: &str = "/api/tools/approval.request/execute";
const INGRESS: &str = "membership-scope-test-ingress-only";

fn ingress() -> [EnvVarGuard; 4] {
    [
        EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "0"),
        EnvVarGuard::remove("MDN_AGENTS_DEV_ADMIN_TOKEN"),
        EnvVarGuard::set("MDN_AGENTS_TRUST_X_MDN_AGENTS_SUBJECT", "true"),
        EnvVarGuard::set("MDN_AGENTS_TRUSTED_INGRESS_TOKEN", INGRESS),
    ]
}

fn as_user(subject: &str) -> [(&str, &str); 2] {
    [
        ("x-mdn-agents-subject", subject),
        ("authorization", "Bearer membership-scope-test-ingress-only"),
    ]
}

fn id(value: &Value) -> Uuid {
    serde_json::from_value(value.clone()).unwrap()
}

struct Fixture {
    state: AppState,
    app: Router,
    org: Uuid,
    team: Uuid,
    a: Uuid,
    b: Uuid,
}

impl Fixture {
    async fn new(state: AppState) -> Self {
        let org = state
            .create_organization(
                CreateOrganization {
                    name: "Membership scope".into(),
                    slug: Uuid::new_v4().to_string(),
                },
                None,
            )
            .await
            .unwrap()
            .id;
        state
            .create_membership(
                org,
                CreateMembership {
                    user_id: "owner".into(),
                    role: "admin".into(),
                    team_id: None,
                    project_id: None,
                },
            )
            .await
            .unwrap();
        let app = build_router(state.clone());
        let owner = as_user("owner");
        let team = created(
            &app,
            &format!("/api/organizations/{org}/teams"),
            json!({"name":"Team","slug":"team"}),
            &owner,
        )
        .await;
        let team = id(&team["id"]);
        created(
            &app,
            &format!("/api/teams/{team}/provider-access"),
            json!({"provider_name":"mock","model_allowlist":["mock-1"]}),
            &owner,
        )
        .await;
        let path = format!("/api/teams/{team}/projects");
        let a = created(&app, &path, json!({"name":"A","slug":"a"}), &owner).await;
        let b = created(&app, &path, json!({"name":"B","slug":"b"}), &owner).await;
        Self {
            state,
            app,
            org,
            team,
            a: id(&a["id"]),
            b: id(&b["id"]),
        }
    }

    async fn member(&self, user: &str, role: &str, team: Option<Uuid>, project: Option<Uuid>) {
        created(
            &self.app,
            &format!("/api/organizations/{}/memberships", self.org),
            json!({"user_id":user,"role":role,"team_id":team,"project_id":project}),
            &as_user("owner"),
        )
        .await;
    }

    async fn agent(&self, team: Option<Uuid>, project: Option<Uuid>) -> Uuid {
        let agent = created(
            &self.app,
            "/api/agents",
            json!({
                "name":Uuid::new_v4().to_string(), "provider":"mock","model":"mock-1",
                "tools":["approval.request","file.write","file.read"],"team_id":team,"project_id":project
            }),
            &as_user("owner"),
        )
        .await;
        id(&agent["id"])
    }

    async fn workflow(&self, agent: Uuid) -> Value {
        let definition = created(
            &self.app,
            "/api/workflow-definitions",
            json!({
                "name":"Review","entrypoint":Uuid::new_v4().to_string(),"release_state":"released",
                "default_agent_id":agent,"handoff_rules":{"root_task_grant":{"tool_scope":{
                    "read":[],"write":["approval.request"],"external_write":[]
                }}}
            }),
            &as_user("owner"),
        )
        .await;
        json!({"workflow_definition_id":definition["id"]})
    }

    async fn counts(&self) -> [usize; 7] {
        [
            self.state.list_sessions().await.unwrap().len(),
            self.state.list_all_events().await.unwrap().len(),
            self.state.list_session_loop_jobs().await.unwrap().len(),
            self.state.list_tool_calls(None).await.unwrap().len(),
            self.state.list_approvals().await.unwrap().len(),
            self.state.list_workflow_runs().await.unwrap().len(),
            self.state.list_audit_logs(None).await.unwrap().len(),
        ]
    }

    async fn project_actions(&self) {
        let user = as_user("desk");
        let team = Some(self.team);
        self.member("desk", "operator", team, Some(self.a)).await;
        self.member("desk", "viewer", team, Some(self.b)).await;
        for (project, expected) in [(self.a, StatusCode::OK), (self.b, StatusCode::FORBIDDEN)] {
            let agent = self.agent(team, Some(project)).await;
            let body = self.workflow(agent).await;
            let run = created(&self.app, RUNS, body.clone(), &as_user("owner")).await;
            let run_id = id(&run["id"]);
            let session = id(&run["primary_session_id"]);
            let path = format!("/api/sessions/{session}");
            let (status, _) = send(&self.app, "GET", &path, Value::Null, &user).await;
            assert_eq!(status, StatusCode::OK);
            for (list, target) in [("/api/agents", agent), ("/api/sessions", session)] {
                let (status, rows) = send(&self.app, "GET", list, Value::Null, &user).await;
                assert_eq!(status, StatusCode::OK);
                assert!(
                    rows.as_array()
                        .unwrap()
                        .iter()
                        .any(|row| id(&row["id"]) == target)
                );
            }

            let before = self.counts().await;
            let mut statuses = Vec::new();
            for (path, payload) in [
                ("/api/sessions".into(), json!({"agent_id":agent})),
                (format!("{path}/messages"), json!({"message":"Review"})),
                (
                    TOOL.into(),
                    json!({"session_id":session,"task_grant_id":run["root_task_grant_id"],
                    "args":{"action":"manual.review"}}),
                ),
                (RUNS.into(), body),
                (
                    format!("{RUNS}/{run_id}/scheduled-steps/run-due"),
                    json!({}),
                ),
                (format!("{RUNS}/{run_id}/cancel"), json!({})),
            ] {
                let (status, _) = send(&self.app, "POST", &path, payload, &user).await;
                statuses.push(status);
            }
            assert_eq!(statuses, [expected; 6]);
            let saved = self.state.get_workflow_run(run_id).await.unwrap();
            if expected == StatusCode::FORBIDDEN {
                assert_eq!(self.counts().await, before);
                assert_eq!(saved.status, run["status"]);
                assert_eq!(
                    self.state
                        .get_session(session)
                        .await
                        .unwrap()
                        .acts_for
                        .as_deref(),
                    Some("owner")
                );
            } else {
                assert_eq!(saved.status, "cancelled");
                assert!(
                    !self
                        .state
                        .list_tool_calls(Some(session))
                        .await
                        .unwrap()
                        .is_empty()
                );
            }
        }
    }

    async fn covering_roles(&self) {
        let team = Some(self.team);
        let b = Some(self.b);
        self.member("org-wide", "operator", None, None).await;
        self.member("org-wide", "viewer", team, b).await;
        self.member("team-wide", "operator", team, None).await;
        self.member("team-view", "operator", team, Some(self.a))
            .await;
        self.member("team-view", "viewer", team, None).await;
        let project_agent = self.agent(team, b).await;
        let team_agent = self.agent(team, None).await;
        let unscoped = self.agent(None, None).await;
        for (user, agent) in [
            ("org-wide", project_agent),
            ("team-wide", project_agent),
            ("team-wide", team_agent),
            ("team-view", unscoped),
        ] {
            created(
                &self.app,
                "/api/sessions",
                json!({"agent_id":agent}),
                &as_user(user),
            )
            .await;
        }
        let (status, _) = send(
            &self.app,
            "POST",
            "/api/sessions",
            json!({"agent_id":team_agent}),
            &as_user("team-view"),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);
    }

    async fn private_session(&self, project: Uuid) -> Uuid {
        let team = Some(self.team);
        let project = Some(project);
        self.member("creator", "operator", team, project).await;
        let agent = self.agent(team, project).await;
        let session = created(
            &self.app,
            "/api/sessions",
            json!({"agent_id":agent}),
            &as_user("creator"),
        )
        .await;
        id(&session["id"])
    }

    async fn direct_session_access(&self) {
        let session = self.private_session(self.b).await;
        let team = Some(self.team);
        for (user, role, project, allowed) in [
            ("elsewhere", "viewer", self.a, false),
            ("local", "approver", self.b, true),
        ] {
            self.member(user, "operator", team, Some(self.b)).await;
            self.member(user, role, team, Some(project)).await;
            let headers = as_user(user);
            let path = format!("/api/sessions/{session}");
            let (status, _) = send(&self.app, "GET", &path, Value::Null, &headers).await;
            let (list_status, rows) =
                send(&self.app, "GET", "/api/sessions", Value::Null, &headers).await;
            assert_eq!(list_status, StatusCode::OK);
            let listed = rows
                .as_array()
                .unwrap()
                .iter()
                .any(|row| id(&row["id"]) == session);
            assert_eq!(
                (status, listed),
                if allowed {
                    (StatusCode::OK, true)
                } else {
                    (StatusCode::FORBIDDEN, false)
                }
            );
        }
    }

    async fn approval_access(&self) {
        let session = self.private_session(self.b).await;
        let team = Some(self.team);
        self.member("reviewer", "approver", team, Some(self.a))
            .await;
        self.member("reviewer", "viewer", team, Some(self.b)).await;
        let tool = created(
            &self.app,
            TOOL,
            json!({"session_id":session,"args":{"action":"manual.review"}}),
            &as_user("creator"),
        )
        .await;
        let approval = id(&tool["approval_id"]);
        let path = format!("/api/approvals/{approval}/reject");
        let (status, _) = send(&self.app, "POST", &path, json!({}), &as_user("reviewer")).await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert_eq!(
            self.state.get_approval(approval).await.unwrap().status,
            "pending"
        );
        self.member("reviewer", "approver", team, Some(self.b))
            .await;
        created(&self.app, &path, json!({}), &as_user("reviewer")).await;
    }
}

async fn memory() -> Fixture {
    Fixture::new(test_state_with_worker(Arc::new(InlineExecutionWorker))).await
}

#[tokio::test]
async fn project_actions_use_the_role_in_that_project() {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _env = ingress();
    memory().await.project_actions().await;
}

#[tokio::test]
async fn team_and_organization_roles_cover_their_projects() {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _env = ingress();
    memory().await.covering_roles().await;
}

#[tokio::test]
async fn direct_session_detail_and_list_use_the_same_roles() {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _env = ingress();
    memory().await.direct_session_access().await;
}

#[tokio::test]
async fn approval_requires_a_covering_approver() {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _env = ingress();
    memory().await.approval_access().await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_membership_roles_follow_scope() {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _env = ingress();
    let state = workflow_store_postgres_tests::postgres_workflow_store_state().await;
    let fixture = Fixture::new(workflow_start_tests::in_another_tenant(state).await).await;
    fixture.project_actions().await;
    fixture.covering_roles().await;
    fixture.direct_session_access().await;
    fixture.approval_access().await;
}

async fn postgres_operator_sessions(before_direct_runs: bool) -> (Fixture, Uuid, Uuid) {
    let state = workflow_store_postgres_tests::postgres_workflow_store_state().await;
    let f = Fixture::new(workflow_start_tests::in_another_tenant(state).await).await;
    let direct = async |user: &str, role: &str, config: Value| {
        f.member(user, "operator", Some(f.team), Some(f.a)).await;
        let agent = created(
            &f.app,
            "/api/agents",
            json!({
                "name":role, "agent_role":role, "provider":"mock", "model":"mock-1",
                "team_id":f.team, "project_id":f.a, "runtime_config":config
            }),
            &as_user("owner"),
        )
        .await;
        let agent_id = id(&agent["id"]);
        let session = if before_direct_runs {
            // Existing specialist sessions can be reused when neither session
            // has a run. Preserve the original creators of both sessions.
            f.state
                .create_session_with_scope(
                    CreateSession {
                        agent_id,
                        environment_id: None,
                        title: role.into(),
                        message: None,
                    },
                    None,
                    None,
                    None,
                    crate::types::session::SessionOrigin::direct(Some(user.into())),
                )
                .await
                .unwrap()
                .id
        } else {
            let row = created(
                &f.app,
                "/api/sessions",
                json!({"agent_id":agent_id}),
                &as_user(user),
            )
            .await;
            id(&row["id"])
        };
        (agent_id, session)
    };
    let (target, specialist) = direct("bob", "specialist", json!({})).await;
    let config = json!({"handoffs":{"allowed_targets":[{
        "target_agent_id":target,"intents":["review"],"schema_versions":["handoff.v1"],
        "risk_levels":["low"],"approval_required":false
    }]}});
    let (_, source) = direct("alice", "manager", config).await;
    (f, source, specialist)
}

async fn archive_session_agent(f: &Fixture, session: Uuid) {
    set_managed_session_status(&f.state, session, SessionStatus::Terminated, "done")
        .await
        .unwrap();
    let agent = f.state.get_session(session).await.unwrap().agent_id;
    let StoreBackend::Postgres(pool) = &f.state.store else {
        unreachable!()
    };
    let tenant = f.state.tenant_id;
    let mut tx = pool.begin().await.unwrap();
    sqlx::query(&format!("SET LOCAL mandoforge.tenant_id = '{tenant}'"))
        .execute(&mut *tx)
        .await
        .unwrap();
    let result =
        sqlx::query("UPDATE agents SET archived_at = now() WHERE tenant_id = $1 AND id = $2")
            .bind(tenant)
            .bind(agent)
            .execute(&mut *tx)
            .await
            .unwrap();
    assert_eq!(result.rows_affected(), 1);
    tx.commit().await.unwrap();
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_hidden_archived_agent_does_not_break_session_lists() {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _env = ingress();
    let (f, source, specialist) = postgres_operator_sessions(false).await;
    archive_session_agent(&f, source).await;
    for path in ["/api/sessions", "/api/sessions?created_by=bob&limit=1"] {
        let (status, rows) = send(&f.app, "GET", path, Value::Null, &as_user("bob")).await;
        assert_eq!(status, StatusCode::OK, "{path}: {rows}");
        assert_eq!(rows.as_array().unwrap().len(), 1);
        assert_eq!(rows[0]["id"], json!(specialist));
    }
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_hidden_archived_agent_preserves_specialist_handoff_readback() {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _env = ingress();
    let _release = EnvVarGuard::remove("MDN_AGENTS_AGENT_RELEASE_ENFORCEMENT");
    let (f, source, specialist) = postgres_operator_sessions(true).await;
    let target = f.state.get_session(specialist).await.unwrap().agent_id;
    let path = format!("/api/sessions/{source}");
    let alice = as_user("alice");
    let plan = created(&f.app, &format!("{path}/manager-plans"), json!({
        "specialist_agent_id":target, "task_intake":{"goal":"Review a quote"},
        "decomposition":{"steps":["review"]}, "specialist_selection":{"selected_agent_id":target},
        "risk_classification":"low"
    }), &alice).await;
    created(
        &f.app,
        &format!("/api/manager-plans/{}/review", id(&plan["id"])),
        json!({"status":"approved","review":{"status":"approved"}}),
        &alice,
    )
    .await;
    let handoff = created(
        &f.app,
        &format!("{path}/agent-handoffs"),
        json!({
            "target_agent_id":target, "manager_plan_id":plan["id"], "intent":"review",
            "payload":{}, "schema_version":"handoff.v1", "risk_level":"low"
        }),
        &alice,
    )
    .await;
    let base = format!("/api/agent-handoffs/{}", id(&handoff["id"]));
    created(&f.app, &format!("{base}/accept"), json!({}), &alice).await;
    let assignment = created(
        &f.app,
        &format!("{base}/assignment"),
        json!({"specialist_session_id":specialist}),
        &as_user("owner"),
    )
    .await;
    assert_eq!(assignment["specialist_session_id"], json!(specialist));
    archive_session_agent(&f, source).await;
    let (status, row) = send(&f.app, "GET", &base, Value::Null, &as_user("bob")).await;
    assert_eq!(status, StatusCode::OK, "{row}");
    assert_eq!(row["id"], handoff["id"]);
}

#[tokio::test]
async fn new_admin_grants_cannot_name_a_team_or_project() {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _env = ingress();
    let f = memory().await;
    let owner = as_user("owner");
    let mut statuses = Vec::new();
    for project in [None, Some(f.b)] {
        for (route, mut body) in [
            ("memberships", json!({"user_id":"new-admin"})),
            ("invitations", json!({"email":"new-admin@example.invalid"})),
        ] {
            body["role"] = json!(if project.is_some() {
                " admin "
            } else {
                "admin"
            });
            body["team_id"] = json!(f.team);
            body["project_id"] = json!(project);
            let path = format!("/api/organizations/{}/{route}", f.org);
            statuses.push(send(&f.app, "POST", &path, body, &owner).await.0);
        }
    }
    assert_eq!(statuses, [StatusCode::BAD_REQUEST; 4]);
    assert_eq!(f.state.list_memberships(f.org).await.unwrap().len(), 1);
    assert!(
        f.state
            .list_tenant_invitations(f.org)
            .await
            .unwrap()
            .is_empty()
    );
    f.member("new-admin", "admin", None, None).await;
    created(
        &f.app,
        &format!("/api/organizations/{}/invitations", f.org),
        json!({"role":"admin","email":"new-admin@example.invalid"}),
        &owner,
    )
    .await;
}

#[tokio::test]
async fn existing_admin_invitations_still_grant_tenant_access() {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _env = ingress();
    let f = memory().await;
    let invite = f
        .state
        .create_tenant_invitation(
            f.org,
            CreateTenantInvitation {
                team_id: Some(f.team),
                project_id: Some(f.a),
                role: "admin".into(),
                email: "existing@example.invalid".into(),
                expires_in_hours: None,
            },
            "owner".into(),
        )
        .await
        .unwrap();
    let user = as_user("existing");
    let accepted = created(
        &f.app,
        "/api/invitations/accept",
        json!({"token":invite.token}),
        &user,
    )
    .await;
    assert_eq!(accepted["membership"]["project_id"], json!(f.a));
    assert_eq!(accepted["membership"]["role"], "admin");
    let agent = f.agent(Some(f.team), Some(f.b)).await;
    created(&f.app, "/api/sessions", json!({"agent_id":agent}), &user).await;
}

#[tokio::test]
async fn token_and_development_roles_keep_their_own_permissions() {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _env = ingress();
    let f = memory().await;
    let team = Some(f.team);
    f.member("service", "viewer", team, Some(f.b)).await;
    let agent = f.agent(team, Some(f.b)).await;
    let outside = f.agent(team, Some(f.a)).await;
    let workflow = f.workflow(agent).await;
    let run = created(&f.app, RUNS, workflow, &as_user("owner")).await;
    let _worker = EnvVarGuard::set("MDN_AGENTS_WORKER_TOKEN", "test-worker");
    let _subject = EnvVarGuard::set("MDN_AGENTS_WORKER_SUBJECT", "service");
    let cancel = format!("{RUNS}/{}/cancel", id(&run["id"]));
    created(
        &f.app,
        &cancel,
        json!({}),
        &[("authorization", "Bearer test-worker")],
    )
    .await;

    let _token = EnvVarGuard::remove("MDN_AGENTS_TRUSTED_INGRESS_TOKEN");
    let _dev = EnvVarGuard::set("MDN_AGENTS_INSECURE_DEV_AUTH", "1");
    let headers = [
        ("x-mdn-agents-subject", "service"),
        ("x-mdn-agents-roles", "operator"),
    ];
    created(&f.app, "/api/sessions", json!({"agent_id":agent}), &headers).await;
    let (status, _) = send(
        &f.app,
        "POST",
        "/api/sessions",
        json!({"agent_id":outside}),
        &headers,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let _admin = EnvVarGuard::set("MDN_AGENTS_DEV_ADMIN_TOKEN", "test-admin");
    created(
        &f.app,
        "/api/sessions",
        json!({"agent_id":outside}),
        &[("authorization", "Bearer test-admin")],
    )
    .await;
}

#[tokio::test]
async fn execution_job_requires_a_worker_in_the_session_project() {
    check_job_run("execution-jobs").await;
}

#[tokio::test]
async fn session_loop_job_requires_a_worker_in_the_session_project() {
    check_job_run("session-loop-jobs").await;
}

async fn check_job_run(queue: &str) {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _env = ingress();
    let _token = EnvVarGuard::set("MDN_AGENTS_WORKER_TOKEN", "test-worker");
    let _subject = EnvVarGuard::set("MDN_AGENTS_WORKER_SUBJECT", "creator");
    let f = Fixture::new(test_state_with_worker(Arc::new(QueueBackedExecutionWorker))).await;
    let team = Some(f.team);
    f.member("creator", "worker", team, Some(f.a)).await;
    f.member("runner", "worker", team, Some(f.a)).await;
    f.member("runner", "viewer", team, Some(f.b)).await;
    f.member("org-worker", "worker", None, None).await;
    let worker_id = ("x-mdn-agents-worker-id", "runner-1");
    for mut allowed in [
        as_user("org-worker").to_vec(),
        vec![("authorization", "Bearer test-worker")],
    ] {
        // The creator operates B, but only has a worker membership in A.
        let session = f.private_session(f.b).await;
        let job = if queue == "execution-jobs" {
            queue_execution(&f, session).await.id
        } else {
            created(
                &f.app,
                "/api/tools/file.read/execute",
                json!({"session_id":session,"args":{"path":"README.md"}}),
                &as_user("creator"),
            )
            .await;
            f.state
                .list_session_loop_jobs_for_session(session)
                .await
                .unwrap()[0]
                .id
        };
        let path = format!("/api/{queue}/{job}/run");
        for user in ["creator", "runner"] {
            let mut worker = as_user(user).to_vec();
            worker.push(worker_id);
            let (status, body) = send(&f.app, "POST", &path, json!({}), &worker).await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{queue} {user}: {body}");
            if queue == "execution-jobs" {
                assert_eq!(
                    f.state.execution_queue.get(job).await.unwrap().status,
                    ExecutionJobStatus::Queued
                );
            } else {
                assert_eq!(
                    f.state.get_session_loop_job(job).await.unwrap().status,
                    SessionLoopJobStatus::Queued
                );
            }
        }
        allowed.push(worker_id);
        let ran = created(&f.app, &path, json!({}), &allowed).await;
        assert_eq!(ran["id"], json!(job));
    }
}

async fn queue_execution(f: &Fixture, session: Uuid) -> execution_queue::ExecutionJob {
    let tool = created(
        &f.app,
        "/api/tools/file.write/execute",
        json!({"session_id":session,"args":{"path":"pending.txt","content":"pending"}}),
        &as_user("creator"),
    )
    .await;
    let approval = id(&tool["approval_id"]);
    created(
        &f.app,
        &format!("/api/approvals/{approval}/approve"),
        json!({}),
        &as_user("owner"),
    )
    .await;
    f.state
        .execution_queue
        .list_for_session(session)
        .await
        .unwrap()
        .pop()
        .unwrap()
}

async fn check_worker_claims(route: &str) {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _env = ingress();
    let state = workflow_store_postgres_tests::postgres_workflow_store_state().await;
    let mut state = workflow_start_tests::in_another_tenant(state).await;
    let StoreBackend::Postgres(pool) = &state.store else {
        unreachable!()
    };
    state.execution_queue = ExecutionQueue::postgres(pool.clone(), state.tenant_id);
    state.execution_worker = Arc::new(QueueBackedExecutionWorker);
    let f = Fixture::new(state).await;
    f.member("runner", "worker", Some(f.team), Some(f.a)).await;
    f.member("runner", "viewer", Some(f.team), Some(f.b)).await;
    let b = f.private_session(f.b).await;
    let a = f.private_session(f.a).await;
    for session in [b, a] {
        if route == "/api/execution-jobs/claim-next" {
            queue_execution(&f, session).await;
        } else {
            created(
                &f.app,
                &format!("/api/sessions/{session}/messages"),
                json!({"message": "Review"}),
                &as_user("creator"),
            )
            .await;
        }
    }
    let mut worker = as_user("runner").to_vec();
    worker.push(("x-mdn-agents-worker-id", "runner-1"));
    let first = created(&f.app, route, json!({}), &worker).await;
    assert_eq!(first["job"]["session_id"], json!(a));
    let next = created(&f.app, route, json!({}), &worker).await;
    assert_eq!(next["claimed"], false);
    // The job stayed queued and can be claimed by an organization-wide worker.
    f.member("runner", "worker", None, None).await;
    let last = created(&f.app, route, json!({}), &worker).await;
    assert_eq!(last["job"]["session_id"], json!(b));
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_execution_claim_requires_a_covering_worker() {
    check_worker_claims("/api/execution-jobs/claim-next").await;
}

#[tokio::test]
#[ignore = "requires MDN_AGENTS_TEST_POSTGRES_URL"]
async fn postgres_session_loop_claim_requires_a_covering_worker() {
    check_worker_claims("/api/session-loop-jobs/claim-next").await;
}

#[tokio::test]
async fn allowed_wake_sender_keeps_its_writer_scope_without_being_the_creator() {
    let _lock = env_lock().lock().unwrap_or_else(|e| e.into_inner());
    let _env = ingress();
    let _allowed = EnvVarGuard::set(FOUNDRY_WAKE_ALLOWED_SUBJECTS_ENV, "sender");
    let f = memory().await;
    f.member("sender", "operator", Some(f.team), Some(f.a))
        .await;
    f.member("sender", "viewer", Some(f.team), Some(f.b)).await;
    for (project, expected) in [(f.a, StatusCode::OK), (f.b, StatusCode::FORBIDDEN)] {
        let session = f.private_session(project).await;
        let subscription = Uuid::new_v4();
        let (_, wake) = provider_harness_tests::sample_foundry_ontology_changes_event(
            subscription,
            "orders",
            "1",
            "2",
            &format!("subscription:{subscription}:1"),
            None,
        );
        let path = format!("/api/sessions/{session}/events");
        let (status, body) = send(
            &f.app,
            "POST",
            &path,
            json!({"events":[wake]}),
            &as_user("sender"),
        )
        .await;
        assert_eq!(status, expected, "{body}");
    }
}
