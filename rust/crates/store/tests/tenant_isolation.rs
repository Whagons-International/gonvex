use std::collections::BTreeMap;

use gonvex_store::{
    token_hash, ControlPlane, DataDir, DatabaseError, MigrationScope, PoolLimits, PoolRegistry,
    SqlMigration, TenantRoute, TransactionAttribution, NOW_MS,
};
use sqlx::Row;

/// A unique data directory under the system temp dir, removed on drop.
struct TestDir(std::path::PathBuf);

impl TestDir {
    fn new(prefix: &str) -> Self {
        let path = std::env::var_os("GONVEX_TEST_DATA_DIR")
            .map(std::path::PathBuf::from)
            .unwrap_or_else(std::env::temp_dir)
            .join(format!("{prefix}-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[tokio::test]
async fn tenant_database_is_the_final_membership_authority() {
    let dir = TestDir::new("gonvex-isolation");
    let data = DataDir::new(&dir.0);
    let control_url = data.control_url();
    let tenant_a_url = data.tenant_url("project", "tenant-a").unwrap();
    let tenant_b_url = data.tenant_url("project", "tenant-b").unwrap();
    let pools = PoolRegistry::new(PoolLimits::default());
    let control = ControlPlane::connect(
        &control_url,
        pools.clone(),
        BTreeMap::from([
            ("project:tenant-a".to_owned(), tenant_a_url.clone()),
            ("project:tenant-b".to_owned(), tenant_b_url.clone()),
        ]),
    )
    .await
    .unwrap();
    for (tenant_id, database_url) in [
        ("tenant-a", tenant_a_url.clone()),
        ("tenant-b", tenant_b_url.clone()),
    ] {
        control
            .clone()
            .provision_tenant_database(
                TenantRoute {
                    project_id: "project".to_owned(),
                    tenant_id: tenant_id.to_owned(),
                    database_url,
                },
                vec![SqlMigration::new(
                    "0001_tasks.sql".to_owned(),
                    MigrationScope::Tenant,
                    false,
                    "CREATE TABLE tasks (id TEXT PRIMARY KEY, title TEXT NOT NULL)".to_owned(),
                )],
            )
            .await
            .unwrap();
    }
    let fixture = pools.pool(&control_url).await.unwrap();
    sqlx::query("INSERT INTO gonvex_runtime_projects(id,name,environment,database_mode,status,auth_mode) VALUES ('project', 'Project', 'test', 'multiTenant', 'active', 'firebase')")
        .execute(&fixture).await.unwrap();
    sqlx::query("INSERT INTO gonvex_runtime_tenants (relationship_id,project_id, tenant_id, name, status, database_url) VALUES ('tenant-a','project', 'tenant-a', 'A', 'active', $1), ('tenant-b','project', 'tenant-b', 'B', 'active', $2)")
        .bind(&tenant_a_url).bind(&tenant_b_url).execute(&fixture).await.unwrap();
    sqlx::query("INSERT INTO accounts (id,auth_realm_id,email,name) VALUES ('account-1','project','member@example.test','Member')")
        .execute(&fixture).await.unwrap();
    sqlx::query("INSERT INTO account_identities(account_id,project_id,provider,issuer,subject,email,verified_email) VALUES ('account-1','project','firebase','https://securetoken.google.com/project','firebase-uid','member@example.test',1)")
        .execute(&fixture)
        .await
        .unwrap();
    // This stale directory row claims access to B. Admission must ignore it.
    sqlx::query(
        "INSERT INTO account_tenant_index(account_id,tenant_id,member_id,status) VALUES ('account-1', 'tenant-b', 'member-b', 'active')",
    )
    .execute(&fixture)
    .await
    .unwrap();
    sqlx::query(&format!("INSERT INTO gonvex_auth_sessions (token_hash,project_id,account_id,expires_at) VALUES ($1,'project','account-1',{NOW_MS}+3600000)"))
        .bind(token_hash("gvx_session_rust_test")).execute(&fixture).await.unwrap();

    let tenant_a = pools.pool(&tenant_a_url).await.unwrap();
    sqlx::query("INSERT INTO members (id, account_id, status, role, permissions) VALUES ('member-a', 'account-1', 'active', 'manager', '{\"tasks.read\":true}')")
        .execute(&tenant_a).await.unwrap();
    let tenant_b = pools.pool(&tenant_b_url).await.unwrap();
    sqlx::query(
        "INSERT INTO members (id, account_id, status) VALUES ('member-b', 'account-1', 'revoked')",
    )
    .execute(&tenant_b)
    .await
    .unwrap();

    let (_, member, _) = control
        .admit_member("project", "tenant-a", "account-1")
        .await
        .expect("active membership grants tenant A");
    assert_eq!(member.id, "member-a");
    assert_eq!(member.role, "manager");
    assert_eq!(member.permissions["tasks.read"], true);

    let control_identity = control
        .load_session_identity("gvx_session_rust_test", Some("project"))
        .await
        .expect("session grants Control Plane identity before tenant selection");
    assert_eq!(control_identity.account.id, "account-1");
    assert_eq!(control_identity.account.provider, "firebase");
    let tenant_session = control
        .authenticate_session("gvx_session_rust_test", Some("project"), Some("tenant-a"))
        .await
        .expect("session plus active Member grants tenant admission");
    assert_eq!(tenant_session.member.id, "member-a");
    assert!(matches!(
        control
            .load_session_identity("gvx_session_rust_test", Some("other-project"))
            .await,
        Err(DatabaseError::SessionProjectMismatch)
    ));

    assert!(matches!(
        control
            .admit_member("project", "tenant-b", "account-1")
            .await,
        Err(DatabaseError::MemberNotFound(account)) if account == "account-1"
    ));

    // A self developer grant can browse B without reactivating its revoked
    // membership. The ordinary session and support impersonation stay denied.
    let grants = pools.pool(&control_url).await.unwrap();
    sqlx::query("INSERT INTO gonvex_project_members(project_id,email,role) VALUES('project','member@example.test','dev')")
        .execute(&grants).await.unwrap();
    for (id, token, tenant) in [
        ("devmode_nonmember", "gvx_imp_nonmember", "tenant-b"),
        ("imp_nonmember", "gvx_imp_support", "tenant-b"),
        ("devmode_member", "gvx_imp_member", "tenant-a"),
    ] {
        sqlx::query(&format!("INSERT INTO gonvex_impersonation_grants(id,project_id,token_hash,actor_account_id,target_account_id,tenant_id,reason,expires_at) VALUES($1,'project',$2,'account-1','account-1',$3,'developer mode',{NOW_MS}+300000)"))
            .bind(id).bind(token_hash(token)).bind(tenant).execute(&grants).await.unwrap();
    }
    assert!(control
        .authenticate_session("gvx_session_rust_test", Some("project"), Some("tenant-b"))
        .await
        .is_err());
    assert!(control
        .authenticate_impersonation(
            "gvx_imp_nonmember",
            Some("project"),
            Some("tenant-a"),
            "support"
        )
        .await
        .is_err());
    let support = control
        .authenticate_impersonation(
            "gvx_imp_nonmember",
            Some("project"),
            Some("tenant-b"),
            "support",
        )
        .await
        .unwrap();
    assert_eq!(support.tenant.member.id, "developer:account-1");
    assert_eq!(support.tenant.member.role, "admin");
    assert!(support.tenant.developer_session.is_some());
    control
        .validate_impersonation_session(&support.reconnect_token, "project", "tenant-b", "support")
        .await
        .unwrap();
    let reloaded = control
        .authenticate_impersonation(
            &support.reconnect_token,
            Some("project"),
            Some("tenant-b"),
            "reload",
        )
        .await
        .unwrap();
    assert_eq!(reloaded.tenant.member, support.tenant.member);
    assert!(matches!(
        control
            .admit_member("project", "tenant-b", "account-1")
            .await,
        Err(DatabaseError::MemberNotFound(_))
    ));
    assert!(control
        .authenticate_impersonation(
            "gvx_imp_support",
            Some("project"),
            Some("tenant-b"),
            "impersonate"
        )
        .await
        .is_err());
    let member_grant = control
        .authenticate_impersonation(
            "gvx_imp_member",
            Some("project"),
            Some("tenant-a"),
            "member",
        )
        .await
        .unwrap();
    assert_eq!(member_grant.tenant.member.id, "member-a");
    assert_eq!(member_grant.tenant.member.role, "manager");
    let tenant_b = pools.pool(&tenant_b_url).await.unwrap();
    let row = sqlx::query(
        "SELECT count(*) AS total, count(*) FILTER (WHERE status='active') AS active FROM members",
    )
    .fetch_one(&tenant_b)
    .await
    .unwrap();
    assert_eq!(row.get::<i64, _>("total"), 1);
    assert_eq!(row.get::<i64, _>("active"), 0);
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM account_tenant_index WHERE account_id='account-1'"
        )
        .fetch_one(&grants)
        .await
        .unwrap(),
        1
    );
    // Removing project developer authority invalidates the grant immediately.
    sqlx::query("DELETE FROM gonvex_project_members WHERE project_id='project'")
        .execute(&grants)
        .await
        .unwrap();
    assert!(control
        .validate_impersonation_session(&reloaded.reconnect_token, "project", "tenant-b", "reload")
        .await
        .is_err());

    // An unverified account matching a project-role email cannot redeem a developer grant.
    sqlx::query("INSERT INTO gonvex_project_members(project_id,email,role) VALUES('project','unverified-dev@example.test','dev')")
        .execute(&grants)
        .await
        .unwrap();
    sqlx::query("INSERT INTO accounts(id,auth_realm_id,email,name) VALUES('account-unverified','project','unverified-dev@example.test','Unverified')")
        .execute(&grants)
        .await
        .unwrap();
    sqlx::query("INSERT INTO account_identities(account_id,project_id,provider,issuer,subject,email,verified_email) VALUES('account-unverified','project','firebase','https://securetoken.google.com/project','unverified-uid','unverified-dev@example.test',0)")
        .execute(&grants)
        .await
        .unwrap();
    sqlx::query(&format!("INSERT INTO gonvex_impersonation_grants(id,project_id,token_hash,actor_account_id,target_account_id,tenant_id,reason,expires_at) VALUES('devmode_unverified','project',$1,'account-unverified','account-unverified','tenant-b','developer mode',{NOW_MS}+300000)"))
        .bind(token_hash("gvx_imp_unverified_dev"))
        .execute(&grants)
        .await
        .unwrap();
    assert!(control
        .authenticate_impersonation(
            "gvx_imp_unverified_dev",
            Some("project"),
            Some("tenant-b"),
            "unverified-support"
        )
        .await
        .is_err());

    control
        .ensure_reducer_idempotency(&tenant_session.route)
        .await
        .unwrap();
    let mut first = control
        .begin_tenant_transaction(&tenant_session.route, false)
        .await
        .unwrap();
    assert!(first
        .claim_reducer("account-1", "retry-key", "tasks.create")
        .await
        .unwrap());
    sqlx::query("INSERT INTO tasks VALUES ('task-1', 'Created once')")
        .execute(&mut **first.transaction())
        .await
        .unwrap();
    first
        .store_reducer_result(
            "account-1",
            "retry-key",
            &serde_json::json!({"id":"task-1"}),
        )
        .await
        .unwrap();
    first.commit().await.unwrap();
    let mut replay = control
        .begin_tenant_transaction(&tenant_session.route, false)
        .await
        .unwrap();
    assert!(!replay
        .claim_reducer("account-1", "retry-key", "tasks.create")
        .await
        .unwrap());
    replay.rollback().await.unwrap();
    assert_eq!(
        control
            .replay_reducer_result(
                &tenant_session.route,
                "account-1",
                "retry-key",
                "tasks.create",
            )
            .await
            .unwrap(),
        serde_json::json!({"id":"task-1"})
    );

    // Tenant B was denied above while its member was revoked. Admit the same
    // session only after the physical tenant membership is activated, then use
    // the identical account, intent key and business row ID in its own route.
    let tenant_b = pools.pool(&tenant_b_url).await.unwrap();
    sqlx::query("UPDATE members SET status='active' WHERE id='member-b'")
        .execute(&tenant_b)
        .await
        .unwrap();
    let session_b = control
        .authenticate_session("gvx_session_rust_test", Some("project"), Some("tenant-b"))
        .await
        .expect("new active membership admits tenant B");
    assert_eq!(session_b.route.tenant_id, "tenant-b");
    assert_eq!(session_b.member.id, "member-b");
    control
        .ensure_reducer_idempotency(&session_b.route)
        .await
        .unwrap();
    let mut second_tenant = control
        .begin_tenant_transaction(&session_b.route, false)
        .await
        .unwrap();
    assert!(second_tenant
        .claim_reducer("account-1", "retry-key", "tasks.create")
        .await
        .unwrap());
    sqlx::query("INSERT INTO tasks VALUES ('task-1', 'Tenant B only')")
        .execute(&mut **second_tenant.transaction())
        .await
        .unwrap();
    second_tenant
        .store_reducer_result(
            "account-1",
            "retry-key",
            &serde_json::json!({"id":"task-1", "tenant":"B"}),
        )
        .await
        .unwrap();
    second_tenant.commit().await.unwrap();
    for (route, expected) in [
        (&tenant_session.route, serde_json::json!({"id":"task-1"})),
        (
            &session_b.route,
            serde_json::json!({"id":"task-1", "tenant":"B"}),
        ),
    ] {
        assert_eq!(
            control
                .replay_reducer_result(route, "account-1", "retry-key", "tasks.create")
                .await
                .unwrap(),
            expected
        );
    }
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT title FROM tasks WHERE id='task-1'")
            .fetch_one(&tenant_b)
            .await
            .unwrap(),
        "Tenant B only"
    );

    let mut attributed = control
        .begin_tenant_transaction(&tenant_session.route, false)
        .await
        .unwrap();
    attributed.set_command_id("agent-command").await.unwrap();
    attributed
        .set_invocation_provenance(TransactionAttribution {
            root_command_id: "root-agent-command",
            root_channel: "ui",
            channel: "agent",
            actor_account_id: Some("account-1"),
            actor_member_id: Some("member-a"),
            on_behalf_of_member_id: Some("member-a"),
            agent_execution_id: Some("agent_execution_1"),
        })
        .await
        .unwrap();
    sqlx::query("INSERT INTO tasks VALUES ('task-agent', 'Agent change')")
        .execute(&mut **attributed.transaction())
        .await
        .unwrap();
    attributed.commit().await.unwrap();

    let tenant_a = pools.pool(&tenant_a_url).await.unwrap();
    let metadata = sqlx::query(
        r#"SELECT tx.root_command_id,tx.origin_command_id,
                  tx.root_invocation_channel,
                  tx.invocation_channel,tx.actor_account_id,
                  tx.actor_member_id,tx.on_behalf_of_member_id,
                  tx.agent_execution_id
           FROM _gonvex_sync_transactions tx
           JOIN _gonvex_sync_changes ch ON ch.revision=tx.revision
           WHERE ch.table_name='tasks' AND ch.row_id='task-agent'"#,
    )
    .fetch_one(&tenant_a)
    .await
    .unwrap();
    assert_eq!(
        metadata.get::<String, _>("root_command_id"),
        "root-agent-command"
    );
    assert_eq!(
        metadata.get::<String, _>("origin_command_id"),
        "agent-command"
    );
    assert_eq!(metadata.get::<String, _>("invocation_channel"), "agent");
    assert_eq!(metadata.get::<String, _>("root_invocation_channel"), "ui");
    assert_eq!(metadata.get::<String, _>("actor_account_id"), "account-1");
    assert_eq!(metadata.get::<String, _>("actor_member_id"), "member-a");
    assert_eq!(
        metadata.get::<String, _>("on_behalf_of_member_id"),
        "member-a"
    );
    assert_eq!(
        metadata.get::<String, _>("agent_execution_id"),
        "agent_execution_1"
    );

    let mut rolled_back = control
        .begin_tenant_transaction(&tenant_session.route, false)
        .await
        .unwrap();
    rolled_back
        .set_command_id("rollback-command")
        .await
        .unwrap();
    rolled_back
        .set_invocation_provenance(TransactionAttribution {
            root_command_id: "rollback-root",
            root_channel: "ui",
            channel: "agent",
            actor_account_id: Some("account-1"),
            actor_member_id: Some("member-a"),
            on_behalf_of_member_id: Some("member-a"),
            agent_execution_id: Some("agent_execution_rollback"),
        })
        .await
        .unwrap();
    sqlx::query("INSERT INTO tasks VALUES ('task-rollback', 'Must roll back')")
        .execute(&mut **rolled_back.transaction())
        .await
        .unwrap();
    rolled_back.rollback().await.unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM tasks WHERE id='task-rollback'")
            .fetch_one(&tenant_a)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM _gonvex_sync_transactions WHERE root_command_id='rollback-root'",
        )
        .fetch_one(&tenant_a)
        .await
        .unwrap(),
        0
    );

    let mut outbox = control
        .begin_tenant_transaction(&tenant_session.route, false)
        .await
        .unwrap();
    let action_id = outbox
        .enqueue_action(
            "notifications.send",
            &serde_json::json!({"taskId":"task-1"}),
            "account-1",
            "member@example.test",
            &serde_json::json!({
                "rootCommandId":"root-agent-command",
                "channel":"agent",
                "actorAccountId":"account-1",
                "actorMemberId":"member-a"
            }),
        )
        .await
        .unwrap();
    outbox.commit().await.unwrap();
    let claimed = control
        .claim_action(&tenant_session.route)
        .await
        .unwrap()
        .expect("committed outbox action is claimable");
    assert_eq!(claimed.id, action_id);
    assert_eq!(claimed.path, "notifications.send");
    assert_eq!(claimed.actor_account_id, "account-1");
    assert_eq!(claimed.provenance["rootCommandId"], "root-agent-command");
    assert_eq!(claimed.provenance["actorMemberId"], "member-a");
    // Simulate a long-running delivery. A heartbeat refreshes an otherwise
    // expired claim, while a stale attempt cannot renew it.
    sqlx::query(&format!(
        "UPDATE _gonvex_action_outbox SET locked_at = {NOW_MS} - 360000 WHERE id = $1"
    ))
    .bind(&claimed.id)
    .execute(&pools.pool(&tenant_a_url).await.unwrap())
    .await
    .unwrap();
    assert!(!control
        .renew_action(&tenant_session.route, &claimed.id, claimed.attempts + 1)
        .await
        .unwrap());
    assert!(!control
        .park_action(
            &tenant_session.route,
            &claimed.id,
            claimed.attempts + 1,
            "wrong lease",
        )
        .await
        .unwrap());
    assert!(control
        .renew_action(&tenant_session.route, &claimed.id, claimed.attempts)
        .await
        .unwrap());
    assert!(control
        .claim_action(&tenant_session.route)
        .await
        .unwrap()
        .is_none());
    control
        .complete_action(&tenant_session.route, &claimed.id)
        .await
        .unwrap();

    // A retried delivery becomes due again only after its backoff.
    let mut outbox = control
        .begin_tenant_transaction(&tenant_session.route, false)
        .await
        .unwrap();
    let retried = outbox
        .enqueue_action(
            "notifications.send",
            &serde_json::json!({}),
            "",
            "",
            &serde_json::json!({}),
        )
        .await
        .unwrap();
    outbox.commit().await.unwrap();
    let claimed = control
        .claim_action(&tenant_session.route)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(claimed.id, retried);
    assert_eq!(claimed.attempts, 1);
    assert_eq!(claimed.actor_account_id, "");
    control
        .retry_action(
            &tenant_session.route,
            &claimed.id,
            claimed.attempts,
            "failed",
        )
        .await
        .unwrap();
    assert!(control
        .claim_action(&tenant_session.route)
        .await
        .unwrap()
        .is_none());
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    let again = control
        .claim_action(&tenant_session.route)
        .await
        .unwrap()
        .unwrap();
    assert_eq!((again.id.as_str(), again.attempts), (retried.as_str(), 2));

    pools.close().await;
}
