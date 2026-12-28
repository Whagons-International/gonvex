use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::time::Duration;

use axum::body::{to_bytes, Body};
use axum::http::{Request, StatusCode};
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use gonvex_runtime::config::{Config, ModuleHostConfig, SandboxConfig, StorageConfig};
use gonvex_runtime::control::{ControlConnection, ControlError};
use gonvex_runtime::Runtime;
use gonvex_store::{
    token_hash, Account, ControlPlane, Member, PoolLimits, PoolRegistry, SessionIdentity,
    TenantRoute, TenantSession,
};
use pbkdf2::pbkdf2_hmac;
use serde_json::Value;
use sha2::Sha256;
use sqlx::{Row, SqlitePool};
use tempfile::TempDir;
use tower::ServiceExt;

/// A disposable data directory and a fixture writer on its Control Plane file.
/// The runtime under test opens the same file through its own registry.
async fn sqlite_fixture(name: &str) -> (TempDir, String, PoolRegistry, SqlitePool) {
    let data = tempfile::tempdir().unwrap();
    let url = gonvex_store::database_url(&data.path().join(format!("{name}.db")));
    let pools = PoolRegistry::new(PoolLimits::default());
    let fixture = pools.pool(&url).await.unwrap();
    (data, url, pools, fixture)
}

const NOW_MS: &str = "CAST(unixepoch('subsec')*1000 AS INTEGER)";

fn test_config(database_url: String) -> Config {
    // The default database URL names the data directory holding control.db.
    let data_dir = gonvex_store::DataDir::parse(&database_url);
    Config {
        addr: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
        control_plane_database_url: Some(database_url),
        default_database_url: Some(gonvex_store::database_url(data_dir.root())),
        tenant_database_urls: BTreeMap::new(),
        project_database_urls: BTreeMap::new(),
        require_auth: true,
        websocket_compression: false,
        websocket_compression_threshold: 1024,
        control_secret: Some("test-control-secret-that-is-long-enough".to_owned()),
        auth_public_url: Some("http://localhost:8080".to_owned()),
        admin_key: Some("test-admin-key".to_owned()),
        dev_sync_key: None,
        dashboard_account: None,
        dashboard_password: None,
        dashboard_auth_project_id: Some("project".to_owned()),
        google_client_id: None,
        google_client_secret: None,
        database_max_total_connections: 8,
        database_max_connections: 4,
        database_max_idle_connections: 1,
        database_idle_timeout: std::time::Duration::from_secs(60),
        module_host: ModuleHostConfig {
            enabled: false,
            in_process: false,
            max_heap_bytes: 64 << 20,
            binary: None,
            endpoint: None,
            start_timeout: Duration::from_secs(1),
            shutdown_timeout: Duration::from_secs(1),
            max_frame_bytes: 1 << 20,
            max_concurrent_calls: 4,
            isolate_pool_size: 1,
            execution_timeout: Duration::from_secs(1),
            action_execution_timeout: Duration::from_secs(900),
        },
        runtime_version: "test".to_owned(),
        sandbox: SandboxConfig::default(),
        storage: StorageConfig::default(),
        service_principals: Vec::new(),
        public_functions: Default::default(),
        presence: Default::default(),
        connection: Default::default(),
    }
}

#[tokio::test]
async fn tenant_directory_allows_project_developers_without_support_administration() {
    let (data, database_url, fixture_pools, fixture) = sqlite_fixture("control").await;
    let runtime = Runtime::new(test_config(database_url.clone()));
    runtime.start().await.unwrap();
    sqlx::query(
        "INSERT INTO gonvex_runtime_projects(id,name,status,owner_email) VALUES('project','Project','active','owner@example.test'),('other','Other','active','other-owner@example.test')",
    ).execute(&fixture).await.unwrap();
    for (id, email, name) in [
        ("owner", "owner@example.test", "Owner"),
        ("admin", "admin@example.test", "Admin"),
        ("dev", "dev@example.test", "Dev"),
    ] {
        sqlx::query("INSERT INTO accounts(id,auth_realm_id,email,name) VALUES($1,'project',$2,$3)")
            .bind(id)
            .bind(email)
            .bind(name)
            .execute(&fixture)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO account_identities(account_id,project_id,provider,issuer,subject,email,verified_email) VALUES($1,'project','password','gonvex-native',$2,$2,TRUE)",
        )
        .bind(id)
        .bind(email)
        .execute(&fixture)
        .await
        .unwrap();
    }
    sqlx::query(
        "INSERT INTO gonvex_project_members(project_id,email,name,role) VALUES('project','admin@example.test','Admin','admin'),('project','dev@example.test','Dev','dev'),('other','other-dev@example.test','Other developer','dev')",
    ).execute(&fixture).await.unwrap();
    sqlx::query(
        "INSERT INTO gonvex_runtime_tenants(relationship_id,project_id,tenant_id,name,domain,database_url,status) VALUES('visible','project','visible','Visible','visible',$1,'active'),('private','other','private','Private','private',$1,'active')",
    ).bind(&database_url).execute(&fixture).await.unwrap();

    for role in [
        "owner",
        "admin",
        "dev",
        "member",
        "tenant-admin",
        "other-dev",
    ] {
        let identity = SessionIdentity {
            project_id: "project".to_owned(),
            account: Account {
                id: role.to_owned(),
                email: format!("{role}@example.test"),
                email_verified: true,
                name: role.to_owned(),
                avatar_url: String::new(),
                provider: "password".to_owned(),
            },
        };
        let connection = ControlConnection {
            project_id: "project".to_owned(),
            identity: Some(identity.clone()),
            tenant: matches!(role, "member" | "tenant-admin").then(|| TenantSession {
                identity,
                route: TenantRoute {
                    project_id: "project".to_owned(),
                    tenant_id: "visible".to_owned(),
                    database_url: database_url.clone(),
                },
                member: Member {
                    id: role.to_owned(),
                    account_id: role.to_owned(),
                    status: "active".to_owned(),
                    display_name: role.to_owned(),
                    avatar_url: String::new(),
                    role: if role == "tenant-admin" {
                        "admin"
                    } else {
                        "member"
                    }
                    .to_owned(),
                    permissions: serde_json::json!({}),
                    membership_revision: 1,
                },
                admission_revision: 0,
                delegation: None,
                developer_session: None,
            }),
            ..ControlConnection::default()
        };
        let args = serde_json::json!({});
        let result = runtime
            .execute_control_query(&connection, "control.support.listTenants", &args)
            .await;
        let live = runtime
            .open_control_query(
                &connection,
                role.to_owned(),
                "control.support.listTenants".to_owned(),
                args.clone(),
            )
            .await;
        if matches!(role, "owner" | "admin" | "dev") {
            let rows = result.unwrap_or_else(|error| panic!("{role} must list tenants: {error}"));
            assert_eq!(
                rows.as_array().unwrap().len(),
                1,
                "{role} must stay within its project"
            );
            assert_eq!(rows[0]["id"], "visible");
            assert_eq!(live.unwrap().1.last_result, rows);
            if role == "dev" {
                let grant = runtime
                    .execute_control_reducer(
                        &connection,
                        "control.developer.enter",
                        &serde_json::json!({"tenantId":"visible"}),
                        "nonmember-entry",
                    )
                    .await
                    .expect("a project developer can enter without provisioning");
                assert!(grant["id"].as_str().unwrap().starts_with("devmode_"));
                for path in [
                    "control.support.listSessions",
                    "control.support.listErrors",
                    "control.project.developers.list",
                ] {
                    assert!(
                        matches!(
                            runtime
                                .execute_control_query(&connection, path, &args)
                                .await,
                            Err(ControlError::ProjectAdminRequired)
                        ),
                        "tenant discovery must not grant {path}"
                    );
                }
                let impersonating = ControlConnection {
                    impersonation_id: "support-grant".to_owned(),
                    ..connection.clone()
                };
                assert!(matches!(
                    runtime
                        .execute_control_query(&impersonating, "control.support.listTenants", &args)
                        .await,
                    Err(ControlError::AdministrationDuringImpersonation)
                ));
            }
        } else {
            assert!(
                matches!(result, Err(ControlError::DeveloperRequired)),
                "{role} must not list tenants"
            );
            assert!(
                matches!(live, Err(ControlError::DeveloperRequired)),
                "{role} must not subscribe to tenants"
            );
        }
    }
    assert!(matches!(
        runtime
            .execute_control_query(
                &ControlConnection {
                    project_id: "project".to_owned(),
                    ..ControlConnection::default()
                },
                "control.support.listTenants",
                &serde_json::json!({})
            )
            .await,
        Err(ControlError::AuthenticationRequired)
    ));
    runtime.shutdown().await;
    fixture_pools.close().await;
    drop(data);
}

#[tokio::test]
async fn refresh_token_reuse_commits_family_revocation() {
    let (data, database_url, fixture_pools, fixture) = sqlite_fixture("control").await;
    let runtime = Runtime::new(test_config(database_url.clone()));
    runtime.start().await.unwrap();
    sqlx::query(
        "INSERT INTO gonvex_runtime_projects(id,name,status,auth_mode) VALUES('project','Project','active','gonvex-native')",
    )
    .execute(&fixture)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO accounts(id,auth_realm_id,email,name) VALUES('account','project','person@example.test','Person')",
    )
    .execute(&fixture)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO gonvex_project_members(project_id,email,name,role) VALUES('project','person@example.test','Person','dev')",
    )
    .execute(&fixture)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO account_identities(account_id,project_id,provider,issuer,subject,email,verified_email) VALUES('account','project','password','gonvex-native','person@example.test','person@example.test',TRUE)",
    )
    .execute(&fixture)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO gonvex_dashboard_accounts(email,name,role,password_hash) VALUES('person@example.test','Person','standard','unused')",
    )
    .execute(&fixture)
    .await
    .unwrap();
    let mut password_hash = [0_u8; 32];
    pbkdf2_hmac::<Sha256>(
        b"correct horse battery staple",
        b"fixed-test-salt",
        1,
        &mut password_hash,
    );
    let encoded_password = format!(
        "pbkdf2_sha256$1${}${}",
        URL_SAFE_NO_PAD.encode(b"fixed-test-salt"),
        URL_SAFE_NO_PAD.encode(password_hash)
    );
    sqlx::query(
        "INSERT INTO gonvex_account_passwords(project_id,account_id,password_hash) VALUES('project','account',$1)",
    )
    .bind(encoded_password)
    .execute(&fixture)
    .await
    .unwrap();

    let login = runtime
        .execute_control_action(
            &ControlConnection {
                project_id: "project".to_owned(),
                ..ControlConnection::default()
            },
            "control.auth.passwordLogin",
            &serde_json::json!({
                "email":"person@example.test",
                "password":"correct horse battery staple",
            }),
            "login-once",
        )
        .await
        .unwrap();

    // A browser can deliver the same provider token through session restore
    // and the provider callback at nearly the same time. The shared
    // idempotency key must serialize those calls and return the one committed
    // grant, never observe the conflict without its row.
    let concurrent_args = serde_json::json!({
        "email":"person@example.test",
        "password":"correct horse battery staple",
    });
    let concurrent_connection = ControlConnection {
        project_id: "project".to_owned(),
        ..ControlConnection::default()
    };
    let (first, second) = tokio::join!(
        runtime.execute_control_action(
            &concurrent_connection,
            "control.auth.passwordLogin",
            &concurrent_args,
            "login-concurrent",
        ),
        runtime.execute_control_action(
            &concurrent_connection,
            "control.auth.passwordLogin",
            &concurrent_args,
            "login-concurrent",
        ),
    );
    let first = first.unwrap();
    let second = second.unwrap();
    assert_eq!(first, second);
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM gonvex_control_idempotency WHERE project_id='project' AND idempotency_key='login-concurrent' AND state='completed'",
        )
        .fetch_one(&fixture)
        .await
        .unwrap(),
        1
    );

    let access_token = login["accessToken"].as_str().unwrap();
    let response = runtime
        .router()
        .oneshot(
            Request::get("/dev/auth/me")
                .header("authorization", format!("Bearer {access_token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let identity: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 64 << 10).await.unwrap()).unwrap();
    assert_eq!(identity["authentication"], "nativeSession");
    assert_eq!(identity["account"]["email"], "person@example.test");

    let refresh = "gvx_refresh_replayed";
    sqlx::query(&format!(
        r#"INSERT INTO gonvex_auth_refresh_tokens
           (token_hash,family_id,project_id,account_id,expires_at,used_at)
           VALUES($1,'family','project','account',{NOW_MS}+86400000,{NOW_MS}-10000)"#,
    ))
    .bind(token_hash(refresh))
    .execute(&fixture)
    .await
    .unwrap();
    sqlx::query(&format!(
        r#"INSERT INTO gonvex_auth_sessions
           (token_hash,project_id,account_id,family_id,expires_at)
           VALUES($1,'project','account','family',{NOW_MS}+3600000)"#,
    ))
    .bind(token_hash("gvx_session_existing"))
    .execute(&fixture)
    .await
    .unwrap();

    let response = runtime
        .router()
        .oneshot(
            Request::post("/auth/token")
                .header("content-type", "application/json")
                .body(Body::from(format!(
                    r#"{{"project":"project","grantType":"refresh_token","refreshToken":"{refresh}"}}"#
                )))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    let payload: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 64 << 10).await.unwrap()).unwrap();
    assert_eq!(payload["error"], "invalid or expired authentication grant");
    let rows = sqlx::query(
        r#"SELECT revoked_at IS NOT NULL AS revoked FROM gonvex_auth_sessions
           WHERE family_id='family'
           UNION ALL
           SELECT revoked_at IS NOT NULL FROM gonvex_auth_refresh_tokens WHERE family_id='family'"#,
    )
    .fetch_all(&fixture)
    .await
    .unwrap();
    assert_eq!(rows.len(), 2);
    assert!(rows.iter().all(|row| row.get::<bool, _>("revoked")));

    runtime.shutdown().await;
    fixture_pools.close().await;
    drop(data);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn internal_e2e_actor_creation_uses_native_auth_and_tenant_admission() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::new("debug"))
        .with_test_writer()
        .try_init();
    let data = tempfile::tempdir().unwrap();
    let control_url = gonvex_store::database_url(&data.path().join("control.db"));
    let tenant_url = gonvex_store::database_url(&data.path().join("tenant.db"));
    let pools = PoolRegistry::new(PoolLimits::default());
    let control = ControlPlane::connect(&control_url, pools.clone(), BTreeMap::new())
        .await
        .unwrap();
    let route = TenantRoute {
        project_id: "project".to_owned(),
        tenant_id: "tenant".to_owned(),
        database_url: tenant_url.clone(),
    };
    control
        .clone()
        .provision_tenant_database(route.clone(), Vec::new())
        .await
        .unwrap();
    // One registry owns a database file in production. Release this fixture
    // registry's tenant connections so only the runtime under test holds them.
    pools.close_database(&tenant_url).await;
    let fixture = pools.pool(&control_url).await.unwrap();
    sqlx::query(
        r#"INSERT INTO gonvex_runtime_projects
           (id,name,database_mode,database_url,status,auth_mode)
           VALUES('project','Project','multiTenant',$1,'active','gonvex-native')"#,
    )
    .bind(&control_url)
    .execute(&fixture)
    .await
    .unwrap();
    sqlx::query(
        r#"INSERT INTO gonvex_runtime_tenants
           (relationship_id,project_id,tenant_id,name,database_url,status)
           VALUES('tenant','project','tenant','Tenant',$1,'active')"#,
    )
    .bind(&tenant_url)
    .execute(&fixture)
    .await
    .unwrap();

    let runtime = Runtime::new(test_config(control_url.clone()));
    runtime.start().await.unwrap();
    let request_body = serde_json::json!({
        "projectId":"project",
        "tenantId":"tenant",
        "email":"actor@example.test",
        "name":"Test Actor",
        "password":"correct horse battery staple",
    })
    .to_string();
    let response = runtime
        .router()
        .oneshot(
            Request::post("/dev/internal/e2e/members")
                .header("authorization", "Bearer test-admin-key")
                .header("content-type", "application/json")
                .body(Body::from(request_body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let created: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 64 << 10).await.unwrap()).unwrap();
    assert_eq!(created["projectId"], "project");
    assert_eq!(created["tenantId"], "tenant");

    let resumed = runtime
        .router()
        .oneshot(
            Request::post("/dev/internal/e2e/members")
                .header("authorization", "Bearer test-admin-key")
                .header("content-type", "application/json")
                .body(Body::from(
                    serde_json::json!({
                        "projectId":"project",
                        "tenantId":"tenant",
                        "email":"actor@example.test",
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resumed.status(), StatusCode::OK);
    let resumed: Value =
        serde_json::from_slice(&to_bytes(resumed.into_body(), 64 << 10).await.unwrap()).unwrap();
    assert_eq!(resumed["accountId"], created["accountId"]);
    assert_eq!(resumed["memberId"], created["memberId"]);

    let login = runtime
        .execute_control_action(
            &ControlConnection {
                project_id: "project".to_owned(),
                ..ControlConnection::default()
            },
            "control.auth.passwordLogin",
            &serde_json::json!({
                "email":"actor@example.test",
                "password":"correct horse battery staple",
            }),
            "e2e-login",
        )
        .await
        .unwrap();
    let session = control
        .authenticate_session(
            login["accessToken"].as_str().unwrap(),
            Some("project"),
            Some("tenant"),
        )
        .await
        .unwrap();
    assert_eq!(session.identity.account.id, created["accountId"]);
    assert_eq!(session.member.id, created["memberId"]);
    assert_eq!(session.member.status, "active");
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM accounts WHERE auth_realm_id='project' AND lower(email)='actor@example.test'",
        )
        .fetch_one(&fixture)
        .await
        .unwrap(),
        1
    );

    sqlx::query("UPDATE gonvex_runtime_projects SET auth_mode='firebase' WHERE id='project'")
        .execute(&fixture)
        .await
        .unwrap();
    let firebase_response = runtime
        .router()
        .oneshot(
            Request::post("/dev/internal/e2e/members")
                .header("authorization", "Bearer test-admin-key")
                .header("content-type", "application/json")
                .body(Body::from(
                    serde_json::json!({
                        "projectId":"project",
                        "tenantId":"tenant",
                        "email":"firebase-actor@example.test",
                        "name":"Firebase Actor",
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(firebase_response.status(), StatusCode::OK);
    let firebase_actor: Value = serde_json::from_slice(
        &to_bytes(firebase_response.into_body(), 64 << 10)
            .await
            .unwrap(),
    )
    .unwrap();
    assert!(firebase_actor["accountId"].as_str().is_some());
    assert!(firebase_actor["memberId"].as_str().is_some());
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM account_identities WHERE account_id=$1 AND provider='password'",
        )
        .bind(firebase_actor["accountId"].as_str().unwrap())
        .fetch_one(&fixture)
        .await
        .unwrap(),
        0
    );

    runtime.shutdown().await;
    pools.close().await;
    drop(data);
}

#[tokio::test]
async fn whsec_2026_101_initial_password_rejects_existing_credentials() {
    let (data, database_url, pools, fixture) = sqlite_fixture("control").await;
    let control = ControlPlane::connect(&database_url, pools.clone(), BTreeMap::new())
        .await
        .unwrap();
    control
        .clone()
        .provision_tenant_database(
            TenantRoute {
                project_id: "project".into(),
                tenant_id: "tenant-a".into(),
                database_url: database_url.clone(),
            },
            Vec::new(),
        )
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO gonvex_runtime_projects(id,name,status,auth_mode) VALUES('project','Project','active','gonvex-native')",
    )
    .execute(&fixture)
    .await
    .unwrap();
    for (tenant, name) in [("tenant-a", "Tenant A")] {
        sqlx::query(
            "INSERT INTO gonvex_runtime_tenants(relationship_id,project_id,tenant_id,name,database_url,status) VALUES($1,'project',$1,$2,$3,'active')",
        )
        .bind(tenant)
        .bind(name)
        .bind(&database_url)
        .execute(&fixture)
        .await
        .unwrap();
    }
    for (account, email) in [
        ("caller", "caller@example.test"),
        ("peer", "peer@example.test"),
        ("single", "single@example.test"),
        ("multi", "multi@example.test"),
        ("external", "external@example.test"),
    ] {
        sqlx::query("INSERT INTO accounts(id,auth_realm_id,email,name) VALUES($1,'project',$2,$1)")
            .bind(account)
            .bind(email)
            .execute(&fixture)
            .await
            .unwrap();
        sqlx::query("INSERT INTO members(id,account_id,status,role) VALUES($1,$1,'active',$2)")
            .bind(account)
            .bind(if matches!(account, "caller" | "peer") {
                "owner"
            } else {
                "member"
            })
            .execute(&fixture)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO account_tenant_index(account_id,tenant_id,member_id,status) VALUES($1,'tenant-a',$1,'active')",
        )
        .bind(account)
        .execute(&fixture)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO gonvex_auth_sessions(token_hash,project_id,account_id,expires_at) VALUES($1,'project',$2,9999999999999)",
        )
        .bind(format!("session-{account}"))
        .bind(account)
        .execute(&fixture)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO gonvex_auth_refresh_tokens(token_hash,family_id,project_id,account_id,expires_at) VALUES($1,$2,'project',$3,9999999999999)",
        )
        .bind(format!("refresh-{account}"))
        .bind(format!("family-{account}"))
        .bind(account)
        .execute(&fixture)
        .await
        .unwrap();
    }
    for account in ["multi"] {
        sqlx::query(
            "INSERT INTO account_identities(account_id,project_id,provider,issuer,subject) VALUES($1,'project','password','gonvex-native',$1)",
        )
        .bind(account)
        .execute(&fixture)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO gonvex_account_passwords(project_id,account_id,password_hash) VALUES('project',$1,'old-hash')",
        )
        .bind(account)
        .execute(&fixture)
        .await
        .unwrap();
    }
    sqlx::query(
        "INSERT INTO account_tenant_index(account_id,tenant_id,member_id,status) VALUES('multi','tenant-b','multi-b','active')",
    )
    .execute(&fixture)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO account_identities(account_id,project_id,provider,issuer,subject) VALUES('external','project','external-oidc','https://idp.example.test','external-subject')",
    )
    .execute(&fixture)
    .await
    .unwrap();

    let identity = SessionIdentity {
        project_id: "project".into(),
        account: Account {
            id: "caller".into(),
            email: "caller@example.test".into(),
            email_verified: true,
            name: "Caller".into(),
            avatar_url: String::new(),
            provider: "password".into(),
        },
    };
    let connection = ControlConnection {
        project_id: "project".into(),
        identity: Some(identity.clone()),
        tenant: Some(TenantSession {
            identity,
            route: TenantRoute {
                project_id: "project".into(),
                tenant_id: "tenant-a".into(),
                database_url: database_url.clone(),
            },
            member: Member {
                id: "caller".into(),
                account_id: "caller".into(),
                status: "active".into(),
                display_name: "Caller".into(),
                avatar_url: String::new(),
                role: "owner".into(),
                permissions: serde_json::json!({}),
                membership_revision: 1,
            },
            admission_revision: 0,
            delegation: None,
            developer_session: None,
        }),
        ..ControlConnection::default()
    };
    let runtime = Runtime::new(test_config(database_url.clone()));
    runtime.start().await.unwrap();
    let reset = |member: &'static str, key: &'static str| {
        let runtime = &runtime;
        let connection = &connection;
        async move {
            runtime
                .execute_control_reducer(
                    connection,
                    "control.accounts.resetMemberPassword",
                    &serde_json::json!({"memberId":member,"newPassword":"replacement-password-1"}),
                    key,
                )
                .await
        }
    };

    for (account, key) in [("multi", "reset-multi"), ("external", "reset-external")] {
        let error = reset(account, key).await.unwrap_err().to_string();
        assert!(error.contains("this person's login cannot be set by an administrator"));
        let password = sqlx::query_scalar::<_, Option<String>>(
            "SELECT password_hash FROM gonvex_account_passwords WHERE project_id='project' AND account_id=$1",
        )
        .bind(account)
        .fetch_optional(&fixture)
        .await
        .unwrap()
        .flatten();
        assert_eq!(
            password.as_deref(),
            (account == "multi").then_some("old-hash")
        );
        assert_eq!(sqlx::query_scalar::<_, i64>(
            r#"SELECT (SELECT count(*) FROM gonvex_auth_sessions WHERE account_id=$1 AND revoked_at IS NOT NULL)
                      +(SELECT count(*) FROM gonvex_auth_refresh_tokens WHERE account_id=$1 AND revoked_at IS NOT NULL)"#,
        )
        .bind(account)
        .fetch_one(&fixture)
        .await
        .unwrap(), 0);
    }

    for (account, key) in [("caller", "reset-self"), ("peer", "reset-peer")] {
        assert!(reset(account, key)
            .await
            .unwrap_err()
            .to_string()
            .contains("this person's login cannot be set by an administrator"));
        assert_eq!(
            sqlx::query_scalar::<_, i64>(
                r#"SELECT (SELECT count(*) FROM gonvex_auth_sessions WHERE account_id=$1 AND revoked_at IS NOT NULL)
                          +(SELECT count(*) FROM gonvex_auth_refresh_tokens WHERE account_id=$1 AND revoked_at IS NOT NULL)"#,
            )
            .bind(account)
            .fetch_one(&fixture)
            .await
            .unwrap(),
            0
        );
    }

    assert!(reset("single", "reset-single")
        .await
        .unwrap_err()
        .to_string()
        .contains("this person's login cannot be set by an administrator"));
    assert!(sqlx::query_scalar::<_, String>(
        "SELECT password_hash FROM gonvex_account_passwords WHERE project_id='project' AND account_id='single'",
    )
    .fetch_optional(&fixture)
    .await
    .unwrap()
    .is_none());
    assert_eq!(sqlx::query_scalar::<_, i64>(
        r#"SELECT (SELECT count(*) FROM gonvex_auth_sessions WHERE account_id='single' AND revoked_at IS NOT NULL)
                  +(SELECT count(*) FROM gonvex_auth_refresh_tokens WHERE account_id='single' AND revoked_at IS NOT NULL)"#,
    )
    .fetch_one(&fixture)
    .await
    .unwrap(), 0);

    runtime.shutdown().await;
    pools.close().await;
    drop(data);
}

#[tokio::test]
async fn whsec_2026_101_admin_passwords_are_create_only_and_check_authority() {
    let data = tempfile::tempdir().unwrap();
    let control_url = gonvex_store::database_url(&data.path().join("control.db"));
    let tenant_a_url = gonvex_store::database_url(&data.path().join("tenant-a.db"));
    let tenant_b_url = gonvex_store::database_url(&data.path().join("tenant-b.db"));
    let pools = PoolRegistry::new(PoolLimits::default());
    let control = ControlPlane::connect(&control_url, pools.clone(), BTreeMap::new())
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
                    project_id: "project".into(),
                    tenant_id: tenant_id.into(),
                    database_url,
                },
                Vec::new(),
            )
            .await
            .unwrap();
    }
    let fixture = pools.pool(&control_url).await.unwrap();
    let tenant_a = pools.pool(&tenant_a_url).await.unwrap();
    let tenant_b = pools.pool(&tenant_b_url).await.unwrap();
    sqlx::query("INSERT INTO gonvex_runtime_projects(id,name,status,auth_mode) VALUES('project','Project','active','gonvex-native')")
        .execute(&fixture).await.unwrap();
    for (tenant_id, database_url) in [
        ("tenant-a", tenant_a_url.clone()),
        ("tenant-b", tenant_b_url.clone()),
    ] {
        sqlx::query("INSERT INTO gonvex_runtime_tenants(relationship_id,project_id,tenant_id,name,database_url,status) VALUES($1,'project',$1,$1,$2,'active')")
            .bind(tenant_id).bind(database_url).execute(&fixture).await.unwrap();
    }
    let accounts = [
        ("caller", "caller@example.test", "owner"),
        ("initial", "initial@example.test", "member"),
        ("existing", "existing@example.test", "member"),
        ("developer", "developer@example.test", "member"),
        ("external", "external@example.test", "member"),
        ("race", "race@example.test", "member"),
        ("revoked", "revoked@example.test", "member"),
        ("pending", "pending@example.test", "member"),
        ("admin-target", "admin@example.test", "admin"),
        ("owner-target", "owner@example.test", "owner"),
        ("system-target", "system@example.test", "systemAdmin"),
    ];
    for (account_id, email, role) in accounts {
        sqlx::query("INSERT INTO accounts(id,auth_realm_id,email,name) VALUES($1,'project',$2,$1)")
            .bind(account_id)
            .bind(email)
            .execute(&fixture)
            .await
            .unwrap();
        sqlx::query("INSERT INTO members(id,account_id,status,role) VALUES($1,$1,'active',$2)")
            .bind(account_id)
            .bind(role)
            .execute(&tenant_a)
            .await
            .unwrap();
        sqlx::query("INSERT INTO account_tenant_index(account_id,tenant_id,member_id,status) VALUES($1,'tenant-a',$1,'active')")
            .bind(account_id).execute(&fixture).await.unwrap();
    }
    sqlx::query("INSERT INTO members(id,account_id,status,role) VALUES('race-b','race','active','member'),('revoked-b','revoked','revoked','member')")
        .execute(&tenant_b).await.unwrap();
    sqlx::query("INSERT INTO account_identities(account_id,project_id,provider,issuer,subject,email,verified_email) VALUES('existing','project','password','gonvex-native','existing@example.test','existing@example.test',TRUE)")
        .execute(&fixture).await.unwrap();
    sqlx::query("INSERT INTO gonvex_account_passwords(project_id,account_id,password_hash) VALUES('project','existing','old-hash')")
        .execute(&fixture).await.unwrap();
    sqlx::query("INSERT INTO account_identities(account_id,project_id,provider,issuer,subject,email,verified_email) VALUES('external','project','external-oidc','https://idp.example.test','external-subject','external@example.test',TRUE)")
        .execute(&fixture).await.unwrap();
    sqlx::query("INSERT INTO gonvex_project_members(project_id,email,name,role) VALUES('project','developer@example.test','Developer','dev')")
        .execute(&fixture).await.unwrap();
    sqlx::query("INSERT INTO gonvex_auth_membership_invitations(project_id,tenant_id,email) VALUES('project','tenant-b','pending@example.test')")
        .execute(&fixture).await.unwrap();

    let identity = SessionIdentity {
        project_id: "project".into(),
        account: Account {
            id: "caller".into(),
            email: "caller@example.test".into(),
            email_verified: true,
            name: "Caller".into(),
            avatar_url: String::new(),
            provider: "password".into(),
        },
    };
    let connection = ControlConnection {
        project_id: "project".into(),
        identity: Some(identity.clone()),
        tenant: Some(TenantSession {
            identity,
            route: TenantRoute {
                project_id: "project".into(),
                tenant_id: "tenant-a".into(),
                database_url: tenant_a_url.clone(),
            },
            member: Member {
                id: "caller".into(),
                account_id: "caller".into(),
                status: "active".into(),
                display_name: "Caller".into(),
                avatar_url: String::new(),
                role: "owner".into(),
                permissions: serde_json::json!({}),
                membership_revision: 1,
            },
            admission_revision: 0,
            delegation: None,
            developer_session: None,
        }),
        ..ControlConnection::default()
    };
    // The socket retains owner, but the authoritative Member has been downgraded.
    sqlx::query("UPDATE members SET role='admin' WHERE account_id='caller'")
        .execute(&tenant_a)
        .await
        .unwrap();
    let runtime = Runtime::new(test_config(control_url.clone()));
    runtime.start().await.unwrap();
    let reset =
        |member: &'static str, key: &'static str| {
            let runtime = &runtime;
            let connection = &connection;
            async move {
                runtime.execute_control_reducer(
                connection,
                "control.accounts.resetMemberPassword",
                &serde_json::json!({"memberId":member,"newPassword":"replacement-password-1"}),
                key,
            ).await
            }
        };
    let recovery = "this person's login cannot be set by an administrator";
    let mut failures = Vec::new();
    for (member, key) in [
        ("developer", "developer"),
        ("external", "external"),
        ("race", "projection-race"),
        ("revoked", "revoked-foreign"),
        ("pending", "pending-foreign"),
        ("admin-target", "downgraded-caller"),
        ("owner-target", "owner-target"),
        ("system-target", "system-target"),
    ] {
        let before = sqlx::query_scalar::<_, Option<String>>(
            "SELECT password_hash FROM gonvex_account_passwords WHERE project_id='project' AND account_id=$1",
        ).bind(member).fetch_optional(&fixture).await.unwrap().flatten();
        let result = reset(member, key).await;
        let after = sqlx::query_scalar::<_, Option<String>>(
            "SELECT password_hash FROM gonvex_account_passwords WHERE project_id='project' AND account_id=$1",
        ).bind(member).fetch_optional(&fixture).await.unwrap().flatten();
        if !result
            .as_ref()
            .err()
            .is_some_and(|error| error.to_string().contains(recovery))
            || after != before
        {
            failures.push(format!(
                "{member}: {result:?}, before={before:?}, after={after:?}"
            ));
        }
    }

    sqlx::query(
        "UPDATE gonvex_runtime_tenants SET status='disabled' WHERE project_id='project' AND tenant_id='tenant-b'",
    )
    .execute(&fixture)
    .await
    .unwrap();
    let disabled_foreign = reset("race", "disabled-foreign").await;
    assert!(
        disabled_foreign
            .as_ref()
            .err()
            .is_some_and(|error| error.to_string().contains(recovery)),
        "disabled foreign membership must deny initial password setup: {disabled_foreign:?}"
    );

    let passwordless_existing = reset("initial", "initial").await;
    assert!(
        passwordless_existing
            .as_ref()
            .err()
            .is_some_and(|error| error.to_string().contains(recovery)),
        "pre-existing passwordless account must be refused: {passwordless_existing:?}"
    );
    assert!(failures.is_empty(), "unsafe reset outcomes: {failures:#?}");

    // Single-tenant existing password account is eligible and rotates its password.
    let single_eligibility = runtime
        .execute_control_query(
            &connection,
            "control.accounts.passwordResetEligibility",
            &serde_json::json!({"memberId":"existing"}),
        )
        .await
        .unwrap();
    assert_eq!(single_eligibility["eligible"], true);
    assert_eq!(single_eligibility["existingAccount"], true);
    assert_eq!(single_eligibility["email"], "existing@example.test");
    let multi_eligibility = runtime
        .execute_control_query(
            &connection,
            "control.accounts.passwordResetEligibility",
            &serde_json::json!({"memberId":"developer"}),
        )
        .await
        .unwrap();
    assert_eq!(multi_eligibility["eligible"], false);
    assert_eq!(multi_eligibility["reason"], "account_recovery_required");
    assert_eq!(multi_eligibility["email"], "");

    let single_reset = reset("existing", "single-existing-reset").await.unwrap();
    assert_eq!(single_reset["updated"], true);
    let updated_hash = sqlx::query_scalar::<_, String>(
        "SELECT password_hash FROM gonvex_account_passwords WHERE project_id='project' AND account_id='existing'",
    )
    .fetch_one(&fixture)
    .await
    .unwrap();
    assert_ne!(updated_hash, "old-hash");

    let provisioned = runtime.execute_control_reducer(
        &connection,
        "control.accounts.provisionMemberLogin",
        &serde_json::json!({
            "email":"provisioned@example.test","name":"Provisioned","password":"provisioned-password-1",
            "role":"member","permissions":{}
        }),
        "provision-new",
    ).await.unwrap();
    let provisioned_account = provisioned["accountId"].as_str().unwrap();
    assert!(!sqlx::query_scalar::<_, bool>(
        "SELECT verified_email FROM account_identities WHERE project_id='project' AND account_id=$1 AND provider='password'",
    ).bind(provisioned_account).fetch_one(&fixture).await.unwrap());
    let provisioned_login = runtime.execute_control_action(
        &ControlConnection { project_id: "project".into(), ..Default::default() },
        "control.auth.passwordLogin",
        &serde_json::json!({"email":"provisioned@example.test","password":"provisioned-password-1"}),
        "provisioned-login",
    ).await.unwrap();
    assert_eq!(provisioned_login["activeTenantId"], "tenant-a");
    assert_eq!(provisioned_login["account"]["emailVerified"], false);
    assert!(runtime.execute_control_reducer(
        &connection,
        "control.accounts.provisionMemberLogin",
        &serde_json::json!({
            "email":"existing@example.test","name":"Existing","password":"provisioned-password-2",
            "role":"member","permissions":{}
        }),
        "provision-existing",
    ).await.unwrap_err().to_string().contains("already exists"));
    sqlx::query(
        "INSERT INTO gonvex_project_members(project_id,email,name,role) VALUES('project','unclaimed-developer@example.test','Unclaimed Developer','dev')",
    )
    .execute(&fixture)
    .await
    .unwrap();
    assert!(runtime.execute_control_reducer(
        &connection,
        "control.accounts.provisionMemberLogin",
        &serde_json::json!({
            "email":"unclaimed-developer@example.test","name":"Developer","password":"provisioned-password-3",
            "role":"member","permissions":{}
        }),
        "provision-developer",
    ).await.unwrap_err().to_string().contains("already exists"));
    runtime.shutdown().await;
    pools.close().await;
}

#[tokio::test]
async fn single_tenant_password_reset_ignores_deleted_tenants_and_removed_tombstones() {
    let data = tempfile::tempdir().unwrap();
    let control_url = gonvex_store::database_url(&data.path().join("control.db"));
    let tenant_a_url = gonvex_store::database_url(&data.path().join("tenant-a.db"));
    let tenant_b_url = gonvex_store::database_url(&data.path().join("tenant-b.db"));
    let deleted_missing_url = gonvex_store::database_url(&data.path().join("deleted-gone.db"));
    let pools = PoolRegistry::new(PoolLimits::default());
    let control = ControlPlane::connect(&control_url, pools.clone(), BTreeMap::new())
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
                    project_id: "project".into(),
                    tenant_id: tenant_id.into(),
                    database_url,
                },
                Vec::new(),
            )
            .await
            .unwrap();
    }
    let fixture = pools.pool(&control_url).await.unwrap();
    let tenant_a = pools.pool(&tenant_a_url).await.unwrap();
    let tenant_b = pools.pool(&tenant_b_url).await.unwrap();
    sqlx::query("INSERT INTO gonvex_runtime_projects(id,name,status,auth_mode) VALUES('project','Project','active','hybrid')")
        .execute(&fixture).await.unwrap();
    sqlx::query("INSERT INTO gonvex_runtime_tenants(relationship_id,project_id,tenant_id,name,database_url,status) VALUES('tenant-a','project','tenant-a','Tenant A',$1,'active'),('tenant-b','project','tenant-b','Tenant B',$2,'active')")
        .bind(&tenant_a_url).bind(&tenant_b_url).execute(&fixture).await.unwrap();
    // Permanently deleted tenant whose database file no longer exists on disk.
    sqlx::query("INSERT INTO gonvex_runtime_tenants(relationship_id,project_id,tenant_id,name,database_url,status,deleted_at) VALUES('tenant-old','project','tenant-old','Old Tenant',$1,'deleted',1700000000000)")
        .bind(&deleted_missing_url).execute(&fixture).await.unwrap();

    for (account_id, email, role) in [
        ("caller", "caller@example.test", "admin"),
        ("recreated", "recreated@example.test", "leader"),
        ("removed-elsewhere", "removed@example.test", "housekeeping"),
        ("shared", "shared@example.test", "member"),
    ] {
        sqlx::query("INSERT INTO accounts(id,auth_realm_id,email,name) VALUES($1,'project',$2,$1)")
            .bind(account_id)
            .bind(email)
            .execute(&fixture)
            .await
            .unwrap();
        sqlx::query("INSERT INTO members(id,account_id,status,role) VALUES($1,$1,'active',$2)")
            .bind(account_id)
            .bind(role)
            .execute(&tenant_a)
            .await
            .unwrap();
        sqlx::query("INSERT INTO account_tenant_index(account_id,tenant_id,member_id,status) VALUES($1,'tenant-a',$1,'active')")
            .bind(account_id).execute(&fixture).await.unwrap();
        sqlx::query("INSERT INTO gonvex_account_passwords(project_id,account_id,password_hash) VALUES('project',$1,'old-hash')")
            .bind(account_id).execute(&fixture).await.unwrap();
    }
    // `recreated` has a legacy active index row in the deleted tenant (like El Rey).
    sqlx::query("INSERT INTO account_tenant_index(account_id,tenant_id,member_id,status) VALUES('recreated','tenant-old','recreated-old','active')")
        .execute(&fixture).await.unwrap();
    // `removed-elsewhere` has a permanently removed tombstone in active tenant-b.
    sqlx::query("INSERT INTO members(id,account_id,status,role) VALUES('rem-b','removed-elsewhere','removed','member')")
        .execute(&tenant_b).await.unwrap();
    sqlx::query("INSERT INTO account_tenant_index(account_id,tenant_id,member_id,status) VALUES('removed-elsewhere','tenant-b','rem-b','removed')")
        .execute(&fixture).await.unwrap();
    // `shared` is active in tenant-b and must remain blocked.
    sqlx::query("INSERT INTO members(id,account_id,status,role) VALUES('shared-b','shared','active','member')")
        .execute(&tenant_b).await.unwrap();

    let identity = SessionIdentity {
        project_id: "project".into(),
        account: Account {
            id: "caller".into(),
            email: "caller@example.test".into(),
            email_verified: true,
            name: "Caller".into(),
            avatar_url: String::new(),
            provider: "password".into(),
        },
    };
    let connection = ControlConnection {
        project_id: "project".into(),
        identity: Some(identity.clone()),
        tenant: Some(TenantSession {
            identity,
            route: TenantRoute {
                project_id: "project".into(),
                tenant_id: "tenant-a".into(),
                database_url: tenant_a_url.clone(),
            },
            member: Member {
                id: "caller".into(),
                account_id: "caller".into(),
                status: "active".into(),
                display_name: "Caller".into(),
                avatar_url: String::new(),
                role: "admin".into(),
                permissions: serde_json::json!({}),
                membership_revision: 1,
            },
            admission_revision: 0,
            delegation: None,
            developer_session: None,
        }),
        ..ControlConnection::default()
    };

    let runtime = Runtime::new(test_config(control_url.clone()));
    runtime.start().await.unwrap();

    for (member, expected_email) in [
        ("recreated", "recreated@example.test"),
        ("removed-elsewhere", "removed@example.test"),
    ] {
        let eligibility = runtime
            .execute_control_query(
                &connection,
                "control.accounts.passwordResetEligibility",
                &serde_json::json!({"memberId": member}),
            )
            .await
            .unwrap();
        assert_eq!(
            eligibility["eligible"], true,
            "member={member}: {eligibility}"
        );
        assert_eq!(eligibility["existingAccount"], true);
        assert_eq!(eligibility["email"], expected_email);

        let reset = runtime
            .execute_control_reducer(
                &connection,
                "control.accounts.resetMemberPassword",
                &serde_json::json!({"memberId": member, "newPassword": "new-password-1234"}),
                &format!("reset-{member}"),
            )
            .await
            .unwrap();
        assert_eq!(reset["updated"], true);
    }

    let shared_eligibility = runtime
        .execute_control_query(
            &connection,
            "control.accounts.passwordResetEligibility",
            &serde_json::json!({"memberId": "shared"}),
        )
        .await
        .unwrap();
    assert_eq!(shared_eligibility["eligible"], false);
    assert_eq!(shared_eligibility["reason"], "account_recovery_required");

    let shared_err = runtime
        .execute_control_reducer(
            &connection,
            "control.accounts.resetMemberPassword",
            &serde_json::json!({"memberId": "shared", "newPassword": "new-password-1234"}),
            "reset-shared",
        )
        .await
        .unwrap_err()
        .to_string();
    assert!(
        shared_err.contains("ACCOUNT_RECOVERY_REQUIRED"),
        "{shared_err}"
    );

    runtime.shutdown().await;
    pools.close().await;
}

/// Real sign-ins, including directory routing and tenant-local admission, with
/// only two control connections and two shared SQL slots.
#[tokio::test]
async fn concurrent_signins_complete_with_two_sql_slots() {
    let (_data, scoped, pools, fixture) = sqlite_fixture("control").await;
    let control = ControlPlane::connect(&scoped, pools.clone(), BTreeMap::new())
        .await
        .unwrap();
    // Same file for control and tenant also exercises single-database mode.
    control
        .clone()
        .provision_tenant_database(
            TenantRoute {
                project_id: "project".into(),
                tenant_id: "tenant".into(),
                database_url: scoped.clone(),
            },
            Vec::new(),
        )
        .await
        .unwrap();
    sqlx::query("INSERT INTO gonvex_runtime_projects(id,name,status,auth_mode) VALUES('project','Project','active','gonvex-native')").execute(&fixture).await.unwrap();
    sqlx::query("INSERT INTO gonvex_runtime_tenants(relationship_id,project_id,tenant_id,name,database_url,status) VALUES('tenant','project','tenant','Tenant',$1,'active')").bind(&scoped).execute(&fixture).await.unwrap();
    let mut hash = [0u8; 32];
    pbkdf2_hmac::<Sha256>(b"password", b"salt", 1, &mut hash);
    let encoded = format!(
        "pbkdf2_sha256$1${}${}",
        URL_SAFE_NO_PAD.encode(b"salt"),
        URL_SAFE_NO_PAD.encode(hash)
    );
    for i in 0..20 {
        let id = format!("account-{i}");
        let email = format!("person{i}@example.test");
        sqlx::query(
            "INSERT INTO accounts(id,auth_realm_id,email,name) VALUES($1,'project',$2,'Person')",
        )
        .bind(&id)
        .bind(&email)
        .execute(&fixture)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO account_identities(account_id,project_id,provider,issuer,subject,email,verified_email) VALUES($1,'project','password','gonvex-native',$2,$2,TRUE)",
        )
        .bind(&id)
        .bind(&email)
        .execute(&fixture)
        .await
        .unwrap();
        sqlx::query("INSERT INTO gonvex_account_passwords(project_id,account_id,password_hash) VALUES('project',$1,$2)").bind(&id).bind(&encoded).execute(&fixture).await.unwrap();
        sqlx::query("INSERT INTO members(id,account_id,status) VALUES($1,$1,'active')")
            .bind(&id)
            .execute(&fixture)
            .await
            .unwrap();
        sqlx::query("INSERT INTO account_tenant_index(account_id,tenant_id,member_id,status) VALUES($1,'tenant',$1,'active')").bind(&id).execute(&fixture).await.unwrap();
    }
    let mut config = test_config(scoped);
    config.database_max_connections = 2;
    config.database_max_idle_connections = 2;
    config.database_max_total_connections = 2;
    let runtime = Runtime::new(config);
    runtime.start().await.unwrap();
    let mut tasks = tokio::task::JoinSet::new();
    for i in 0..20 {
        let runtime = runtime.clone();
        tasks.spawn(async move {
            let connection = ControlConnection { project_id: "project".into(), ..Default::default() };
            let args = serde_json::json!({"email":format!("person{i}@example.test"),"password":"password"});
            let key = format!("login-{i}");
            let result = runtime.execute_control_action(&connection,"control.auth.passwordLogin",&args,&key).await.unwrap();
            assert_eq!(result["activeTenantId"], "tenant");
            assert_eq!(result["tenants"][0]["memberId"], format!("account-{i}"));
            let replay = runtime.execute_control_action(&connection,"control.auth.passwordLogin",&args,&key).await.unwrap();
            assert_eq!(replay["accessToken"], result["accessToken"]);
        });
    }
    tokio::time::timeout(Duration::from_secs(10), async {
        while let Some(result) = tasks.join_next().await {
            result.unwrap();
        }
    })
    .await
    .expect("all 20 sign-ins and idempotent replays must complete without starvation");
    sqlx::query("UPDATE members SET status='revoked' WHERE account_id='account-0'")
        .execute(&fixture)
        .await
        .unwrap();
    let replay = runtime
        .execute_control_action(
            &ControlConnection {
                project_id: "project".into(),
                ..Default::default()
            },
            "control.auth.passwordLogin",
            &serde_json::json!({"email":"person0@example.test","password":"password"}),
            "login-0",
        )
        .await
        .unwrap();
    assert_eq!(
        replay["tenants"],
        serde_json::json!([]),
        "replays must revalidate current membership"
    );
    assert_eq!(replay["activeTenantId"], "");
    sqlx::query(
        "UPDATE gonvex_runtime_projects SET owner_email='person1@example.test' WHERE id='project'",
    )
    .execute(&fixture)
    .await
    .unwrap();
    let login = runtime
        .execute_control_action(
            &ControlConnection {
                project_id: "project".into(),
                ..Default::default()
            },
            "control.auth.passwordLogin",
            &serde_json::json!({"email":"person1@example.test","password":"password"}),
            "login-1",
        )
        .await
        .unwrap();
    let session = control
        .authenticate_session(
            login["accessToken"].as_str().unwrap(),
            Some("project"),
            Some("tenant"),
        )
        .await
        .unwrap();
    let overview = tokio::time::timeout(
        Duration::from_secs(5),
        runtime.execute_control_query(
            &ControlConnection {
                project_id: "project".into(),
                identity: Some(session.identity),
                ..Default::default()
            },
            "control.support.listTenants",
            &serde_json::json!({}),
        ),
    )
    .await
    .expect("support overview must release control capacity before tenant counts")
    .unwrap();
    assert_eq!(overview[0]["userCount"], 19);
    drop(runtime);
    pools.close().await;
    fixture.close().await;
}

#[tokio::test]
async fn external_exchange_without_project_is_typed_unauthenticated() {
    let (_data, database_url, _pools, _fixture) = sqlite_fixture("control").await;
    let runtime = Runtime::new(test_config(database_url));
    runtime.start().await.unwrap();
    for project in ["", "missing-project"] {
        let error = runtime
            .execute_control_action(
                &ControlConnection {
                    project_id: project.into(),
                    ..Default::default()
                },
                "control.auth.exchangeExternalToken",
                &serde_json::json!({"provider":"firebase", "token":"not-a-real-token"}),
                "missing-project-exchange",
            )
            .await
            .unwrap_err();
        assert!(
            matches!(error, ControlError::AuthenticationRequired),
            "{error}"
        );
    }
}

#[tokio::test]
async fn rejected_socket_auth_preserves_project_for_external_exchange() {
    use futures_util::{SinkExt, StreamExt};
    use gonvex_runtime::accept::{AcceptedSocket, TunedListener};
    use tokio_tungstenite::tungstenite::Message;
    let (_data, database_url, _pools, fixture) = sqlite_fixture("control").await;
    let runtime = Runtime::new(test_config(database_url));
    runtime.start().await.unwrap();
    sqlx::query("INSERT INTO gonvex_runtime_projects(id,name,status,auth_mode) VALUES('project','Project','active','firebase')")
        .execute(&fixture).await.unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let router = runtime.router();
    let server = tokio::spawn(async move {
        axum::serve(
            TunedListener::new(listener, Default::default()),
            router.into_make_service_with_connect_info::<AcceptedSocket>(),
        )
        .await
        .unwrap();
    });
    let (mut socket, _) = tokio_tungstenite::connect_async(format!("ws://{address}/ws"))
        .await
        .unwrap();
    let ready = socket.next().await.unwrap().unwrap();
    assert!(ready.to_text().unwrap().contains("session.ready"));
    for (project, expected_code, expected_error) in [
        (
            "project",
            Value::Null,
            "external identity provider is disabled",
        ),
        (
            "missing-project",
            serde_json::json!("unauthenticated"),
            "authentication is required",
        ),
    ] {
        socket.send(Message::text(serde_json::json!({"type":"auth","id":"rejected","project":project,"tenant":"tenant-b","token":"revoked-session"}).to_string())).await.unwrap();
        let rejected: Value =
            serde_json::from_str(socket.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
        assert_eq!(rejected["type"], "auth.error");
        socket.send(Message::text(serde_json::json!({"type":"action.call","id":"exchange","path":"control.auth.exchangeExternalToken","scope":"control","idempotencyKey":"exchange","args":{"provider":"firebase","token":"test-token"}}).to_string())).await.unwrap();
        let result: Value = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let result: Value =
                    serde_json::from_str(socket.next().await.unwrap().unwrap().to_text().unwrap())
                        .unwrap();
                if result["id"] == "exchange" {
                    break result;
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(result["type"], "action.error");
        assert_eq!(result["code"], expected_code);
        assert!(
            result["error"].as_str().unwrap().contains(expected_error),
            "{result}"
        );
    }
    socket.close(None).await.unwrap();
    server.abort();
}

async fn seed_password_account(fixture: &SqlitePool) {
    for statement in [
        "INSERT INTO gonvex_runtime_projects(id,name,status,auth_mode) VALUES('project','Project','active','gonvex-native')",
        "INSERT INTO accounts(id,auth_realm_id,email,name) VALUES('account','project','person@example.test','Person')",
        "INSERT INTO account_identities(account_id,project_id,provider,issuer,subject,email,verified_email) VALUES('account','project','password','gonvex-native','person@example.test','person@example.test',TRUE)",
    ] {
        sqlx::query(statement).execute(fixture).await.unwrap();
    }
    let mut password_hash = [0_u8; 32];
    pbkdf2_hmac::<Sha256>(
        b"correct horse battery staple",
        b"fixed-test-salt",
        1,
        &mut password_hash,
    );
    sqlx::query(
        "INSERT INTO gonvex_account_passwords(project_id,account_id,password_hash) VALUES('project','account',$1)",
    )
    .bind(format!(
        "pbkdf2_sha256$1${}${}",
        URL_SAFE_NO_PAD.encode(b"fixed-test-salt"),
        URL_SAFE_NO_PAD.encode(password_hash)
    ))
    .execute(fixture)
    .await
    .unwrap();
}

/// A refresh whose reply was lost is retried with the same idempotency key.
/// The retry must receive the rotated session instead of revoking the login,
/// but only while that session is still the live head of its family.
#[tokio::test]
async fn retried_refresh_replays_the_rotated_session() {
    let (data, database_url, fixture_pools, fixture) = sqlite_fixture("control").await;
    let runtime = Runtime::new(test_config(database_url.clone()));
    runtime.start().await.unwrap();
    seed_password_account(&fixture).await;
    let connection = ControlConnection {
        project_id: "project".to_owned(),
        ..ControlConnection::default()
    };
    let refresh = |token: String, key: &'static str| {
        let runtime = &runtime;
        let connection = &connection;
        async move {
            runtime
                .execute_control_action(
                    connection,
                    "control.auth.refreshSession",
                    &serde_json::json!({ "refreshToken": token }),
                    key,
                )
                .await
        }
    };
    let error_text = |result: Result<Value, ControlError>| result.unwrap_err().to_string();
    let login = runtime
        .execute_control_action(
            &connection,
            "control.auth.passwordLogin",
            &serde_json::json!({"email":"person@example.test","password":"correct horse battery staple"}),
            "login",
        )
        .await
        .unwrap();
    let original = login["refreshToken"].as_str().unwrap().to_owned();
    let rotated = refresh(original.clone(), "attempt-1").await.unwrap();
    // The reply was lost; the client retries well past the 5-second grace.
    sqlx::query(&format!(
        "UPDATE gonvex_auth_refresh_tokens SET used_at={NOW_MS}-60000 WHERE token_hash=$1"
    ))
    .bind(token_hash(&original))
    .execute(&fixture)
    .await
    .unwrap();
    let replayed = refresh(original.clone(), "attempt-1").await.unwrap();
    assert_eq!(replayed["refreshToken"], rotated["refreshToken"]);
    assert_eq!(replayed["accessToken"], rotated["accessToken"]);

    // Too late: the stored result is no longer handed out.
    sqlx::query(&format!(
        "UPDATE gonvex_control_idempotency SET updated_at={NOW_MS}-660000 WHERE idempotency_key='attempt-1'"
    ))
    .execute(&fixture)
    .await
    .unwrap();
    assert!(error_text(refresh(original.clone(), "attempt-1").await)
        .contains("invalid or expired refresh token"));
    sqlx::query(&format!(
        "UPDATE gonvex_control_idempotency SET updated_at={NOW_MS} WHERE idempotency_key='attempt-1'"
    ))
    .execute(&fixture)
    .await
    .unwrap();

    // Once the rotated session is itself used, the old retry is refused
    // without revoking the healthy family.
    let next = refresh(
        rotated["refreshToken"].as_str().unwrap().to_owned(),
        "attempt-2",
    )
    .await
    .unwrap();
    assert!(error_text(refresh(original.clone(), "attempt-1").await).contains("already rotated"));
    assert!(sqlx::query_scalar::<_, bool>(
        "SELECT revoked_at IS NULL FROM gonvex_auth_refresh_tokens WHERE token_hash=$1"
    )
    .bind(token_hash(next["refreshToken"].as_str().unwrap()))
    .fetch_one(&fixture)
    .await
    .unwrap());

    // A stale copy under a new key is still reuse and revokes the family.
    assert!(error_text(refresh(original.clone(), "attempt-3").await).contains("reuse detected"));
    assert!(error_text(refresh(original, "attempt-1").await)
        .contains("invalid or expired refresh token"));

    runtime.shutdown().await;
    fixture_pools.close().await;
    drop(data);
}

#[tokio::test]
async fn support_sessions_carry_account_and_tenant_labels() {
    let (data, database_url, fixture_pools, fixture) = sqlite_fixture("control").await;
    let runtime = Runtime::new(test_config(database_url.clone()));
    runtime.start().await.unwrap();
    sqlx::query(
        "INSERT INTO gonvex_runtime_projects(id,name,status,owner_email) VALUES('project','Project','active','owner@example.test'),('other','Other','active','other@example.test')",
    ).execute(&fixture).await.unwrap();
    sqlx::query("INSERT INTO accounts(id,auth_realm_id,email,name) VALUES('owner','project','owner@example.test','Owner')")
        .execute(&fixture)
        .await
        .unwrap();
    sqlx::query("INSERT INTO account_identities(account_id,project_id,provider,issuer,subject,email,verified_email) VALUES('owner','project','password','gonvex-native','owner@example.test','owner@example.test',TRUE)")
        .execute(&fixture)
        .await
        .unwrap();
    sqlx::query("INSERT INTO accounts(id,email,name) VALUES('ana','ana@example.test','Ana Mora'),('blank','','')")
        .execute(&fixture)
        .await
        .unwrap();
    // A tenant with the same id in another project must not label this session.
    sqlx::query(
        "INSERT INTO gonvex_runtime_tenants(relationship_id,project_id,tenant_id,name,domain,database_url,status) VALUES('acme','project','acme','Acme','acme',$1,'active'),('foreign','other','ghost','Foreign','foreign',$1,'active')",
    ).bind(&database_url).execute(&fixture).await.unwrap();
    sqlx::query(&format!(
        "INSERT INTO gonvex_support_sessions(id,project_id,tenant_id,account_id,release,environment,last_seen_at) VALUES
         ('labeled','project','acme','ana','5.4.90 (288d9aa)','production',{NOW_MS}),
         ('unknown','project','ghost','blank','5.4.90','production',{NOW_MS}-1000)"
    ))
    .execute(&fixture)
    .await
    .unwrap();
    let connection = ControlConnection {
        project_id: "project".to_owned(),
        identity: Some(SessionIdentity {
            project_id: "project".to_owned(),
            account: Account {
                id: "owner".to_owned(),
                email: "owner@example.test".to_owned(),
                email_verified: true,
                name: "Owner".to_owned(),
                avatar_url: String::new(),
                provider: "password".to_owned(),
            },
        }),
        ..ControlConnection::default()
    };
    let sessions = runtime
        .execute_control_query(
            &connection,
            "control.support.listSessions",
            &serde_json::json!({}),
        )
        .await
        .expect("a project owner lists support sessions");
    let sessions = sessions.as_array().unwrap();
    assert_eq!(sessions.len(), 2);
    let labeled = &sessions[0];
    assert_eq!(labeled["id"], "labeled");
    assert_eq!(labeled["accountId"], "ana");
    assert_eq!(labeled["userName"], "Ana Mora");
    assert_eq!(labeled["userEmail"], "ana@example.test");
    assert_eq!(labeled["tenantName"], "Acme");
    assert_eq!(labeled["tenantDomain"], "acme");
    let unknown = sessions[1].as_object().unwrap();
    assert_eq!(unknown["id"], "unknown");
    for key in ["userName", "userEmail", "tenantName", "tenantDomain"] {
        assert!(
            !unknown.contains_key(key),
            "{key} must be omitted without a label"
        );
    }
    let detail = runtime
        .execute_control_query(
            &connection,
            "control.support.getSession",
            &serde_json::json!({"id":"labeled"}),
        )
        .await
        .expect("a project owner reads one support session");
    assert_eq!(detail["userName"], "Ana Mora");
    assert_eq!(detail["tenantName"], "Acme");
    runtime.shutdown().await;
    fixture_pools.close().await;
    drop(data);
}

#[tokio::test]
async fn whsec_2026_174_project_roles_require_authoritative_email_ownership() {
    let data = tempfile::tempdir().unwrap();
    let control_url = gonvex_store::database_url(&data.path().join("control.db"));
    let tenant_url = gonvex_store::database_url(&data.path().join("tenant.db"));
    let pools = PoolRegistry::new(PoolLimits::default());
    let control = ControlPlane::connect(&control_url, pools.clone(), BTreeMap::new())
        .await
        .unwrap();
    control
        .clone()
        .provision_tenant_database(
            TenantRoute {
                project_id: "project".into(),
                tenant_id: "tenant-a".into(),
                database_url: tenant_url.clone(),
            },
            Vec::new(),
        )
        .await
        .unwrap();
    pools.close_database(&tenant_url).await;
    let fixture = pools.pool(&control_url).await.unwrap();
    sqlx::query(
        "INSERT INTO gonvex_runtime_projects(id,name,database_mode,database_url,status,auth_mode,owner_email) VALUES('project','Project','multiTenant',$1,'active','hybrid','owner@example.test')",
    )
    .bind(&control_url)
    .execute(&fixture)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO gonvex_runtime_tenants(relationship_id,project_id,tenant_id,name,database_url,status) VALUES('tenant-a','project','tenant-a','Tenant A',$1,'active')",
    )
    .bind(&tenant_url)
    .execute(&fixture)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO gonvex_project_members(project_id,email,name,role) VALUES('project','admin@example.test','Admin','admin'),('project','dev@example.test','Dev','dev'),('project','provisioned@example.test','Provisioned','dev'),('project','legacy-demo@example.test','Legacy Demo','admin')",
    )
    .execute(&fixture)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO gonvex_dashboard_accounts(email,name,role,password_hash) VALUES('owner@example.test','Owner','admin','unused'),('admin@example.test','Admin','standard','unused')",
    )
    .execute(&fixture)
    .await
    .unwrap();

    // 1. Legitimate verified owner.
    sqlx::query("INSERT INTO accounts(id,auth_realm_id,email,name) VALUES('legit-owner','project','owner@example.test','Owner')")
        .execute(&fixture).await.unwrap();
    sqlx::query("INSERT INTO account_identities(account_id,project_id,provider,issuer,subject,email,verified_email) VALUES('legit-owner','project','external-oidc','https://idp.example.test','owner-sub','owner@example.test',TRUE)")
        .execute(&fixture).await.unwrap();

    // 2. Unverified external signup claiming owner@example.test.
    sqlx::query("INSERT INTO accounts(id,auth_realm_id,email,name) VALUES('unverified-owner','project','owner@example.test','Spoof')")
        .execute(&fixture).await.unwrap();
    sqlx::query("INSERT INTO account_identities(account_id,project_id,provider,issuer,subject,email,verified_email) VALUES('unverified-owner','project','external-oidc','https://idp.example.test','spoof-sub','owner@example.test',FALSE)")
        .execute(&fixture).await.unwrap();

    // 3. Account claiming admin@example.test whose only verified identity is an unrelated address.
    sqlx::query("INSERT INTO accounts(id,auth_realm_id,email,name) VALUES('mismatched-admin','project','admin@example.test','Mismatch')")
        .execute(&fixture).await.unwrap();
    sqlx::query("INSERT INTO account_identities(account_id,project_id,provider,issuer,subject,email,verified_email) VALUES('mismatched-admin','project','external-oidc','https://idp.example.test','other-sub','other@example.test',TRUE)")
        .execute(&fixture).await.unwrap();

    // 4. Tenant-admin provisioned login matching a later project-role entry.
    sqlx::query("INSERT INTO accounts(id,auth_realm_id,email,name) VALUES('provisioned-dev','project','provisioned@example.test','Provisioned')")
        .execute(&fixture).await.unwrap();
    sqlx::query("INSERT INTO account_identities(account_id,project_id,provider,issuer,subject,email,verified_email) VALUES('provisioned-dev','project','password','project','provisioned@example.test','provisioned@example.test',TRUE)")
        .execute(&fixture).await.unwrap();
    sqlx::query("INSERT INTO gonvex_member_login_provisioning(project_id,tenant_id,email,account_id,created_by) VALUES('project','tenant-a','provisioned@example.test','provisioned-dev','legit-owner')")
        .execute(&fixture).await.unwrap();

    // 5. Pre-existing legacy demo account with synthetic verified_email=TRUE.
    sqlx::query("INSERT INTO accounts(id,auth_realm_id,email,name) VALUES('legacy-demo','project','legacy-demo@example.test','Legacy Demo')")
        .execute(&fixture).await.unwrap();
    sqlx::query("INSERT INTO account_identities(account_id,project_id,provider,issuer,subject,email,verified_email) VALUES('legacy-demo','project','password','project','legacy-demo@example.test','legacy-demo@example.test',TRUE)")
        .execute(&fixture).await.unwrap();
    sqlx::query("INSERT INTO gonvex_demo_accounts(project_id,account_id,tenant_id,label) VALUES('project','legacy-demo','tenant-a','demo')")
        .execute(&fixture).await.unwrap();

    let runtime = Runtime::new(test_config(control_url.clone()));
    runtime.start().await.unwrap();

    let make_conn = |id: &str, email: &str| ControlConnection {
        project_id: "project".into(),
        identity: Some(SessionIdentity {
            project_id: "project".into(),
            account: Account {
                id: id.into(),
                email: email.into(),
                email_verified: true,
                name: id.into(),
                avatar_url: String::new(),
                provider: "external-oidc".into(),
            },
        }),
        ..ControlConnection::default()
    };

    // All unverified / mismatched / provisioned / demo principals are denied project roles.
    for (id, email) in [
        ("unverified-owner", "owner@example.test"),
        ("mismatched-admin", "admin@example.test"),
        ("provisioned-dev", "provisioned@example.test"),
        ("legacy-demo", "legacy-demo@example.test"),
    ] {
        let conn = make_conn(id, email);
        assert!(
            matches!(
                runtime
                    .execute_control_query(
                        &conn,
                        "control.support.listTenants",
                        &serde_json::json!({})
                    )
                    .await,
                Err(ControlError::DeveloperRequired)
            ),
            "{id} must not satisfy Developer"
        );
        assert!(
            matches!(
                runtime
                    .execute_control_query(
                        &conn,
                        "control.project.developers.list",
                        &serde_json::json!({})
                    )
                    .await,
                Err(ControlError::ProjectAdminRequired)
            ),
            "{id} must not satisfy ProjectAdmin"
        );
        let status = runtime
            .execute_control_query(&conn, "control.developer.status", &serde_json::json!({}))
            .await
            .unwrap();
        assert_eq!(
            status["developer"], false,
            "{id} must not report developer=true"
        );

        // Pre-minted developer grant redemption must also reject non-authoritative accounts.
        let grant_token = format!("gvx_imp_{id}");
        sqlx::query(&format!(
            "INSERT INTO gonvex_impersonation_grants(id,project_id,token_hash,actor_account_id,target_account_id,tenant_id,reason,expires_at) VALUES($1,'project',$2,$3,$3,'tenant-a','developer mode',{NOW_MS}+300000)"
        ))
        .bind(format!("devmode_{id}"))
        .bind(token_hash(&grant_token))
        .bind(id)
        .execute(&fixture)
        .await
        .unwrap();
        assert!(
            control
                .authenticate_impersonation(&grant_token, Some("project"), Some("tenant-a"), "c1")
                .await
                .is_err(),
            "{id} must not redeem developer grant"
        );
    }

    // Native session dashboard auth must reject mismatched verified identity.
    sqlx::query(&format!(
        "INSERT INTO gonvex_auth_sessions(token_hash,project_id,account_id,family_id,expires_at) VALUES($1,'project','mismatched-admin','f1',{NOW_MS}+3600000),($2,'project','legit-owner','f2',{NOW_MS}+3600000)"
    ))
    .bind(token_hash("gvx_session_mismatched"))
    .bind(token_hash("gvx_session_legit_owner"))
    .execute(&fixture)
    .await
    .unwrap();
    let denied_me = runtime
        .router()
        .oneshot(
            Request::get("/dev/auth/me")
                .header("authorization", "Bearer gvx_session_mismatched")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(denied_me.status(), StatusCode::UNAUTHORIZED);
    let allowed_me = runtime
        .router()
        .oneshot(
            Request::get("/dev/auth/me")
                .header("authorization", "Bearer gvx_session_legit_owner")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(allowed_me.status(), StatusCode::OK);

    // Legitimate verified owner succeeds on ProjectAdmin, Developer, and demo lifecycle.
    let owner_conn = make_conn("legit-owner", "owner@example.test");
    assert_eq!(
        runtime
            .execute_control_query(
                &owner_conn,
                "control.developer.status",
                &serde_json::json!({})
            )
            .await
            .unwrap()["developer"],
        true
    );
    let tenants = runtime
        .execute_control_query(
            &owner_conn,
            "control.support.listTenants",
            &serde_json::json!({}),
        )
        .await
        .unwrap();
    assert_eq!(tenants.as_array().unwrap().len(), 1);

    // Demo creation must refuse role-listed addresses (owner and project members).
    for reserved in ["owner@example.test", "dev@example.test"] {
        let err = runtime
            .execute_control_reducer(
                &owner_conn,
                "control.demos.create",
                &serde_json::json!({
                    "tenantId": "tenant-a",
                    "email": reserved,
                    "name": "Reserved Demo",
                    "password": "demo-password-1234",
                    "label": "demo"
                }),
                &format!("demo-reserved-{reserved}"),
            )
            .await
            .unwrap_err();
        assert!(err.to_string().contains("project role"), "{err}");
    }

    // Creating a normal demo account still works and signs into its tenant,
    // is stored unverified, and cannot later be granted a project role.
    let created_demo = runtime
        .execute_control_reducer(
            &owner_conn,
            "control.demos.create",
            &serde_json::json!({
                "tenantId": "tenant-a",
                "email": "fresh-demo@example.test",
                "name": "Fresh Demo",
                "password": "demo-password-1234",
                "label": "demo"
            }),
            "demo-create-fresh",
        )
        .await
        .unwrap();
    let demo_account_id = created_demo["accountId"].as_str().unwrap();
    assert!(!sqlx::query_scalar::<_, bool>(
        "SELECT verified_email FROM account_identities WHERE project_id='project' AND account_id=$1 AND provider='password'",
    )
    .bind(demo_account_id)
    .fetch_one(&fixture)
    .await
    .unwrap());
    let demo_login = runtime
        .execute_control_action(
            &ControlConnection {
                project_id: "project".into(),
                ..Default::default()
            },
            "control.auth.passwordLogin",
            &serde_json::json!({"email":"fresh-demo@example.test","password":"demo-password-1234"}),
            "demo-login-fresh",
        )
        .await
        .unwrap();
    assert_eq!(demo_login["activeTenantId"], "tenant-a");

    // Granting a project role to a demo account is refused via both Control Plane and operator HTTP.
    let invite_err = runtime
        .execute_control_reducer(
            &owner_conn,
            "control.project.developers.invite",
            &serde_json::json!({"email":"fresh-demo@example.test","name":"Demo","role":"dev"}),
            "invite-demo-dev",
        )
        .await
        .unwrap_err();
    assert!(
        invite_err.to_string().contains("demo accounts"),
        "{invite_err}"
    );
    let http_invite = runtime
        .router()
        .oneshot(
            Request::post("/dev/projects/project/members")
                .header("authorization", "Bearer test-admin-key")
                .header("content-type", "application/json")
                .body(Body::from(
                    serde_json::json!({"email":"fresh-demo@example.test","name":"Demo","role":"dev"})
                        .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(http_invite.status(), StatusCode::BAD_REQUEST);

    runtime.shutdown().await;
    pools.close().await;
    drop(data);
}

#[tokio::test]
async fn whsec_2026_173_password_and_refresh_receipts_revalidate_current_state() {
    let (data, database_url, fixture_pools, fixture) = sqlite_fixture("control").await;
    let runtime = Runtime::new(test_config(database_url.clone()));
    runtime.start().await.unwrap();
    seed_password_account(&fixture).await;
    let connection = ControlConnection {
        project_id: "project".to_owned(),
        ..ControlConnection::default()
    };

    // Valid login + valid retry return the same live credentials.
    let login_args = serde_json::json!({
        "email": "person@example.test",
        "password": "correct horse battery staple",
    });
    let first = runtime
        .execute_control_action(
            &connection,
            "control.auth.passwordLogin",
            &login_args,
            "pw-key-1",
        )
        .await
        .unwrap();
    let replay = runtime
        .execute_control_action(
            &connection,
            "control.auth.passwordLogin",
            &login_args,
            "pw-key-1",
        )
        .await
        .unwrap();
    assert_eq!(replay["accessToken"], first["accessToken"]);
    assert_eq!(replay["refreshToken"], first["refreshToken"]);

    // Wrong password, missing password, and unexpected fields must never replay cached credentials.
    for bad_args in [
        serde_json::json!({"email": "person@example.test", "password": "wrong password"}),
        serde_json::json!({"email": "person@example.test"}),
        serde_json::json!({"email": "person@example.test", "password": "correct horse battery staple", "extra": true}),
    ] {
        assert!(
            runtime
                .execute_control_action(
                    &connection,
                    "control.auth.passwordLogin",
                    &bad_args,
                    "pw-key-1",
                )
                .await
                .is_err(),
            "invalid password login arguments must not return cached receipt: {bad_args}"
        );
    }

    // Switching project auth mode to external-only blocks password receipt replay.
    sqlx::query("UPDATE gonvex_runtime_projects SET auth_mode='firebase' WHERE id='project'")
        .execute(&fixture)
        .await
        .unwrap();
    assert!(runtime
        .execute_control_action(
            &connection,
            "control.auth.passwordLogin",
            &login_args,
            "pw-key-1",
        )
        .await
        .unwrap_err()
        .to_string()
        .contains("password authentication is disabled"));
    sqlx::query("UPDATE gonvex_runtime_projects SET auth_mode='gonvex-native' WHERE id='project'")
        .execute(&fixture)
        .await
        .unwrap();

    // Disabling the account blocks password receipt replay.
    sqlx::query(&format!(
        "UPDATE accounts SET disabled_at={NOW_MS} WHERE id='account'"
    ))
    .execute(&fixture)
    .await
    .unwrap();
    assert!(runtime
        .execute_control_action(
            &connection,
            "control.auth.passwordLogin",
            &login_args,
            "pw-key-1",
        )
        .await
        .is_err());
    sqlx::query("UPDATE accounts SET disabled_at=NULL WHERE id='account'")
        .execute(&fixture)
        .await
        .unwrap();

    // Legacy email-keyed receipt without immutable account binding is never returned.
    sqlx::query(
        r#"INSERT INTO gonvex_control_idempotency
           (project_id,subject_id,idempotency_key,kind,path,state,result,error)
           VALUES('project',$1,'legacy-pw-key','action','control.auth.passwordLogin','completed',$2,'')"#,
    )
    .bind(format!("auth:{}", token_hash("person@example.test")))
    .bind(serde_json::json!({
        "accessToken": "gvx_session_legacy_stolen",
        "refreshToken": "gvx_refresh_legacy_stolen",
        "account": {"id": "account", "email": "person@example.test"},
    }))
    .execute(&fixture)
    .await
    .unwrap();
    let fresh_after_legacy = runtime
        .execute_control_action(
            &connection,
            "control.auth.passwordLogin",
            &login_args,
            "legacy-pw-key",
        )
        .await
        .unwrap();
    assert_ne!(
        fresh_after_legacy["accessToken"],
        "gvx_session_legacy_stolen"
    );

    // Revoking the recorded session blocks password receipt replay.
    sqlx::query(&format!(
        "UPDATE gonvex_auth_sessions SET revoked_at={NOW_MS} WHERE token_hash=$1"
    ))
    .bind(token_hash(first["accessToken"].as_str().unwrap()))
    .execute(&fixture)
    .await
    .unwrap();
    assert!(runtime
        .execute_control_action(
            &connection,
            "control.auth.passwordLogin",
            &login_args,
            "pw-key-1",
        )
        .await
        .unwrap_err()
        .to_string()
        .contains("no longer active"));

    // Refresh replay must revalidate account liveness, exact arguments, and recorded access grant.
    let original_refresh = fresh_after_legacy["refreshToken"]
        .as_str()
        .unwrap()
        .to_owned();
    let rotated = runtime
        .execute_control_action(
            &connection,
            "control.auth.refreshSession",
            &serde_json::json!({"refreshToken": original_refresh}),
            "refresh-key-1",
        )
        .await
        .unwrap();
    // Valid replay still works.
    let replayed_refresh = runtime
        .execute_control_action(
            &connection,
            "control.auth.refreshSession",
            &serde_json::json!({"refreshToken": original_refresh}),
            "refresh-key-1",
        )
        .await
        .unwrap();
    assert_eq!(replayed_refresh["accessToken"], rotated["accessToken"]);
    assert_eq!(replayed_refresh["refreshToken"], rotated["refreshToken"]);

    // Extra arguments are rejected on refresh replay.
    assert!(runtime
        .execute_control_action(
            &connection,
            "control.auth.refreshSession",
            &serde_json::json!({"refreshToken": original_refresh, "unexpected": 1}),
            "refresh-key-1",
        )
        .await
        .is_err());

    // Disabling the account blocks refresh replay even while replacement refresh row is live.
    sqlx::query(&format!(
        "UPDATE accounts SET disabled_at={NOW_MS} WHERE id='account'"
    ))
    .execute(&fixture)
    .await
    .unwrap();
    assert!(runtime
        .execute_control_action(
            &connection,
            "control.auth.refreshSession",
            &serde_json::json!({"refreshToken": original_refresh}),
            "refresh-key-1",
        )
        .await
        .is_err());
    sqlx::query("UPDATE accounts SET disabled_at=NULL WHERE id='account'")
        .execute(&fixture)
        .await
        .unwrap();

    // Revoking the recorded access session blocks refresh replay.
    sqlx::query(&format!(
        "UPDATE gonvex_auth_sessions SET revoked_at={NOW_MS} WHERE token_hash=$1"
    ))
    .bind(token_hash(rotated["accessToken"].as_str().unwrap()))
    .execute(&fixture)
    .await
    .unwrap();
    assert!(runtime
        .execute_control_action(
            &connection,
            "control.auth.refreshSession",
            &serde_json::json!({"refreshToken": original_refresh}),
            "refresh-key-1",
        )
        .await
        .unwrap_err()
        .to_string()
        .contains("invalid or expired refresh token"));

    runtime.shutdown().await;
    fixture_pools.close().await;
    drop(data);
}
