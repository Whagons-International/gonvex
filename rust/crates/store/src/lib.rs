#![warn(clippy::redundant_clone)]
//! SQLite ownership for the Rust runtime.
//!
//! Browser and module inputs name a project and tenant. They never carry a
//! database URL. This crate resolves physical databases from trusted runtime
//! configuration or the Control Plane, then performs the final tenant-local
//! Member admission check on the selected tenant database.

use std::collections::BTreeMap;
use std::sync::Arc;

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::sqlite::SqliteRow;
use sqlx::types::Json;
use sqlx::{Row, Sqlite, SqlitePool, Transaction};
use subtle::ConstantTimeEq;
use thiserror::Error;

/// `CAST(unixepoch('subsec') * 1000 AS INTEGER)` as a literal for `concat!`.
macro_rules! now_ms {
    () => {
        "CAST(unixepoch('subsec') * 1000 AS INTEGER)"
    };
}

pub mod capture;
pub mod record_views;
pub use capture::CAPTURE_FUNCTION;
pub mod checkpoint;
mod compaction;
mod data_dir;
pub mod direct;
pub mod json_rows;
pub use json_rows::{JsonRowBatch, JsonRows};
mod sync_barrier;
mod writer_schema;
pub use sync_barrier::WAL_SYNCS;
pub use writer_schema::{restore as restore_writer_only_schema, writer_schema_counters};
pub mod feed;
mod registry;
pub mod rows;
pub use data_dir::{DataDir, DataDirLock, DATA_DIR_ENV, DEFAULT_DATA_DIR};
pub use feed::{CommitNotice, Provenance, NOW_MS};
pub use registry::{
    database_path, database_url, sqlite_cache_budget_mib, sqlite_connection_heap,
    sqlite_memory_used, sqlite_reader_opens, sqlite_writer_schema_heap, AdmissionPermit,
    DatabaseListener, Durability, KeyedLock, Notification, PoolLimits, PoolRegistry,
    PoolRegistrySnapshot, WriterQueue, WriterStats,
};

pub mod migration_encoding;
mod provision;
pub mod reader_priority;
pub mod reference_integrity;
pub mod sql_lexer;
pub mod statement_profile;
mod stored_artifact;
pub use provision::{MigrationScope, SqlMigration};
pub use stored_artifact::{manifest_sha256, RuntimeManifestHead, StoredArtifact};

#[derive(Debug, Error)]
pub enum DatabaseError {
    #[error("project id is required")]
    MissingProject,
    #[error("tenant id is required")]
    MissingTenant,
    #[error("account id is required")]
    MissingAccount,
    #[error("project {0:?} is not active")]
    ProjectNotFound(String),
    #[error("tenant {tenant:?} does not belong to project {project:?}")]
    TenantNotFound { project: String, tenant: String },
    #[error("tenant {tenant:?} has no configured physical database")]
    TenantDatabaseMissing { tenant: String },
    /// The tenant's database failed provisioning at startup. The reason is
    /// operator-only (logged and in operator health), never sent to clients.
    #[error(
        "tenant {tenant:?} is unavailable until an operator repairs its database and redeploys"
    )]
    TenantUnavailable { tenant: String },
    #[error("active tenant member for account {0:?} not found")]
    MemberNotFound(String),
    #[error("invalid or expired app session")]
    InvalidSession,
    #[error("app session was issued for a different project")]
    SessionProjectMismatch,
    #[error("the account has no active tenant membership")]
    NoTenantMembership,
    #[error("database query admission timed out")]
    AdmissionTimeout,
    #[error("idempotency key {key:?} was already used by reducer {stored_path:?}; refusing to replay it for {requested_path:?}")]
    IdempotencyPathMismatch {
        key: String,
        stored_path: String,
        requested_path: String,
    },
    #[error("ambiguous current and legacy receipt history requires recovery")]
    AmbiguousReducerReceipts,
    #[error("database listener fell behind and must resynchronize")]
    ListenerLagged,
    #[error("database listener closed")]
    ListenerClosed,
    #[error("database file error: {0}")]
    Io(String),
    #[error("value decode failed: {0}")]
    Decode(String),
    #[error("data directory {0} is already in use by another Gonvex process")]
    DataDirLocked(String),
    #[error("reference integrity: {0}")]
    ReferenceIntegrity(String),
    #[error("transaction aborted: an earlier statement failed ({0})")]
    TransactionAborted(String),
    #[error(transparent)]
    Sql(#[from] sqlx::Error),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Project {
    pub id: String,
    pub name: String,
    pub environment: String,
    pub database_mode: String,
    pub status: String,
    pub auth_mode: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TenantDirectoryEntry {
    pub id: String,
    pub project_id: String,
    pub name: String,
    pub domain: String,
    pub timezone: String,
    pub profile: Value,
    pub status: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TenantRoute {
    pub project_id: String,
    pub tenant_id: String,
    pub database_url: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Member {
    pub id: String,
    pub account_id: String,
    pub status: String,
    pub display_name: String,
    pub avatar_url: String,
    pub role: String,
    pub permissions: Value,
    pub membership_revision: i64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Account {
    pub id: String,
    pub email: String,
    pub email_verified: bool,
    pub name: String,
    pub avatar_url: String,
    pub provider: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct SessionIdentity {
    pub project_id: String,
    pub account: Account,
}

#[derive(Clone, Debug, PartialEq)]
pub struct TenantSession {
    pub identity: SessionIdentity,
    pub route: TenantRoute,
    pub member: Member,
    /// Durable tenant change-feed revision covered by the admission snapshot.
    pub admission_revision: u64,
    /// Set only for a member session a service principal drives through a
    /// delegation grant. Developer and support impersonation leave it empty.
    pub delegation: Option<SessionDelegation>,
    /// Only a redeemed, unexpired self developer grant supplies this metadata.
    /// Ordinary sessions, support impersonation and service delegation omit it.
    pub developer_session: Option<Value>,
}

impl TenantSession {
    /// Empty identity IDs represent an anonymous tenant session, never a Member.
    pub fn anonymous(route: TenantRoute) -> Self {
        Self {
            identity: SessionIdentity {
                project_id: route.project_id.clone(),
                account: Account {
                    id: String::new(),
                    email: String::new(),
                    email_verified: false,
                    name: String::new(),
                    avatar_url: String::new(),
                    provider: String::new(),
                },
            },
            route,
            member: Member {
                id: String::new(),
                account_id: String::new(),
                status: String::new(),
                display_name: String::new(),
                avatar_url: String::new(),
                role: String::new(),
                permissions: serde_json::json!({}),
                membership_revision: 0,
            },
            admission_revision: 0,
            delegation: None,
            developer_session: None,
        }
    }

    pub fn is_anonymous(&self) -> bool {
        self.identity.account.id.is_empty()
    }
}

/// Impersonation grants whose actor account starts with this prefix were
/// minted by the service principal named after it.
pub const SERVICE_PRINCIPAL_ACTOR_PREFIX: &str = "service:";

/// The service principal behind a delegated member session.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionDelegation {
    /// Configured service principal id.
    pub principal: String,
    /// The end actor the service reported when it minted the grant, such as
    /// an API key. It is attribution, never authority.
    #[serde(default)]
    pub actor: Option<DelegationActor>,
}

/// The end actor recorded on a service principal delegation grant.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DelegationActor {
    pub kind: String,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reference: Option<String>,
}

#[derive(Clone, Debug)]
pub struct ImpersonationSession {
    pub tenant: TenantSession,
    pub grant_id: String,
    pub actor_account_id: String,
    pub reconnect_token: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RuntimeManifestRecord {
    pub project_id: String,
    pub module_hash: String,
    pub manifest: Value,
}

/// Which outbox rows `claim_outbox` may claim.
#[derive(Clone, Copy, Debug)]
pub enum OutboxClaim<'a> {
    Any,
    Path(&'a str),
    NotPath(&'a str),
}

#[derive(Clone, Debug, PartialEq)]
pub struct ClaimedAction {
    pub id: String,
    pub path: String,
    pub args: Value,
    pub actor_account_id: String,
    pub actor_email: String,
    pub attempts: i32,
    pub provenance: Value,
}

#[derive(Clone)]
pub struct ControlPlane {
    database_url: Arc<str>,
    /// The Control Plane writer (one connection). Every write uses it.
    pool: SqlitePool,
    /// Read-only Control Plane connections.
    reader: SqlitePool,
    pools: PoolRegistry,
    configured_tenants: Arc<BTreeMap<String, String>>,
    /// Tenants whose database failed provisioning at startup, by
    /// `project:tenant`, with the operator-facing reason. Routing refuses
    /// them; a later successful provisioning makes them available again.
    unavailable_tenants: Arc<std::sync::RwLock<BTreeMap<String, String>>>,
}

fn tenant_scope(route: &TenantRoute) -> String {
    format!("{}:{}", route.project_id, route.tenant_id)
}

/// Grant IDs are host-generated. A support caller's free-form reason cannot
/// turn its `imp_` grant into the `devmode_` grant issued by developer.enter.
fn developer_session_metadata(
    grant_id: &str,
    reason: &str,
    actor: &str,
    account: &str,
    tenant: &str,
    expires_at: i64,
) -> Option<Value> {
    (grant_id.starts_with("devmode_") && reason == "developer mode" && !actor.is_empty()
        && actor == account && !tenant.is_empty() && expires_at > unix_millis())
        .then(|| serde_json::json!({ "grantId": grant_id, "accountId": account, "tenantId": tenant, "expiresAt": expires_at }))
}

/// Joins the Account's most recently updated identity as `identity`.
macro_rules! latest_identity_join {
    () => {
        "LEFT JOIN account_identities identity ON identity.rowid = (
           SELECT rowid FROM account_identities
           WHERE account_id = account.id ORDER BY updated_at DESC, rowid DESC LIMIT 1)"
    };
}

const AUTHORITATIVE_ACCOUNT_EMAIL_PREDICATE: &str = r#"
    account.id = $2
    AND account.auth_realm_id = $1
    AND account.disabled_at IS NULL
    AND account.email <> ''
    AND NOT EXISTS(
        SELECT 1 FROM gonvex_demo_accounts demo
        WHERE demo.project_id = $1 AND demo.account_id = account.id
    )
    AND NOT EXISTS(
        SELECT 1 FROM gonvex_member_login_provisioning provisioning
        WHERE provisioning.project_id = $1 AND provisioning.account_id = account.id
    )
    AND EXISTS(
        SELECT 1 FROM account_identities identity
        WHERE identity.project_id = $1
          AND identity.account_id = account.id
          AND identity.verified_email = 1
          AND identity.email <> ''
          AND lower(identity.email) = lower(account.email)
    )
"#;

pub async fn account_has_project_role_in_tx(
    transaction: &mut TenantTransaction,
    project_id: &str,
    account_id: &str,
    roles: &[&str],
) -> Result<bool, DatabaseError> {
    if project_id.trim().is_empty() || account_id.trim().is_empty() || roles.is_empty() {
        return Ok(false);
    }
    let allow_owner = roles.contains(&"owner");
    let role_json = serde_json::Value::from(roles.to_vec()).to_string();
    let query = format!(
        r#"SELECT EXISTS(
               SELECT 1 FROM accounts account
               WHERE {AUTHORITATIVE_ACCOUNT_EMAIL_PREDICATE}
                 AND (
                   ($4 AND EXISTS(
                     SELECT 1 FROM gonvex_runtime_projects project
                     WHERE project.id = $1
                       AND project.owner_email <> ''
                       AND lower(project.owner_email) = lower(account.email)
                   ))
                   OR EXISTS(
                     SELECT 1 FROM gonvex_project_members member
                     WHERE member.project_id = $1
                       AND lower(member.email) = lower(account.email)
                       AND member.role IN (SELECT value FROM json_each($3))
                   )
                 )
           )"#
    );
    Ok(sqlx::query_scalar(&query)
        .bind(project_id)
        .bind(account_id)
        .bind(role_json)
        .bind(allow_owner)
        .fetch_one(&mut **transaction.transaction())
        .await?)
}

impl ControlPlane {
    /// Returns true only when `account_id` in `project_id` is enabled, is not a
    /// demo or tenant-admin-provisioned account, and holds a verified identity
    /// proving ownership of its exact canonical `accounts.email`.
    pub async fn account_owns_canonical_email(
        &self,
        project_id: &str,
        account_id: &str,
    ) -> Result<bool, DatabaseError> {
        if project_id.trim().is_empty() || account_id.trim().is_empty() {
            return Ok(false);
        }
        let _admission = self.pools.admit(&self.database_url).await?;
        let query = format!(
            r#"SELECT EXISTS(
                   SELECT 1 FROM accounts account
                   WHERE {AUTHORITATIVE_ACCOUNT_EMAIL_PREDICATE}
               )"#
        );
        Ok(sqlx::query_scalar(&query)
            .bind(project_id)
            .bind(account_id)
            .fetch_one(&self.reader)
            .await?)
    }

    /// Authorizes `account_id` for one of `roles` in `project_id` only when the
    /// account authoritatively owns its canonical email address.
    pub async fn account_has_project_role(
        &self,
        project_id: &str,
        account_id: &str,
        roles: &[&str],
    ) -> Result<bool, DatabaseError> {
        let mut transaction = self.begin_control_transaction(true).await?;
        let allowed =
            account_has_project_role_in_tx(&mut transaction, project_id, account_id, roles).await?;
        transaction.commit().await?;
        Ok(allowed)
    }
}

impl ControlPlane {
    pub async fn listener(&self, channels: &[&str]) -> Result<DatabaseListener, DatabaseError> {
        let mut listener = self.pools.listener(&self.database_url).await?;
        for channel in channels {
            listener.listen(channel).await?;
        }
        Ok(listener)
    }

    pub async fn notify(&self, channel: &str, payload: &str) -> Result<(), DatabaseError> {
        self.pools
            .notify(&self.database_url, channel, payload)
            .await
    }

    pub fn pools(&self) -> &PoolRegistry {
        &self.pools
    }

    pub fn database_url(&self) -> &str {
        &self.database_url
    }

    /// Takes a tenant out of service after its database failed
    /// provisioning: [`Self::resolve_tenant`] (every session, operator and
    /// control route) refuses it and [`Self::tenant_routes`] omits it, so no
    /// module code runs against a schema the module does not expect.
    pub fn mark_tenant_unavailable(&self, route: &TenantRoute, reason: impl Into<String>) {
        self.unavailable_tenants
            .write()
            .unwrap()
            .insert(tenant_scope(route), reason.into());
    }

    /// Unavailable tenants as `(project:tenant, reason)`, for operators.
    pub fn unavailable_tenants(&self) -> Vec<(String, String)> {
        self.unavailable_tenants
            .read()
            .unwrap()
            .iter()
            .map(|(scope, reason)| (scope.clone(), reason.clone()))
            .collect()
    }

    pub(crate) fn mark_tenant_available(&self, route: &TenantRoute) {
        let mut unavailable = self.unavailable_tenants.write().unwrap();
        if !unavailable.is_empty() {
            unavailable.remove(&tenant_scope(route));
        }
    }

    fn require_available(&self, project_id: &str, tenant_id: &str) -> Result<(), DatabaseError> {
        let unavailable = self.unavailable_tenants.read().unwrap();
        if !unavailable.is_empty() && unavailable.contains_key(&format!("{project_id}:{tenant_id}"))
        {
            return Err(DatabaseError::TenantUnavailable {
                tenant: tenant_id.to_owned(),
            });
        }
        Ok(())
    }

    pub async fn connect(
        database_url: &str,
        pools: PoolRegistry,
        configured_tenants: BTreeMap<String, String>,
    ) -> Result<Self, DatabaseError> {
        let pool = pools.pool(database_url).await?;
        let reader = pools.reader(database_url).await?;
        let control = Self {
            database_url: database_url.trim().into(),
            pool,
            reader,
            pools,
            configured_tenants: Arc::new(configured_tenants),
            unavailable_tenants: Arc::default(),
        };
        control.ping().await?;
        control.prepare_identity_schema_upgrade().await?;
        control.ensure_control_schema().await?;
        Ok(control)
    }

    pub async fn ping(&self) -> Result<(), DatabaseError> {
        let _admission = self.pools.admit(&self.database_url).await?;
        sqlx::query("SELECT 1").execute(&self.pool).await?;
        Ok(())
    }

    /// Starts a trusted host-only Control Plane transaction. Application
    /// modules never receive this value or the underlying pool credentials.
    pub async fn begin_control_transaction(
        &self,
        read_only: bool,
    ) -> Result<TenantTransaction, DatabaseError> {
        begin_transaction(&self.pools, &self.database_url, read_only).await
    }

    pub async fn load_session_identity(
        &self,
        token: &str,
        requested_project_id: Option<&str>,
    ) -> Result<SessionIdentity, DatabaseError> {
        let token = token.trim();
        if !token.starts_with("gvx_session_") {
            return Err(DatabaseError::InvalidSession);
        }
        let token_hash = token_hash(token);
        let _admission = self.pools.admit(&self.database_url).await?;
        let row = sqlx::query(concat!(
            r#"SELECT session.project_id, account.id, account.email,
                      COALESCE(identity.verified_email, 0) AS email_verified,
                      account.name, account.avatar_url,
                      COALESCE(identity.provider, '') AS provider
               FROM gonvex_auth_sessions session
               JOIN accounts account
                 ON account.id = session.account_id
                AND account.auth_realm_id = session.project_id
               "#,
            latest_identity_join!(),
            r#"
               WHERE session.token_hash = $1
                 AND session.revoked_at IS NULL
                 AND session.expires_at > "#,
            now_ms!(),
            r#"
                 AND account.disabled_at IS NULL"#
        ))
        .bind(token_hash.clone())
        .fetch_optional(&self.reader)
        .await?
        .ok_or(DatabaseError::InvalidSession)?;
        let identity = SessionIdentity {
            project_id: row.get("project_id"),
            account: account_from_row(&row),
        };
        if let Some(requested) = requested_project_id
            .map(str::trim)
            .filter(|requested| !requested.is_empty())
        {
            if requested != identity.project_id {
                return Err(DatabaseError::SessionProjectMismatch);
            }
        }
        sqlx::query(concat!(
            "UPDATE gonvex_auth_sessions SET last_seen_at = ",
            now_ms!(),
            " WHERE token_hash = $1 AND (last_seen_at IS NULL OR last_seen_at < ",
            now_ms!(),
            " - 300000)"
        ))
        .bind(token_hash)
        .execute(&self.pool)
        .await?;
        Ok(identity)
    }

    /// Batched revalidation of many live sessions (conn-idle): the subset of
    /// `token_hashes` that [`Self::load_session_identity`] would still accept
    /// for `project_id` (not revoked, not expired, account enabled; an empty
    /// project matches any). Refreshes `last_seen_at` of the valid ones as
    /// `load_session_identity` does (at most once per 5 minutes per session).
    pub async fn valid_session_hashes(
        &self,
        project_id: &str,
        token_hashes: &[String],
    ) -> Result<std::collections::HashSet<String>, DatabaseError> {
        if token_hashes.is_empty() {
            return Ok(Default::default());
        }
        let list = serde_json::to_string(token_hashes).unwrap_or_default();
        let _admission = self.pools.admit(&self.database_url).await?;
        let valid: std::collections::HashSet<String> = sqlx::query_scalar(concat!(
            r#"SELECT session.token_hash
               FROM gonvex_auth_sessions session
               JOIN accounts account
                 ON account.id = session.account_id
                AND account.auth_realm_id = session.project_id
               WHERE session.token_hash IN (SELECT value FROM json_each($1))
                 AND ($2 = '' OR session.project_id = $2)
                 AND session.revoked_at IS NULL
                 AND session.expires_at > "#,
            now_ms!(),
            r#"
                 AND account.disabled_at IS NULL"#
        ))
        .bind(&list)
        .bind(project_id.trim())
        .fetch_all(&self.reader)
        .await?
        .into_iter()
        .collect();
        if !valid.is_empty() {
            let touched = serde_json::to_string(&valid).unwrap_or_default();
            sqlx::query(concat!(
                "UPDATE gonvex_auth_sessions SET last_seen_at = ",
                now_ms!(),
                " WHERE token_hash IN (SELECT value FROM json_each($1)) AND (last_seen_at IS NULL OR last_seen_at < ",
                now_ms!(),
                " - 300000)"
            ))
            .bind(touched)
            .execute(&self.pool)
            .await?;
        }
        Ok(valid)
    }

    /// Batched form of [`Self::admit_member`]'s check (conn-idle): the subset
    /// of `account_ids` with an active Member in the tenant. Fails when the
    /// tenant no longer resolves, as `admit_member` does.
    pub async fn active_member_accounts(
        &self,
        project_id: &str,
        tenant_id: &str,
        account_ids: &[String],
    ) -> Result<std::collections::HashSet<String>, DatabaseError> {
        let route = self.resolve_tenant(project_id, tenant_id).await?;
        if account_ids.is_empty() {
            return Ok(Default::default());
        }
        let list = serde_json::to_string(account_ids).unwrap_or_default();
        let mut transaction = begin_transaction(&self.pools, &route.database_url, true).await?;
        let active: Vec<String> = sqlx::query_scalar(
            r#"SELECT DISTINCT account_id FROM members
               WHERE status = 'active' AND account_id IN (SELECT value FROM json_each($1))"#,
        )
        .bind(list)
        .fetch_all(&mut **transaction.transaction())
        .await?;
        transaction.commit().await?;
        Ok(active.into_iter().collect())
    }

    pub async fn authenticate_session(
        &self,
        token: &str,
        requested_project_id: Option<&str>,
        requested_tenant_id: Option<&str>,
    ) -> Result<TenantSession, DatabaseError> {
        let identity = self
            .load_session_identity(token, requested_project_id)
            .await?;
        let tenant_id = if let Some(tenant) = requested_tenant_id
            .map(str::trim)
            .filter(|tenant| !tenant.is_empty())
        {
            tenant.to_owned()
        } else {
            self.first_admitted_tenant(&identity.project_id, &identity.account.id)
                .await?
        };
        let (route, member, admission_revision) = self
            .admit_member(&identity.project_id, &tenant_id, &identity.account.id)
            .await?;
        Ok(TenantSession {
            identity,
            route,
            member,
            admission_revision,
            delegation: None,
            developer_session: None,
        })
    }

    /// Consumes a one-time impersonation grant or rotates its memory-only
    /// reconnect credential. Tenant admission is still checked afterward.
    pub async fn authenticate_impersonation(
        &self,
        token: &str,
        requested_project_id: Option<&str>,
        requested_tenant_id: Option<&str>,
        connection_id: &str,
    ) -> Result<ImpersonationSession, DatabaseError> {
        let token = token.trim();
        if !(token.starts_with("gvx_imp_") || token.starts_with("gvx_dev_")) {
            return Err(DatabaseError::InvalidSession);
        }
        let next = random_token("dev");
        let _admission = self.pools.admit(&self.database_url).await?;
        let mut transaction = self.pool.begin().await?;
        let statement = if token.starts_with("gvx_imp_") {
            concat!(
                "UPDATE gonvex_impersonation_grants SET used_at=",
                now_ms!(),
                r#",used_connection_id=$2,reconnect_token_hash=$3
               WHERE token_hash=$1 AND used_at IS NULL AND revoked_at IS NULL AND expires_at>"#,
                now_ms!(),
                r#"
               RETURNING id,project_id,actor_account_id,target_account_id,tenant_id,delegation_actor,reason,expires_at"#
            )
        } else {
            concat!(
                r#"UPDATE gonvex_impersonation_grants SET
                 used_connection_id=$2,reconnect_token_hash=$3
               WHERE reconnect_token_hash=$1 AND used_at IS NOT NULL
                 AND revoked_at IS NULL AND expires_at>"#,
                now_ms!(),
                r#"
               RETURNING id,project_id,actor_account_id,target_account_id,tenant_id,delegation_actor,reason,expires_at"#
            )
        };
        let row = sqlx::query(statement)
            .bind(token_hash(token))
            .bind(connection_id)
            .bind(token_hash(&next))
            .fetch_optional(&mut *transaction)
            .await?
            .ok_or(DatabaseError::InvalidSession)?;
        let grant_id: String = row.get("id");
        let project_id: String = row.get("project_id");
        let actor_account_id: String = row.get("actor_account_id");
        let account_id: String = row.get("target_account_id");
        let tenant_id: String = row.get("tenant_id");
        let developer_session = developer_session_metadata(
            &grant_id,
            &row.get::<String, _>("reason"),
            &actor_account_id,
            &account_id,
            &tenant_id,
            row.get::<i64, _>("expires_at"),
        );
        // Returning early drops the transaction, so a grant whose delegation
        // cannot be read is not consumed.
        let delegation = session_delegation(
            &actor_account_id,
            row.get::<Option<Json<Value>>, _>("delegation_actor")
                .map(|actor| actor.0),
        )?;
        if requested_project_id
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .is_some_and(|requested| requested != project_id)
            || requested_tenant_id
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .is_some_and(|requested| requested != tenant_id)
        {
            transaction.rollback().await?;
            return Err(DatabaseError::InvalidSession);
        }
        let account_row = sqlx::query(concat!(
            r#"SELECT account.id,account.email,account.name,account.avatar_url,
                      COALESCE(identity.verified_email,0) AS email_verified,
                      COALESCE(identity.provider,'') AS provider
               FROM accounts account
               "#,
            latest_identity_join!(),
            r#"
               WHERE account.id=$1 AND account.auth_realm_id=$2 AND account.disabled_at IS NULL"#
        ))
        .bind(&account_id)
        .bind(&project_id)
        .fetch_optional(&mut *transaction)
        .await?
        .ok_or(DatabaseError::InvalidSession)?;
        transaction.commit().await?;
        drop(_admission);
        let (route, member, admission_revision) = if developer_session.is_some() {
            self.admit_developer(&project_id, &tenant_id, &account_id)
                .await?
        } else {
            self.admit_member(&project_id, &tenant_id, &account_id)
                .await?
        };
        Ok(ImpersonationSession {
            tenant: TenantSession {
                identity: SessionIdentity {
                    project_id,
                    account: account_from_row(&account_row),
                },
                route,
                member,
                admission_revision,
                delegation,
                developer_session,
            },
            grant_id,
            actor_account_id,
            reconnect_token: next,
        })
    }

    /// Revalidates an already-consumed reconnect credential without rotating
    /// it. Rotation is reserved for an actual reconnect so a health check on
    /// the active socket cannot invalidate that socket's next credential.
    pub async fn validate_impersonation_session(
        &self,
        token: &str,
        requested_project_id: &str,
        requested_tenant_id: &str,
        connection_id: &str,
    ) -> Result<(), DatabaseError> {
        if !token.trim().starts_with("gvx_dev_") {
            return Err(DatabaseError::InvalidSession);
        }
        let _admission = self.pools.admit(&self.database_url).await?;
        let row = sqlx::query(concat!(
            r#"SELECT id,project_id,actor_account_id,target_account_id,tenant_id,reason,expires_at
               FROM gonvex_impersonation_grants
               WHERE reconnect_token_hash=$1 AND used_at IS NOT NULL
                 AND used_connection_id=$2 AND revoked_at IS NULL AND expires_at>"#,
            now_ms!()
        ))
        .bind(token_hash(token))
        .bind(connection_id)
        .fetch_optional(&self.reader)
        .await?
        .ok_or(DatabaseError::InvalidSession)?;
        let project_id: String = row.get("project_id");
        let account_id: String = row.get("target_account_id");
        let tenant_id: String = row.get("tenant_id");
        if project_id != requested_project_id || tenant_id != requested_tenant_id {
            return Err(DatabaseError::InvalidSession);
        }
        let developer = developer_session_metadata(
            &row.get::<String, _>("id"),
            &row.get::<String, _>("reason"),
            &row.get::<String, _>("actor_account_id"),
            &account_id,
            &tenant_id,
            row.get::<i64, _>("expires_at"),
        )
        .is_some();
        drop(_admission);
        if developer {
            self.admit_developer(&project_id, &tenant_id, &account_id)
                .await?;
        } else {
            self.admit_member(&project_id, &tenant_id, &account_id)
                .await?;
        }
        Ok(())
    }

    pub async fn tenant_session_for_account(
        &self,
        project_id: &str,
        tenant_id: &str,
        account_id: &str,
    ) -> Result<TenantSession, DatabaseError> {
        let _admission = self.pools.admit(&self.database_url).await?;
        let row = sqlx::query(concat!(
            r#"SELECT account.id, account.email,
                      COALESCE(identity.verified_email, 0) AS email_verified,
                      account.name, account.avatar_url,
                      COALESCE(identity.provider, '') AS provider
               FROM accounts account
               "#,
            latest_identity_join!(),
            r#"
               WHERE account.id = $1
                 AND account.auth_realm_id = $2
                 AND account.disabled_at IS NULL"#
        ))
        .bind(account_id)
        .bind(project_id)
        .fetch_optional(&self.reader)
        .await?
        .ok_or(DatabaseError::InvalidSession)?;
        drop(_admission);
        let account = account_from_row(&row);
        let (route, member, admission_revision) = self
            .admit_member(project_id, tenant_id, &account.id)
            .await?;
        Ok(TenantSession {
            identity: SessionIdentity {
                project_id: project_id.to_owned(),
                account,
            },
            route,
            member,
            admission_revision,
            delegation: None,
            developer_session: None,
        })
    }

    async fn first_admitted_tenant(
        &self,
        project_id: &str,
        account_id: &str,
    ) -> Result<String, DatabaseError> {
        let admission = self.pools.admit(&self.database_url).await?;
        let rows = sqlx::query(
            r#"SELECT tenant.tenant_id
               FROM gonvex_runtime_tenants tenant
               LEFT JOIN account_tenant_index directory
                 ON directory.tenant_id = tenant.tenant_id
                AND directory.account_id = $2
                AND directory.status = 'active'
               WHERE tenant.project_id = $1
                 AND tenant.deleted_at IS NULL
                 AND tenant.status NOT IN ('deleted', 'disabled')
               ORDER BY (directory.account_id IS NOT NULL) DESC,
                        lower(tenant.name), tenant.tenant_id"#,
        )
        .bind(project_id)
        .bind(account_id)
        .fetch_all(&self.reader)
        .await?;
        drop(admission);
        for row in rows {
            let tenant_id: String = row.get("tenant_id");
            match self.admit_member(project_id, &tenant_id, account_id).await {
                Ok(_) => return Ok(tenant_id),
                Err(DatabaseError::MemberNotFound(_)) => continue,
                Err(error) => return Err(error),
            }
        }
        Err(DatabaseError::NoTenantMembership)
    }

    pub async fn project(&self, project_id: &str) -> Result<Project, DatabaseError> {
        let project_id = required(project_id, DatabaseError::MissingProject)?;
        let _admission = self.pools.admit(&self.database_url).await?;
        let row = sqlx::query(
            r#"SELECT id, name, environment, database_mode, status, auth_mode
               FROM gonvex_runtime_projects
               WHERE id = $1 AND status NOT IN ('deleted', 'disabled')"#,
        )
        .bind(project_id)
        .fetch_optional(&self.reader)
        .await?
        .ok_or_else(|| DatabaseError::ProjectNotFound(project_id.to_owned()))?;
        Ok(project_from_row(row))
    }

    pub async fn runtime_manifests(&self) -> Result<Vec<RuntimeManifestRecord>, DatabaseError> {
        let _admission = self.pools.admit(&self.database_url).await?;
        let rows = sqlx::query(
            r#"SELECT project_id, module_hash, manifest
               FROM gonvex_runtime_manifests
               WHERE module_hash <> ''
               ORDER BY updated_at, project_id"#,
        )
        .fetch_all(&self.reader)
        .await?;
        Ok(rows
            .into_iter()
            .map(|row| RuntimeManifestRecord {
                project_id: row.get("project_id"),
                module_hash: row.get("module_hash"),
                manifest: row.get("manifest"),
            })
            .collect())
    }

    pub async fn project_accepts_sync_key(
        &self,
        project_id: &str,
        key: &str,
        fallback_key: Option<&str>,
    ) -> Result<bool, DatabaseError> {
        let _admission = self.pools.admit(&self.database_url).await?;
        let project_key = sqlx::query_scalar::<_, String>(
            "SELECT project_key FROM gonvex_runtime_projects WHERE id=$1 AND status NOT IN ('deleted','disabled','deleting')",
        )
        .bind(project_id)
        .fetch_optional(&self.reader)
        .await?;
        Ok(project_key
            .as_deref()
            .filter(|stored| !stored.is_empty())
            .is_some_and(|stored| constant_time_equal(stored.as_bytes(), key.as_bytes()))
            || project_key.as_deref().unwrap_or("").is_empty()
                && fallback_key
                    .filter(|stored| !stored.is_empty())
                    .is_some_and(|stored| constant_time_equal(stored.as_bytes(), key.as_bytes())))
    }

    /// Saves the complete manifest and returns the row's new `updated_at`
    /// (the version a [`StoredArtifact`] refers to).
    pub async fn save_runtime_manifest(
        &self,
        record: &RuntimeManifestRecord,
    ) -> Result<i64, DatabaseError> {
        let _admission = self.pools.admit(&self.database_url).await?;
        Ok(sqlx::query_scalar(concat!(
            "INSERT INTO gonvex_runtime_manifests(project_id,manifest,module_hash,updated_at) VALUES($1,$2,$3,",
            now_ms!(),
            ") ON CONFLICT(project_id) DO UPDATE SET manifest=excluded.manifest,module_hash=excluded.module_hash,updated_at=excluded.updated_at RETURNING updated_at"
        ))
        .bind(&record.project_id)
        .bind(Json(&record.manifest))
        .bind(&record.module_hash)
        .fetch_one(&self.pool)
        .await?)
    }

    pub async fn tenant_directory_entry(
        &self,
        project_id: &str,
        tenant_id: &str,
    ) -> Result<TenantDirectoryEntry, DatabaseError> {
        let project_id = required(project_id, DatabaseError::MissingProject)?;
        let tenant_id = required(tenant_id, DatabaseError::MissingTenant)?;
        let _admission = self.pools.admit(&self.database_url).await?;
        let row = sqlx::query(
            r#"SELECT tenant_id, project_id, name, domain, timezone, profile, status
               FROM gonvex_runtime_tenants
               WHERE project_id = $1 AND tenant_id = $2 AND deleted_at IS NULL
                 AND status NOT IN ('deleted', 'disabled')"#,
        )
        .bind(project_id)
        .bind(tenant_id)
        .fetch_optional(&self.reader)
        .await?
        .ok_or_else(|| DatabaseError::TenantNotFound {
            project: project_id.to_owned(),
            tenant: tenant_id.to_owned(),
        })?;
        Ok(tenant_from_row(row))
    }

    /// Routes of the project's available tenants (see
    /// [`Self::mark_tenant_unavailable`]). Background work uses these.
    pub async fn tenant_routes(&self, project_id: &str) -> Result<Vec<TenantRoute>, DatabaseError> {
        let mut routes = self.all_tenant_routes(project_id).await?;
        let unavailable = self.unavailable_tenants.read().unwrap();
        if !unavailable.is_empty() {
            routes.retain(|route| !unavailable.contains_key(&tenant_scope(route)));
        }
        Ok(routes)
    }

    /// Routes of every tenant of the project, including unavailable ones.
    /// Provisioning uses these, so a deploy can repair an unavailable tenant.
    pub async fn all_tenant_routes(
        &self,
        project_id: &str,
    ) -> Result<Vec<TenantRoute>, DatabaseError> {
        let project_id = required(project_id, DatabaseError::MissingProject)?;
        let _admission = self.pools.admit(&self.database_url).await?;
        let rows = sqlx::query(
            r#"SELECT tenant_id,database_url FROM gonvex_runtime_tenants
               WHERE project_id=$1 AND deleted_at IS NULL
                 AND status NOT IN ('deleted','disabled') ORDER BY tenant_id"#,
        )
        .bind(project_id)
        .fetch_all(&self.reader)
        .await?;
        Ok(rows
            .into_iter()
            .filter_map(|row| {
                let tenant_id: String = row.get("tenant_id");
                let configured = self
                    .configured_tenants
                    .get(&format!("{project_id}:{tenant_id}"))
                    .cloned();
                let database_url = configured.unwrap_or_else(|| row.get("database_url"));
                (!database_url.trim().is_empty()).then_some(TenantRoute {
                    project_id: project_id.to_owned(),
                    tenant_id,
                    database_url,
                })
            })
            .collect())
    }

    pub async fn resolve_tenant(
        &self,
        project_id: &str,
        tenant_id: &str,
    ) -> Result<TenantRoute, DatabaseError> {
        let project_id = required(project_id, DatabaseError::MissingProject)?;
        let tenant_id = required(tenant_id, DatabaseError::MissingTenant)?;
        let scope = format!("{project_id}:{tenant_id}");
        if let Some(database_url) = self.configured_tenants.get(&scope) {
            self.require_available(project_id, tenant_id)?;
            return Ok(TenantRoute {
                project_id: project_id.to_owned(),
                tenant_id: tenant_id.to_owned(),
                database_url: database_url.clone(),
            });
        }

        let _admission = self.pools.admit(&self.database_url).await?;
        let row = sqlx::query(
            r#"SELECT tenant_id,NULLIF(database_url, '') AS database_url
               FROM gonvex_runtime_tenants
               WHERE project_id = $1
                 AND (tenant_id = $2 OR lower(domain) = lower($2))
                 AND deleted_at IS NULL
                 AND status NOT IN ('deleted', 'disabled')
               ORDER BY (tenant_id = $2) DESC LIMIT 1"#,
        )
        .bind(project_id)
        .bind(tenant_id)
        .fetch_optional(&self.reader)
        .await?;
        let row = row.ok_or_else(|| DatabaseError::TenantDatabaseMissing {
            tenant: tenant_id.to_owned(),
        })?;
        let canonical_tenant_id: String = row.get("tenant_id");
        let database_url: Option<String> = row.get("database_url");
        let database_url = database_url.ok_or_else(|| DatabaseError::TenantDatabaseMissing {
            tenant: canonical_tenant_id.clone(),
        })?;
        self.require_available(project_id, &canonical_tenant_id)?;
        Ok(TenantRoute {
            project_id: project_id.to_owned(),
            tenant_id: canonical_tenant_id,
            database_url,
        })
    }

    /// Public admission requires an active directory row, including configured routes.
    pub async fn resolve_public_tenant(
        &self,
        project: &str,
        tenant: &str,
    ) -> Result<TenantRoute, DatabaseError> {
        self.project(project).await?;
        let row = sqlx::query("SELECT tenant_id FROM gonvex_runtime_tenants WHERE project_id=$1 AND (tenant_id=$2 OR lower(domain)=lower($2)) AND status='active' AND deleted_at IS NULL ORDER BY (tenant_id=$2) DESC LIMIT 1")
            .bind(project).bind(tenant).fetch_optional(&self.reader).await?
            .ok_or_else(|| DatabaseError::TenantDatabaseMissing { tenant: tenant.to_owned() })?;
        self.resolve_tenant(project, row.get::<String, _>("tenant_id").as_str())
            .await
    }

    /// This is the final tenant admission gate. Directory rows only locate the
    /// tenant database; they cannot grant access. The Member row and the
    /// change-feed revision come from one read snapshot.
    pub async fn admit_member(
        &self,
        project_id: &str,
        tenant_id: &str,
        account_id: &str,
    ) -> Result<(TenantRoute, Member, u64), DatabaseError> {
        let account_id = required(account_id, DatabaseError::MissingAccount)?;
        let route = self.resolve_tenant(project_id, tenant_id).await?;
        let mut transaction = begin_transaction(&self.pools, &route.database_url, true).await?;
        let row = sqlx::query(
            r#"SELECT id, account_id, status, display_name, avatar_url, role,
                      permissions, membership_revision
               FROM members
               WHERE account_id = $1 AND status = 'active'"#,
        )
        .bind(account_id)
        .fetch_optional(&mut **transaction.transaction())
        .await?
        .ok_or_else(|| DatabaseError::MemberNotFound(account_id.to_owned()))?;
        let revision: i64 =
            sqlx::query_scalar("SELECT revision FROM _gonvex_sync_clock WHERE singleton=1")
                .fetch_one(&mut **transaction.transaction())
                .await?;
        transaction.commit().await?;
        Ok((
            route,
            member_from_row(row),
            u64::try_from(revision).unwrap_or_default(),
        ))
    }

    /// Admission for a verified self developer grant only. The support principal
    /// is ephemeral: no members or account_tenant_index row is written. Ordinary
    /// sessions and user impersonation must continue through admit_member.
    async fn admit_developer(
        &self,
        project_id: &str,
        tenant_id: &str,
        account_id: &str,
    ) -> Result<(TenantRoute, Member, u64), DatabaseError> {
        let query = format!(
            r#"SELECT account.name,account.avatar_url FROM accounts account
               WHERE {AUTHORITATIVE_ACCOUNT_EMAIL_PREDICATE}
                 AND (EXISTS(SELECT 1 FROM gonvex_runtime_projects project
                            WHERE project.id=$1 AND project.owner_email<>''
                              AND lower(project.owner_email)=lower(account.email))
                   OR EXISTS(SELECT 1 FROM gonvex_project_members member
                             WHERE member.project_id=$1 AND lower(member.email)=lower(account.email)
                               AND member.role IN ('owner','admin','dev')))"#
        );
        let row = sqlx::query(&query)
            .bind(project_id)
            .bind(account_id)
            .fetch_optional(&self.reader)
            .await?
            .ok_or(DatabaseError::InvalidSession)?;
        let route = self.resolve_public_tenant(project_id, tenant_id).await?;
        match self
            .admit_member(project_id, &route.tenant_id, account_id)
            .await
        {
            Ok(member) => Ok(member),
            Err(DatabaseError::MemberNotFound(_)) => Ok((
                route,
                Member {
                    id: format!("developer:{account_id}"),
                    account_id: account_id.to_owned(),
                    status: "active".to_owned(),
                    display_name: row.get("name"),
                    avatar_url: row.get("avatar_url"),
                    role: "admin".to_owned(),
                    permissions: serde_json::json!({"developer":true}),
                    membership_revision: 0,
                },
                0,
            )),
            Err(error) => Err(error),
        }
    }

    /// The current row of one Member by ID, whatever its status.
    pub async fn member_by_id(
        &self,
        route: &TenantRoute,
        member_id: &str,
    ) -> Result<Option<Member>, DatabaseError> {
        let tenant_pool = self.pools.reader(&route.database_url).await?;
        let _admission = self.pools.admit(&route.database_url).await?;
        let row = sqlx::query(
            r#"SELECT id, account_id, status, display_name, avatar_url, role,
                      permissions, membership_revision
               FROM members
               WHERE id = $1"#,
        )
        .bind(member_id)
        .fetch_optional(&tenant_pool)
        .await?;
        Ok(row.map(member_from_row))
    }

    pub async fn begin_tenant_transaction(
        &self,
        route: &TenantRoute,
        read_only: bool,
    ) -> Result<TenantTransaction, DatabaseError> {
        begin_transaction(&self.pools, &route.database_url, read_only).await
    }

    pub async fn command_revision(
        &self,
        route: &TenantRoute,
        command_id: &str,
    ) -> Result<Option<u64>, DatabaseError> {
        let pool = self.pools.reader(&route.database_url).await?;
        let _admission = self.pools.admit(&route.database_url).await?;
        let revision: i64 = sqlx::query_scalar(
            r#"SELECT COALESCE(MAX(revision), 0)
               FROM _gonvex_sync_changes
               WHERE command_id = $1"#,
        )
        .bind(command_id)
        .fetch_one(&pool)
        .await?;
        Ok((revision > 0).then_some(revision as u64))
    }

    pub async fn ensure_reducer_idempotency(
        &self,
        route: &TenantRoute,
    ) -> Result<(), DatabaseError> {
        let _admission = self.pools.admit(&route.database_url).await?;
        // Inspect the catalog on every call; no process cache can outlive a
        // schema reset. Only cold initialization takes the writer.
        const STATUS: &str = r#"SELECT
            EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='_gonvex_reducer_idempotency'),
            EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='_gonvex_mutation_idempotency'),
            EXISTS(SELECT 1 FROM sqlite_schema WHERE type='index'
                AND name='gonvex_reducer_idempotency_created_at' AND tbl_name='_gonvex_reducer_idempotency')"#;
        let initialized = |(current, legacy, indexed): (bool, bool, bool)| {
            if current && legacy {
                Err(DatabaseError::AmbiguousReducerReceipts)
            } else {
                Ok(current && indexed)
            }
        };
        let reader = self.pools.reader(&route.database_url).await?;
        if initialized(sqlx::query_as(STATUS).fetch_one(&reader).await?)? {
            return Ok(());
        }
        // Serialize cold initialization and the legacy rename. Recheck after
        // acquiring the lock so a waiter never repeats finished DDL.
        let _lock = self
            .pools
            .lock(&route.database_url, "gonvex:reducer-receipt-schema")
            .await?;
        let pool = self.pools.pool(&route.database_url).await?;
        let mut transaction = pool.begin().await?;
        let (current, legacy, indexed) =
            sqlx::query_as(STATUS).fetch_one(&mut *transaction).await?;
        if initialized((current, legacy, indexed))? {
            transaction.commit().await?;
            return Ok(());
        }
        if legacy && !current {
            sqlx::query(
                "ALTER TABLE _gonvex_mutation_idempotency RENAME TO _gonvex_reducer_idempotency",
            )
            .execute(&mut *transaction)
            .await?;
        }
        crate::execute_script(
            &mut transaction,
            concat!(
                r#"CREATE TABLE IF NOT EXISTS _gonvex_reducer_idempotency (
                 subject TEXT NOT NULL DEFAULT '',
                 idempotency_key TEXT NOT NULL,
                 path TEXT NOT NULL,
                 result JSON,
                 created_at INTEGER NOT NULL DEFAULT ("#,
                now_ms!(),
                r#"),
                 PRIMARY KEY (subject, idempotency_key)
               );
               CREATE INDEX IF NOT EXISTS gonvex_reducer_idempotency_created_at
                 ON _gonvex_reducer_idempotency (created_at);"#
            ),
        )
        .await?;
        transaction.commit().await?;
        Ok(())
    }

    pub async fn replay_reducer_result(
        &self,
        route: &TenantRoute,
        subject: &str,
        key: &str,
        path: &str,
    ) -> Result<Value, DatabaseError> {
        let pool = self.pools.reader(&route.database_url).await?;
        let _admission = self.pools.admit(&route.database_url).await?;
        let row = sqlx::query(
            r#"SELECT result, path FROM _gonvex_reducer_idempotency
               WHERE subject = $1 AND idempotency_key = $2"#,
        )
        .bind(subject)
        .bind(key)
        .fetch_one(&pool)
        .await?;
        let stored_path: String = row.get("path");
        if stored_path != path {
            return Err(DatabaseError::IdempotencyPathMismatch {
                key: key.to_owned(),
                stored_path,
                requested_path: path.to_owned(),
            });
        }
        Ok(row
            .try_get::<Option<Value>, _>("result")?
            .unwrap_or(Value::Null))
    }

    /// Claims the oldest due action, or one whose delivery lease (five
    /// minutes) expired. The single writer serializes claims.
    pub async fn claim_action(
        &self,
        route: &TenantRoute,
    ) -> Result<Option<ClaimedAction>, DatabaseError> {
        self.claim_outbox(route, OutboxClaim::Any).await
    }

    /// Whether due (or lease-expired) outbox rows exist: `(rows whose path
    /// is `path`, all other rows)`. Read-only; lets the drainer skip writer
    /// claims for a tenant with nothing to do.
    pub async fn outbox_due(
        &self,
        route: &TenantRoute,
        path: &str,
    ) -> Result<(bool, bool), DatabaseError> {
        let pool = self.pools.pool(&route.database_url).await?;
        let _admission = self.pools.admit(&route.database_url).await?;
        // Two EXISTS per kind instead of one MAX over every due row: each
        // branch is one partial-index probe (pending by path or by due time,
        // processing by lease), so a backlog of due rows is not walked.
        let row = sqlx::query(concat!(
            r#"SELECT
                 EXISTS (SELECT 1 FROM _gonvex_action_outbox
                         WHERE status = 'pending' AND action_path = $1 AND available_at <= "#,
            now_ms!(),
            r#")
                 OR EXISTS (SELECT 1 FROM _gonvex_action_outbox
                         WHERE status = 'processing' AND locked_at < "#,
            now_ms!(),
            r#" - 300000 AND action_path = $1) AS matching,
                 EXISTS (SELECT 1 FROM _gonvex_action_outbox
                         WHERE status = 'pending' AND available_at <= "#,
            now_ms!(),
            r#" AND action_path <> $1)
                 OR EXISTS (SELECT 1 FROM _gonvex_action_outbox
                         WHERE status = 'processing' AND locked_at < "#,
            now_ms!(),
            r#" - 300000 AND action_path <> $1) AS other"#
        ))
        .bind(path)
        .fetch_one(&pool)
        .await?;
        Ok((
            row.get::<i64, _>("matching") != 0,
            row.get::<i64, _>("other") != 0,
        ))
    }

    /// Claims the next due outbox row of one kind: `Path(p)` only rows whose
    /// path is `p`, `NotPath(p)` every other row.
    pub async fn claim_outbox(
        &self,
        route: &TenantRoute,
        claim: OutboxClaim<'_>,
    ) -> Result<Option<ClaimedAction>, DatabaseError> {
        let (path, want_match) = match claim {
            OutboxClaim::Any => (None, true),
            OutboxClaim::Path(path) => (Some(path), true),
            OutboxClaim::NotPath(path) => (Some(path), false),
        };
        let pool = self.pools.pool(&route.database_url).await?;
        let _admission = self.pools.admit(&route.database_url).await?;
        let row = sqlx::query(concat!(
            "UPDATE _gonvex_action_outbox SET status = 'processing', locked_at = ",
            now_ms!(),
            r#", attempts = attempts + 1
               WHERE id = (
                 SELECT id FROM (
                   SELECT * FROM (
                     SELECT id, available_at, created_at FROM _gonvex_action_outbox
                     WHERE status = 'pending' AND available_at <= "#,
            now_ms!(),
            r#"
                       AND ($1 IS NULL OR (action_path = $1) = $2)
                     ORDER BY available_at, created_at LIMIT 1)
                   UNION ALL
                   SELECT * FROM (
                     SELECT id, available_at, created_at FROM _gonvex_action_outbox
                     WHERE status = 'processing' AND locked_at < "#,
            now_ms!(),
            r#" - 300000
                       AND ($1 IS NULL OR (action_path = $1) = $2)
                     ORDER BY available_at, created_at LIMIT 1))
                 ORDER BY available_at, created_at LIMIT 1)
               RETURNING id, action_path, args,
                         COALESCE(actor_user_id, '') AS actor_account_id,
                         COALESCE(actor_email, '') AS actor_email,
                         attempts AS next_attempt, provenance"#
        ))
        .bind(path)
        .bind(want_match)
        .fetch_optional(&pool)
        .await?;
        Ok(row.map(|row| ClaimedAction {
            id: row.get("id"),
            path: row.get("action_path"),
            args: row.get("args"),
            actor_account_id: row.get("actor_account_id"),
            actor_email: row.get("actor_email"),
            attempts: row.get("next_attempt"),
            provenance: row.get("provenance"),
        }))
    }

    /// Only the current delivery attempt may extend its claim.
    pub async fn renew_action(
        &self,
        route: &TenantRoute,
        action_id: &str,
        attempt: i32,
    ) -> Result<bool, DatabaseError> {
        let pool = self.pools.pool(&route.database_url).await?;
        let _admission = self.pools.admit(&route.database_url).await?;
        let result = sqlx::query(concat!(
            "UPDATE _gonvex_action_outbox SET locked_at = ",
            now_ms!(),
            " WHERE id = $1 AND status = 'processing' AND attempts = $2"
        ))
        .bind(action_id)
        .bind(attempt)
        .execute(&pool)
        .await?;
        Ok(result.rows_affected() == 1)
    }

    pub async fn complete_action(
        &self,
        route: &TenantRoute,
        action_id: &str,
    ) -> Result<(), DatabaseError> {
        let pool = self.pools.pool(&route.database_url).await?;
        let _admission = self.pools.admit(&route.database_url).await?;
        sqlx::query("DELETE FROM _gonvex_action_outbox WHERE id = $1")
            .bind(action_id)
            .execute(&pool)
            .await?;
        Ok(())
    }

    /// Keep the payload and provenance for operator recovery without redelivering.
    /// Existing tenant schemas only accept pending and processing. Use the last
    /// millisecond of year 9999, representable by SQLite and the export format.
    /// A stale delivery must never park a newer lease.
    pub async fn park_action(
        &self,
        route: &TenantRoute,
        action_id: &str,
        attempts: i32,
        error: &str,
    ) -> Result<bool, DatabaseError> {
        let pool = self.pools.pool(&route.database_url).await?;
        let _admission = self.pools.admit(&route.database_url).await?;
        let result = sqlx::query(
            r#"UPDATE _gonvex_action_outbox
               SET status = 'pending', locked_at = NULL,
                   available_at = 253402300799999, last_error = $3
               WHERE id = $1 AND status = 'processing' AND attempts = $2"#,
        )
        .bind(action_id)
        .bind(attempts)
        .bind(error)
        .execute(&pool)
        .await?;
        Ok(result.rows_affected() == 1)
    }

    /// Releases a failed delivery using the exponential retry delay.
    pub async fn retry_action(
        &self,
        route: &TenantRoute,
        action_id: &str,
        attempts: i32,
        error: &str,
    ) -> Result<(), DatabaseError> {
        let pool = self.pools.pool(&route.database_url).await?;
        let _admission = self.pools.admit(&route.database_url).await?;
        sqlx::query(concat!(
            r#"UPDATE _gonvex_action_outbox
               SET status = 'pending', locked_at = NULL,
                   available_at = "#,
            now_ms!(),
            r#" + $2,
                   last_error = $3
               WHERE id = $1"#
        ))
        .bind(action_id)
        .bind(retry_delay_ms(attempts))
        .bind(error)
        .execute(&pool)
        .await?;
        Ok(())
    }
}

/// Exponential backoff for a failed Action: 1 s after the first failure,
/// doubling, capped at 15 minutes. A linear 1–10 s backoff retried a
/// permanently failing Action every 10 s forever, and each retry is two
/// writes on the tenant's single writer.
pub fn retry_delay_ms(attempts: i32) -> i64 {
    const CAP_MS: i64 = 15 * 60 * 1000;
    let exponent = attempts.clamp(1, 30) - 1;
    1000i64
        .checked_shl(exponent as u32)
        .unwrap_or(CAP_MS)
        .min(CAP_MS)
}

/// Host-owned attribution installed on one Reducer transaction before commit.
pub struct TransactionAttribution<'a> {
    pub root_command_id: &'a str,
    pub root_channel: &'a str,
    pub channel: &'a str,
    pub actor_account_id: Option<&'a str>,
    pub actor_member_id: Option<&'a str>,
    pub on_behalf_of_member_id: Option<&'a str>,
    pub agent_execution_id: Option<&'a str>,
}

/// One invocation-scoped tenant transaction. The admission permit is held for
/// the transaction lifetime so a burst of module calls cannot bypass the
/// runtime-wide database limit.
///
/// Hot statements can run directly on the transaction's connection through a
/// [`direct::DirectSession`] (see [`TenantTransaction::direct`]); every sqlx
/// use of the transaction first ends that lease. Field order matters: the
/// lease and the writer's statement cache drop before the sqlx transaction.
pub struct TenantTransaction {
    direct: Option<DirectLock>,
    statements: Option<Arc<direct::WriterStatements>>,
    transaction: Transaction<'static, Sqlite>,
    _admission: AdmissionPermit,
    read_only: bool,
    provenance: Provenance,
    publisher: Option<(PoolRegistry, Arc<str>)>,
    committed: Option<CommitNotice>,
    /// Shared with direct sessions, which mark failures from other threads.
    failed: Arc<std::sync::Mutex<Option<String>>>,
    /// Function class for the commit-stage histograms.
    profile_label: gonvex_profiler::Label,
    _writer_held: Option<gonvex_profiler::GaugeGuard>,
    /// The writer's per-database stats (carries the change-feed flag).
    writer_stats: Option<Arc<registry::WriterStats>>,
    reference_catalog: Arc<reference_integrity::CompiledCatalogCache>,
    /// An Action-outbox row was written in this transaction.
    outbox_written: bool,
}

/// What a commit published.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CommitOutcome {
    /// The revision, when the transaction changed tracked rows.
    pub revision: Option<u64>,
    /// Change rows in that revision.
    pub changes: u64,
    /// The revision changed `members` (the membership directory projection
    /// has work).
    pub members_changed: bool,
    /// The transaction wrote an Action-outbox row (the outbox has work).
    pub outbox_written: bool,
}

/// The connection locked out of sqlx's worker for direct statements. The
/// worker thread parks on the connection lock until the guard drops.
struct DirectLock {
    session: direct::DirectSession,
    _guard: LockedHandle,
}

/// `LockedSqliteHandle` borrows the connection's worker state, which sits in
/// an `Arc` owned by the connection inside the transaction. The lock is
/// dropped before that transaction (field order, and `release_direct` before
/// every other use), so extending the borrow to `'static` never outlives it.
struct LockedHandle(#[allow(dead_code)] sqlx::sqlite::LockedSqliteHandle<'static>);

// SAFETY: the guard only unlocks the worker's connection mutex when dropped,
// which is valid from any thread.
unsafe impl Send for LockedHandle {}
unsafe impl Sync for LockedHandle {}

impl Drop for DirectLock {
    fn drop(&mut self) {
        // End the lease (waiting for a statement in progress) before the
        // guard hands the connection back to sqlx.
        self.session.release();
    }
}

/// Opens a transaction on the writer (or, when read-only, on a reader whose
/// WAL snapshot stays fixed for the whole transaction).
pub async fn begin_transaction(
    pools: &PoolRegistry,
    database_url: &str,
    read_only: bool,
) -> Result<TenantTransaction, DatabaseError> {
    use gonvex_profiler::{Label, Stage, Timer};
    let admission = pools.admit(database_url).await?;
    let database = pools.database(database_url).await?;
    let (transaction, statements, writer_held, writer_stats) = if read_only {
        let mut timer = Timer::start();
        let transaction = pools.begin_read(&database).await?;
        timer.lap(Stage::ReaderBegin, Label::None);
        (transaction, None, None, None)
    } else {
        let stats = database.writer_stats.clone();
        let waiting = stats.enter();
        let mut timer = Timer::start();
        let transaction = database.writer.begin().await?;
        let waited = timer.lap(Stage::WriterAcquire, Label::None);
        drop(waiting);
        stats.acquired(waited);
        (
            transaction,
            Some(database.statements),
            Some(gonvex_profiler::gauge(gonvex_profiler::GaugeId::WriterHeld).guard()),
            Some(stats),
        )
    };
    Ok(TenantTransaction {
        direct: None,
        statements,
        transaction,
        _admission: admission,
        read_only,
        provenance: Provenance::default(),
        publisher: (!read_only).then(|| (pools.clone(), Arc::from(database_url.trim()))),
        committed: None,
        failed: Arc::default(),
        profile_label: Label::None,
        _writer_held: writer_held,
        writer_stats,
        reference_catalog: database.reference_catalog,
        outbox_written: false,
    })
}

fn released() -> DatabaseError {
    DatabaseError::Io("the direct database session was released".to_owned())
}

impl TenantTransaction {
    /// The sqlx transaction. Ends a direct session first.
    pub fn transaction(&mut self) -> &mut Transaction<'static, Sqlite> {
        self.release_direct();
        &mut self.transaction
    }

    pub fn read_only(&self) -> bool {
        self.read_only
    }

    /// A lease on this transaction's connection for direct statements on the
    /// calling thread (see [`direct`]). Locking it costs one round trip to
    /// sqlx's worker; it stays locked until the next sqlx use of this
    /// transaction, `release_direct`, commit, rollback or drop.
    pub async fn direct(&mut self) -> Result<direct::DirectSession, DatabaseError> {
        if let Some(lock) = &self.direct {
            if lock.session.active() {
                return Ok(lock.session.clone());
            }
        }
        self.direct = None;
        let mut handle = self.transaction.lock_handle().await?;
        let db = handle.as_raw_handle();
        // SAFETY: see `LockedHandle`.
        let handle: sqlx::sqlite::LockedSqliteHandle<'static> =
            unsafe { std::mem::transmute(handle) };
        let writer = if self.read_only {
            None
        } else {
            self.statements.clone()
        };
        let checks_schema = writer.is_some();
        let session = direct::DirectSession::new(db, writer, self.failed.clone());
        let lock = DirectLock {
            session: session.clone(),
            _guard: LockedHandle(handle),
        };
        if checks_schema {
            session
                .run(|conn| conn.check_schema())
                .ok_or_else(released)??;
        }
        self.direct = Some(lock);
        Ok(session)
    }

    /// Ends the direct session, if any; the connection returns to sqlx.
    pub fn release_direct(&mut self) {
        self.direct = None;
    }

    async fn with_direct<R>(
        &mut self,
        work: impl FnOnce(&mut direct::Conn<'_>) -> Result<R, sqlx::Error>,
    ) -> Result<R, DatabaseError> {
        let session = self.direct().await?;
        Ok(session.run(work).ok_or_else(released)??)
    }

    /// Labels this transaction's commit-stage histograms with a function class.
    pub fn set_profile_label(&mut self, label: gonvex_profiler::Label) {
        self.profile_label = label;
    }

    pub async fn set_command_id(&mut self, command_id: &str) -> Result<(), DatabaseError> {
        self.provenance.command_id = Some(command_id.to_owned());
        Ok(())
    }

    pub async fn set_invocation_provenance(
        &mut self,
        attribution: TransactionAttribution<'_>,
    ) -> Result<(), DatabaseError> {
        let owned = |value: Option<&str>| value.map(str::to_owned);
        self.provenance.root_command_id = Some(attribution.root_command_id.to_owned());
        self.provenance.root_channel = Some(attribution.root_channel.to_owned());
        self.provenance.channel = Some(attribution.channel.to_owned());
        self.provenance.actor_account_id = owned(attribution.actor_account_id);
        self.provenance.actor_member_id = owned(attribution.actor_member_id);
        self.provenance.on_behalf_of_member_id = owned(attribution.on_behalf_of_member_id);
        self.provenance.agent_execution_id = owned(attribution.agent_execution_id);
        Ok(())
    }

    pub async fn claim_reducer(
        &mut self,
        subject: &str,
        key: &str,
        path: &str,
    ) -> Result<bool, DatabaseError> {
        use direct::Bind::Text;
        let changed = self
            .with_direct(|conn| {
                conn.execute(
                    r#"INSERT INTO _gonvex_reducer_idempotency (subject, idempotency_key, path)
                       VALUES ($1, $2, $3)
                       ON CONFLICT (subject, idempotency_key) DO NOTHING"#,
                    &[Text(subject), Text(key), Text(path)],
                )
            })
            .await?;
        Ok(changed > 0)
    }

    pub async fn store_reducer_result(
        &mut self,
        subject: &str,
        key: &str,
        result: &Value,
    ) -> Result<(), DatabaseError> {
        use direct::Bind::Text;
        let result = result.to_string();
        self.with_direct(|conn| {
            conn.execute(
                r#"UPDATE _gonvex_reducer_idempotency SET result = $3
                   WHERE subject = $1 AND idempotency_key = $2"#,
                &[Text(subject), Text(key), Text(&result)],
            )
        })
        .await?;
        Ok(())
    }

    pub async fn enqueue_action(
        &mut self,
        action_path: &str,
        args: &Value,
        actor_account_id: &str,
        actor_email: &str,
        provenance: &Value,
    ) -> Result<String, DatabaseError> {
        let id = uuid::Uuid::new_v4().to_string();
        self.enqueue_action_with_id(
            &id,
            action_path,
            args,
            actor_account_id,
            actor_email,
            provenance,
        )
        .await
    }

    pub async fn enqueue_action_with_id(
        &mut self,
        id: &str,
        action_path: &str,
        args: &Value,
        actor_account_id: &str,
        actor_email: &str,
        provenance: &Value,
    ) -> Result<String, DatabaseError> {
        self.outbox_written = true;
        use direct::Bind::Text;
        let (args, provenance) = (args.to_string(), provenance.to_string());
        self.with_direct(|conn| {
            conn.execute(
                r#"INSERT INTO _gonvex_action_outbox
                   (id, action_path, args, actor_user_id, actor_email, provenance)
                   VALUES ($1, $2, $3, NULLIF($4, ''), NULLIF($5, ''), $6)"#,
                &[
                    Text(id),
                    Text(action_path),
                    Text(&args),
                    Text(actor_account_id),
                    Text(actor_email),
                    Text(&provenance),
                ],
            )
        })
        .await?;
        Ok(id.to_owned())
    }

    /// Streams the first column of each row of `sql` (JSON text, e.g. built
    /// with `rows::json_object_expr`) in batches, without decoding it. The
    /// query runs on a blocking thread on this transaction's connection
    /// (read-only snapshot transactions use their reader), never on an async
    /// worker. The stream borrows the transaction: nothing else can use it
    /// until the stream is dropped, which stops the query.
    pub async fn stream_json_rows(
        &mut self,
        sql: String,
        binds: Vec<direct::OwnedBind>,
    ) -> Result<JsonRows<'_>, DatabaseError> {
        let session = self.direct().await?;
        let (sender, receiver) = tokio::sync::mpsc::channel(4);
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stopped = stop.clone();
        tokio::task::spawn_blocking(move || {
            let outcome = session.run(|conn| {
                direct::stream_json_rows(conn, &sql, &binds, &stopped, |batch| {
                    !stopped.load(std::sync::atomic::Ordering::Relaxed)
                        && sender.blocking_send(Ok(batch)).is_ok()
                })
            });
            let error = match outcome {
                _ if stopped.load(std::sync::atomic::Ordering::Relaxed) => None,
                None => Some(released()),
                Some(Err(error)) => Some(DatabaseError::from(error)),
                Some(Ok(())) => None,
            };
            if let Some(error) = error {
                let _ = sender.blocking_send(Err(error));
            }
        });
        Ok(JsonRows {
            receiver,
            stop,
            _transaction: std::marker::PhantomData,
        })
    }

    /// Records that a statement in this transaction failed. Postgres aborts
    /// the whole transaction on any statement error; SQLite keeps it usable,
    /// so callers that run module SQL mark the failure and `commit` refuses,
    /// preserving "a failed intent rolls back completely".
    pub fn mark_failed(&mut self, reason: impl Into<String>) {
        let mut failed = self.failure();
        if failed.is_none() {
            *failed = Some(reason.into());
        }
    }

    pub fn failed(&self) -> Option<String> {
        self.failure().clone()
    }

    /// Clears a recorded failure after the caller rolled back to a savepoint
    /// taken before it, which Postgres also treats as recovery.
    pub fn clear_failure(&mut self) {
        *self.failure() = None;
    }

    fn failure(&self) -> std::sync::MutexGuard<'_, Option<String>> {
        self.failed
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Reference-integrity flush and change-feed finalize, before COMMIT.
    /// Both run directly on the connection; only a staged reference ledger
    /// (rare) runs its flush through sqlx.
    async fn finalize(&mut self) -> Result<Option<CommitNotice>, DatabaseError> {
        let staged = self.with_direct(reference_integrity::staged_direct).await?;
        if staged {
            let mut timer = gonvex_profiler::Timer::start();
            let cache = self.reference_catalog.clone();
            reference_integrity::flush_cached(&mut *self.transaction(), &cache).await?;
            timer.lap(gonvex_profiler::Stage::ReferenceFlush, self.profile_label);
        }
        let provenance = self.provenance.clone();
        let stats = self.writer_stats.clone();
        self.with_direct(move |conn| {
            feed::finalize_direct(
                conn,
                &provenance,
                stats.as_deref().map(|stats| &stats.has_feed),
            )
        })
        .await
    }

    /// Commits and returns the revision it published, if it changed rows.
    pub async fn commit_with_revision(self) -> Result<Option<u64>, DatabaseError> {
        self.commit_with_outcome()
            .await
            .map(|outcome| outcome.revision)
    }

    /// Commits and returns the published revision with its change-row count.
    pub async fn commit_with_outcome(mut self) -> Result<CommitOutcome, DatabaseError> {
        let failed = self.failure().take();
        if let Some(reason) = failed {
            self.release_direct();
            self.transaction.rollback().await?;
            return Err(DatabaseError::TransactionAborted(reason));
        }
        use gonvex_profiler::{Stage, Timer};
        let label = self.profile_label;
        let mut timer = Timer::start();
        let notice = if self.read_only {
            None
        } else {
            match self.finalize().await {
                Ok(notice) => notice,
                Err(error) => {
                    self.release_direct();
                    self.transaction.rollback().await?;
                    return Err(error);
                }
            }
        };
        timer.lap(Stage::CommitFinalize, label);
        let needs_durability = if self.publisher.is_some() {
            self.with_direct(|connection| Ok(connection.main_write_transaction()))
                .await?
        } else {
            false
        };
        self.release_direct();
        self.transaction.commit().await?;
        timer.lap(Stage::CommitSql, label);
        // Acknowledge and publish only once the commit is on disk; one WAL
        // sync covers every commit that finished before it started.
        if let Some((pools, database_url)) = self.publisher.as_ref().filter(|_| needs_durability) {
            pools.durable(database_url).await?;
            timer.lap(Stage::CommitFsync, label);
        }
        let outcome = CommitOutcome {
            revision: notice.as_ref().map(|notice| notice.revision),
            changes: notice.as_ref().map_or(0, |notice| notice.changes),
            members_changed: notice
                .as_ref()
                .is_some_and(|notice| notice.tables.iter().any(|table| table == "members")),
            outbox_written: self.outbox_written,
        };
        if let (Some(notice), Some((pools, database_url))) = (notice, self.publisher.take()) {
            pools
                .notify(&database_url, feed::CHANGE_FEED_CHANNEL, &notice.payload())
                .await?;
            // The change-feed reader measures notify -> wake-up from this stamp.
            gonvex_profiler::stamp(gonvex_profiler::stamp_key(&database_url, notice.revision));
            timer.lap(Stage::CommitPublish, label);
            self.committed = Some(notice);
        }
        Ok(outcome)
    }

    pub async fn commit(self) -> Result<(), DatabaseError> {
        self.commit_with_revision().await.map(|_| ())
    }

    pub async fn rollback(mut self) -> Result<(), DatabaseError> {
        self.release_direct();
        self.transaction.rollback().await?;
        Ok(())
    }
}

#[cfg(test)]
mod transaction_commit_tests;

fn required(value: &str, error: DatabaseError) -> Result<&str, DatabaseError> {
    let value = value.trim();
    if value.is_empty() {
        Err(error)
    } else {
        Ok(value)
    }
}

fn project_from_row(row: SqliteRow) -> Project {
    Project {
        id: row.get("id"),
        name: row.get("name"),
        environment: row.get("environment"),
        database_mode: row.get("database_mode"),
        status: row.get("status"),
        auth_mode: row.get("auth_mode"),
    }
}

fn tenant_from_row(row: SqliteRow) -> TenantDirectoryEntry {
    TenantDirectoryEntry {
        id: row.get("tenant_id"),
        project_id: row.get("project_id"),
        name: row.get("name"),
        domain: row.get("domain"),
        timezone: row.get("timezone"),
        profile: row.get("profile"),
        status: row.get("status"),
    }
}

fn account_from_row(row: &SqliteRow) -> Account {
    Account {
        id: row.get("id"),
        email: row.get("email"),
        email_verified: row.get::<i64, _>("email_verified") != 0,
        name: row.get("name"),
        avatar_url: row.get("avatar_url"),
        provider: row.get("provider"),
    }
}

fn member_from_row(row: SqliteRow) -> Member {
    Member {
        id: row.get("id"),
        account_id: row.get("account_id"),
        status: row.get("status"),
        display_name: row.get("display_name"),
        avatar_url: row.get("avatar_url"),
        role: row.get("role"),
        permissions: row.get("permissions"),
        membership_revision: row.get("membership_revision"),
    }
}

/// Runs a multi-statement SQL script (trigger bodies included) on one
/// connection. Unlike `sqlx::raw_sql(..).execute(..)`, the future is `Send`
/// for any borrowed connection, so it can run inside spawned tasks.
pub async fn execute_script(
    connection: &mut sqlx::SqliteConnection,
    sql: &str,
) -> Result<(), DatabaseError> {
    use sqlx::Executor as _;
    connection.execute(sqlx::raw_sql(sql)).await?;
    // Scripts that create or drop triggers can change which tables a writer
    // captures; keep its capture catalog in step (no-op on other connections).
    if sql.to_ascii_uppercase().contains("TRIGGER") {
        capture::refresh(connection).await?;
    }
    Ok(())
}

/// Current Unix time in milliseconds, the unit of every stored timestamp.
pub fn unix_millis() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as i64)
        .unwrap_or_default()
}

pub fn token_hash(token: &str) -> String {
    Sha256::digest(token.as_bytes())
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn random_token(kind: &str) -> String {
    use rand::RngCore as _;
    let mut secret = [0u8; 32];
    rand::rngs::OsRng.fill_bytes(&mut secret);
    format!(
        "gvx_{kind}_{}.{}",
        uuid::Uuid::new_v4().simple(),
        URL_SAFE_NO_PAD.encode(secret)
    )
}

fn constant_time_equal(left: &[u8], right: &[u8]) -> bool {
    left.len() == right.len() && bool::from(left.ct_eq(right))
}

/// Recognizes a grant minted by a service principal. Only the runtime writes
/// grant rows and it validates the actor first, so an actor that cannot be
/// read here means the row was altered. Such a grant is refused: dropping the
/// actor would let a module that trusts `actor.kind` see a weaker claim.
fn session_delegation(
    actor_account_id: &str,
    actor: Option<Value>,
) -> Result<Option<SessionDelegation>, DatabaseError> {
    let Some(principal) = actor_account_id.strip_prefix(SERVICE_PRINCIPAL_ACTOR_PREFIX) else {
        return Ok(None);
    };
    if principal.is_empty() {
        return Err(DatabaseError::InvalidSession);
    }
    let actor = match actor {
        None | Some(Value::Null) => None,
        Some(actor) => Some(
            serde_json::from_value::<DelegationActor>(actor)
                .map_err(|_| DatabaseError::InvalidSession)?,
        ),
    };
    Ok(Some(SessionDelegation {
        principal: principal.to_owned(),
        actor,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn admission_metrics_include_success_and_timeout() {
        let limits = PoolLimits {
            max_total_connections: 1,
            max_connections_per_database: 1,
            acquire_timeout: std::time::Duration::from_millis(20),
            ..PoolLimits::default()
        };
        let registry = PoolRegistry::new(limits);
        let held = registry
            .admit("sqlite:///nonexistent/admission.db")
            .await
            .unwrap();
        assert!(matches!(
            registry.admit("sqlite:///nonexistent/admission.db").await,
            Err(DatabaseError::AdmissionTimeout)
        ));
        let snapshot = serde_json::to_value(registry.snapshot().await).unwrap();
        assert_eq!(snapshot["admissionCount"].as_u64(), Some(2));
        assert!(snapshot["admissionWaitUs"].as_u64().unwrap_or(0) >= 20_000);
        assert!(snapshot["admissionWaitMaxUs"].as_u64().unwrap_or(0) >= 20_000);
        drop(held);
        assert_eq!(registry.snapshot().await.admission_active, 0);
    }

    #[test]
    fn only_verified_self_developer_grants_expose_developer_metadata() {
        let expiry = unix_millis() + 60_000;
        let accepted = developer_session_metadata(
            "devmode_test",
            "developer mode",
            "acct_self",
            "acct_self",
            "tenant_a",
            expiry,
        )
        .unwrap();
        assert_eq!(accepted["accountId"], "acct_self");
        assert_eq!(accepted["tenantId"], "tenant_a");
        assert_eq!(accepted["expiresAt"], expiry);
        assert!(developer_session_metadata(
            "imp_test",
            "developer mode",
            "acct_self",
            "acct_self",
            "tenant_a",
            expiry
        )
        .is_none());
        assert!(developer_session_metadata(
            "devmode_test",
            "developer mode",
            "acct_actor",
            "acct_target",
            "tenant_a",
            expiry
        )
        .is_none());
        assert!(developer_session_metadata(
            "devmode_test",
            "support",
            "acct_self",
            "acct_self",
            "tenant_a",
            expiry
        )
        .is_none());
        assert!(developer_session_metadata(
            "devmode_test",
            "developer mode",
            "acct_self",
            "acct_self",
            "tenant_a",
            0
        )
        .is_none());
    }

    #[test]
    fn only_service_principal_grants_produce_delegated_sessions() {
        // Developer mode and support impersonation grants name an account.
        assert_eq!(
            session_delegation("acct_123", None).unwrap(),
            None,
            "support impersonation is not a delegation"
        );
        assert_eq!(
            session_delegation(
                "acct_123",
                Some(serde_json::json!({"kind":"api_key","name":"x"}))
            )
            .unwrap(),
            None
        );
        assert_eq!(
            session_delegation("service:gateway", None).unwrap(),
            Some(SessionDelegation {
                principal: "gateway".to_owned(),
                actor: None,
            })
        );
        assert_eq!(
            session_delegation(
                "service:gateway",
                Some(serde_json::json!({"kind":"api_key","name":"CI key","reference":"key_1"}))
            )
            .unwrap(),
            Some(SessionDelegation {
                principal: "gateway".to_owned(),
                actor: Some(DelegationActor {
                    kind: "api_key".to_owned(),
                    name: "CI key".to_owned(),
                    reference: Some("key_1".to_owned()),
                }),
            })
        );
        assert!(session_delegation("service:", None).is_err());
        assert!(session_delegation("service:gateway", Some(serde_json::json!("api_key"))).is_err());
        assert!(session_delegation(
            "service:gateway",
            Some(serde_json::json!({"kind":"api_key"}))
        )
        .is_err());
    }

    #[test]
    fn action_retries_back_off_exponentially_to_a_cap() {
        assert_eq!(retry_delay_ms(1), 1_000);
        assert_eq!(retry_delay_ms(2), 2_000);
        assert_eq!(retry_delay_ms(5), 16_000);
        assert_eq!(retry_delay_ms(11), 900_000);
        assert_eq!(retry_delay_ms(40), 900_000);
        assert_eq!(retry_delay_ms(0), 1_000);
    }

    #[test]
    fn clamps_connection_limits() {
        let limits = PoolLimits {
            max_total_connections: 500,
            max_connections_per_database: 200,
            max_idle_connections_per_database: 300,
            ..PoolLimits::default()
        }
        .bounded();
        assert_eq!(limits.max_total_connections, 256);
        assert_eq!(limits.max_connections_per_database, 64);
        assert_eq!(limits.max_idle_connections_per_database, 64);
    }

    #[test]
    fn token_hash_matches_the_published_hex_sha256_contract() {
        assert_eq!(
            token_hash("gvx_session_contract"),
            "647b3d58aeef93f10d437ff04dc6dbfde9fb606f3c58833f6cde755dece0e7f0"
        );
    }

    #[tokio::test]
    async fn configured_routes_are_selected_only_by_project_and_tenant_identity() {
        let configured = BTreeMap::from([(
            "project-a:tenant-a".to_owned(),
            "sqlite:///trusted/tenant-a.db".to_owned(),
        )]);
        let control = ControlPlane {
            database_url: "sqlite::memory:".into(),
            pool: sqlx::sqlite::SqlitePoolOptions::new()
                .connect_lazy("sqlite::memory:")
                .unwrap(),
            reader: sqlx::sqlite::SqlitePoolOptions::new()
                .connect_lazy("sqlite::memory:")
                .unwrap(),
            pools: PoolRegistry::new(PoolLimits::default()),
            configured_tenants: Arc::new(configured),
            unavailable_tenants: Arc::default(),
        };
        let route = control
            .resolve_tenant("project-a", "tenant-a")
            .await
            .unwrap();
        assert_eq!(route.database_url, "sqlite:///trusted/tenant-a.db");
        assert_eq!(route.project_id, "project-a");
        assert_eq!(route.tenant_id, "tenant-a");

        control.mark_tenant_unavailable(&route, "migration 0012 failed");
        let error = control
            .resolve_tenant("project-a", "tenant-a")
            .await
            .unwrap_err();
        assert!(
            matches!(&error, DatabaseError::TenantUnavailable { tenant } if tenant == "tenant-a"),
            "{error}"
        );
        // Clients get a clear refusal without the operator-only reason.
        assert!(!error.to_string().contains("0012"), "{error}");
        assert_eq!(
            control.unavailable_tenants(),
            vec![(
                "project-a:tenant-a".to_owned(),
                "migration 0012 failed".to_owned()
            )]
        );
        control.mark_tenant_available(&route);
        assert!(control
            .resolve_tenant("project-a", "tenant-a")
            .await
            .is_ok());
    }
}
