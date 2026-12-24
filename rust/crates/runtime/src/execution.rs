//! Tenant Query and Reducer execution through the shared TypeScript host.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::SystemTime;

use gonvex_module_host::protocol::{
    unix_millis, CapabilitiesWire, InvocationContextWire, InvokeRequest,
};
use gonvex_module_runtime::{
    validate_portable_schema, AccountIdentity, InvocationChannel, InvocationDelegation,
    InvocationDelegationActor, InvocationProvenance, MemberIdentity, TenantIdentity,
};
use gonvex_store::{
    Account, Member, OutboxClaim, SessionIdentity, TenantRoute, TenantSession,
    TransactionAttribution,
};
use serde_json::Value;
use sqlx::Row;
use thiserror::Error;

use crate::action_calls::ActionHostCalls;
use crate::host_calls::{DatabaseCapability, DatabaseHostCalls, SCHEDULE_OUTBOX_PATH};
use crate::modules::ModuleCallLease;
use crate::Runtime;

/// Framework-only tenant Query. It must never enter application execution.
pub(crate) const REDUCER_RECEIPT_QUERY: &str = "__gonvex.reducerReceipt";

#[derive(Debug, Error)]
pub enum ExecutionError {
    #[error("project {0:?} has no active TypeScript module")]
    ModuleMissing(String),
    #[error("function {0:?} is not registered")]
    FunctionMissing(String),
    #[error("function {path:?} is a {actual}, not a {expected}")]
    WrongKind {
        path: String,
        expected: &'static str,
        actual: String,
    },
    #[error("internal function {0:?} cannot be called by a client")]
    InternalFunction(String),
    #[error(transparent)]
    Database(#[from] gonvex_store::DatabaseError),
    #[error(transparent)]
    ModuleHost(#[from] crate::module_host::ModuleHostError),
    #[error("module database capability failed: {0}")]
    HostCall(String),
    #[error(
        "Action {path:?} requires a capability the Rust runtime has not configured: {capability}"
    )]
    CapabilityUnavailable { path: String, capability: String },
    #[error("STALE_AGENT_CATALOG: expected artifact {expected:?}, active artifact is {active:?}")]
    StaleCatalog { expected: String, active: String },
    #[error("STALE_REDUCER_ARTIFACT: expected {expected:?}, active artifact is {active:?}")]
    StaleReducerArtifact { expected: String, active: String },
    #[error("CLIENT_UPDATE_REQUIRED: expected contract {expected}, active contract is {active}")]
    ClientUpdateRequired { expected: u64, active: u64 },
    #[error("function {0:?} is not classified as interactive")]
    NotInteractive(String),
    #[error("function {path:?} arguments do not match its schema: {message}")]
    InvalidArguments { path: String, message: String },
    #[error("function {path:?} result does not match its schema: {message}")]
    InvalidResult { path: String, message: String },
    #[error("nested function invocation exceeded the maximum depth")]
    InvocationDepth,
    #[error("recursive Action invocation detected for {0:?}")]
    RecursiveAction(String),
    /// The invocation failed while database or host infrastructure was
    /// failing underneath it. The message stays the inner error's; only the
    /// classification changes, so clients keep the intent and retry.
    #[error(transparent)]
    Transient(Box<ExecutionError>),
}

pub struct ReducerExecution {
    pub value: Value,
    pub committed_revision: Option<u64>,
}

pub struct ActionExecution {
    pub value: Value,
    pub committed_revision: Option<u64>,
}

#[derive(Clone, Default)]
pub(crate) struct CommittedRevisionTracker(Arc<AtomicU64>);

impl CommittedRevisionTracker {
    fn observe(&self, revision: Option<u64>) {
        if let Some(revision) = revision {
            self.0.fetch_max(revision, Ordering::AcqRel);
        }
    }

    fn maximum(&self) -> Option<u64> {
        match self.0.load(Ordering::Acquire) {
            0 => None,
            revision => Some(revision),
        }
    }
}

#[derive(Default)]
pub(crate) struct ExecutionAccess {
    pub client_contract: Option<u64>,
    pub receipt_path: Option<String>,
    pub intent_entropy: Option<String>,
    pub expected_artifact_hash: Option<String>,
    pub allow_internal: bool,
    pub provenance: Option<InvocationProvenance>,
    pub module: Option<ModuleCallLease>,
    pub committed_revisions: Option<CommittedRevisionTracker>,
    /// A root Action admitted by its caller (the outbox drainer claims a row
    /// only after it holds the permit). Otherwise a root Action takes one.
    pub action_permit: Option<crate::action_gate::ActionPermit>,
    /// The client connection that made the call, when it came over one: its
    /// registered release attributes a failure in the error inbox.
    pub client_connection: Option<String>,
}

impl ExecutionAccess {
    fn error_origin(&self) -> crate::runtime_errors::ErrorOrigin {
        crate::runtime_errors::ErrorOrigin {
            connection_id: self.client_connection.clone(),
            channel: self
                .provenance
                .as_ref()
                .map(|provenance| invocation_channel_name(provenance.channel))
                .or_else(|| crate::cron_profile::active().then_some("scheduler")),
        }
    }
}

pub(crate) struct NestedExecutionAccess {
    pub module: ModuleCallLease,
    pub committed_revisions: CommittedRevisionTracker,
}

impl Runtime {
    pub async fn execute_tenant_query(
        &self,
        session: &TenantSession,
        path: &str,
        args: Value,
    ) -> Result<Value, ExecutionError> {
        if path == REDUCER_RECEIPT_QUERY {
            return self.reducer_receipt_status(session, args).await;
        }
        self.execute_tenant_query_with_access(session, path, args, ExecutionAccess::default())
            .await
    }

    /// A Query called over a client connection (failures carry its release).
    pub(crate) async fn execute_tenant_query_for_connection(
        &self,
        session: &TenantSession,
        path: &str,
        args: Value,
        connection_id: &str,
    ) -> Result<Value, ExecutionError> {
        if path == REDUCER_RECEIPT_QUERY {
            return self.reducer_receipt_status(session, args).await;
        }
        self.execute_tenant_query_with_access(
            session,
            path,
            args,
            ExecutionAccess {
                client_connection: Some(connection_id.to_owned()),
                ..ExecutionAccess::default()
            },
        )
        .await
    }

    async fn reducer_receipt_status(
        &self,
        session: &TenantSession,
        args: Value,
    ) -> Result<Value, ExecutionError> {
        if session.is_anonymous() {
            return Err(ExecutionError::HostCall(
                "receipt lookup requires an authenticated tenant".into(),
            ));
        }
        let key = args
            .get("idempotencyKey")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|key| !key.is_empty());
        let path = args
            .get("receiptPath")
            .and_then(Value::as_str)
            .filter(|path| !path.is_empty());
        let (Some(key), Some(path)) = (key, path) else {
            return Err(ExecutionError::InvalidArguments {
                path: REDUCER_RECEIPT_QUERY.into(),
                message: "idempotencyKey and receiptPath are required".into(),
            });
        };
        let control = self
            .inner
            .control_plane
            .read()
            .await
            .clone()
            .ok_or_else(|| ExecutionError::ModuleMissing(session.identity.project_id.clone()))?;
        // One repeatable-read, read-only snapshot includes membership, receipt
        // and clock. No claim, application handler or cached result is exposed.
        let mut transaction = control
            .begin_tenant_transaction(&session.route, true)
            .await?;
        // SQLite has no statement_timeout. These are point reads on a WAL
        // snapshot (readers never wait on the writer); Reducer deadlines are
        // enforced in Rust by the module host's execution timeout.
        let active: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM members WHERE id=$1 AND account_id=$2 AND status='active')")
            .bind(&session.member.id).bind(&session.identity.account.id)
            .fetch_one(&mut **transaction.transaction()).await.map_err(gonvex_store::DatabaseError::from)?;
        if !active {
            return Err(gonvex_store::DatabaseError::MemberNotFound(
                session.identity.account.id.clone(),
            )
            .into());
        }
        let tables = sqlx::query("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='_gonvex_reducer_idempotency') AS current, EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='_gonvex_mutation_idempotency') AS legacy")
            .fetch_one(&mut **transaction.transaction()).await.map_err(gonvex_store::DatabaseError::from)?;
        let current: bool = tables.get("current");
        let legacy: bool = tables.get("legacy");
        if current && legacy {
            return Err(ExecutionError::HostCall(
                "ambiguous current and legacy receipt history requires recovery".into(),
            ));
        }
        let sql = if current {
            "SELECT path, result IS NOT NULL AS complete FROM _gonvex_reducer_idempotency WHERE subject=$1 AND idempotency_key=$2"
        } else if legacy {
            "SELECT path, result IS NOT NULL AS complete FROM _gonvex_mutation_idempotency WHERE subject=$1 AND idempotency_key=$2"
        } else {
            transaction.commit().await?;
            return Ok(serde_json::json!({"found":false}));
        };
        let receipt = sqlx::query(sql)
            .bind(&session.identity.account.id)
            .bind(key)
            .fetch_optional(&mut **transaction.transaction())
            .await
            .map_err(gonvex_store::DatabaseError::from)?;
        let Some(receipt) = receipt else {
            transaction.commit().await?;
            return Ok(serde_json::json!({"found":false}));
        };
        let stored_path: String = receipt.get("path");
        if stored_path != path {
            return Err(gonvex_store::DatabaseError::IdempotencyPathMismatch {
                key: key.into(),
                stored_path,
                requested_path: path.into(),
            }
            .into());
        }
        if !receipt.get::<bool, _>("complete") {
            transaction.commit().await?;
            return Ok(serde_json::json!({"found":false}));
        }
        let clock = sqlx::query("SELECT epoch,revision FROM _gonvex_sync_clock WHERE singleton=1")
            .fetch_one(&mut **transaction.transaction())
            .await
            .map_err(gonvex_store::DatabaseError::from)?;
        let epoch: String = clock.get("epoch");
        let revision: i64 = clock.get("revision");
        if epoch.is_empty() || !(0..=9_007_199_254_740_991).contains(&revision) {
            return Err(ExecutionError::HostCall(
                "receipt clock cannot be represented by the SDK".into(),
            ));
        }
        transaction.commit().await?;
        Ok(serde_json::json!({"found":true,"cursor":{"epoch":epoch,"revision":revision}}))
    }

    pub(crate) async fn execute_tenant_query_with_access(
        &self,
        session: &TenantSession,
        path: &str,
        args: Value,
        access: ExecutionAccess,
    ) -> Result<Value, ExecutionError> {
        // Per-function counters (/dev/metrics, /dev/profile `functions`).
        let mut call = gonvex_profiler::function::Call::start();
        let started = std::time::Instant::now();
        let origin = access.error_origin();
        // Kept for the failure's argument shape; the call consumes `args`.
        let call_args = args.clone();
        let result = self
            .execute_tenant_query_with_access_counted(session, path, args, access, &mut call)
            .await;
        call.finish(result.is_ok());
        if let Err(error) = &result {
            self.capture_runtime_error(
                session,
                "query",
                path,
                None,
                origin,
                &call_args,
                error,
                started.elapsed(),
            );
        }
        result
    }

    async fn execute_tenant_query_with_access_counted(
        &self,
        session: &TenantSession,
        path: &str,
        args: Value,
        access: ExecutionAccess,
        call: &mut gonvex_profiler::function::Call,
    ) -> Result<Value, ExecutionError> {
        let _user_call = crate::scheduled_lane::UserCall::enter(crate::cron_profile::active());
        let _profile = gonvex_profiler::ScopeTimer::new(
            gonvex_profiler::Stage::FnTotal,
            gonvex_profiler::Label::Query,
        );
        let module = match access.module {
            Some(module) => module,
            None => self
                .inner
                .modules
                .project_for_call(&session.identity.project_id)
                .await
                .ok_or_else(|| {
                    ExecutionError::ModuleMissing(session.identity.project_id.clone())
                })?,
        };
        let definition = require_function(&module, path, "query", access.allow_internal)?;
        call.set_slot(definition.profile_slot);
        require_public_access(session, definition, access.allow_internal)?;
        validate_portable_schema(&definition.args_schema, &args).map_err(|message| {
            ExecutionError::InvalidArguments {
                path: path.to_owned(),
                message,
            }
        })?;
        let delegated_agent_read = access
            .provenance
            .as_ref()
            .is_some_and(|provenance| provenance.channel == InvocationChannel::Agent);
        if !delegated_agent_read
            && !definition.delivery.is_empty()
            && definition.delivery != "oneShot"
        {
            return Err(ExecutionError::HostCall(format!(
                "query {path:?} is delivered as {} and cannot be called as a one-shot Query",
                definition.delivery
            )));
        }
        if let Some(plan) = definition
            .live_query_plan
            .as_ref()
            .filter(|_| !definition.public && !session.is_anonymous())
        {
            return self
                .execute_structured_live_query(session, plan, &args)
                .await
                .map_err(|error| ExecutionError::HostCall(error.to_string()));
        }

        // Replica collections deliberately have no TypeScript handler. Execute
        // their signed collection definition with the same visibility and
        // budget enforcement used for a browser replica snapshot.
        if let Some(replica) = definition.replica.as_ref() {
            let visibility = module.visibility.get(&replica.table).ok_or_else(|| {
                ExecutionError::HostCall(format!(
                    "visibility plan required for replica table {:?}",
                    replica.table
                ))
            })?;
            return self
                .execute_replica_collection_query(session, replica, visibility, &args)
                .await
                .map_err(|error| ExecutionError::HostCall(error.to_string()));
        }

        // Browser one-shot Queries are constrained to analyzer-produced plans so
        // clients cannot smuggle arbitrary SQL through a query handler. An agent
        // child call is different: require_interactive_target already validates
        // the catalog entry and provenance, and the host gives the handler a
        // read-only transaction. Explicit public handlers use that same path
        // so their token and public visibility checks always run.
        if !delegated_agent_read && !definition.public {
            return Err(ExecutionError::HostCall(format!(
                "one-shot query {path:?} requires a structured live query plan"
            )));
        }

        let control = self
            .inner
            .control_plane
            .read()
            .await
            .clone()
            .ok_or_else(|| ExecutionError::ModuleMissing(session.identity.project_id.clone()))?;
        let mut provenance = access.provenance.unwrap_or_else(|| {
            direct_provenance(
                session,
                InvocationChannel::Ui,
                &format!("query-{}", uuid::Uuid::new_v4()),
                &module.artifact_hash,
            )
        });
        install_execution_deadline(self, &mut provenance, false);
        let mut transaction = control
            .begin_tenant_transaction(&session.route, true)
            .await?;
        transaction
            .set_invocation_provenance(TransactionAttribution {
                root_command_id: &provenance.root_command_id,
                root_channel: invocation_channel_name(provenance.root_channel),
                channel: invocation_channel_name(provenance.channel),
                actor_account_id: provenance.actor_account_id.as_deref(),
                actor_member_id: provenance.actor_member_id.as_deref(),
                on_behalf_of_member_id: provenance.on_behalf_of_member_id.as_deref(),
                agent_execution_id: provenance.agent_execution_id.as_deref(),
            })
            .await?;
        let mut handler = DatabaseHostCalls::new(transaction, DatabaseCapability::Query)
            .with_schema(&module.schema)
            .with_actor(
                &session.identity.account.id,
                &session.identity.account.email,
            )
            .with_provenance(&provenance);
        let invocation = invocation(
            session,
            module.generation,
            path,
            "query",
            args,
            Some(DatabaseCapability::Query),
            provenance,
        );
        let result = self
            .inner
            .module_host
            .invoke(invocation, &mut handler)
            .await;
        match result {
            Ok(value) => {
                handler
                    .finish(false)
                    .await
                    .map_err(ExecutionError::HostCall)?;
                Ok(value)
            }
            Err(error) => {
                let _ = handler.finish(false).await;
                Err(error.into())
            }
        }
    }

    pub async fn execute_tenant_reducer(
        &self,
        session: &TenantSession,
        command_id: &str,
        idempotency_key: Option<&str>,
        path: &str,
        args: Value,
    ) -> Result<ReducerExecution, ExecutionError> {
        self.execute_tenant_reducer_with_access(
            session,
            command_id,
            idempotency_key,
            path,
            args,
            ExecutionAccess::default(),
        )
        .await
    }

    pub(crate) async fn execute_tenant_reducer_with_access(
        &self,
        session: &TenantSession,
        command_id: &str,
        idempotency_key: Option<&str>,
        path: &str,
        args: Value,
        access: ExecutionAccess,
    ) -> Result<ReducerExecution, ExecutionError> {
        // Per-function counters (/dev/metrics, /dev/profile `functions`).
        let mut call = gonvex_profiler::function::Call::start();
        let started = std::time::Instant::now();
        let origin = access.error_origin();
        // Kept for the failure's argument shape; the call consumes `args`.
        let call_args = args.clone();
        let result = self
            .execute_tenant_reducer_with_access_counted(
                session,
                command_id,
                idempotency_key,
                path,
                args,
                access,
                &mut call,
            )
            .await;
        call.finish(result.is_ok());
        if let Err(error) = &result {
            self.capture_runtime_error(
                session,
                "reducer",
                path,
                Some(command_id),
                origin,
                &call_args,
                error,
                started.elapsed(),
            );
        }
        result
    }

    #[allow(clippy::too_many_arguments)]
    async fn execute_tenant_reducer_with_access_counted(
        &self,
        session: &TenantSession,
        command_id: &str,
        idempotency_key: Option<&str>,
        path: &str,
        args: Value,
        access: ExecutionAccess,
        call: &mut gonvex_profiler::function::Call,
    ) -> Result<ReducerExecution, ExecutionError> {
        let scheduled = crate::cron_profile::active();
        let _user_call = crate::scheduled_lane::UserCall::enter(scheduled);
        let profile_label = if scheduled {
            gonvex_profiler::Label::Cron
        } else {
            gonvex_profiler::Label::classify("reducer", path)
        };
        let _profile =
            gonvex_profiler::ScopeTimer::new(gonvex_profiler::Stage::FnTotal, profile_label);
        let mut profile_timer = gonvex_profiler::Timer::start();
        let profile_started = profile_timer;
        let committed_revisions = access.committed_revisions.clone();
        let module = match access.module {
            Some(module) => module,
            None => self
                .inner
                .modules
                .project_for_call(&session.identity.project_id)
                .await
                .ok_or_else(|| {
                    ExecutionError::ModuleMissing(session.identity.project_id.clone())
                })?,
        };
        let definition = require_function(&module, path, "reducer", access.allow_internal)?;
        call.set_slot(definition.profile_slot);
        require_public_access(session, definition, access.allow_internal)?;
        let control = self
            .inner
            .control_plane
            .read()
            .await
            .clone()
            .ok_or_else(|| ExecutionError::ModuleMissing(session.identity.project_id.clone()))?;
        let idempotency_key = idempotency_key
            .filter(|_| !session.is_anonymous())
            .map(str::trim)
            .filter(|key| !key.is_empty());
        if idempotency_key.is_some() {
            control.ensure_reducer_idempotency(&session.route).await?;
        }
        let receipt_path = access.receipt_path.as_deref().unwrap_or(path).to_owned();
        if let (Some(expected), Some(active)) = (access.client_contract, module.client_contract) {
            if expected != active {
                return Err(ExecutionError::ClientUpdateRequired { expected, active });
            }
        }
        if let Some(expected) = access.expected_artifact_hash.as_ref() {
            if !module.accepts_client_artifact(expected, access.client_contract) {
                return Err(ExecutionError::StaleReducerArtifact {
                    expected: expected.clone(),
                    active: module.artifact_hash.clone(),
                });
            }
        }

        validate_portable_schema(&definition.args_schema, &args).map_err(|message| {
            ExecutionError::InvalidArguments {
                path: path.to_owned(),
                message,
            }
        })?;
        let mut provenance = access.provenance.unwrap_or_else(|| {
            direct_provenance(
                session,
                InvocationChannel::Ui,
                command_id,
                &module.artifact_hash,
            )
        });
        install_execution_deadline(self, &mut provenance, false);
        // The tenant's single SQLite writer is taken at the Reducer's first
        // database call, never while it waits for a V8 isolate. The receipt
        // claim happens when the transaction opens; a key already claimed by a
        // committed call replays its stored result below.
        let pending = crate::host_calls::PendingWrite {
            control: control.clone(),
            route: session.route.clone(),
            command_id: command_id.to_owned(),
            attribution: crate::host_calls::WriteAttribution {
                root_command_id: provenance.root_command_id.clone(),
                root_channel: invocation_channel_name(provenance.root_channel),
                channel: invocation_channel_name(provenance.channel),
                actor_account_id: provenance.actor_account_id.clone(),
                actor_member_id: provenance.actor_member_id.clone(),
                on_behalf_of_member_id: provenance.on_behalf_of_member_id.clone(),
                agent_execution_id: provenance.agent_execution_id.clone(),
            },
            claim: idempotency_key.map(|key| {
                (
                    session.identity.account.id.clone(),
                    key.to_owned(),
                    receipt_path.clone(),
                )
            }),
        };
        let mut handler = DatabaseHostCalls::lazy_reducer(pending)
            .with_profile_label(profile_label)
            .with_intent(&session.route.tenant_id, command_id)
            .with_schema(&module.schema)
            // Every Reducer call used to copy all ~2,000 function names into
            // a fresh BTreeSet here; the module's own table answers the same
            // question.
            .with_schedulable_module(module.shared())
            .with_actor(
                &session.identity.account.id,
                &session.identity.account.email,
            )
            .with_provenance(&provenance)
            .with_storage(self.clone(), session.clone());
        let mut invocation = invocation(
            session,
            module.generation,
            path,
            "reducer",
            args,
            Some(DatabaseCapability::Reducer),
            provenance,
        );
        invocation.context.capabilities.action_outbox = !session.is_anonymous();
        invocation.context.capabilities.scheduler = !session.is_anonymous();
        invocation.context.capabilities.storage =
            definition.public || definition.internal || !definition.interactive;
        if access.intent_entropy.as_ref().is_some_and(|seed| {
            seed.len() != 64
                || !seed
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        }) {
            let _ = handler.finish(false).await;
            return Err(ExecutionError::InvalidArguments {
                path: path.to_owned(),
                message: "Invalid reducer entropy".to_owned(),
            });
        }
        invocation.context.intent_entropy = access.intent_entropy;
        let profile_prepare = profile_timer.lap(gonvex_profiler::Stage::FnPrepare, profile_label);
        let invoke_timer = crate::cron_profile::InvokeTimer::start(scheduled);
        let result = self
            .inner
            .module_host
            .invoke(invocation, &mut handler)
            .await;
        drop(invoke_timer);
        let fault = handler.transient_fault();
        match result {
            Ok(value) => {
                if let Some(key) = idempotency_key {
                    let stored = match handler.ensure_transaction().await {
                        Ok(transaction) => transaction
                            .store_reducer_result(&session.identity.account.id, key, &value)
                            .await
                            .map_err(ExecutionError::from),
                        Err(error) => Err(ExecutionError::HostCall(error)),
                    };
                    if handler.claim_conflict() {
                        let _ = handler.finish(false).await;
                        return self
                            .replay_receipt(
                                &control,
                                session,
                                key,
                                &receipt_path,
                                committed_revisions,
                            )
                            .await;
                    }
                    stored?;
                }
                profile_timer.skip();
                let (invoke_times, writer_wait, sql) = handler.profile_times();
                let writer_acquired = handler.writer_acquired_ns();
                let finished = handler.finish_with_outcome(true).await;
                if scheduled {
                    crate::cron_profile::add(|run| &run.host_calls, invoke_times.host_call_count);
                    if writer_acquired != 0 {
                        crate::cron_profile::add(
                            |run| &run.writer_hold_ns,
                            gonvex_profiler::now_ns().saturating_sub(writer_acquired),
                        );
                    }
                    if let Ok(outcome) = &finished {
                        crate::cron_profile::add(|run| &run.rows_written, outcome.changes);
                        if outcome.revision.is_some() {
                            crate::cron_profile::add(|run| &run.revisions, 1);
                            crate::cron_profile::add(
                                |run| &run.fanout,
                                self.inner
                                    .change_feeds
                                    .receiver_count(&session.route.database_url)
                                    as u64,
                            );
                        }
                    }
                }
                let (members_changed, outbox_written) =
                    finished.as_ref().map_or((false, false), |outcome| {
                        (outcome.members_changed, outcome.outbox_written)
                    });
                let finished = finished.map(|outcome| outcome.revision);
                let profile_finish =
                    profile_timer.lap(gonvex_profiler::Stage::FnFinish, profile_label);
                let profile_total = profile_started.elapsed_ns();
                if gonvex_profiler::is_slow(profile_total) {
                    gonvex_profiler::record_slow_trace(
                        profile_label,
                        call.slot(),
                        &[
                            profile_total,
                            profile_prepare,
                            invoke_times.connect,
                            invoke_times.first_frame,
                            invoke_times.js,
                            invoke_times.host_calls,
                            writer_wait,
                            sql,
                            profile_finish,
                            invoke_times.host_call_count,
                            invoke_times.isolate_wait,
                        ],
                    );
                }
                let committed_revision = finished.map_err(|error| {
                    // A commit lost to the connection is retried under the same
                    // idempotency key: if it did commit, the retry replays it.
                    if fault.observed() {
                        ExecutionError::Transient(Box::new(ExecutionError::HostCall(error)))
                    } else {
                        ExecutionError::HostCall(error)
                    }
                })?;
                // Only commits that changed `members` give the membership
                // projector work, and only commits that wrote the Action
                // outbox give the drain work; the projector's periodic pass
                // and the 30-second outbox sweep remain the safety nets. A
                // no-op cron used to wake both: a full scan of every tenant's
                // membership outbox and a writer claim on its own outbox.
                if members_changed {
                    self.inner.membership_projector.wake();
                }
                if let Some(tracker) = committed_revisions {
                    tracker.observe(committed_revision);
                }
                if outbox_written {
                    // Queue the tenant for the single drainer; no task per commit.
                    self.wake_outbox(session.clone());
                }
                Ok(ReducerExecution {
                    value,
                    committed_revision,
                })
            }
            Err(error) => {
                if let (true, Some(key)) = (handler.claim_conflict(), idempotency_key) {
                    let _ = handler.finish(false).await;
                    return self
                        .replay_receipt(&control, session, key, &receipt_path, committed_revisions)
                        .await;
                }
                // A rollback that fails means the connection itself is gone.
                let writer_acquired = handler.writer_acquired_ns();
                let rolled_back = handler.finish(false).await.is_ok();
                if scheduled && writer_acquired != 0 {
                    crate::cron_profile::add(
                        |run| &run.writer_hold_ns,
                        gonvex_profiler::now_ns().saturating_sub(writer_acquired),
                    );
                }
                let error = ExecutionError::from(error);
                if !rolled_back || fault.observed() {
                    Err(ExecutionError::Transient(Box::new(error)))
                } else {
                    Err(error)
                }
            }
        }
    }

    /// Replays the stored result of an idempotency key whose Reducer already
    /// committed. The retained receipt is visible only after its transaction
    /// commits, so the database's monotonic clock is a sufficient barrier,
    /// even with a new transport ID or after its change rows were pruned.
    async fn replay_receipt(
        &self,
        control: &gonvex_store::ControlPlane,
        session: &TenantSession,
        key: &str,
        receipt_path: &str,
        committed_revisions: Option<CommittedRevisionTracker>,
    ) -> Result<ReducerExecution, ExecutionError> {
        let value = control
            .replay_reducer_result(
                &session.route,
                &session.identity.account.id,
                key,
                receipt_path,
            )
            .await?;
        let committed_revision = Some(
            crate::change_feed::read_clock(&self.inner.pools, &session.route)
                .await?
                .revision,
        );
        if let Some(tracker) = committed_revisions.as_ref() {
            tracker.observe(committed_revision);
        }
        Ok(ReducerExecution {
            value,
            committed_revision,
        })
    }

    pub async fn execute_tenant_action(
        &self,
        session: &TenantSession,
        path: &str,
        args: Value,
    ) -> Result<ActionExecution, ExecutionError> {
        self.execute_tenant_action_with_access(session, path, args, ExecutionAccess::default())
            .await
    }

    /// An Action called over a client connection (failures carry its release).
    pub(crate) async fn execute_tenant_action_for_connection(
        &self,
        session: &TenantSession,
        path: &str,
        args: Value,
        connection_id: &str,
    ) -> Result<ActionExecution, ExecutionError> {
        self.execute_tenant_action_with_access(
            session,
            path,
            args,
            ExecutionAccess {
                client_connection: Some(connection_id.to_owned()),
                ..ExecutionAccess::default()
            },
        )
        .await
    }

    pub(crate) async fn execute_tenant_action_with_access(
        &self,
        session: &TenantSession,
        path: &str,
        args: Value,
        access: ExecutionAccess,
    ) -> Result<ActionExecution, ExecutionError> {
        // Per-function counters (/dev/metrics, /dev/profile `functions`).
        let mut call = gonvex_profiler::function::Call::start();
        let started = std::time::Instant::now();
        let origin = access.error_origin();
        // Kept for the failure's argument shape; the call consumes `args`.
        let call_args = args.clone();
        let result = self
            .execute_tenant_action_with_access_counted(session, path, args, access, &mut call)
            .await;
        call.finish(result.is_ok());
        if let Err(error) = &result {
            self.capture_runtime_error(
                session,
                "action",
                path,
                None,
                origin,
                &call_args,
                error,
                started.elapsed(),
            );
        }
        result
    }

    async fn execute_tenant_action_with_access_counted(
        &self,
        session: &TenantSession,
        path: &str,
        args: Value,
        access: ExecutionAccess,
        call: &mut gonvex_profiler::function::Call,
    ) -> Result<ActionExecution, ExecutionError> {
        let _user_call = crate::scheduled_lane::UserCall::enter(crate::cron_profile::active());
        let _profile = gonvex_profiler::ScopeTimer::new(
            gonvex_profiler::Stage::FnTotal,
            if crate::cron_profile::active() {
                gonvex_profiler::Label::Cron
            } else {
                gonvex_profiler::Label::Action
            },
        );
        let committed_revisions = access.committed_revisions.clone().unwrap_or_default();
        let preadmitted = access.action_permit;
        let module = match access.module {
            Some(module) => module,
            None => self
                .inner
                .modules
                .project_for_call(&session.identity.project_id)
                .await
                .ok_or_else(|| {
                    ExecutionError::ModuleMissing(session.identity.project_id.clone())
                })?,
        };
        let definition = require_function(&module, path, "action", access.allow_internal)?;
        call.set_slot(definition.profile_slot);
        require_public_access(session, definition, access.allow_internal)?;
        validate_portable_schema(&definition.args_schema, &args).map_err(|message| {
            ExecutionError::InvalidArguments {
                path: path.to_owned(),
                message,
            }
        })?;
        let command_id = format!("action-{}", uuid::Uuid::new_v4());
        // The browser starts every ordinary application invocation as `ui`,
        // including the agent-profile Action that owns an agent turn; a
        // member session driven by a service principal starts it as `api`.
        // Only host-authorized child calls made through `ctx.functions.invoke`
        // become `agent`. This preserves the real root initiator instead of
        // relabeling a client call merely because of its Action profile.
        let mut provenance = initial_action_provenance(
            session,
            access.provenance,
            &command_id,
            &module.artifact_hash,
            definition.action_profile == "agent",
        );
        if definition.action_profile != "agent" || session.is_anonymous() {
            install_execution_deadline(self, &mut provenance, true);
            if session.is_anonymous() {
                let limit = unix_millis(SystemTime::now()).saturating_add(
                    self.inner
                        .config
                        .public_functions
                        .action_timeout
                        .as_millis() as u64,
                );
                provenance.deadline_unix_ms =
                    Some(provenance.deadline_unix_ms.unwrap_or(limit).min(limit));
            }
        }
        if !provenance.action_stack.iter().any(|item| item == path) {
            provenance.action_stack.push(path.to_owned());
        }
        // Root Actions run one at a time process-wide (`action_gate.rs`);
        // nested ones run inside their root's permit.
        let root_action = provenance.depth == 0;
        let mut handler = ActionHostCalls::new(
            self.clone(),
            session.clone(),
            definition,
            provenance.clone(),
            module.clone(),
            committed_revisions.clone(),
        )
        .map_err(ExecutionError::HostCall)?;
        let environment = self
            .load_action_secrets(&session.identity.project_id, handler.secrets())
            .await?;
        let mut invocation = invocation(
            session,
            module.generation,
            path,
            "action",
            args,
            None,
            provenance,
        );
        invocation.context.capabilities.network = handler.network();
        invocation.context.capabilities.action_tools = !handler.tools().is_empty();
        invocation.context.capabilities.scheduler = handler.scheduler();
        invocation.context.capabilities.storage = handler.storage();
        invocation.context.capabilities.sandbox = handler.sandbox();
        invocation.context.capabilities.secrets = !environment.is_empty();
        invocation.context.capabilities.functions = handler.functions();
        invocation.context.environment = environment;
        invocation.context.action_tools = handler.tools();
        let deadline = invocation.context.deadline_unix_ms;
        let gate = &self.inner.action_gate;
        let call = async {
            // Waiting for the permit counts against an anonymous Action's
            // deadline (the timeout below) but not as V8 time.
            let _permit = match preadmitted {
                Some(permit) => Some(permit),
                None if root_action => Some(
                    gate.acquire(if crate::cron_profile::active() {
                        crate::action_gate::ActionClass::Cron
                    } else {
                        crate::action_gate::ActionClass::User
                    })
                    .await,
                ),
                None => None,
            };
            let _invoke_timer =
                crate::cron_profile::InvokeTimer::start(crate::cron_profile::active());
            self.inner
                .module_host
                .invoke(invocation, &mut handler)
                .await
        };
        let value = if session.is_anonymous() {
            // The host's engine watchdog has transport slack. Do not let that
            // grace period keep an anonymous connection's serial loop occupied.
            let remaining = std::time::Duration::from_millis(
                deadline
                    .unwrap_or_default()
                    .saturating_sub(unix_millis(SystemTime::now())),
            );
            tokio::time::timeout(remaining, call)
                .await
                .map_err(|_| {
                    ExecutionError::HostCall("public Action execution deadline exceeded".into())
                })?
                .map_err(ExecutionError::from)?
        } else {
            call.await.map_err(ExecutionError::from)?
        };
        Ok(ActionExecution {
            value,
            committed_revision: committed_revisions.maximum(),
        })
    }

    async fn load_action_secrets(
        &self,
        project_id: &str,
        names: &[String],
    ) -> Result<BTreeMap<String, String>, ExecutionError> {
        if names.is_empty() {
            return Ok(BTreeMap::new());
        }
        let control = self
            .inner
            .control_plane
            .read()
            .await
            .clone()
            .ok_or_else(|| ExecutionError::CapabilityUnavailable {
                path: project_id.to_owned(),
                capability: "project secrets require the Control Plane".to_owned(),
            })?;
        let mut transaction = control.begin_control_transaction(true).await?;
        let rows = sqlx::query(
            "SELECT name,value FROM gonvex_project_env WHERE project_id=$1 AND name IN (SELECT value FROM json_each($2))",
        )
        .bind(project_id)
        .bind(serde_json::to_string(names).unwrap_or_else(|_| "[]".to_owned()))
        .fetch_all(&mut **transaction.transaction())
        .await
        .map_err(|error| ExecutionError::HostCall(error.to_string()))?;
        transaction.rollback().await?;
        let environment = rows
            .into_iter()
            .map(|row| (row.get::<String, _>("name"), row.get::<String, _>("value")))
            .collect::<BTreeMap<_, _>>();
        if let Some(missing) = names.iter().find(|name| !environment.contains_key(*name)) {
            return Err(ExecutionError::CapabilityUnavailable {
                path: project_id.to_owned(),
                capability: format!("unconfigured project secret {missing:?}"),
            });
        }
        Ok(environment)
    }

    pub(crate) async fn invoke_interactive_function(
        &self,
        session: &TenantSession,
        parent: &InvocationProvenance,
        path: &str,
        args: Value,
        artifact_hash: &str,
        access: NestedExecutionAccess,
    ) -> Result<Value, ExecutionError> {
        let NestedExecutionAccess {
            module,
            committed_revisions,
        } = access;
        let control = self
            .inner
            .control_plane
            .read()
            .await
            .clone()
            .ok_or_else(|| ExecutionError::ModuleMissing(session.identity.project_id.clone()))?;
        if path == "control.accounts.passwordResetEligibility" {
            if parent.depth >= gonvex_module_runtime::MAX_INVOCATION_DEPTH {
                return Err(ExecutionError::InvocationDepth);
            }
            if artifact_hash != module.artifact_hash {
                return Err(ExecutionError::StaleCatalog {
                    expected: artifact_hash.to_owned(),
                    active: module.artifact_hash.clone(),
                });
            }
            let fresh = if session.developer_session.is_some() {
                session.clone()
            } else {
                control
                    .tenant_session_for_account(
                        &session.identity.project_id,
                        &session.route.tenant_id,
                        &session.identity.account.id,
                    )
                    .await?
            };
            return self
                .password_reset_eligibility_for_session(&control, &fresh, &args)
                .await
                .map_err(|error| ExecutionError::HostCall(error.to_string()));
        }
        // Re-resolve the authoritative tenant Member for every delegated call.
        // A stale session or directory entry therefore cannot preserve access
        // after revocation.
        let fresh = control
            .tenant_session_for_account(
                &session.identity.project_id,
                &session.route.tenant_id,
                &session.identity.account.id,
            )
            .await?;
        let definition = require_interactive_target(&module, parent, path, artifact_hash)?;
        validate_portable_schema(&definition.args_schema, &args).map_err(|message| {
            ExecutionError::InvalidArguments {
                path: path.to_owned(),
                message,
            }
        })?;
        let command_id = format!("agent-{}", uuid::Uuid::new_v4());
        let child = delegated_provenance(&fresh, parent, &command_id, &module.artifact_hash);
        let result = match definition.kind.as_str() {
            "query" => {
                self.execute_tenant_query_with_access(
                    &fresh,
                    path,
                    args,
                    ExecutionAccess {
                        provenance: Some(child),
                        module: Some(module.clone()),
                        committed_revisions: Some(committed_revisions.clone()),
                        ..ExecutionAccess::default()
                    },
                )
                .await
            }
            "reducer" => self
                .execute_tenant_reducer_with_access(
                    &fresh,
                    &command_id,
                    None,
                    path,
                    args,
                    ExecutionAccess {
                        provenance: Some(child),
                        module: Some(module.clone()),
                        committed_revisions: Some(committed_revisions.clone()),
                        ..ExecutionAccess::default()
                    },
                )
                .await
                .map(|result| result.value),
            "action" => self
                .execute_tenant_action_with_access(
                    &fresh,
                    path,
                    args,
                    ExecutionAccess {
                        provenance: Some(child),
                        module: Some(module.clone()),
                        committed_revisions: Some(committed_revisions),
                        ..ExecutionAccess::default()
                    },
                )
                .await
                .map(|result| result.value),
            _ => Err(ExecutionError::FunctionMissing(path.to_owned())),
        }?;
        validate_portable_schema(&definition.result_schema, &result).map_err(|message| {
            ExecutionError::InvalidResult {
                path: path.to_owned(),
                message,
            }
        })?;
        Ok(result)
    }

    /// Queues a tenant for the outbox drainer and makes sure it runs.
    pub(crate) fn wake_outbox(&self, session: TenantSession) {
        self.inner.outbox_queue.push(session);
        if self.inner.outbox_queue.claim_start() {
            let weak = Arc::downgrade(&self.inner);
            self.inner
                .scheduler
                .spawn_on_lane(gonvex_profiler::instrument(
                    gonvex_profiler::TaskKind::Outbox,
                    run_outbox_drainer(weak),
                ));
        }
    }

    /// One drain turn for a tenant: promote due scheduled-job rows, then,
    /// holding the Action permit, claim and deliver at most one Action.
    /// Returns whether the tenant may have more due work (it then goes to the
    /// back of the queue).
    pub(crate) async fn drain_outbox_turn(&self, fallback_session: &TenantSession) -> bool {
        let Some(control) = self.inner.control_plane.read().await.clone() else {
            return false;
        };
        let route = &fallback_session.route;
        // A read-only probe first: an idle tenant costs no writer claim.
        let (schedules, actions) = control
            .outbox_due(route, SCHEDULE_OUTBOX_PATH)
            .await
            .unwrap_or((true, true));
        let mut more = false;
        if schedules {
            more = self.promote_due_schedules(&control, fallback_session).await;
        }
        if !actions {
            return more;
        }
        // Claim only once the permit is held, so the backlog waits in SQLite
        // and a claimed row's lease never runs down in a queue.
        let permit = self
            .inner
            .action_gate
            .acquire(crate::action_gate::ActionClass::Outbox)
            .await;
        let claimed = match control
            .claim_outbox(route, OutboxClaim::NotPath(SCHEDULE_OUTBOX_PATH))
            .await
        {
            Ok(Some(claimed)) => claimed,
            Ok(None) | Err(_) => return more,
        };
        self.deliver_outbox_action(&control, fallback_session, claimed, permit)
            .await;
        true
    }

    /// Moves due `runAfter`/`runAt` rows from the outbox to the scheduler (no
    /// V8, no permit). Returns whether the batch limit was hit.
    async fn promote_due_schedules(
        &self,
        control: &gonvex_store::ControlPlane,
        fallback_session: &TenantSession,
    ) -> bool {
        for _ in 0..100 {
            let claimed = match control
                .claim_outbox(
                    &fallback_session.route,
                    OutboxClaim::Path(SCHEDULE_OUTBOX_PATH),
                )
                .await
            {
                Ok(Some(claimed)) => claimed,
                Ok(None) | Err(_) => return false,
            };
            match self
                .promote_scheduled_outbox(fallback_session, &claimed)
                .await
            {
                Ok(()) => {
                    if control
                        .complete_action(&fallback_session.route, &claimed.id)
                        .await
                        .is_err()
                    {
                        return false;
                    }
                }
                Err(error) => {
                    let _ = control
                        .retry_action(
                            &fallback_session.route,
                            &claimed.id,
                            claimed.attempts,
                            &error,
                        )
                        .await;
                }
            }
        }
        true
    }

    async fn deliver_outbox_action(
        &self,
        control: &gonvex_store::ControlPlane,
        fallback_session: &TenantSession,
        claimed: gonvex_store::ClaimedAction,
        permit: crate::action_gate::ActionPermit,
    ) {
        let mut provenance =
            serde_json::from_value::<InvocationProvenance>(claimed.provenance.clone()).ok();
        if let Some(provenance) = provenance.as_mut() {
            if let Err(error) = provenance.durable_hop(max_durable_hops()) {
                // A loop guard, not a transient failure: retrying would only
                // repeat it. Drop the row and say so.
                tracing::error!(
                    action = %claimed.path,
                    id = %claimed.id,
                    error = %error,
                    "dropping outbox Action"
                );
                let _ = control
                    .complete_action(&fallback_session.route, &claimed.id)
                    .await;
                return;
            }
        }
        let session = if claimed.actor_account_id.starts_with("_gonvex_") {
            Ok(fallback_session.clone())
        } else {
            // Durable work keeps attribution, not stale authority. Resolve
            // the tenant Member again before the Action can call a Query
            // or Reducer, including when the original actor matches the
            // session that happened to start this drain.
            control
                .tenant_session_for_account(
                    &fallback_session.identity.project_id,
                    &fallback_session.route.tenant_id,
                    &claimed.actor_account_id,
                )
                .await
        };
        let delivery = async {
            match session {
                Ok(session) => {
                    let mut provenance = provenance.unwrap_or_else(|| {
                        let mut provenance =
                            direct_provenance(&session, InvocationChannel::System, &claimed.id, "");
                        provenance.durable_hops = 1;
                        provenance
                    });
                    // Durable work starts after the queuing transaction,
                    // possibly after a restart. Its old deadline is not valid.
                    provenance.deadline_unix_ms = None;
                    provenance.parent_command_id = Some(provenance.command_id.clone());
                    provenance.command_id = format!("outbox-{}", claimed.id);
                    provenance.channel = InvocationChannel::System;
                    self.execute_tenant_action_with_access(
                        &session,
                        &claimed.path,
                        claimed.args.clone(),
                        ExecutionAccess {
                            provenance: Some(provenance),
                            action_permit: Some(permit),
                            ..ExecutionAccess::default()
                        },
                    )
                    .await
                    .map(|_| ())
                }
                Err(error) => Err(ExecutionError::from(error)),
            }
        };
        tokio::pin!(delivery);
        let mut renewal = tokio::time::interval(std::time::Duration::from_secs(30));
        renewal.tick().await;
        let result = loop {
            tokio::select! {
                result = &mut delivery => break result,
                _ = renewal.tick() => {
                    if !matches!(control.renew_action(&fallback_session.route, &claimed.id, claimed.attempts).await, Ok(true)) {
                        // Drop this delivery without modifying a newer owner's
                        // claim. A failed renewal leaves durable work recoverable.
                        eprintln!("Action delivery lost its queue lease; leaving it for recovery");
                        return;
                    }
                }
            }
        };
        match result {
            Ok(()) => {
                let _ = control
                    .complete_action(&fallback_session.route, &claimed.id)
                    .await;
            }
            // Only a typed, uncircumvented host denial is terminal. A JS throw,
            // even with identical wording, retains the normal retry policy.
            Err(ExecutionError::ModuleHost(crate::module_host::ModuleHostError::Remote {
                code,
                message,
                retryable: false,
            })) if code == gonvex_module_host::protocol::codes::FETCH_ORIGIN_DENIED => {
                match control
                    .park_action(
                        &fallback_session.route,
                        &claimed.id,
                        claimed.attempts,
                        &message,
                    )
                    .await
                {
                    Ok(true) => {
                        tracing::error!(action = %claimed.path, id = %claimed.id, %code, "parked outbox Action after denied fetch")
                    }
                    Ok(false) => {
                        tracing::warn!(id = %claimed.id, "outbox lease changed before parking")
                    }
                    Err(error) => {
                        tracing::error!(id = %claimed.id, %error, "could not park outbox Action")
                    }
                }
            }
            Err(error) => {
                let _ = control
                    .retry_action(
                        &fallback_session.route,
                        &claimed.id,
                        claimed.attempts,
                        &error.to_string(),
                    )
                    .await;
                // No inline sleep: the claim skips Actions that are not
                // due, so one failing Action no longer delays the rest.
            }
        }
    }

    async fn promote_scheduled_outbox(
        &self,
        session: &TenantSession,
        claimed: &gonvex_store::ClaimedAction,
    ) -> Result<(), String> {
        let object = claimed
            .args
            .as_object()
            .ok_or_else(|| "scheduled outbox payload must be an object".to_owned())?;
        let job_id = object
            .get("jobId")
            .and_then(Value::as_str)
            .filter(|value| value.starts_with("job_") && value.len() <= 128)
            .ok_or_else(|| "scheduled outbox payload has an invalid jobId".to_owned())?;
        let function = object
            .get("function")
            .and_then(Value::as_str)
            .filter(|value| !value.trim().is_empty())
            .ok_or_else(|| "scheduled outbox payload has no function".to_owned())?;
        let args = object.get("args").cloned().unwrap_or(Value::Null);
        let run_at = object
            .get("runAtUnixMs")
            .and_then(Value::as_i64)
            .and_then(chrono::DateTime::from_timestamp_millis)
            .ok_or_else(|| "scheduled outbox payload has an invalid runAtUnixMs".to_owned())?;
        let provenance = serde_json::from_value::<InvocationProvenance>(claimed.provenance.clone())
            .unwrap_or_else(|_| {
                direct_provenance(session, InvocationChannel::System, &claimed.id, "")
            });
        let coalesce = object
            .get("coalesce")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        self.enqueue_scheduled_with_id(
            session,
            job_id,
            function,
            args,
            run_at,
            &provenance,
            coalesce,
        )
        .await
        .map(|_| ())
    }

    pub(crate) async fn drain_all_action_outboxes(&self) {
        let Some(control) = self.inner.control_plane.read().await.clone() else {
            return;
        };
        let Ok(projects) = control.runtime_projects().await else {
            return;
        };
        for project in projects {
            let Some(project_id) = project.get("id").and_then(Value::as_str) else {
                continue;
            };
            let Ok(routes) = control.tenant_routes(project_id).await else {
                continue;
            };
            for route in routes {
                self.wake_outbox(system_tenant_session(project_id, route));
            }
        }
    }
}

/// The single outbox drainer (scheduled-work thread). It holds the runtime
/// only while it works, so a dropped runtime ends it.
async fn run_outbox_drainer(runtime: std::sync::Weak<crate::RuntimeInner>) {
    loop {
        let queue = match runtime.upgrade() {
            Some(inner) => Arc::clone(&inner.outbox_queue),
            None => return,
        };
        if queue.len() == 0 {
            // `notify_one` keeps a permit, so a push since the check wakes this.
            let _ = tokio::time::timeout(std::time::Duration::from_secs(5), queue.notified()).await;
            continue;
        }
        let Some(inner) = runtime.upgrade() else {
            return;
        };
        let runtime_now = Runtime { inner };
        if runtime_now.inner.scheduler.is_stopped() {
            return;
        }
        if let Some(session) = queue.pop() {
            if runtime_now.drain_outbox_turn(&session).await {
                // Rotate: the tenant waits behind every other queued tenant.
                queue.push(session);
            }
        }
    }
}

/// Bound on durable hops (`GONVEX_MAX_DURABLE_HOPS`, default
/// `MAX_DURABLE_HOPS`).
pub(crate) fn max_durable_hops() -> u8 {
    static VALUE: std::sync::OnceLock<u8> = std::sync::OnceLock::new();
    *VALUE.get_or_init(|| {
        std::env::var("GONVEX_MAX_DURABLE_HOPS")
            .ok()
            .and_then(|value| value.trim().parse::<u8>().ok())
            .filter(|value| *value > 0)
            .unwrap_or(gonvex_module_runtime::MAX_DURABLE_HOPS)
    })
}

/// The account id of `system_tenant_session` (crons, sweeps).
pub(crate) const SYSTEM_ACCOUNT_ID: &str = "_gonvex_system";

pub(crate) fn system_tenant_session(project: &str, route: TenantRoute) -> TenantSession {
    TenantSession {
        identity: SessionIdentity {
            project_id: project.to_owned(),
            account: Account {
                id: "_gonvex_system".to_owned(),
                email: String::new(),
                email_verified: false,
                name: "Gonvex".to_owned(),
                avatar_url: String::new(),
                provider: "system".to_owned(),
            },
        },
        route,
        member: Member {
            id: "_gonvex_system".to_owned(),
            account_id: "_gonvex_system".to_owned(),
            status: "system".to_owned(),
            display_name: "Gonvex".to_owned(),
            avatar_url: String::new(),
            role: "system".to_owned(),
            permissions: serde_json::json!({}),
            membership_revision: 0,
        },
        admission_revision: 0,
        delegation: None,
        developer_session: None,
    }
}

fn require_public_access(
    session: &TenantSession,
    function: &crate::modules::FunctionDefinition,
    allow_internal: bool,
) -> Result<(), ExecutionError> {
    if session.is_anonymous()
        && (!(function.public || allow_internal && function.internal)
            || function.replica.is_some()
            || matches!(function.delivery.as_str(), "live" | "replica"))
    {
        return Err(ExecutionError::HostCall(format!(
            "authenticate with an active tenant before calling a non-public {}",
            function.kind
        )));
    }
    Ok(())
}

fn require_function<'module>(
    module: &'module crate::modules::ProjectModule,
    path: &str,
    kind: &'static str,
    allow_internal: bool,
) -> Result<&'module crate::modules::FunctionDefinition, ExecutionError> {
    let function = module
        .functions
        .get(path)
        .ok_or_else(|| ExecutionError::FunctionMissing(path.to_owned()))?;
    if function.internal && !allow_internal {
        return Err(ExecutionError::InternalFunction(path.to_owned()));
    }
    if function.kind != kind {
        return Err(ExecutionError::WrongKind {
            path: path.to_owned(),
            expected: kind,
            actual: function.kind.clone(),
        });
    }
    Ok(function)
}

pub(crate) fn invocation(
    session: &TenantSession,
    generation: u64,
    function: &str,
    kind: &str,
    args: Value,
    database: Option<DatabaseCapability>,
    provenance: InvocationProvenance,
) -> InvokeRequest {
    let deadline_unix_ms = provenance.deadline_unix_ms;
    let invocation_info = provenance.public_info();
    InvokeRequest {
        module_id: session.identity.project_id.clone(),
        generation: Some(generation),
        function: function.to_owned(),
        kind: kind.to_owned(),
        args: serde_json::to_string(&args).unwrap_or_else(|_| "null".to_owned()),
        context: InvocationContextWire {
            developer_session: session.developer_session.clone(),
            invitation_inviter: None,
            intent_entropy: None,
            project_id: session.identity.project_id.clone(),
            tenant_id: session.route.tenant_id.clone(),
            operation_id: None,
            tenant: Some(TenantIdentity {
                id: session.route.tenant_id.clone(),
                project_id: session.identity.project_id.clone(),
                name: None,
            }),
            account: (!session.is_anonymous()).then(|| AccountIdentity {
                id: session.identity.account.id.clone(),
                email: nonempty(&session.identity.account.email),
                name: nonempty(&session.identity.account.name),
                avatar_url: nonempty(&session.identity.account.avatar_url),
            }),
            member: (!session.is_anonymous()).then(|| MemberIdentity {
                id: session.member.id.clone(),
                account_id: session.member.account_id.clone(),
                status: nonempty(&session.member.status),
                role: nonempty(&session.member.role),
                display_name: nonempty(&session.member.display_name),
                permissions: session.member.permissions.clone(),
            }),
            permissions: session.member.permissions.clone(),
            invocation: invocation_info,
            nesting_depth: provenance.depth,
            environment: BTreeMap::new(),
            action_tools: Vec::new(),
            capabilities: CapabilitiesWire {
                db_read: database.is_some(),
                db_write: database == Some(DatabaseCapability::Reducer),
                ..CapabilitiesWire::default()
            },
            now_unix_ms: 0,
            deadline_unix_ms,
        },
    }
}

fn nonempty(value: &str) -> Option<String> {
    let value = value.trim();
    (!value.is_empty()).then(|| value.to_owned())
}

pub(crate) fn direct_provenance(
    session: &TenantSession,
    channel: InvocationChannel,
    command_id: &str,
    artifact_hash: &str,
) -> InvocationProvenance {
    let delegation = invocation_delegation(session);
    // A service principal, not the member's own interface, drives a
    // delegated session, so its direct calls start on the `api` channel.
    let channel = match channel {
        InvocationChannel::Ui if delegation.is_some() => InvocationChannel::Api,
        channel => channel,
    };
    InvocationProvenance {
        channel,
        root_channel: channel,
        actor_account_id: nonempty(&session.identity.account.id),
        actor_member_id: nonempty(&session.member.id),
        on_behalf_of_member_id: None,
        root_command_id: command_id.to_owned(),
        command_id: command_id.to_owned(),
        parent_command_id: None,
        agent_execution_id: None,
        thread_id: None,
        turn_id: None,
        tool_call_id: None,
        artifact_hash: artifact_hash.to_owned(),
        depth: 0,
        durable_hops: 0,
        action_stack: Vec::new(),
        deadline_unix_ms: None,
        delegation,
    }
}

/// The module-facing view of a delegated session's service principal.
fn invocation_delegation(session: &TenantSession) -> Option<InvocationDelegation> {
    session
        .delegation
        .as_ref()
        .map(|delegation| InvocationDelegation {
            principal: delegation.principal.clone(),
            actor: delegation
                .actor
                .as_ref()
                .map(|actor| InvocationDelegationActor {
                    kind: actor.kind.clone(),
                    name: actor.name.clone(),
                    reference: actor.reference.clone(),
                }),
        })
}

fn initial_action_provenance(
    session: &TenantSession,
    inherited: Option<InvocationProvenance>,
    command_id: &str,
    artifact_hash: &str,
    agent_profile: bool,
) -> InvocationProvenance {
    let mut provenance = inherited.unwrap_or_else(|| {
        direct_provenance(session, InvocationChannel::Ui, command_id, artifact_hash)
    });
    // Durable Actions may resume after a module deployment. Keep their actor
    // and command ancestry, but expose the artifact actually executing now.
    provenance.artifact_hash = artifact_hash.to_owned();
    if agent_profile && provenance.agent_execution_id.is_none() {
        if provenance.on_behalf_of_member_id.is_none() {
            provenance.on_behalf_of_member_id = nonempty(&session.member.id);
        }
        provenance.agent_execution_id = Some(format!("agent_{}", uuid::Uuid::new_v4().simple()));
    }
    provenance
}

fn delegated_provenance(
    session: &TenantSession,
    parent: &InvocationProvenance,
    command_id: &str,
    artifact_hash: &str,
) -> InvocationProvenance {
    let root_command_id = if parent.root_command_id.trim().is_empty() {
        parent.command_id.clone()
    } else {
        parent.root_command_id.clone()
    };
    InvocationProvenance {
        channel: InvocationChannel::Agent,
        root_channel: parent.root_channel,
        // Actor identity is always replaced with the freshly admitted tenant
        // session. No field inherited from a client or model is authoritative.
        actor_account_id: nonempty(&session.identity.account.id),
        actor_member_id: nonempty(&session.member.id),
        on_behalf_of_member_id: nonempty(&session.member.id),
        root_command_id,
        command_id: command_id.to_owned(),
        parent_command_id: Some(parent.command_id.clone()),
        agent_execution_id: parent
            .agent_execution_id
            .clone()
            .or_else(|| Some(format!("agent_{}", uuid::Uuid::new_v4().simple()))),
        thread_id: parent.thread_id.clone(),
        turn_id: parent.turn_id.clone(),
        tool_call_id: parent.tool_call_id.clone(),
        artifact_hash: artifact_hash.to_owned(),
        depth: parent.depth.saturating_add(1),
        durable_hops: parent.durable_hops,
        action_stack: parent.action_stack.clone(),
        deadline_unix_ms: parent.deadline_unix_ms,
        // The re-admitted session is built from the account alone, so the
        // chain's delegation comes from the host-built parent provenance.
        delegation: parent.delegation.clone(),
    }
}

fn install_execution_deadline(
    runtime: &Runtime,
    provenance: &mut InvocationProvenance,
    action: bool,
) {
    if provenance.deadline_unix_ms.is_none() {
        let config = &runtime.inner.config.module_host;
        let budget = if action {
            config.action_execution_timeout
        } else {
            config.execution_timeout
        };
        provenance.deadline_unix_ms =
            Some(unix_millis(SystemTime::now()).saturating_add(budget.as_millis() as u64));
    }
}

fn invocation_channel_name(channel: InvocationChannel) -> &'static str {
    match channel {
        InvocationChannel::Ui => "ui",
        InvocationChannel::Agent => "agent",
        InvocationChannel::Api => "api",
        InvocationChannel::Scheduler => "scheduler",
        InvocationChannel::System => "system",
    }
}

fn require_interactive_target<'a>(
    module: &'a crate::modules::ProjectModule,
    parent: &InvocationProvenance,
    path: &str,
    artifact_hash: &str,
) -> Result<&'a crate::modules::FunctionDefinition, ExecutionError> {
    if parent.depth >= gonvex_module_runtime::MAX_INVOCATION_DEPTH {
        return Err(ExecutionError::InvocationDepth);
    }
    if artifact_hash != module.artifact_hash {
        return Err(ExecutionError::StaleCatalog {
            expected: artifact_hash.to_owned(),
            active: module.artifact_hash.clone(),
        });
    }
    let definition = module
        .functions
        .get(path)
        .ok_or_else(|| ExecutionError::FunctionMissing(path.to_owned()))?;
    if definition.internal || !definition.interactive || definition.classification != "interactive"
    {
        return Err(ExecutionError::NotInteractive(path.to_owned()));
    }
    if definition.kind == "action" && parent.action_stack.iter().any(|item| item == path) {
        return Err(ExecutionError::RecursiveAction(path.to_owned()));
    }
    Ok(definition)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use gonvex_store::{Account, Member, SessionIdentity, TenantRoute};
    use serde_json::json;

    use super::*;
    use crate::modules::{FunctionDefinition, ProjectModule};

    fn function(kind: &str, classification: &str, internal: bool) -> FunctionDefinition {
        FunctionDefinition {
            public: false,
            kind: kind.to_owned(),
            internal,
            delivery: "oneShot".to_owned(),
            action_profile: "standard".to_owned(),
            action_capabilities: json!({}),
            replica: None,
            dependencies: json!({}),
            live_query_plan: None,
            interactive: classification == "interactive",
            classification: classification.to_owned(),
            description: String::new(),
            tags: Vec::new(),
            confirmation: "none".to_owned(),
            args_schema: json!({"kind":"object","fields":{}}),
            result_schema: json!({"kind":"null"}),
            profile_slot: gonvex_profiler::function::NONE,
        }
    }

    #[test]
    fn anonymous_context_and_function_gates_preserve_member_sessions() {
        let member = session();
        let anonymous = TenantSession::anonymous(member.route.clone());
        for kind in ["query", "reducer", "action"] {
            let mut definition = function(kind, "system", false);
            assert!(require_public_access(&anonymous, &definition, false).is_err());
            assert!(require_public_access(&member, &definition, false).is_ok());
            definition.public = true;
            assert!(require_public_access(&anonymous, &definition, false).is_ok());
            definition.delivery = "live".into();
            assert!(require_public_access(&anonymous, &definition, false).is_err());
        }
        let internal = function("reducer", "internal", true);
        assert!(require_public_access(&anonymous, &internal, true).is_ok());
        assert!(require_public_access(&anonymous, &internal, false).is_err());
        let request = invocation(
            &anonymous,
            1,
            "public",
            "action",
            json!({}),
            None,
            direct_provenance(&anonymous, InvocationChannel::Ui, "command", "hash"),
        );
        assert!(request.context.account.is_none());
        assert!(request.context.member.is_none());
        assert_eq!(
            request.context.tenant.unwrap().id,
            anonymous.route.tenant_id
        );
        assert_eq!(request.context.permissions, json!({}));
        assert!(request.context.invocation.actor_account_id.is_none());
        assert!(request.context.invocation.actor_member_id.is_none());
    }

    fn module(functions: BTreeMap<String, FunctionDefinition>) -> ProjectModule {
        ProjectModule {
            client_contract: None,
            project_id: "project".to_owned(),
            generation: 1,
            artifact_hash: "active-hash".to_owned(),
            functions,
            manifest_functions: json!({}),
            replica_epochs: Default::default(),
            schema: json!({}),
            visibility: BTreeMap::new(),
            permission_grants: None,
            invitation_acceptance_reducer: String::new(),
            migrations: Vec::new(),
            crons: Vec::new(),
        }
    }

    fn provenance() -> InvocationProvenance {
        InvocationProvenance {
            artifact_hash: "active-hash".to_owned(),
            ..InvocationProvenance::default()
        }
    }

    fn session() -> TenantSession {
        TenantSession {
            identity: SessionIdentity {
                project_id: "project".to_owned(),
                account: Account {
                    id: "account".to_owned(),
                    email: "account@example.test".to_owned(),
                    email_verified: true,
                    name: "Account".to_owned(),
                    avatar_url: String::new(),
                    provider: "firebase".to_owned(),
                },
            },
            route: TenantRoute {
                project_id: "project".to_owned(),
                tenant_id: "tenant".to_owned(),
                database_url: "sqlite:///tmp/gonvex-tenant.db".to_owned(),
            },
            member: Member {
                id: "member".to_owned(),
                account_id: "account".to_owned(),
                status: "active".to_owned(),
                display_name: "Account".to_owned(),
                avatar_url: String::new(),
                role: "member".to_owned(),
                permissions: json!({}),
                membership_revision: 1,
            },
            admission_revision: 7,
            delegation: None,
            developer_session: None,
        }
    }

    fn delegated_session() -> TenantSession {
        TenantSession {
            delegation: Some(gonvex_store::SessionDelegation {
                principal: "gateway".to_owned(),
                actor: Some(gonvex_store::DelegationActor {
                    kind: "api_key".to_owned(),
                    name: "CI key".to_owned(),
                    reference: Some("key_1".to_owned()),
                }),
            }),
            ..session()
        }
    }

    #[test]
    fn delegated_sessions_start_on_the_api_channel_and_expose_the_delegation() {
        let expected = json!({
            "principal": "gateway",
            "actor": {"kind": "api_key", "name": "CI key", "reference": "key_1"},
        });
        let reducer = direct_provenance(
            &delegated_session(),
            InvocationChannel::Ui,
            "reducer-command",
            "active-hash",
        );
        assert_eq!(reducer.channel, InvocationChannel::Api);
        assert_eq!(reducer.root_channel, InvocationChannel::Api);
        assert_eq!(reducer.actor_account_id.as_deref(), Some("account"));
        assert_eq!(reducer.actor_member_id.as_deref(), Some("member"));
        let info = serde_json::to_value(reducer.public_info()).unwrap();
        assert_eq!(info["channel"], "api");
        assert_eq!(info["rootChannel"], "api");
        assert_eq!(info["delegation"], expected);

        // Actions (including agent-profile Actions) start the same way.
        let action = initial_action_provenance(
            &delegated_session(),
            None,
            "action-command",
            "active-hash",
            true,
        );
        assert_eq!(action.channel, InvocationChannel::Api);
        assert_eq!(action.root_channel, InvocationChannel::Api);
        assert_eq!(
            serde_json::to_value(action.public_info()).unwrap()["delegation"],
            expected
        );

        // Ordinary member sessions are unchanged and expose `null`.
        let ordinary = direct_provenance(
            &session(),
            InvocationChannel::Ui,
            "reducer-command",
            "active-hash",
        );
        assert_eq!(ordinary.channel, InvocationChannel::Ui);
        assert_eq!(ordinary.root_channel, InvocationChannel::Ui);
        assert_eq!(
            serde_json::to_value(ordinary.public_info()).unwrap()["delegation"],
            json!(null)
        );

        // Only the interactive default is relabeled; host-owned channels keep
        // their meaning.
        let system = direct_provenance(
            &delegated_session(),
            InvocationChannel::System,
            "outbox-command",
            "",
        );
        assert_eq!(system.channel, InvocationChannel::System);
    }

    #[test]
    fn nested_invocations_keep_the_api_root_and_the_delegation() {
        let parent = initial_action_provenance(
            &delegated_session(),
            None,
            "action-command",
            "active-hash",
            true,
        );
        // `invoke_interactive_function` re-admits the Member from the account
        // alone, so the fresh session never carries the delegation itself.
        let child = delegated_provenance(&session(), &parent, "child-command", "active-hash");
        assert_eq!(child.channel, InvocationChannel::Agent);
        assert_eq!(child.root_channel, InvocationChannel::Api);
        assert_eq!(child.delegation, parent.delegation);
        assert_eq!(child.parent_command_id.as_deref(), Some("action-command"));
        let info = serde_json::to_value(child.public_info()).unwrap();
        assert_eq!(info["channel"], "agent");
        assert_eq!(info["rootChannel"], "api");
        assert_eq!(info["delegation"]["principal"], "gateway");
        assert_eq!(info["delegation"]["actor"]["reference"], "key_1");

        let grandchild =
            delegated_provenance(&session(), &child, "grandchild-command", "active-hash");
        assert_eq!(grandchild.root_channel, InvocationChannel::Api);
        assert_eq!(grandchild.delegation, parent.delegation);

        let ordinary_parent =
            initial_action_provenance(&session(), None, "action-command", "active-hash", true);
        let ordinary_child =
            delegated_provenance(&session(), &ordinary_parent, "child-command", "active-hash");
        assert_eq!(ordinary_child.root_channel, InvocationChannel::Ui);
        assert_eq!(ordinary_child.delegation, None);
    }

    #[test]
    fn compatible_client_contract_survives_artifact_rebuilds() {
        let mut module = module(BTreeMap::new());
        module.client_contract = Some(3);
        assert!(module.accepts_client_artifact("older-build", Some(3)));
        assert!(!module.accepts_client_artifact("older-build", Some(2)));
        assert!(!module.accepts_client_artifact("older-build", None));
        module.client_contract = None;
        assert!(!module.accepts_client_artifact("older-build", Some(3)));
        assert!(module.accepts_client_artifact("active-hash", None));
    }

    #[test]
    fn action_revision_tracker_keeps_the_highest_nested_reducer_revision() {
        let tracker = CommittedRevisionTracker::default();
        assert_eq!(tracker.maximum(), None);
        tracker.observe(Some(17));
        // Nested reducers observe through clones that share one maximum.
        let nested = tracker.clone();
        nested.observe(Some(9));
        nested.observe(None);
        nested.observe(Some(23));
        assert_eq!(nested.maximum(), Some(23));
        assert_eq!(tracker.maximum(), Some(23));
    }

    #[test]
    fn resumed_action_uses_executing_artifact_and_preserves_ancestry() {
        let parent =
            initial_action_provenance(&session(), None, "original-command", "old-hash", true);
        let resumed = initial_action_provenance(
            &session(),
            Some(parent.clone()),
            "delivery-command",
            "current-hash",
            true,
        );
        assert_eq!(resumed.artifact_hash, "current-hash");
        assert_eq!(resumed.root_command_id, parent.root_command_id);
        assert_eq!(resumed.command_id, parent.command_id);
        assert_eq!(resumed.actor_account_id, parent.actor_account_id);
        assert_eq!(resumed.actor_member_id, parent.actor_member_id);
        assert_eq!(resumed.agent_execution_id, parent.agent_execution_id);
    }

    #[test]
    fn agent_profile_action_preserves_ui_root_until_host_delegation() {
        let direct =
            initial_action_provenance(&session(), None, "action-command", "active-hash", true);
        assert_eq!(direct.channel, InvocationChannel::Ui);
        assert_eq!(direct.root_channel, InvocationChannel::Ui);
        assert_eq!(direct.actor_account_id.as_deref(), Some("account"));
        assert_eq!(direct.actor_member_id.as_deref(), Some("member"));
        assert_eq!(direct.on_behalf_of_member_id.as_deref(), Some("member"));
        assert!(direct
            .agent_execution_id
            .as_deref()
            .is_some_and(|id| id.starts_with("agent_")));

        let mut untrusted_parent = direct;
        untrusted_parent.actor_account_id = Some("forged-account".to_owned());
        untrusted_parent.actor_member_id = Some("forged-member".to_owned());
        untrusted_parent.channel = InvocationChannel::System;
        let child = delegated_provenance(
            &session(),
            &untrusted_parent,
            "child-command",
            "active-hash",
        );
        assert_eq!(child.channel, InvocationChannel::Agent);
        assert_eq!(child.root_channel, InvocationChannel::Ui);
        assert_eq!(child.actor_account_id.as_deref(), Some("account"));
        assert_eq!(child.actor_member_id.as_deref(), Some("member"));
        assert_eq!(child.on_behalf_of_member_id.as_deref(), Some("member"));
        assert_eq!(child.parent_command_id.as_deref(), Some("action-command"));
    }

    #[test]
    fn delegated_invocation_rejects_stale_internal_and_system_targets() {
        let module = module(BTreeMap::from([
            (
                "tasks.start".to_owned(),
                function("reducer", "interactive", false),
            ),
            (
                "tasks.secret".to_owned(),
                function("query", "internal", true),
            ),
            (
                "tasks.callback".to_owned(),
                function("action", "system", false),
            ),
            (
                "advancedVoice.getCheckpointCapability".to_owned(),
                function("query", "system", false),
            ),
            (
                "advancedVoice.clearCheckpointCapability".to_owned(),
                function("reducer", "system", false),
            ),
        ]));
        assert!(matches!(
            require_interactive_target(&module, &provenance(), "tasks.start", "stale-hash"),
            Err(ExecutionError::StaleCatalog { .. })
        ));
        assert!(matches!(
            require_interactive_target(&module, &provenance(), "tasks.secret", "active-hash"),
            Err(ExecutionError::NotInteractive(path)) if path == "tasks.secret"
        ));
        assert!(matches!(
            require_interactive_target(&module, &provenance(), "tasks.callback", "active-hash"),
            Err(ExecutionError::NotInteractive(path)) if path == "tasks.callback"
        ));
        for (path, kind) in [
            ("advancedVoice.getCheckpointCapability", "query"),
            ("advancedVoice.clearCheckpointCapability", "reducer"),
        ] {
            assert!(
                require_function(&module, path, kind, false).is_ok(),
                "normal UI invocation must remain available for {path}"
            );
            assert!(matches!(
                require_interactive_target(&module, &provenance(), path, "active-hash"),
                Err(ExecutionError::NotInteractive(rejected)) if rejected == path
            ));
        }
    }

    #[test]
    fn delegated_actions_have_bounded_depth_and_recursive_loop_detection() {
        let module = module(BTreeMap::from([(
            "agent.continue".to_owned(),
            function("action", "interactive", false),
        )]));
        let mut recursive = provenance();
        recursive.action_stack.push("agent.continue".to_owned());
        assert!(matches!(
            require_interactive_target(&module, &recursive, "agent.continue", "active-hash"),
            Err(ExecutionError::RecursiveAction(path)) if path == "agent.continue"
        ));
        let mut deep = provenance();
        deep.depth = 8;
        assert!(matches!(
            require_interactive_target(&module, &deep, "agent.continue", "active-hash"),
            Err(ExecutionError::InvocationDepth)
        ));
    }
}
