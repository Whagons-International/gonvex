//! Capability-scoped Action host operations.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use gonvex_module_host::protocol::HostCallFrame;
use gonvex_module_runtime::{is_public_ip, AllowedNetworkOrigins};
use gonvex_store::TenantSession;
use reqwest::dns::{Addrs, Name, Resolve, Resolving};
use reqwest::redirect::{Attempt, Policy};
use serde::Deserialize;
use serde_json::Value;
use url::Url;
use uuid::Uuid;

use crate::execution::{CommittedRevisionTracker, ExecutionAccess, NestedExecutionAccess};
use crate::module_host::HostCallHandler;
use crate::modules::FunctionDefinition;
use crate::modules::ModuleCallLease;
use crate::Runtime;

const MAX_FETCH_RESPONSE_BYTES: usize = 8 << 20;

/// Event-stream fetch bodies an Action is still reading with `fetchRead`.
/// They belong to one invocation and are dropped with it, which closes any
/// connection the module left open.
#[derive(Clone, Default)]
struct OpenFetchBodies(Arc<Mutex<OpenFetchState>>);

#[derive(Default)]
struct OpenFetchState {
    next: u64,
    bodies: HashMap<u64, Arc<tokio::sync::Mutex<OpenFetchBody>>>,
}

struct OpenFetchBody {
    response: reqwest::Response,
    /// Bytes of a UTF-8 character split across network chunks.
    pending: Vec<u8>,
    received: usize,
    timeout: Option<Duration>,
}

impl OpenFetchBodies {
    fn open(&self, response: reqwest::Response, timeout: Option<Duration>) -> u64 {
        let mut state = self.0.lock().expect("fetch body registry poisoned");
        state.next += 1;
        let id = state.next;
        state.bodies.insert(
            id,
            Arc::new(tokio::sync::Mutex::new(OpenFetchBody {
                response,
                pending: Vec::new(),
                received: 0,
                timeout,
            })),
        );
        id
    }

    fn get(&self, id: u64) -> Option<Arc<tokio::sync::Mutex<OpenFetchBody>>> {
        self.0
            .lock()
            .expect("fetch body registry poisoned")
            .bodies
            .get(&id)
            .cloned()
    }

    fn close(&self, id: u64) {
        self.0
            .lock()
            .expect("fetch body registry poisoned")
            .bodies
            .remove(&id);
    }

    /// The next chunk of complete UTF-8 text, or `done` once the body ended.
    /// Never returns an empty, unfinished chunk.
    async fn read(self, id: u64) -> Result<Value, String> {
        let Some(body) = self.get(id) else {
            return Ok(serde_json::json!({ "done": true }));
        };
        let mut body = body.lock().await;
        loop {
            let timeout = body.timeout;
            let next = body.response.chunk().await;
            let next = match next {
                Ok(next) => next,
                Err(error) => {
                    self.close(id);
                    return Err(fetch_error(error, "response body", timeout));
                }
            };
            let Some(bytes) = next else {
                let rest = String::from_utf8_lossy(&body.pending).into_owned();
                drop(body);
                self.close(id);
                return Ok(if rest.is_empty() {
                    serde_json::json!({ "done": true })
                } else {
                    serde_json::json!({ "chunk": rest, "done": false })
                });
            };
            body.received += bytes.len();
            if body.received > MAX_FETCH_RESPONSE_BYTES {
                drop(body);
                self.close(id);
                return Err(format!(
                    "fetch response exceeds the {MAX_FETCH_RESPONSE_BYTES} byte limit"
                ));
            }
            body.pending.extend_from_slice(&bytes);
            let end = complete_utf8_len(&body.pending);
            if end == 0 {
                continue;
            }
            let chunk = String::from_utf8_lossy(&body.pending[..end]).into_owned();
            body.pending.drain(..end);
            return Ok(serde_json::json!({ "chunk": chunk, "done": false }));
        }
    }
}

/// Length of the prefix ending on a complete UTF-8 sequence.
fn complete_utf8_len(bytes: &[u8]) -> usize {
    for back in 1..=bytes.len().min(3) {
        let byte = bytes[bytes.len() - back];
        if byte & 0xc0 == 0x80 {
            continue;
        }
        let needed = if byte >= 0xf0 {
            4
        } else if byte >= 0xe0 {
            3
        } else if byte >= 0xc0 {
            2
        } else {
            1
        };
        return if needed > back {
            bytes.len() - back
        } else {
            bytes.len()
        };
    }
    bytes.len()
}

fn is_event_stream(headers: &BTreeMap<String, String>) -> bool {
    headers.get("content-type").is_some_and(|value| {
        value
            .trim()
            .to_ascii_lowercase()
            .starts_with("text/event-stream")
    })
}

fn action_fetch_timeout(
    deadline_unix_ms: Option<u64>,
    now_unix_ms: u64,
) -> Result<Option<Duration>, String> {
    // Long-running Actions already have a host-enforced deadline. A second,
    // shorter total-body timeout aborts valid slow responses before that deadline.
    match deadline_unix_ms {
        Some(deadline) if deadline > now_unix_ms => {
            Ok(Some(Duration::from_millis(deadline - now_unix_ms)))
        }
        Some(_) => Err("fetch cannot start after the Action execution deadline".to_owned()),
        None => Ok(None),
    }
}

fn fetch_error(error: reqwest::Error, phase: &str, timeout: Option<Duration>) -> String {
    if error.is_timeout() {
        format!(
            "fetch {phase} timed out within the {} ms Action request budget",
            timeout.unwrap_or(Duration::from_secs(30)).as_millis()
        )
    } else {
        // Do not leak URL query parameters into application errors.
        format!("fetch {phase} failed: {}", error.without_url())
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ToolBinding {
    kind: String,
    function: String,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ActionCapabilities {
    #[serde(default)]
    network_origins: Vec<String>,
    #[serde(default)]
    tools: BTreeMap<String, ToolBinding>,
    #[serde(default)]
    scheduler: bool,
    #[serde(default)]
    storage: bool,
    #[serde(default)]
    sandbox: Option<Value>,
    #[serde(default)]
    secrets: Vec<String>,
    #[serde(default)]
    functions: bool,
}

pub struct ActionHostCalls {
    runtime: Runtime,
    session: TenantSession,
    capabilities: ActionCapabilities,
    provenance: gonvex_module_runtime::InvocationProvenance,
    module: ModuleCallLease,
    committed_revisions: CommittedRevisionTracker,
    fetch_bodies: OpenFetchBodies,
}

impl ActionHostCalls {
    pub(crate) fn new(
        runtime: Runtime,
        session: TenantSession,
        definition: &FunctionDefinition,
        provenance: gonvex_module_runtime::InvocationProvenance,
        module: ModuleCallLease,
        committed_revisions: CommittedRevisionTracker,
    ) -> Result<Self, String> {
        let mut capabilities = if definition.action_capabilities.is_null() {
            ActionCapabilities::default()
        } else {
            serde_json::from_value(definition.action_capabilities.clone())
                .map_err(|error| format!("invalid Action capability declaration: {error}"))?
        };
        if capabilities.functions && definition.action_profile != "agent" {
            return Err(
                "interactive function invocation requires an agent Action profile".to_owned(),
            );
        }
        if session.is_anonymous() {
            capabilities.scheduler = false;
        }
        Ok(Self {
            runtime,
            session,
            capabilities,
            provenance,
            module,
            committed_revisions,
            fetch_bodies: OpenFetchBodies::default(),
        })
    }

    pub fn network(&self) -> bool {
        !self.capabilities.network_origins.is_empty()
    }

    pub fn tools(&self) -> Vec<String> {
        self.capabilities.tools.keys().cloned().collect()
    }

    pub fn scheduler(&self) -> bool {
        self.capabilities.scheduler
    }

    pub fn storage(&self) -> bool {
        self.capabilities.storage
    }

    pub fn sandbox(&self) -> bool {
        self.capabilities.sandbox.is_some()
    }

    pub fn secrets(&self) -> &[String] {
        &self.capabilities.secrets
    }

    pub fn functions(&self) -> bool {
        self.capabilities.functions
    }

    async fn invoke_function(
        &self,
        path: &str,
        args: Value,
        artifact_hash: &str,
    ) -> Result<Value, String> {
        self.runtime
            .invoke_interactive_function(
                &self.session,
                &self.provenance,
                path,
                args,
                artifact_hash,
                NestedExecutionAccess {
                    module: self.module.clone(),
                    committed_revisions: self.committed_revisions.clone(),
                },
            )
            .await
            .map_err(|error| error.to_string())
    }

    async fn invoke_tool(&self, name: &str, args: Value) -> Result<Value, String> {
        if self.provenance.depth >= gonvex_module_runtime::MAX_INVOCATION_DEPTH {
            return Err("nested function invocation exceeded the maximum depth".to_owned());
        }
        let binding = self
            .capabilities
            .tools
            .get(name)
            .ok_or_else(|| format!("Action tool {name:?} is not declared"))?;
        let command_id = format!("agent-tool-{}", Uuid::new_v4());
        let mut provenance = self.provenance.clone();
        provenance.parent_command_id = Some(provenance.command_id.clone());
        provenance.command_id = command_id.clone();
        provenance.channel = gonvex_module_runtime::InvocationChannel::Agent;
        provenance.depth = provenance.depth.saturating_add(1);
        provenance.on_behalf_of_member_id =
            (!self.session.is_anonymous()).then(|| self.session.member.id.clone());
        match binding.kind.as_str() {
            "query" => self
                .runtime
                .execute_tenant_query_with_access(
                    &self.session,
                    &binding.function,
                    args,
                    ExecutionAccess {
                        allow_internal: true,
                        expected_artifact_hash: None,
                        client_contract: None,
                        receipt_path: None,
                        intent_entropy: None,
                        provenance: Some(provenance),
                        module: Some(self.module.clone()),
                        committed_revisions: Some(self.committed_revisions.clone()),
                        action_permit: None,
                        client_connection: None,
                    },
                )
                .await
                .map_err(|error| error.to_string()),
            "reducer" | "internalReducer" => self
                .runtime
                .execute_tenant_reducer_with_access(
                    &self.session,
                    &command_id,
                    None,
                    &binding.function,
                    args,
                    ExecutionAccess {
                        allow_internal: binding.kind == "internalReducer",
                        expected_artifact_hash: None,
                        client_contract: None,
                        receipt_path: None,
                        intent_entropy: None,
                        provenance: Some(provenance),
                        module: Some(self.module.clone()),
                        committed_revisions: Some(self.committed_revisions.clone()),
                        action_permit: None,
                        client_connection: None,
                    },
                )
                .await
                .map(|result| result.value)
                .map_err(|error| error.to_string()),
            kind => Err(format!(
                "Action tool {name:?} has unsupported kind {kind:?}"
            )),
        }
    }

    async fn fetch(
        request: Value,
        network_origins: Vec<String>,
        deadline_unix_ms: Option<u64>,
        bodies: OpenFetchBodies,
    ) -> Result<Value, String> {
        #[derive(Deserialize)]
        struct FetchRequest {
            url: String,
            #[serde(default)]
            method: String,
            #[serde(default)]
            headers: BTreeMap<String, String>,
            #[serde(default)]
            body: Option<String>,
        }
        let request: FetchRequest = serde_json::from_value(request)
            .map_err(|error| format!("invalid fetch request: {error}"))?;
        let parsed = Url::parse(request.url.trim())
            .map_err(|_| "fetch only supports absolute http and https URLs".to_owned())?;
        if !matches!(parsed.scheme(), "http" | "https") || parsed.host_str().is_none() {
            return Err("fetch only supports absolute http and https URLs".to_owned());
        }
        let allowed = AllowedNetworkOrigins::from_declared(&network_origins);
        let requested_origin = origin(&parsed)?;
        if !allowed.permits_url(&parsed) {
            return Err(format!(
                "fetch origin {requested_origin:?} is not declared for this Action"
            ));
        }
        let redirect_allowed = allowed.clone();
        let now_unix_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        let timeout = action_fetch_timeout(deadline_unix_ms, now_unix_ms)?;
        let mut builder = reqwest::Client::builder().connect_timeout(Duration::from_secs(30));
        if allowed.allows_any_https() {
            builder = builder.dns_resolver(Arc::new(WildcardPublicDnsResolver {
                exact_hosts: allowed.exact_hosts().clone(),
            }));
        }
        if let Some(timeout) = timeout {
            builder = builder.timeout(timeout);
        }
        let client = builder
            .redirect(Policy::custom(move |attempt: Attempt<'_>| {
                if redirect_allowed.permits_url(attempt.url()) {
                    attempt.follow()
                } else {
                    attempt.error("redirect origin is not declared for this Action")
                }
            }))
            .build()
            .map_err(|error| error.to_string())?;
        let method = if request.method.trim().is_empty() {
            reqwest::Method::GET
        } else {
            reqwest::Method::from_bytes(request.method.trim().as_bytes())
                .map_err(|error| format!("invalid fetch method: {error}"))?
        };
        let mut outbound = client.request(method, parsed.clone());
        for (name, value) in request.headers {
            outbound = outbound.header(name, value);
        }
        if let Some(body) = request.body {
            outbound = outbound.body(body);
        }
        let response = outbound
            .send()
            .await
            .map_err(|error| fetch_error(error, "request", timeout))?;
        if response.content_length().unwrap_or_default() > MAX_FETCH_RESPONSE_BYTES as u64 {
            return Err(format!(
                "fetch response exceeds the {MAX_FETCH_RESPONSE_BYTES} byte limit"
            ));
        }
        let status = response.status();
        let response_url = response.url().to_string();
        let headers = response
            .headers()
            .iter()
            .filter_map(|(name, value)| {
                value
                    .to_str()
                    .ok()
                    .map(|value| (name.as_str().to_ascii_lowercase(), value.to_owned()))
            })
            .collect::<BTreeMap<_, _>>();
        if is_event_stream(&headers) {
            // Events are delivered as they arrive through `fetchRead`.
            let stream = bodies.open(response, timeout);
            return Ok(serde_json::json!({
                "status": status.as_u16(),
                "statusText": status.canonical_reason().unwrap_or_default(),
                "url": response_url,
                "headers": headers,
                "stream": stream,
            }));
        }
        let bytes = response
            .bytes()
            .await
            .map_err(|error| fetch_error(error, "response body", timeout))?;
        if bytes.len() > MAX_FETCH_RESPONSE_BYTES {
            return Err(format!(
                "fetch response exceeds the {MAX_FETCH_RESPONSE_BYTES} byte limit"
            ));
        }
        Ok(serde_json::json!({
            "status": status.as_u16(),
            "statusText": status.canonical_reason().unwrap_or_default(),
            "url": response_url,
            "headers": headers,
            "body": String::from_utf8_lossy(&bytes),
        }))
    }
}

#[async_trait]
impl HostCallHandler for ActionHostCalls {
    fn concurrent(
        &self,
        call: &HostCallFrame,
    ) -> Option<futures_util::future::BoxFuture<'static, Result<Value, String>>> {
        match call {
            HostCallFrame::Fetch { request } if self.network() => Some(Box::pin(Self::fetch(
                request.clone(),
                self.capabilities.network_origins.clone(),
                self.provenance.deadline_unix_ms,
                self.fetch_bodies.clone(),
            ))),
            // A body read waits on the network, so it must not block serial calls.
            HostCallFrame::FetchRead { stream } if self.network() => {
                Some(Box::pin(self.fetch_bodies.clone().read(*stream)))
            }
            HostCallFrame::FetchCancel { stream } if self.network() => {
                let bodies = self.fetch_bodies.clone();
                let stream = *stream;
                Some(Box::pin(async move {
                    bodies.close(stream);
                    Ok(Value::Null)
                }))
            }
            _ => None,
        }
    }

    async fn handle(&mut self, call: HostCallFrame) -> Result<Value, String> {
        match call {
            HostCallFrame::ToolInvoke { tool, args } => self.invoke_tool(&tool, args).await,
            HostCallFrame::FunctionInvoke { .. } if !self.capabilities.functions => {
                Err("interactive function invocation is not declared for this Action".to_owned())
            }
            HostCallFrame::FunctionInvoke {
                path,
                args,
                artifact_hash,
            } => self.invoke_function(&path, args, &artifact_hash).await,
            HostCallFrame::Fetch { request } if self.network() => {
                Self::fetch(
                    request,
                    self.capabilities.network_origins.clone(),
                    self.provenance.deadline_unix_ms,
                    self.fetch_bodies.clone(),
                )
                .await
            }
            HostCallFrame::FetchRead { stream } if self.network() => {
                self.fetch_bodies.clone().read(stream).await
            }
            HostCallFrame::FetchCancel { stream } if self.network() => {
                self.fetch_bodies.close(stream);
                Ok(Value::Null)
            }
            HostCallFrame::Fetch { .. }
            | HostCallFrame::FetchRead { .. }
            | HostCallFrame::FetchCancel { .. } => {
                Err("network access is not declared for this Action".to_owned())
            }
            HostCallFrame::ScheduleAfter { .. } | HostCallFrame::ScheduleAt { .. }
                if !self.capabilities.scheduler =>
            {
                Err("scheduler access is not declared for this Action".to_owned())
            }
            HostCallFrame::ScheduleAfter {
                delay_ms,
                function,
                args,
            } => {
                let run_at = chrono::Utc::now()
                    + chrono::Duration::milliseconds(i64::try_from(delay_ms).unwrap_or(i64::MAX));
                self.runtime
                    .enqueue_scheduled(
                        &self.session,
                        &function,
                        args,
                        run_at,
                        &self.provenance,
                        false,
                    )
                    .await
            }
            HostCallFrame::ScheduleAt {
                at_unix_ms,
                function,
                args,
                coalesce,
            } => {
                let at = i64::try_from(at_unix_ms)
                    .ok()
                    .and_then(chrono::DateTime::from_timestamp_millis)
                    .ok_or_else(|| {
                        "scheduler atUnixMs is outside the supported range".to_owned()
                    })?;
                self.runtime
                    .enqueue_scheduled(
                        &self.session,
                        &function,
                        args,
                        at,
                        &self.provenance,
                        coalesce,
                    )
                    .await
            }
            HostCallFrame::Storage { .. } if !self.capabilities.storage => {
                Err("storage access is not declared for this Action".to_owned())
            }
            HostCallFrame::Storage { operation, payload } => {
                let runtime = self.runtime.clone();
                let session = self.session.clone();
                let storage = runtime.inner.storage.clone();
                storage.call(runtime, session, operation, payload).await
            }
            HostCallFrame::Sandbox { .. } if self.capabilities.sandbox.is_none() => {
                Err("sandbox access is not declared for this Action".to_owned())
            }
            HostCallFrame::Sandbox { operation, .. }
                if operation == "importFile" && !self.capabilities.storage =>
            {
                Err("sandbox importFile also requires the storage capability".to_owned())
            }
            HostCallFrame::Sandbox { operation, payload } => {
                self.runtime
                    .clone()
                    .sandbox_call(
                        self.session.clone(),
                        operation,
                        payload,
                        self.capabilities
                            .sandbox
                            .as_ref()
                            .and_then(|value| value.get("duckdb"))
                            .and_then(Value::as_bool)
                            .unwrap_or(false),
                    )
                    .await
            }
            _ => {
                Err("this Action capability is not implemented in the Rust runtime yet".to_owned())
            }
        }
    }
}

fn origin(url: &Url) -> Result<String, String> {
    let host = url.host_str().ok_or_else(|| "URL has no host".to_owned())?;
    let port = url
        .port()
        .map(|port| format!(":{port}"))
        .unwrap_or_default();
    Ok(format!("{}://{host}{port}", url.scheme()))
}

struct WildcardPublicDnsResolver {
    exact_hosts: BTreeSet<String>,
}

fn filter_wildcard_resolved_addrs(addrs: Vec<SocketAddr>) -> Result<Vec<SocketAddr>, &'static str> {
    if addrs.is_empty() {
        return Err("wildcard https host resolved to no addresses");
    }
    if !addrs.iter().all(|addr| is_public_ip(addr.ip())) {
        return Err("wildcard https host resolved to a non-public IP address");
    }
    Ok(addrs)
}

impl Resolve for WildcardPublicDnsResolver {
    fn resolve(&self, name: Name) -> Resolving {
        let host = name.as_str().to_owned();
        let exact_declared = self.exact_hosts.contains(&host.to_ascii_lowercase());
        Box::pin(async move {
            let addrs: Vec<SocketAddr> = tokio::net::lookup_host((host.as_str(), 0))
                .await
                .map_err(|error| -> Box<dyn std::error::Error + Send + Sync> { Box::new(error) })?
                .collect();
            if exact_declared {
                return Ok(Box::new(addrs.into_iter()) as Addrs);
            }
            let public_addrs = filter_wildcard_resolved_addrs(addrs).map_err(
                |message| -> Box<dyn std::error::Error + Send + Sync> {
                    Box::new(std::io::Error::new(
                        std::io::ErrorKind::PermissionDenied,
                        message,
                    ))
                },
            )?;
            Ok(Box::new(public_addrs.into_iter()) as Addrs)
        })
    }
}

#[cfg(test)]
mod fetch_tests {
    use super::*;

    /// Consumes the HTTP request head so the test server replies only after
    /// the client has finished sending it.
    async fn read_request_head(socket: &mut tokio::net::TcpStream) {
        use tokio::io::AsyncReadExt;
        let mut request = Vec::new();
        let mut chunk = [0; 1024];
        while !request.windows(4).any(|window| window == b"\r\n\r\n") {
            let read = socket.read(&mut chunk).await.unwrap();
            assert!(read > 0, "client closed before sending the request head");
            request.extend_from_slice(&chunk[..read]);
        }
    }

    #[tokio::test]
    async fn a_body_timeout_is_reported_as_a_timeout_not_a_decode_failure() {
        use tokio::io::AsyncWriteExt;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            read_request_head(&mut socket).await;
            socket
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n")
                .await
                .unwrap();
            tokio::time::sleep(Duration::from_secs(2)).await;
            let _ = socket.write_all(b"ok").await;
        });
        let timeout = Duration::from_millis(200);
        let response = reqwest::Client::builder()
            .timeout(timeout)
            .build()
            .unwrap()
            .get(format!("http://{address}/?secret=hidden"))
            .send()
            .await
            .unwrap();
        let error = response.bytes().await.unwrap_err();
        assert_eq!(error.to_string(), "error decoding response body");
        assert!(error.is_timeout());
        let diagnostic = fetch_error(error, "response body", Some(timeout));
        assert!(diagnostic.contains("response body timed out"));
        assert!(!diagnostic.contains("secret"));
        server.abort();
    }

    #[tokio::test]
    async fn response_body_can_arrive_after_thirty_seconds_within_the_action_deadline() {
        use tokio::io::AsyncWriteExt;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            read_request_head(&mut socket).await;
            socket
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n")
                .await
                .unwrap();
            tokio::time::sleep(Duration::from_secs(31)).await;
            socket.write_all(b"ok").await.unwrap();
        });
        let timeout = action_fetch_timeout(Some(40_000), 0).unwrap().unwrap();
        let response = reqwest::Client::builder()
            .timeout(timeout)
            .build()
            .unwrap()
            .get(format!("http://{address}/"))
            .send()
            .await
            .unwrap();
        assert_eq!(response.bytes().await.unwrap().as_ref(), b"ok");
        server.await.unwrap();
    }

    async fn serve_once(
        head: &'static str,
        parts: Vec<&'static [u8]>,
        gate: Arc<tokio::sync::Notify>,
    ) -> (String, tokio::task::JoinHandle<()>) {
        use tokio::io::AsyncWriteExt;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            read_request_head(&mut socket).await;
            socket.write_all(head.as_bytes()).await.unwrap();
            for (index, part) in parts.into_iter().enumerate() {
                if index > 0 {
                    // Later parts wait until the reader has seen the earlier ones.
                    gate.notified().await;
                }
                socket.write_all(part).await.unwrap();
                socket.flush().await.unwrap();
            }
        });
        (format!("http://{address}"), server)
    }

    #[tokio::test]
    async fn event_stream_bodies_are_read_while_the_server_is_still_writing() {
        let gate = Arc::new(tokio::sync::Notify::new());
        // "é" is split across the two writes.
        let (origin, server) = serve_once(
            "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\nconnection: close\r\n\r\n",
            vec![b"data: caf\xc3", b"\xa9\n\ndata: [DONE]\n\n"],
            gate.clone(),
        )
        .await;
        let bodies = OpenFetchBodies::default();
        let head = ActionHostCalls::fetch(
            serde_json::json!({ "url": format!("{origin}/stream"), "method": "POST", "body": "{}" }),
            vec![origin.clone()],
            None,
            bodies.clone(),
        )
        .await
        .unwrap();
        assert_eq!(head["status"], 200);
        assert!(head.get("body").is_none());
        let stream = head["stream"].as_u64().unwrap();

        // The first chunk arrives before the server writes the rest, and holds
        // back the incomplete character.
        let first = bodies.clone().read(stream).await.unwrap();
        assert_eq!(
            first,
            serde_json::json!({ "chunk": "data: caf", "done": false })
        );
        gate.notify_one();
        let mut text = first["chunk"].as_str().unwrap().to_owned();
        loop {
            let next = bodies.clone().read(stream).await.unwrap();
            if next["done"] == true {
                break;
            }
            text.push_str(next["chunk"].as_str().unwrap());
        }
        assert_eq!(text, "data: café\n\ndata: [DONE]\n\n");
        assert!(bodies.get(stream).is_none(), "a finished body is released");
        server.await.unwrap();
    }

    #[tokio::test]
    async fn ordinary_responses_stay_buffered_in_one_host_call() {
        let (origin, server) = serve_once(
            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 11\r\n\r\n",
            vec![b"{\"ok\":true}"],
            Arc::new(tokio::sync::Notify::new()),
        )
        .await;
        let bodies = OpenFetchBodies::default();
        let response = ActionHostCalls::fetch(
            serde_json::json!({ "url": format!("{origin}/json") }),
            vec![origin.clone()],
            None,
            bodies.clone(),
        )
        .await
        .unwrap();
        assert_eq!(response["body"], "{\"ok\":true}");
        assert!(response.get("stream").is_none());
        server.await.unwrap();
    }

    #[tokio::test]
    async fn a_cancelled_or_unknown_body_reads_as_finished() {
        let bodies = OpenFetchBodies::default();
        bodies.close(7);
        assert_eq!(
            bodies.read(7).await.unwrap(),
            serde_json::json!({ "done": true })
        );
    }

    #[test]
    fn chunks_end_on_complete_utf8_characters() {
        assert_eq!(complete_utf8_len(b"abc"), 3);
        assert_eq!(complete_utf8_len("café".as_bytes()), 5);
        assert_eq!(complete_utf8_len(&"café".as_bytes()[..4]), 3);
        assert_eq!(complete_utf8_len(&"😀".as_bytes()[..3]), 0);
        assert_eq!(complete_utf8_len("😀".as_bytes()), 4);
    }

    #[test]
    fn slow_responses_can_use_the_remaining_action_budget() {
        assert_eq!(action_fetch_timeout(None, 1_000).unwrap(), None);
        assert_eq!(
            action_fetch_timeout(Some(121_000), 1_000).unwrap(),
            Some(Duration::from_secs(120))
        );
    }

    #[test]
    fn requests_cannot_outlive_the_action_deadline() {
        assert_eq!(
            action_fetch_timeout(Some(1_025), 1_000).unwrap(),
            Some(Duration::from_millis(25))
        );
        assert!(action_fetch_timeout(Some(1_000), 1_000).is_err());
        assert!(action_fetch_timeout(Some(999), 1_000).is_err());
    }

    #[tokio::test]
    async fn wildcard_https_fetch_rejects_http_private_and_malformed_urls() {
        let bodies = OpenFetchBodies::default();
        for url in [
            "http://example.com/article",
            "https://127.0.0.1/admin",
            "https://localhost/admin",
            "https://169.254.169.254/latest/meta-data/",
            "https://[::1]/admin",
            "https://10.0.0.1/internal",
            "https://user:pass@example.com/path",
            "https://*",
        ] {
            let err = ActionHostCalls::fetch(
                serde_json::json!({ "url": url }),
                vec!["https://*".to_owned()],
                None,
                bodies.clone(),
            )
            .await
            .expect_err(&format!("expected {url} to be rejected"));
            assert!(
                err.contains("is not declared for this Action"),
                "unexpected error for {url}: {err}"
            );
        }

        for malformed in ["", "not-a-url", "/relative/path", "file:///etc/passwd"] {
            let err = ActionHostCalls::fetch(
                serde_json::json!({ "url": malformed }),
                vec!["https://*".to_owned()],
                None,
                bodies.clone(),
            )
            .await
            .expect_err(&format!("expected {malformed} to be rejected"));
            assert!(
                err.contains("fetch only supports absolute http and https URLs"),
                "unexpected error for {malformed}: {err}"
            );
        }
    }

    #[tokio::test]
    async fn wildcard_https_blocks_http_downgrade_and_private_redirects() {
        for (location, label) in [
            ("http://example.com/downgrade", "http downgrade"),
            (
                "https://169.254.169.254/latest/meta-data/",
                "metadata private IP",
            ),
            ("https://localhost/internal", "localhost"),
        ] {
            let head: &'static str = Box::leak(
                format!("HTTP/1.1 302 Found\r\nLocation: {location}\r\nContent-Length: 0\r\n\r\n")
                    .into_boxed_str(),
            );
            let (origin, server) =
                serve_once(head, vec![], Arc::new(tokio::sync::Notify::new())).await;
            let bodies = OpenFetchBodies::default();
            let err = ActionHostCalls::fetch(
                serde_json::json!({ "url": format!("{origin}/start") }),
                vec![origin.clone(), "https://*".to_owned()],
                None,
                bodies,
            )
            .await
            .expect_err(&format!("expected {label} redirect to be blocked"));
            assert!(
                err.contains("error following redirect")
                    || err.contains("redirect origin is not declared for this Action"),
                "unexpected redirect error for {label}: {err}"
            );
            server.await.unwrap();
        }
    }

    #[test]
    fn wildcard_dns_resolver_rejects_non_public_addresses() {
        assert!(filter_wildcard_resolved_addrs(vec![
            "93.184.216.34:443".parse().unwrap(),
            "[2606:4700:4700::1111]:443".parse().unwrap(),
        ])
        .is_ok());

        for bad in [
            vec![],
            vec!["127.0.0.1:443".parse().unwrap()],
            vec![
                "93.184.216.34:443".parse().unwrap(),
                "10.0.0.1:443".parse().unwrap(),
            ],
            vec!["169.254.169.254:443".parse().unwrap()],
            vec!["[::1]:443".parse().unwrap()],
            vec!["[::ffff:127.0.0.1]:443".parse().unwrap()],
        ] {
            assert!(
                filter_wildcard_resolved_addrs(bad.clone()).is_err(),
                "expected {bad:?} to be rejected by wildcard DNS filter"
            );
        }
    }
}
