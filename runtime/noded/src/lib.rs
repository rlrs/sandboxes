//! ucloud-noded: the sandbox node's front door (phase 0 of docs/architecture.md).
//!
//! It owns the node's TCP port and forwards every request to the Python node
//! agent on its Unix socket, streaming both bodies. Each client connection gets
//! its own upstream connection, reused while both stay alive, so HTTP/1.1
//! keep-alive maps one to one and requests on a connection stay in order.
//!
//! Failure semantics match a direct connection to the agent:
//! - agent unreachable (nothing was sent): 503 `node_agent_unavailable`;
//! - upstream failed after the request was written: the client connection
//!   closes without a response, as when the agent dies mid-request.

pub mod admission;
pub mod agent_rpc;
pub mod commit_export;
pub mod control_front;
pub mod create;
pub mod dedicated;
pub mod ed25519;
pub mod environment;
pub mod exec;
pub mod exec_fence;
pub mod exec_front;
pub mod files_front;
pub mod fsutil;
pub mod heartbeat;
pub mod images_front;
pub mod internal;
pub mod journal;
pub mod lifecycle_front;
pub mod local_wait;
pub mod memory_backing;
pub mod network;
pub mod node_lifecycle;
pub mod pause;
pub mod pause_runtime;
pub mod pause_policy;
pub mod node_pipeline;
pub mod pipeline;
pub mod pyjson;
pub mod registry;
pub mod registry_client;
pub mod runsc;
pub mod runtime_metrics;
pub mod sandbox_record;
pub mod standalone;
pub mod storage;
pub mod upload_archive;
pub mod warden;
pub mod timings;
pub mod guest;
pub mod image;
pub mod jobs;
pub mod oci;
pub mod rootfs;

use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Full, combinators::BoxBody};
use hyper::body::Incoming;
use hyper::client::conn::http1::SendRequest;
use hyper::header::{self, HeaderMap, HeaderValue};
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::{TokioIo, TokioTimer};
use hyper_util::server::graceful::GracefulShutdown;
use tokio::net::{TcpListener, TcpSocket, UnixStream};
use tokio::sync::{Mutex, Semaphore};

pub type Body = BoxBody<Bytes, hyper::Error>;

#[derive(Clone, Debug)]
pub struct Config {
    /// The Python agent's Unix socket (`None` in standalone Rust mode).
    pub upstream: Option<PathBuf>,
    /// Client connections served at once; further ones wait in the listen backlog.
    pub max_connections: usize,
    /// A client must send its request headers within this time.
    pub header_read_timeout: Duration,
    /// After shutdown starts, in-flight requests get this long to finish.
    pub shutdown_grace: Duration,
}

impl Config {
    pub fn new(upstream: PathBuf) -> Self {
        Config {
            upstream: Some(upstream),
            // Held job reads (docs/architecture.md) are a few thousand.
            max_connections: 16 * 1024,
            header_read_timeout: Duration::from_secs(30),
            shutdown_grace: Duration::from_secs(20),
        }
    }

    pub fn standalone() -> Self {
        Config {
            upstream: None,
            max_connections: 16 * 1024,
            header_read_timeout: Duration::from_secs(30),
            shutdown_grace: Duration::from_secs(20),
        }
    }
}

/// Headers that describe one hop. hyper frames each hop's body itself.
const HOP_BY_HOP: [header::HeaderName; 8] = [
    header::CONNECTION,
    header::HeaderName::from_static("keep-alive"),
    header::HeaderName::from_static("proxy-connection"),
    header::PROXY_AUTHENTICATE,
    header::PROXY_AUTHORIZATION,
    header::TE,
    header::TRAILER,
    header::UPGRADE,
];

fn strip_hop_by_hop(headers: &mut HeaderMap) {
    // Headers a Connection header names are hop-by-hop too.
    let named: Vec<header::HeaderName> = headers
        .get_all(header::CONNECTION)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .filter_map(|name| header::HeaderName::from_bytes(name.trim().as_bytes()).ok())
        .collect();
    for name in HOP_BY_HOP.iter().chain(named.iter()) {
        headers.remove(name);
    }
    // The request body is re-framed upstream from its own length.
    headers.remove(header::TRANSFER_ENCODING);
}

fn unavailable(reason: &str) -> Response<Body> {
    let body = format!(
        "{{\"error\":\"node agent is unavailable: {}\",\"error_code\":\"node_agent_unavailable\",\"retryable\":true}}",
        reason.replace(['"', '\\'], "'")
    );
    let mut response = Response::new(Full::new(Bytes::from(body)).map_err(|never| match never {}).boxed());
    *response.status_mut() = StatusCode::SERVICE_UNAVAILABLE;
    let headers = response.headers_mut();
    headers.insert(header::CONTENT_TYPE, HeaderValue::from_static("application/json"));
    headers.insert(header::RETRY_AFTER, HeaderValue::from_static("1"));
    response
}

fn not_found() -> Response<Body> {
    let body = Full::new(Bytes::from_static(b"{\"error\":\"not found\"}")).map_err(|never| match never {}).boxed();
    let mut response = Response::new(body);
    *response.status_mut() = StatusCode::NOT_FOUND;
    response.headers_mut().insert(header::CONTENT_TYPE, HeaderValue::from_static("application/json"));
    response
}

fn unauthorized() -> Response<Body> {
    let body = Full::new(Bytes::from_static(b"{\"error\":\"unauthorized\"}")).map_err(|never| match never {}).boxed();
    let mut response = Response::new(body);
    *response.status_mut() = StatusCode::UNAUTHORIZED;
    response.headers_mut().insert(header::CONTENT_TYPE, HeaderValue::from_static("application/json"));
    response
}

fn has_valid_bearer<B>(request: &Request<B>, token: &[u8]) -> bool {
    let supplied = request
        .headers()
        .get(header::AUTHORIZATION)
        .map(|v| v.as_bytes())
        .and_then(|v| v.strip_prefix(b"Bearer "));
    supplied.is_some_and(|s| s.len() == token.len() && !s.is_empty() && s.iter().zip(token).fold(0u8, |a, (x, y)| a | (x ^ y)) == 0)
}

/// One client connection's upstream connection, opened on first use and
/// replaced when the agent closes it.
struct Upstream {
    path: PathBuf,
    sender: Mutex<Option<SendRequest<Body>>>,
}

#[derive(Debug)]
pub struct UpstreamFailed(pub String);

impl std::fmt::Display for UpstreamFailed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "upstream failed after the request was sent: {}", self.0)
    }
}

impl std::error::Error for UpstreamFailed {}

async fn connect(path: &PathBuf) -> std::io::Result<SendRequest<Body>> {
    let stream = UnixStream::connect(path).await?;
    let (sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .map_err(std::io::Error::other)?;
    tokio::spawn(async move {
        // Ends when either side closes; errors surface on the next send.
        let _ = connection.await;
    });
    Ok(sender)
}

impl Upstream {
    async fn forward(&self, mut request: Request<Body>) -> Result<Response<Body>, UpstreamFailed> {
        strip_hop_by_hop(request.headers_mut());
        let mut guard = self.sender.lock().await;
        // A pooled connection the agent closed while idle is replaced once; the
        // request is resent only when hyper proves it was never written.
        for attempt in 0..2 {
            let usable = match guard.as_mut() {
                Some(sender) => sender.ready().await.is_ok(),
                None => false,
            };
            if !usable {
                match connect(&self.path).await {
                    Ok(sender) => *guard = Some(sender),
                    Err(error) => {
                        *guard = None;
                        return Ok(unavailable(&error.to_string()));
                    }
                }
            }
            let sender = guard.as_mut().expect("connected above");
            match sender.try_send_request(request).await {
                Ok(mut response) => {
                    strip_hop_by_hop(response.headers_mut());
                    return Ok(response.map(|body| body.boxed()));
                }
                Err(mut failed) => {
                    *guard = None;
                    match failed.take_message() {
                        Some(unsent) if attempt == 0 => request = unsent,
                        Some(_) => return Ok(unavailable(&failed.into_error().to_string())),
                        None => return Err(UpstreamFailed(failed.into_error().to_string())),
                    }
                }
            }
        }
        unreachable!("the second attempt always returns")
    }
}

/// The daemon's own routes, each optional.
#[derive(Clone, Default)]
pub struct Fronts {
    pub control: Option<Arc<control_front::ControlFront>>,
    pub create: Option<Arc<create::CreateFront>>,
    pub exec: Option<Arc<exec_front::ExecFront>>,
    pub files: Option<Arc<files_front::FilesFront>>,
    pub heartbeat: Option<Arc<heartbeat::HeartbeatFront>>,
    pub images: Option<Arc<images_front::ImagesFront>>,
    pub jobs: Option<Arc<jobs::JobFront>>,
    pub lifecycle: Option<Arc<lifecycle_front::LifecycleFront>>,
    /// The node, once the agent's configuration loaded it.
    pub node: Option<Arc<std::sync::OnceLock<Arc<node_pipeline::NodePipeline>>>>,
    /// The agent's routes on the internal socket (`--rust-admission`).
    pub internal: Option<Arc<internal::Internal>>,
    /// Bearer token enforced on unmatched `/v1/*` routes in standalone mode.
    pub standalone_token: Option<Bytes>,
}

impl Fronts {
    /// Stop the node's own loops (the pause tier) after serving ends.
    pub async fn shutdown(&self) {
        if let Some(node) = self.node.as_ref().and_then(|cell| cell.get()) {
            node.shutdown().await;
        }
    }
}

/// A new daemon session (`X-UCloud-Noded-Session`): 128 random bits in hex.
pub fn session_nonce() -> Result<String, String> {
    let mut nonce = [0u8; 16];
    std::fs::File::open("/dev/urandom")
        .and_then(|mut random| std::io::Read::read_exact(&mut random, &mut nonce))
        .map_err(|error| format!("cannot read a session nonce: {error}"))?;
    Ok(nonce.iter().map(|byte| format!("{byte:02x}")).collect())
}

/// The daemon's fronts: the agent client under a fresh session, and the node
/// (registry owner, create pipeline, execs, pause tier) once the agent
/// reports its configuration. `admission` (`--rust-admission`) adds the
/// agent's routes for the internal socket, under the same session.
pub fn start_fronts(upstream: &std::path::Path, token: &str, admission: bool) -> Result<Fronts, String> {
    let session = session_nonce()?;
    let agent = Arc::new(agent_rpc::AgentClient::new(upstream.to_path_buf(), token, &session).map_err(|e| e.to_string())?);
    let pipeline = pipeline::LazyPipeline::new();
    let node = Arc::new(std::sync::OnceLock::new());
    let (pipeline_agent, cell) = (agent.clone(), node.clone());
    tokio::spawn(pipeline.clone().load(agent.clone(), move |config| {
        // Node admission is the daemon's only with --rust-admission and the agent's say-so.
        let mut config = config;
        config.admission.rust_admission_enabled &= admission;
        let opened = Arc::new(node_pipeline::NodePipeline::open(config, pipeline_agent.clone())?);
        let _ = cell.set(opened.clone());
        Ok(opened as Arc<dyn create::Pipeline>)
    }));
    // Job routes need the node; until it loads they are the agent's.
    let job_node = Arc::new(jobs::NodeJobs { node: node.clone() });
    // Growth admission is in process once the loaded node runs its own.
    let job_admission = Arc::new(admission::port::NodeAdmission::new(node.clone(), agent.clone()));
    let jobs = jobs::JobFront::with_admission(job_node, job_admission, token, jobs::JobLimits::default());
    let internal = if admission {
        Some(internal::Internal::new(&session, token, internal::own_uid(), Arc::new(internal::LoadedNode(node.clone())))?)
    } else {
        None
    };
    Ok(Fronts {
        control: Some(control_front::ControlFront::new(node.clone(), token)),
        create: Some(Arc::new(create::CreateFront::new(agent, pipeline, token))),
        exec: Some(exec_front::ExecFront::new(node.clone(), token)),
        files: Some(files_front::FilesFront::new(node.clone(), token)),
        heartbeat: None,
        images: None,
        jobs: Some(jobs),
        lifecycle: None,
        node: Some(node),
        internal,
        standalone_token: None,
    })
}

/// The front door's listen backlog, the Python agent's
/// (`DEFAULT_HTTP_REQUEST_QUEUE_SIZE`). A burst of connects the accept loop has
/// not reached yet waits here; past it the kernel drops SYNs and each client
/// retries 1, 3, 7 s later. Linux caps it at `net.core.somaxconn`.
pub const LISTEN_BACKLOG: u32 = 4096;

/// Bind the front door's port. `TcpListener::bind` listens with a backlog of
/// 128, fewer than one gateway process's pools hold to a node (128 control
/// connections and 256 event polls), all reconnecting after a restart.
pub fn listen(address: SocketAddr) -> io::Result<TcpListener> {
    let socket = if address.is_ipv4() { TcpSocket::new_v4()? } else { TcpSocket::new_v6()? };
    socket.set_reuseaddr(true)?;
    socket.bind(address)?;
    socket.listen(LISTEN_BACKLOG)
}

/// Serve until `shutdown` resolves, then let in-flight requests finish within
/// `config.shutdown_grace`.
pub async fn serve(listener: TcpListener, config: Config, shutdown: impl Future<Output = ()>) {
    serve_with(listener, config, Fronts::default(), shutdown).await
}

/// `serve`, with the routes the daemon answers itself.
pub async fn serve_with(listener: TcpListener, config: Config, fronts: Fronts, shutdown: impl Future<Output = ()>) {
    let slots = Arc::new(Semaphore::new(config.max_connections));
    let graceful = GracefulShutdown::new();
    let mut builder = hyper::server::conn::http1::Builder::new();
    builder.timer(TokioTimer::new()).header_read_timeout(config.header_read_timeout);
    tokio::pin!(shutdown);
    loop {
        let permit = tokio::select! {
            permit = slots.clone().acquire_owned() => permit.expect("never closed"),
            () = &mut shutdown => break,
        };
        let (stream, _) = tokio::select! {
            accepted = listener.accept() => match accepted {
                Ok(accepted) => accepted,
                Err(error) => {
                    // Descriptor exhaustion and aborted handshakes are transient.
                    eprintln!("ucloud-noded: accept failed: {error}");
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    continue;
                }
            },
            () = &mut shutdown => break,
        };
        let _ = stream.set_nodelay(true);
        let upstream = config
            .upstream
            .as_ref()
            .map(|path| Arc::new(Upstream { path: path.clone(), sender: Mutex::new(None) }));
        let fronts = fronts.clone();
        let service = hyper::service::service_fn(move |request: Request<Incoming>| {
            let upstream = upstream.clone();
            let fronts = fronts.clone();
            async move {
                let fallback = |req: Request<Body>| {
                    let upstream = upstream.clone();
                    let token = fronts.standalone_token.clone();
                    async move {
                        if let Some(up) = upstream {
                            return up.forward(req).await;
                        }
                        if let Some(tok) = token {
                            if req.uri().path().starts_with("/v1/") && !has_valid_bearer(&req, &tok) {
                                return Ok(unauthorized());
                            }
                        }
                        Ok(not_found())
                    }
                };
                let mut request = request.map(|body| body.boxed());
                // The agent's internal create endpoints answer the daemon only,
                // and the session header releases admissions held under it.
                if request.uri().path().starts_with("/internal/") {
                    return Ok(not_found());
                }
                request.headers_mut().remove(agent_rpc::SESSION_HEADER);
                if let Some(front) = fronts.heartbeat.as_ref().filter(|front| front.intercepts(&request)) {
                    return match front.handle(request).await {
                        exec_front::Outcome::Response(response) => Ok(response),
                        exec_front::Outcome::Forward(request) => fallback(request).await,
                    };
                }
                if let Some(front) = fronts.images.as_ref().filter(|front| front.intercepts(&request)) {
                    return match front.handle(request).await {
                        exec_front::Outcome::Response(response) => Ok(response),
                        exec_front::Outcome::Forward(request) => fallback(request).await,
                    };
                }
                if let Some(front) = fronts.control.as_ref().filter(|front| front.intercepts(&request)) {
                    return match front.handle(request).await {
                        exec_front::Outcome::Response(response) => Ok(response),
                        exec_front::Outcome::Forward(request) => fallback(request).await,
                    };
                }
                if let Some(front) = fronts.lifecycle.as_ref().filter(|front| front.intercepts(&request)) {
                    return match front.handle(request).await {
                        exec_front::Outcome::Response(response) => Ok(response),
                        exec_front::Outcome::Forward(request) => fallback(request).await,
                    };
                }
                if let Some(front) = fronts.jobs.as_ref().filter(|front| front.intercepts(&request)) {
                    return match front.handle(request).await {
                        exec_front::Outcome::Response(response) => Ok(response),
                        exec_front::Outcome::Forward(request) => fallback(request).await,
                    };
                }
                if let Some(front) = fronts.files.as_ref().filter(|front| front.intercepts(&request)) {
                    return match front.handle(request).await {
                        exec_front::Outcome::Response(response) => Ok(response),
                        exec_front::Outcome::Forward(request) => fallback(request).await,
                    };
                }
                if let Some(front) = fronts.exec.as_ref().filter(|front| front.intercepts(&request)) {
                    return match front.handle(request).await {
                        exec_front::Outcome::Response(response) => Ok(response),
                        exec_front::Outcome::Forward(request) => fallback(request).await,
                    };
                }
                match fronts.create {
                    Some(front) if front.intercepts(&request) => match front.handle(request).await {
                        create::Outcome::Response(response) => Ok(response),
                        create::Outcome::Forward(request) => fallback(request).await,
                    },
                    _ => fallback(request).await,
                }
            }
        });
        let connection = graceful.watch(builder.serve_connection(TokioIo::new(stream), service));
        tokio::spawn(async move {
            let _ = connection.await;
            drop(permit);
        });
    }
    drop(listener);
    if tokio::time::timeout(config.shutdown_grace, graceful.shutdown()).await.is_err() {
        eprintln!("ucloud-noded: requests still running after the shutdown grace; exiting");
    }
}
