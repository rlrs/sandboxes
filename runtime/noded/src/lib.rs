//! Standalone Rust sandbox worker node daemon (`ucloud-noded`).

pub mod admission;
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
pub mod guest;
pub mod heartbeat;
pub mod image;
pub mod images_front;
pub mod jobs;
pub mod journal;
pub mod lifecycle_front;
pub mod local_wait;
pub mod memory_backing;
pub mod network;
pub mod node_lifecycle;
pub mod node_pipeline;
pub mod oci;
pub mod pause;
pub mod pause_policy;
pub mod pause_runtime;
pub mod pipeline;
pub mod pyjson;
pub mod registry;
pub mod registry_client;
pub mod rootfs;
pub mod runsc;
pub mod runtime_metrics;
pub mod sandbox_record;
pub mod standalone;
pub mod storage;
pub mod timings;
pub mod upload_archive;
pub mod warden;

use std::convert::Infallible;
use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Full, combinators::BoxBody};
use hyper::body::Incoming;
use hyper::header::{self, HeaderValue};
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::{TokioIo, TokioTimer};
use hyper_util::server::graceful::GracefulShutdown;
use tokio::net::{TcpListener, TcpSocket};
use tokio::sync::Semaphore;

pub type Body = BoxBody<Bytes, hyper::Error>;

#[derive(Clone, Debug)]
pub struct Config {
    /// Client connections served at once; further ones wait in the listen backlog.
    pub max_connections: usize,
    /// A client must send its request headers within this time.
    pub header_read_timeout: Duration,
    /// After shutdown starts, in-flight requests get this long to finish.
    pub shutdown_grace: Duration,
}

impl Config {
    pub fn standalone() -> Self {
        Config {
            max_connections: 16 * 1024,
            header_read_timeout: Duration::from_secs(30),
            shutdown_grace: Duration::from_secs(20),
        }
    }
}

fn not_found() -> Response<Body> {
    let body = Full::new(Bytes::from_static(b"{\"error\":\"not found\"}"))
        .map_err(|never| match never {})
        .boxed();
    let mut response = Response::new(body);
    *response.status_mut() = StatusCode::NOT_FOUND;
    response
        .headers_mut()
        .insert(header::CONTENT_TYPE, HeaderValue::from_static("application/json"));
    response
}

fn unauthorized() -> Response<Body> {
    let body = Full::new(Bytes::from_static(b"{\"error\":\"unauthorized\"}"))
        .map_err(|never| match never {})
        .boxed();
    let mut response = Response::new(body);
    *response.status_mut() = StatusCode::UNAUTHORIZED;
    response
        .headers_mut()
        .insert(header::CONTENT_TYPE, HeaderValue::from_static("application/json"));
    response
}

fn has_valid_bearer<B>(request: &Request<B>, token: &[u8]) -> bool {
    let supplied = request
        .headers()
        .get(header::AUTHORIZATION)
        .map(|v| v.as_bytes())
        .and_then(|v| v.strip_prefix(b"Bearer "));
    supplied.is_some_and(|s| {
        s.len() == token.len()
            && !s.is_empty()
            && s.iter().zip(token).fold(0u8, |a, (x, y)| a | (x ^ y)) == 0
    })
}

/// The daemon's HTTP route fronts.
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
    pub node: Option<Arc<std::sync::OnceLock<Arc<node_pipeline::NodePipeline>>>>,
    /// Bearer token enforced on unmatched `/v1/*` routes.
    pub standalone_token: Option<Bytes>,
}

impl Fronts {
    pub async fn shutdown(&self) {
        if let Some(node) = self.node.as_ref().and_then(|cell| cell.get()) {
            node.shutdown().await;
        }
    }
}

/// The front door's listen backlog. Linux caps it at `net.core.somaxconn`.
pub const LISTEN_BACKLOG: u32 = 4096;

pub fn listen(address: SocketAddr) -> io::Result<TcpListener> {
    let socket = if address.is_ipv4() {
        TcpSocket::new_v4()?
    } else {
        TcpSocket::new_v6()?
    };
    socket.set_reuseaddr(true)?;
    socket.bind(address)?;
    socket.listen(LISTEN_BACKLOG)
}

pub async fn serve(listener: TcpListener, config: Config, shutdown: impl Future<Output = ()>) {
    serve_with(listener, config, Fronts::default(), shutdown).await
}

pub async fn serve_with(
    listener: TcpListener,
    config: Config,
    fronts: Fronts,
    shutdown: impl Future<Output = ()>,
) {
    let slots = Arc::new(Semaphore::new(config.max_connections));
    let graceful = GracefulShutdown::new();
    let mut builder = hyper::server::conn::http1::Builder::new();
    builder
        .timer(TokioTimer::new())
        .header_read_timeout(config.header_read_timeout);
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
                    eprintln!("ucloud-noded: accept failed: {error}");
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    continue;
                }
            },
            () = &mut shutdown => break,
        };
        let _ = stream.set_nodelay(true);
        let fronts = fronts.clone();
        let service = hyper::service::service_fn(move |request: Request<Incoming>| {
            let fronts = fronts.clone();
            async move {
                let fallback = |req: Request<Body>| -> Result<Response<Body>, Infallible> {
                    if let Some(tok) = fronts.standalone_token.as_ref() {
                        if req.uri().path().starts_with("/v1/") && !has_valid_bearer(&req, tok) {
                            return Ok(unauthorized());
                        }
                    }
                    Ok(not_found())
                };
                let request = request.map(|body| body.boxed());
                if request.uri().path().starts_with("/internal/") {
                    return Ok(not_found());
                }
                if let Some(front) = fronts.heartbeat.as_ref().filter(|f| f.intercepts(&request)) {
                    return match front.handle(request).await {
                        exec_front::Outcome::Response(r) => Ok(r),
                        exec_front::Outcome::Forward(req) => fallback(req),
                    };
                }
                if let Some(front) = fronts.images.as_ref().filter(|f| f.intercepts(&request)) {
                    return match front.handle(request).await {
                        exec_front::Outcome::Response(r) => Ok(r),
                        exec_front::Outcome::Forward(req) => fallback(req),
                    };
                }
                if let Some(front) = fronts.control.as_ref().filter(|f| f.intercepts(&request)) {
                    return match front.handle(request).await {
                        exec_front::Outcome::Response(r) => Ok(r),
                        exec_front::Outcome::Forward(req) => fallback(req),
                    };
                }
                if let Some(front) = fronts.lifecycle.as_ref().filter(|f| f.intercepts(&request)) {
                    return match front.handle(request).await {
                        exec_front::Outcome::Response(r) => Ok(r),
                        exec_front::Outcome::Forward(req) => fallback(req),
                    };
                }
                if let Some(front) = fronts.jobs.as_ref().filter(|f| f.intercepts(&request)) {
                    return match front.handle(request).await {
                        exec_front::Outcome::Response(r) => Ok(r),
                        exec_front::Outcome::Forward(req) => fallback(req),
                    };
                }
                if let Some(front) = fronts.files.as_ref().filter(|f| f.intercepts(&request)) {
                    return match front.handle(request).await {
                        exec_front::Outcome::Response(r) => Ok(r),
                        exec_front::Outcome::Forward(req) => fallback(req),
                    };
                }
                if let Some(front) = fronts.exec.as_ref().filter(|f| f.intercepts(&request)) {
                    return match front.handle(request).await {
                        exec_front::Outcome::Response(r) => Ok(r),
                        exec_front::Outcome::Forward(req) => fallback(req),
                    };
                }
                match fronts.create {
                    Some(front) if front.intercepts(&request) => match front.handle(request).await {
                        create::Outcome::Response(r) => Ok(r),
                        create::Outcome::Forward(req) => fallback(req),
                    },
                    _ => fallback(request),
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
    if tokio::time::timeout(config.shutdown_grace, graceful.shutdown())
        .await
        .is_err()
    {
        eprintln!("ucloud-noded: requests still running after the shutdown grace; exiting");
    }
}
