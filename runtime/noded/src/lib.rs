//! Standalone Rust sandbox worker node daemon (`ucloud-noded`).

pub mod admission;
pub mod control_front;
pub mod create;
pub mod dedicated;
pub mod ed25519;
pub mod environment;
pub mod environment_io;
pub mod exec;
pub mod exec_fence;
pub mod exec_front;
pub mod files_front;
pub mod fsutil;
pub mod guest;
pub mod heartbeat;
pub mod http_util;
pub mod image;
pub mod images_front;
pub mod jobs;
pub mod journal;
pub mod lifecycle_front;
pub mod local_wait;
pub mod memory_backing;
pub mod memory_fs;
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

use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::extract::Query;
use axum::extract::rejection::QueryRejection;
use axum::http::{HeaderMap, Request, Response, Uri};
use axum::routing::MethodRouter;
use bytes::Bytes;
use hyper::body::Incoming;
use hyper_util::rt::{TokioIo, TokioTimer};
use hyper_util::server::graceful::GracefulShutdown;
use tokio::net::{TcpListener, TcpSocket};
use tokio::sync::Semaphore;
use tower::ServiceExt;

use crate::control_front::SandboxListQuery;
use crate::http_util::{has_bearer_headers, not_found, unauthorized};

pub type Body = axum::body::Body;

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
    pub node: Option<Arc<node_pipeline::NodePipeline>>,
    /// Bearer token enforced on unmatched `/v1/*` routes.
    pub standalone_token: Option<Bytes>,
}

impl Fronts {
    pub async fn shutdown(&self) {
        if let Some(node) = self.node.as_ref() {
            node.shutdown().await;
        }
    }

    pub fn router(&self) -> Router {
        let mut router = Router::new();
        if let Some(front) = self.heartbeat.clone() {
            router = router.merge(front.router());
        }
        if let Some(front) = self.images.clone() {
            router = router.merge(front.router());
        }
        if self.control.is_some() || self.create.is_some() {
            let mut sandboxes = MethodRouter::new();
            if let Some(control) = self.control.clone() {
                sandboxes = sandboxes.get(
                    move |headers: HeaderMap, query: Result<Query<SandboxListQuery>, QueryRejection>| {
                        let control = control.clone();
                        async move { control.handle_list(headers, query).await }
                    },
                );
            }
            if let Some(create) = self.create.clone() {
                sandboxes = sandboxes.post(move |headers: HeaderMap, body: Body| {
                    let create = create.clone();
                    async move { create.handle_create(headers, body).await }
                });
            }
            router = router.route("/v1/sandboxes", sandboxes);
        }
        if let Some(front) = self.control.clone() {
            router = router.merge(front.delete_router());
        }
        if let Some(front) = self.lifecycle.clone() {
            router = router.merge(front.router());
        }
        if let Some(front) = self.jobs.clone() {
            router = router.merge(front.router());
        }
        if let Some(front) = self.files.clone() {
            router = router.merge(front.router());
        }
        if let Some(front) = self.exec.clone() {
            router = router.merge(front.router());
        }
        let fallback_token = self.standalone_token.clone();
        let fallback = move |uri: Uri, headers: HeaderMap| {
            let token = fallback_token.clone();
            async move { fallback_response(&uri, &headers, token.as_ref()) }
        };
        router
            .method_not_allowed_fallback(fallback.clone())
            .fallback(fallback)
    }
}

fn fallback_response(uri: &Uri, headers: &HeaderMap, standalone_token: Option<&Bytes>) -> Response<Body> {
    if let Some(tok) = standalone_token {
        if uri.path().starts_with("/v1/") && !has_bearer_headers(headers, tok) {
            return unauthorized();
        }
    }
    not_found()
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
    let router = fronts.router();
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
        let router = router.clone();
        let service = hyper::service::service_fn(move |request: Request<Incoming>| {
            let router = router.clone();
            async move { router.oneshot(request.map(Body::new)).await }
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
