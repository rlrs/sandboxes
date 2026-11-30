//! ucloud-noded --listen ADDR --standalone-config PATH --node-control-token-file PATH
//!               [--max-connections N]
//! ucloud-noded --listen ADDR --upstream-unix PATH --node-control-token-file PATH
//!               [--max-connections N] [--rust-admission --internal-unix PATH]
//! ucloud-noded --admission-only --internal-unix PATH --registry PATH --node-control-token-file PATH
//!               [--admission-config PATH] [--metrics-file PATH] [--observations-file PATH]

use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;

use tokio::signal::unix::{SignalKind, signal};

fn usage(message: &str) -> ExitCode {
    eprintln!("ucloud-noded: {message}");
    eprintln!(
        "usage: ucloud-noded --listen ADDR --standalone-config PATH --node-control-token-file PATH [--max-connections N]\n       \
         ucloud-noded --listen ADDR --upstream-unix PATH --node-control-token-file PATH \
         [--max-connections N] [--rust-admission --internal-unix PATH]\n       \
         ucloud-noded --admission-only --internal-unix PATH --registry PATH --node-control-token-file PATH \
         [--admission-config PATH] [--metrics-file PATH] [--observations-file PATH]"
    );
    ExitCode::from(2)
}

fn runtime() -> Option<tokio::runtime::Runtime> {
    match tokio::runtime::Builder::new_multi_thread().enable_all().build() {
        Ok(runtime) => Some(runtime),
        Err(error) => {
            eprintln!("ucloud-noded: cannot start the runtime: {error}");
            None
        }
    }
}

/// `--admission-only` (step 3c.2): the admission routes alone, for tests.
fn admission_only(options: ucloud_noded::admission::standalone::Options) -> ExitCode {
    let Some(runtime) = runtime() else { return ExitCode::FAILURE };
    runtime.block_on(async move {
        let (Ok(mut terminate), Ok(mut interrupt)) = (signal(SignalKind::terminate()), signal(SignalKind::interrupt())) else {
            eprintln!("ucloud-noded: cannot install signal handlers");
            return ExitCode::FAILURE;
        };
        let shutdown = async move {
            tokio::select! {
                _ = terminate.recv() => {}
                _ = interrupt.recv() => {}
            }
        };
        let session = match ucloud_noded::session_nonce() {
            Ok(session) => session,
            Err(error) => {
                eprintln!("ucloud-noded: {error}");
                return ExitCode::FAILURE;
            }
        };
        match ucloud_noded::admission::standalone::serve(options, &session, shutdown).await {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("ucloud-noded: {error}");
                ExitCode::FAILURE
            }
        }
    })
}

fn main() -> ExitCode {
    let mut listen: Option<SocketAddr> = None;
    let mut upstream: Option<PathBuf> = None;
    let mut standalone_config: Option<PathBuf> = None;
    let mut max_connections: Option<usize> = None;
    let mut rust_admission = false;
    let mut admission_only = false;
    let mut internal_unix: Option<PathBuf> = None;
    let mut token_file: Option<PathBuf> = None;
    let mut registry: Option<PathBuf> = None;
    let mut admission_config: Option<PathBuf> = None;
    let mut metrics_file: Option<PathBuf> = None;
    let mut observations_file: Option<PathBuf> = None;
    let mut args = std::env::args().skip(1);
    while let Some(flag) = args.next() {
        match flag.as_str() {
            "--rust-admission" => rust_admission = true,
            "--admission-only" => admission_only = true,
            _ => {}
        }
        if matches!(flag.as_str(), "--rust-admission" | "--admission-only") {
            continue;
        }
        let Some(value) = args.next() else { return usage(&format!("{flag} needs a value")) };
        match flag.as_str() {
            "--listen" => match value.parse() {
                Ok(address) => listen = Some(address),
                Err(_) => return usage(&format!("invalid --listen {value}")),
            },
            "--upstream-unix" => upstream = Some(PathBuf::from(value)),
            "--standalone-config" => standalone_config = Some(PathBuf::from(value)),
            "--node-control-token-file" => token_file = Some(PathBuf::from(value)),
            "--internal-unix" => internal_unix = Some(PathBuf::from(value)),
            "--registry" => registry = Some(PathBuf::from(value)),
            "--admission-config" => admission_config = Some(PathBuf::from(value)),
            "--metrics-file" => metrics_file = Some(PathBuf::from(value)),
            "--observations-file" => observations_file = Some(PathBuf::from(value)),
            "--max-connections" => match value.parse() {
                Ok(count) if count > 0 => max_connections = Some(count),
                _ => return usage(&format!("invalid --max-connections {value}")),
            },
            _ => return usage(&format!("unknown argument {flag}")),
        }
    }
    let read_token = |path: Option<PathBuf>| -> Result<String, String> {
        let path = path.ok_or("--node-control-token-file is required")?;
        match std::fs::read_to_string(&path) {
            Ok(token) if !token.trim().is_empty() => Ok(token.trim().to_string()),
            Ok(_) => Err("the node control token file is empty".into()),
            Err(error) => Err(format!("cannot read {}: {error}", path.display())),
        }
    };
    if admission_only {
        if listen.is_some() || upstream.is_some() || rust_admission {
            return usage("--admission-only serves the internal socket alone");
        }
        let (Some(socket), Some(registry)) = (internal_unix, registry) else {
            return usage("--admission-only needs --internal-unix and --registry");
        };
        let token = match read_token(token_file) {
            Ok(token) => token,
            Err(error) => return usage(&error),
        };
        return self::admission_only(ucloud_noded::admission::standalone::Options {
            socket,
            registry,
            token,
            config: admission_config,
            metrics: metrics_file,
            observations: observations_file,
        });
    }
    if registry.is_some() || admission_config.is_some() || metrics_file.is_some() || observations_file.is_some() {
        return usage("--registry, --admission-config, --metrics-file and --observations-file go with --admission-only");
    }
    if let Some(config_path) = standalone_config {
        if upstream.is_some() || rust_admission || internal_unix.is_some() {
            return usage("--standalone-config cannot be combined with --upstream-unix or --rust-admission");
        }
        let Some(listen) = listen else {
            return usage("--listen is required with --standalone-config");
        };
        let token = match read_token(token_file) {
            Ok(token) => token,
            Err(error) => return usage(&error),
        };
        let loaded = match ucloud_noded::standalone::StandaloneConfig::load(&config_path) {
            Ok(cfg) => cfg,
            Err(error) => {
                eprintln!("ucloud-noded: {error}");
                return ExitCode::FAILURE;
            }
        };
        let mut config = ucloud_noded::Config::standalone();
        if let Some(count) = max_connections {
            config.max_connections = count;
        }
        let Some(runtime) = runtime() else { return ExitCode::FAILURE };
        return runtime.block_on(async move {
            let listener = match ucloud_noded::listen(listen) {
                Ok(listener) => listener,
                Err(error) => {
                    eprintln!("ucloud-noded: cannot listen on {listen}: {error}");
                    return ExitCode::FAILURE;
                }
            };
            let (Ok(mut terminate), Ok(mut interrupt)) =
                (signal(SignalKind::terminate()), signal(SignalKind::interrupt()))
            else {
                eprintln!("ucloud-noded: cannot install signal handlers");
                return ExitCode::FAILURE;
            };
            let standalone = match ucloud_noded::standalone::start_standalone(loaded, &token).await {
                Ok(rt) => rt,
                Err(error) => {
                    eprintln!("ucloud-noded: standalone startup failed: {error}");
                    return ExitCode::FAILURE;
                }
            };
            eprintln!("ucloud-noded: serving standalone worker on {listen}");
            let shutdown = async move {
                tokio::select! {
                    _ = terminate.recv() => {}
                    _ = interrupt.recv() => {}
                }
            };
            ucloud_noded::serve_with(listener, config, standalone.fronts.clone(), shutdown).await;
            standalone.shutdown().await;
            ExitCode::SUCCESS
        });
    }
    let (Some(listen), Some(upstream)) = (listen, upstream) else {
        return usage("--listen and either --standalone-config or --upstream-unix are required");
    };
    if rust_admission != internal_unix.is_some() {
        return usage("--rust-admission and --internal-unix go together");
    }
    let token = match read_token(token_file) {
        Ok(token) => token,
        Err(error) => return usage(&error),
    };
    let mut config = ucloud_noded::Config::new(upstream.clone());
    if let Some(count) = max_connections {
        config.max_connections = count;
    }
    let Some(runtime) = runtime() else { return ExitCode::FAILURE };
    runtime.block_on(async move {
        let listener = match ucloud_noded::listen(listen) {
            Ok(listener) => listener,
            Err(error) => {
                eprintln!("ucloud-noded: cannot listen on {listen}: {error}");
                return ExitCode::FAILURE;
            }
        };
        let (Ok(mut terminate), Ok(mut interrupt)) =
            (signal(SignalKind::terminate()), signal(SignalKind::interrupt()))
        else {
            eprintln!("ucloud-noded: cannot install signal handlers");
            return ExitCode::FAILURE;
        };
        eprintln!("ucloud-noded: serving {listen} -> unix:{}", upstream.display());
        let shutdown = async move {
            tokio::select! {
                _ = terminate.recv() => {}
                _ = interrupt.recv() => {}
            }
        };
        let fronts = match ucloud_noded::start_fronts(&upstream, &token, rust_admission) {
            Ok(fronts) => fronts,
            Err(error) => {
                eprintln!("ucloud-noded: {error}");
                return ExitCode::FAILURE;
            }
        };
        // The agent's internal socket, served beside the port until it closes.
        let (stop_internal, internal_stopped) = tokio::sync::watch::channel(());
        let internal = match (fronts.internal.clone(), internal_unix) {
            (Some(internal), Some(path)) => match ucloud_noded::internal::bind(&path) {
                Ok(socket) => {
                    eprintln!("ucloud-noded: serving the agent on unix:{}", path.display());
                    let mut stopped = internal_stopped;
                    let grace = config.shutdown_grace;
                    Some(tokio::spawn(ucloud_noded::internal::serve(socket, internal, grace, async move {
                        let _ = stopped.changed().await;
                    })))
                }
                Err(error) => {
                    eprintln!("ucloud-noded: cannot listen on {}: {error}", path.display());
                    return ExitCode::FAILURE;
                }
            },
            _ => None,
        };
        ucloud_noded::serve_with(listener, config, fronts.clone(), shutdown).await;
        drop(stop_internal);
        if let Some(task) = internal {
            let _ = task.await;
        }
        fronts.shutdown().await;
        ExitCode::SUCCESS
    })
}
