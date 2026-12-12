//! ucloud-noded --listen ADDR --standalone-config PATH --node-control-token-file PATH
//!               [--max-connections N]

use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;

use tokio::signal::unix::{SignalKind, signal};

fn usage(message: &str) -> ExitCode {
    eprintln!("ucloud-noded: {message}");
    eprintln!(
        "usage: ucloud-noded --listen ADDR --standalone-config PATH --node-control-token-file PATH [--max-connections N]"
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

fn main() -> ExitCode {
    let mut listen: Option<SocketAddr> = None;
    let mut standalone_config: Option<PathBuf> = None;
    let mut max_connections: Option<usize> = None;
    let mut token_file: Option<PathBuf> = None;
    let mut args = std::env::args().skip(1);
    while let Some(flag) = args.next() {
        let Some(value) = args.next() else {
            return usage(&format!("{flag} needs a value"));
        };
        match flag.as_str() {
            "--listen" => match value.parse() {
                Ok(address) => listen = Some(address),
                Err(_) => return usage(&format!("invalid --listen {value}")),
            },
            "--standalone-config" => standalone_config = Some(PathBuf::from(value)),
            "--node-control-token-file" => token_file = Some(PathBuf::from(value)),
            "--max-connections" => match value.parse() {
                Ok(count) if count > 0 => max_connections = Some(count),
                _ => return usage(&format!("invalid --max-connections {value}")),
            },
            _ => return usage(&format!("unknown argument {flag}")),
        }
    }
    let Some(listen) = listen else {
        return usage("--listen is required");
    };
    let Some(config_path) = standalone_config else {
        return usage("--standalone-config is required");
    };
    let Some(token_path) = token_file else {
        return usage("--node-control-token-file is required");
    };
    let token = match std::fs::read_to_string(&token_path) {
        Ok(token) if !token.trim().is_empty() => token.trim().to_string(),
        Ok(_) => return usage("the node control token file is empty"),
        Err(error) => return usage(&format!("cannot read {}: {error}", token_path.display())),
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
    let Some(runtime) = runtime() else {
        return ExitCode::FAILURE;
    };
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
    })
}
