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
    eprintln!(
        "   or: ucloud-noded serve-environment-io --root DIR --socket PATH --environment-registry-url URL --environment-registry-repository REPO --environment-trusted-keys PATH --chunk-index-url URL --chunk-index-token-file PATH --chunk-store-url URL --nydusd PATH --nydusd-sha256 HEX [--cache-bytes N] [--attach-concurrency N]"
    );
    eprintln!(
        "   or: ucloud-noded prepare-memory-fs --mount-root DIR --hard-capacity-bytes N [--ram-root DIR --ram-capacity-bytes N [--ram-swappable]]"
    );
    eprintln!("   or: ucloud-noded host-reserved-cpus CORES");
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
    let mut args = std::env::args().skip(1).peekable();
    match args.peek().map(String::as_str) {
        Some("serve-environment-io") => {
            args.next();
            return main_serve_environment_io(args);
        }
        Some("prepare-memory-fs") => {
            args.next();
            return main_prepare_memory_fs(args);
        }
        Some("host-reserved-cpus") => {
            args.next();
            return main_host_reserved_cpus(args);
        }
        _ => {}
    }
    let mut listen: Option<SocketAddr> = None;
    let mut standalone_config: Option<PathBuf> = None;
    let mut max_connections: Option<usize> = None;
    let mut token_file: Option<PathBuf> = None;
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

fn main_serve_environment_io(mut args: impl Iterator<Item = String>) -> ExitCode {
    let mut root: Option<PathBuf> = None;
    let mut socket: Option<PathBuf> = None;
    let mut cache_bytes: u64 = 1024 * 1024 * 1024;
    let mut attach_concurrency: usize = 1;
    let mut registry_url: Option<String> = None;
    let mut repository: Option<String> = None;
    let mut trusted_keys_file: Option<PathBuf> = None;
    let mut chunk_index_url: Option<String> = None;
    let mut chunk_index_token_file: Option<PathBuf> = None;
    let mut chunk_store_url: Option<String> = None;
    let mut nydusd_path: Option<PathBuf> = None;
    let mut nydusd_sha256: Option<String> = None;

    while let Some(flag) = args.next() {
        match flag.as_str() {
            "--disable-prefetch" | "--shared-traces" => continue,
            _ => {}
        }
        let Some(value) = args.next() else {
            return usage(&format!("{flag} needs a value"));
        };
        match flag.as_str() {
            "--root" => root = Some(PathBuf::from(value)),
            "--socket" => socket = Some(PathBuf::from(value)),
            "--cache-bytes" => match value.parse() {
                Ok(v) if v > 0 => cache_bytes = v,
                _ => return usage(&format!("invalid --cache-bytes {value}")),
            },
            "--attach-concurrency" => match value.parse() {
                Ok(v) if v > 0 => attach_concurrency = v,
                _ => return usage(&format!("invalid --attach-concurrency {value}")),
            },
            "--environment-registry-url" => registry_url = Some(value),
            "--environment-registry-repository" => repository = Some(value),
            "--environment-trusted-keys" => trusted_keys_file = Some(PathBuf::from(value)),
            "--chunk-index-url" => chunk_index_url = Some(value),
            "--chunk-index-token-file" => chunk_index_token_file = Some(PathBuf::from(value)),
            "--chunk-concurrent-misses" => {
                if value.parse::<usize>().is_err() {
                    return usage(&format!("invalid --chunk-concurrent-misses {value}"));
                }
            }
            "--chunk-store-url" => chunk_store_url = Some(value),
            "--nydusd" => nydusd_path = Some(PathBuf::from(value)),
            "--nydusd-sha256" => nydusd_sha256 = Some(value),
            _ => return usage(&format!("unknown argument {flag}")),
        }
    }

    let Some(root) = root else { return usage("--root is required") };
    let Some(socket) = socket else { return usage("--socket is required") };
    let Some(registry_url) = registry_url else {
        return usage("--environment-registry-url is required");
    };
    let Some(repository) = repository else {
        return usage("--environment-registry-repository is required");
    };
    let Some(trusted_keys_file) = trusted_keys_file else {
        return usage("--environment-trusted-keys is required");
    };
    let chunk_index_url = chunk_index_url.unwrap_or_default();
    let Some(chunk_index_token_file) = chunk_index_token_file else {
        return usage("--chunk-index-token-file is required");
    };
    let Some(chunk_store_url) = chunk_store_url else {
        return usage("--chunk-store-url is required");
    };
    let Some(nydusd_path) = nydusd_path else {
        return usage("--nydusd is required");
    };
    let Some(nydusd_sha256) = nydusd_sha256 else {
        return usage("--nydusd-sha256 is required");
    };

    let cfg = ucloud_noded::environment_io::EnvironmentIoConfig {
        root,
        socket: socket.clone(),
        cache_bytes,
        attach_concurrency,
        registry_url,
        repository,
        trusted_keys_file,
        chunk_index_url,
        chunk_index_token_file,
        chunk_store_url,
        nydusd_path,
        nydusd_sha256,
    };
    let Some(runtime) = runtime() else {
        return ExitCode::FAILURE;
    };
    runtime.block_on(async move {
        let (Ok(mut terminate), Ok(mut interrupt)) =
            (signal(SignalKind::terminate()), signal(SignalKind::interrupt()))
        else {
            eprintln!("ucloud-noded: cannot install signal handlers");
            return ExitCode::FAILURE;
        };
        let shutdown = async move {
            tokio::select! {
                _ = terminate.recv() => {}
                _ = interrupt.recv() => {}
            }
        };
        eprintln!("ucloud-noded: serving environment-io on {}", socket.display());
        match ucloud_noded::environment_io::serve(cfg, shutdown).await {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("ucloud-noded: serve-environment-io failed: {error}");
                ExitCode::FAILURE
            }
        }
    })
}

fn main_prepare_memory_fs(mut args: impl Iterator<Item = String>) -> ExitCode {
    let mut mount_root: Option<PathBuf> = None;
    let mut hard_capacity_bytes: Option<u64> = None;
    let mut ram_root: Option<PathBuf> = None;
    let mut ram_capacity_bytes: Option<u64> = None;
    let mut ram_swappable = false;

    while let Some(flag) = args.next() {
        if flag == "--ram-swappable" {
            ram_swappable = true;
            continue;
        }
        let Some(value) = args.next() else {
            return usage(&format!("{flag} needs a value"));
        };
        match flag.as_str() {
            "--mount-root" => mount_root = Some(PathBuf::from(value)),
            "--hard-capacity-bytes" => match value.parse::<u64>() {
                Ok(v) if v > 0 => hard_capacity_bytes = Some(v),
                _ => return usage(&format!("invalid --hard-capacity-bytes {value}")),
            },
            "--ram-root" => ram_root = Some(PathBuf::from(value)),
            "--ram-capacity-bytes" => match value.parse::<u64>() {
                Ok(v) if v > 0 => ram_capacity_bytes = Some(v),
                _ => return usage(&format!("invalid --ram-capacity-bytes {value}")),
            },
            _ => return usage(&format!("unknown argument {flag}")),
        }
    }
    let Some(mount_root) = mount_root else {
        return usage("--mount-root is required");
    };
    let Some(hard_capacity_bytes) = hard_capacity_bytes else {
        return usage("--hard-capacity-bytes is required");
    };
    if ram_root.is_some() != ram_capacity_bytes.is_some() {
        return usage("--ram-root and --ram-capacity-bytes must be supplied together");
    }
    if let Err(err) =
        ucloud_noded::memory_fs::provision_memory_filesystem(&mount_root, hard_capacity_bytes)
    {
        eprintln!("ucloud-noded: prepare-memory-fs failed: {err}");
        return ExitCode::FAILURE;
    }
    if let (Some(root), Some(cap)) = (ram_root, ram_capacity_bytes) {
        if let Err(err) =
            ucloud_noded::memory_fs::provision_ram_filesystem(&root, cap, ram_swappable)
        {
            eprintln!("ucloud-noded: prepare-memory-fs RAM backing failed: {err}");
            return ExitCode::FAILURE;
        }
    }
    ExitCode::SUCCESS
}

fn main_host_reserved_cpus(mut args: impl Iterator<Item = String>) -> ExitCode {
    let Some(raw) = args.next() else {
        return usage("host-reserved-cpus requires a physical core count");
    };
    let Ok(reserved) = raw.parse::<usize>() else {
        return usage(&format!("invalid core count {raw}"));
    };
    let cores = ucloud_noded::dedicated::discover_physical_cores(
        std::path::Path::new("/sys/devices/system/cpu"),
        1,
    );
    let mut picked: Vec<u32> = cores
        .into_iter()
        .take(reserved)
        .flatten()
        .collect();
    picked.sort_unstable();
    picked.dedup();
    if picked.is_empty() {
        println!("0");
    } else {
        let joined: Vec<String> = picked.into_iter().map(|c| c.to_string()).collect();
        println!("{}", joined.join(","));
    }
    ExitCode::SUCCESS
}
