use std::path::{Path, PathBuf};
use std::process::ExitCode;

use kr_relay::config::{ConfigLoadStatus, DEFAULT_CONFIG_PATH, load_or_create};
use kr_relay::logging::init_logger;
use kr_relay::runtime::{RelayApp, build_tokio_runtime};
use tokio::sync::watch;

struct CliArgs {
    config_path: PathBuf,
    debug_packets: bool,
}

fn parse_cli_args() -> CliArgs {
    let mut config_path = PathBuf::from(DEFAULT_CONFIG_PATH);
    let mut debug_packets = false;
    let mut iter = std::env::args().skip(1);

    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "-debug" | "--debug" | "-d" | "--debug-packets" => debug_packets = true,
            "--config" => {
                if let Some(next) = iter.next() {
                    config_path = PathBuf::from(next);
                }
            }
            _ => {}
        }
    }

    CliArgs {
        config_path,
        debug_packets,
    }
}

fn main() -> ExitCode {
    let cli = parse_cli_args();
    let config_path: &Path = &cli.config_path;
    let (mut config, status) = match load_or_create(config_path) {
        Ok(res) => res,
        Err(err) => {
            let mut stderr = std::io::stderr().lock();
            let _ = std::io::Write::write_fmt(&mut stderr, format_args!("kr-relay: {err}\n"));
            return ExitCode::FAILURE;
        }
    };

    let limit_warning = config.sanitize_limits();

    if let Err(err) = init_logger(&config.logging) {
        let mut stderr = std::io::stderr().lock();
        let _ = std::io::Write::write_fmt(
            &mut stderr,
            format_args!("kr-relay: failed to initialize logger: {err}\n"),
        );
        return ExitCode::FAILURE;
    }

    if let Some(warning) = limit_warning {
        tracing::warn!("{warning}");
    }

    match status {
        ConfigLoadStatus::Created => {
            tracing::info!(
                path = %config_path.display(),
                "Created default configuration file"
            );
        }
        ConfigLoadStatus::Migrated { added, removed } => {
            tracing::info!(
                path = %config_path.display(),
                added = added.len(),
                removed = removed.len(),
                "Migrated configuration file"
            );
        }
        ConfigLoadStatus::Unchanged => {}
    }

    let rt = match build_tokio_runtime(&config.runtime) {
        Ok(rt) => rt,
        Err(err) => {
            tracing::error!(error = %err, "Failed to build Tokio runtime");
            return ExitCode::FAILURE;
        }
    };

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let app = RelayApp::new(config, cli.debug_packets);

    let result = rt.block_on(async move {
        let sig_tx = shutdown_tx.clone();
        tokio::spawn(async move {
            if tokio::signal::ctrl_c().await.is_ok() {
                tracing::info!("Received shutdown signal (Ctrl+C)");
                let _ = sig_tx.send(true);
            }
        });
        app.run(shutdown_rx).await
    });

    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            tracing::error!(error = %err, "kr-relay exited with error");
            ExitCode::FAILURE
        }
    }
}
