use std::path::Path;
use std::process::ExitCode;

use kr_relay::config::{DEFAULT_CONFIG_PATH, load_or_create};
use kr_relay::logging::init_logger;
use kr_relay::runtime::{RelayApp, build_tokio_runtime};
use tokio::sync::watch;

fn main() -> ExitCode {
    let config_path = Path::new(DEFAULT_CONFIG_PATH);
    let (config, created) = match load_or_create(config_path) {
        Ok(res) => res,
        Err(err) => {
            let mut stderr = std::io::stderr().lock();
            let _ = std::io::Write::write_fmt(&mut stderr, format_args!("kr-relay: {err}\n"));
            return ExitCode::FAILURE;
        }
    };

    if let Err(err) = init_logger(&config.logging) {
        let mut stderr = std::io::stderr().lock();
        let _ = std::io::Write::write_fmt(
            &mut stderr,
            format_args!("kr-relay: failed to initialize logger: {err}\n"),
        );
        return ExitCode::FAILURE;
    }

    if created {
        tracing::info!(
            path = DEFAULT_CONFIG_PATH,
            "Created default configuration file"
        );
    }

    let rt = match build_tokio_runtime(&config.runtime) {
        Ok(rt) => rt,
        Err(err) => {
            tracing::error!(error = %err, "Failed to build Tokio runtime");
            return ExitCode::FAILURE;
        }
    };

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let app = RelayApp::new(config);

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
