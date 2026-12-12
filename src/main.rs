use prokrust_connector_paimon::{CAPABILITIES, CONNECTION_SCHEMA, Paimon};
use prokrust_connector_sdk::controller::{ControllerProvider, run};
use prokrust_connector_sdk::{Result, provider_config, serve_from_files, source_config};

const RELEASE: &str = match option_env!("PROKRUST_BUILD_VERSION") {
    Some(release) => release,
    None => env!("CARGO_PKG_VERSION"),
};

fn main() -> std::process::ExitCode {
    let controller = std::env::args_os()
        .nth(1)
        .is_some_and(|arg| arg == "controller");
    let component = if controller {
        "connector-controller"
    } else {
        "connector-runtime"
    };
    // A panic can contain source data. Report its location without serializing the payload.
    std::panic::set_hook(Box::new(move |info| {
        let mut event = serde_json::json!({
            "level": "error", "component": component, "provider": "paimon",
            "message": "Connector panicked", "location": info.location().map(ToString::to_string)
        });
        let trace = std::backtrace::Backtrace::capture();
        if trace.status() == std::backtrace::BacktraceStatus::Captured {
            event["backtrace"] = trace.to_string().into();
        }
        eprintln!("{event}");
    }));
    match start(controller) {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            eprintln!(
                "{}",
                serde_json::json!({
                    "level": "error", "component": component, "provider": "paimon",
                    "message": error.to_string(), "reason": error.reason()
                })
            );
            std::process::ExitCode::FAILURE
        }
    }
}

#[tokio::main]
async fn start(controller: bool) -> Result<()> {
    // Dependencies enable both Rustls backends; choose before any client or
    // controller initialization can use Rustls' implicit provider selection.
    rustls::crypto::ring::default_provider()
        .install_default()
        .map_err(|_| {
            prokrust_connector_sdk::Failure::unavailable(
                "TLS_PROVIDER_UNAVAILABLE",
                "Could not install TLS provider",
            )
        })?;
    if controller {
        run(ControllerProvider {
            release: RELEASE,
            provider_id: "prokrust.ai/paimon",
            api_version: "apache.sources.prokrust.ai/v1beta1",
            kind: "PaimonConnection",
            plural: "paimonconnections",
            capabilities: CAPABILITIES,
            connection_schema: CONNECTION_SCHEMA,
        })
        .await
    } else {
        serve_from_files(
            Paimon::new(source_config()?, provider_config()?)?,
            Paimon::schemas()?,
            RELEASE,
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn startup_installs_crypto_provider_before_configuration() {
        const CHILD: &str = "PROKRUST_TLS_STARTUP_TEST_CHILD";
        if std::env::var_os(CHILD).is_some() {
            assert!(rustls::crypto::CryptoProvider::get_default().is_none());
            // Invoke the production entry point. Missing source configuration stops
            // before network access, but crypto selection must already be complete.
            assert_eq!(super::main(), std::process::ExitCode::FAILURE);
            assert!(rustls::crypto::CryptoProvider::get_default().is_some());
            let _ = rustls::ClientConfig::builder()
                .with_root_certificates(rustls::RootCertStore::empty())
                .with_no_client_auth();
            return;
        }

        // A separate process prevents other tests from installing the global
        // provider and masking missing or late initialization in main.
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "tests::startup_installs_crypto_provider_before_configuration",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .env_remove("PROKRUST_CONNECTOR_SOURCE_JSON")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "isolated startup failed:\n{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }
}
