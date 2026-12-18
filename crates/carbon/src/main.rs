use std::process::ExitCode;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::Duration;

use go_carbon_rs::config::Config;
use go_carbon_rs::input;
use go_carbon_rs::metrics::{Metrics, MetricsServer, ReadyCheck, VERSION};
use go_carbon_rs::pipeline::{FlushOutcome, Pipeline, spawn_persister, unix_now};

const USAGE: &str = "\
Usage: go-carbon-rs [flags]

Flags:
  -config FILE               go-carbon TOML configuration (default: built-in defaults)
  -check-config              Validate configuration and schema files, then exit
  -config-print-default      Print the default configuration and exit
  -version                   Print version and exit
  -h, -help                  Show this help
";

#[derive(Debug, PartialEq, Eq)]
enum Action {
    Run { config: Option<String> },
    CheckConfig { config: Option<String> },
    PrintDefault,
    Version,
    Help,
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("go-carbon-rs: {error}");
            ExitCode::from(1)
        }
    }
}

fn run() -> Result<(), String> {
    let action = parse_args(std::env::args().skip(1))?;
    match action {
        Action::Help => {
            print!("{USAGE}");
            Ok(())
        }
        Action::Version => {
            println!("go-carbon-rs {VERSION} (oracle: go-graphite/go-carbon v0.19.1)");
            Ok(())
        }
        Action::PrintDefault => {
            print!("{}", Config::default_config_toml());
            Ok(())
        }
        Action::CheckConfig { config } => {
            let config =
                Config::load_with_env(config.as_deref()).map_err(|error| error.to_string())?;
            let schema_set = config.load_schemas()?;
            let receivers = config.receiver_specs().map_err(|error| error.to_string())?;
            print_config_warnings(&config);
            println!(
                "config OK: {} schema(s), {} aggregation rule(s), {} receiver(s), ClickHouse {}.{} at {}",
                schema_set.schemas.list.len(),
                schema_set.aggregations.rules.len(),
                receivers.len(),
                config.clickhouse.database,
                config.clickhouse.table,
                config.clickhouse.url
            );
            Ok(())
        }
        Action::Run { config } => run_server(config.as_deref()),
    }
}

fn parse_args(args: impl IntoIterator<Item = String>) -> Result<Action, String> {
    let mut config = None;
    let mut check = false;
    let mut print_default = false;
    let mut version = false;
    let mut help = false;
    let mut iter = args.into_iter();
    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "-config" | "--config" => {
                let value = iter
                    .next()
                    .ok_or_else(|| "flag -config requires a filename".to_string())?;
                config = Some(value);
            }
            "-check-config" | "--check-config" => check = true,
            "-config-print-default" | "--config-print-default" => print_default = true,
            "-version" | "--version" => version = true,
            "-h" | "-help" | "--help" => help = true,
            "-daemon" | "--daemon" | "-pidfile" | "--pidfile" => {
                return Err(format!(
                    "unsupported flag {arg}: daemon mode is out of scope; run under a supervisor"
                ));
            }
            "-cat"
            | "-print-file-list-cache"
            | "-check-policies"
            | "-print-inconsistent-metrics" => {
                return Err(format!(
                    "unsupported flag {arg}: Whisper file utilities are out of scope"
                ));
            }
            other if other.starts_with("-config=") => {
                config = Some(other["-config=".len()..].to_string());
            }
            other if other.starts_with("--config=") => {
                config = Some(other["--config=".len()..].to_string());
            }
            other if other.starts_with('-') => {
                return Err(format!("unknown flag {other}; run with -help for usage"));
            }
            other => return Err(format!("unexpected positional argument {other:?}")),
        }
    }
    if help {
        return Ok(Action::Help);
    }
    if version {
        return Ok(Action::Version);
    }
    if print_default && check {
        return Err("-config-print-default and -check-config cannot be combined".into());
    }
    if print_default {
        return Ok(Action::PrintDefault);
    }
    if check {
        return Ok(Action::CheckConfig { config });
    }
    Ok(Action::Run { config })
}

fn print_config_warnings(config: &Config) {
    for warning in config.compatibility_warnings() {
        eprintln!("go-carbon-rs: {warning}");
    }
}

fn run_server(config_path: Option<&str>) -> Result<(), String> {
    let config = Config::load_with_env(config_path).map_err(|error| error.to_string())?;
    let schema_set = config.load_schemas()?;
    print_config_warnings(&config);
    let metrics = Arc::new(Metrics::new());
    let pipeline = Pipeline::new(&config, schema_set, metrics.clone())?;

    // Start the HTTP server before preparing ClickHouse schema so `/readyz`
    // reports 503 (with the real reason) while ClickHouse is still starting
    // instead of the container appearing health-checkable without a listener.
    let metrics_server = match config.prometheus_listen() {
        Some(listen) => {
            let ready_pipeline = pipeline.clone();
            let ready: ReadyCheck = Arc::new(move || ready_pipeline.readiness());
            Some(MetricsServer::start_with_ready(
                listen,
                &config.prometheus.endpoint,
                config.prometheus.labels.clone(),
                metrics.clone(),
                Some(ready),
            )?)
        }
        None => None,
    };

    let applied = pipeline.prepare_schema_with_retries()?;
    if !applied.is_empty() {
        eprintln!(
            "go-carbon-rs: applied ClickHouse migrations: {}",
            applied.join(", ")
        );
    }

    let stop = Arc::new(AtomicBool::new(false));
    let _sigint = signal_hook::flag::register(signal_hook::consts::SIGINT, stop.clone())
        .map_err(|error| format!("cannot install SIGINT handler: {error}"))?;
    let _sigterm = signal_hook::flag::register(signal_hook::consts::SIGTERM, stop.clone())
        .map_err(|error| format!("cannot install SIGTERM handler: {error}"))?;

    let receivers = input::start_all(&config, pipeline.clone(), metrics.clone())?;
    let persister = spawn_persister(pipeline.clone(), stop.clone());

    let receiver_summary = receivers
        .receivers()
        .iter()
        .map(|receiver| format!("{}={}", receiver.name, receiver.addr))
        .collect::<Vec<_>>()
        .join(", ");
    let metrics_summary = metrics_server
        .as_ref()
        .map(|server| format!("http://{}{}", server.addr(), config.prometheus.endpoint))
        .unwrap_or_else(|| "disabled".into());
    eprintln!(
        "go-carbon-rs {VERSION}: ready [receivers: {receiver_summary}; metrics: {metrics_summary}; clickhouse: {}.{}]",
        config.clickhouse.database, config.clickhouse.table
    );

    while !stop.load(Ordering::Relaxed) {
        thread::sleep(Duration::from_millis(100));
    }

    eprintln!("go-carbon-rs: shutting down");
    receivers.stop();
    if let Some(server) = metrics_server {
        server.stop();
    }
    let _ = persister.join();

    let attempts = config.clickhouse.connect_retries.saturating_add(1);
    let mut last_error = String::new();
    let mut final_outcome = FlushOutcome::default();
    let mut flushed = false;
    for attempt in 1..=attempts {
        match pipeline.flush_once(unix_now()) {
            Ok(outcome) => {
                final_outcome.rows_written += outcome.rows_written;
                final_outcome.rows_dropped += outcome.rows_dropped;
                if pipeline.cache_len() == 0 {
                    flushed = true;
                    break;
                }
            }
            Err(error) => {
                last_error = error;
                if attempt < attempts {
                    eprintln!(
                        "go-carbon-rs: final flush failed (attempt {attempt}/{attempts}): {last_error}"
                    );
                    thread::sleep(config.clickhouse.connect_retry_interval);
                }
            }
        }
    }
    if !flushed && pipeline.cache_len() > 0 {
        let lost = pipeline.discard_pending();
        return Err(format!(
            "could not flush {lost} buffered point(s) on shutdown: {last_error}"
        ));
    }
    if final_outcome.rows_written > 0 {
        eprintln!(
            "go-carbon-rs: wrote {} final row(s) on shutdown",
            final_outcome.rows_written
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(args: &[&str]) -> Result<Action, String> {
        parse_args(args.iter().map(|value| (*value).to_string()))
    }

    #[test]
    fn parses_supported_flags() {
        assert_eq!(parse(&[]).unwrap(), Action::Run { config: None });
        assert_eq!(
            parse(&["-config", "/etc/go-carbon.conf"]).unwrap(),
            Action::Run {
                config: Some("/etc/go-carbon.conf".into())
            }
        );
        assert_eq!(
            parse(&["-config=/tmp/x.conf", "-check-config"]).unwrap(),
            Action::CheckConfig {
                config: Some("/tmp/x.conf".into())
            }
        );
        assert_eq!(parse(&["-version"]).unwrap(), Action::Version);
        assert_eq!(
            parse(&["-config-print-default"]).unwrap(),
            Action::PrintDefault
        );
        assert_eq!(parse(&["-help"]).unwrap(), Action::Help);
    }

    #[test]
    fn names_unsupported_flags() {
        let error = parse(&["-daemon"]).unwrap_err();
        assert!(error.contains("-daemon") && error.contains("daemon mode"));
        let error = parse(&["-cat", "/tmp/dump"]).unwrap_err();
        assert!(error.contains("Whisper file utilities"));
        assert!(parse(&["-unknown"]).is_err());
        assert!(parse(&["-config"]).is_err());
    }
}
