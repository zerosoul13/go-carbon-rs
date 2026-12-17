use std::path::PathBuf;
use std::process::ExitCode;

use go_carbon_parity::{RunConfig, run};

const USAGE: &str = "\
Usage: go-carbon-parity --oracle-bin FILE --subject-bin FILE --whisperdump-bin FILE [options]

Black-box parity harness: runs the pinned Go go-carbon oracle and the Rust subject
side by side with the same inputs, then compares Whisper contents with ClickHouse rows.

Required:
  --oracle-bin FILE          go-carbon v0.19.1 oracle binary
  --subject-bin FILE         go-carbon-rs subject binary
  --whisperdump-bin FILE     Whisper dump helper built from scripts/oracle/whisperdump

Options:
  --clickhouse-url URL       ClickHouse HTTP endpoint (default: http://127.0.0.1:8123)
  --clickhouse-user USER     ClickHouse user
  --clickhouse-password PW   ClickHouse password
  --report FILE              Write the JSON parity report to FILE
  --work-dir DIR             Use DIR for scenario artifacts
  --keep-artifacts           Keep working directories and ClickHouse databases
  -h, -help, --help          Show this help
";

struct Args {
    oracle_bin: Option<PathBuf>,
    subject_bin: Option<PathBuf>,
    whisperdump_bin: Option<PathBuf>,
    clickhouse_url: String,
    clickhouse_user: Option<String>,
    clickhouse_password: Option<String>,
    report_path: Option<PathBuf>,
    work_dir: Option<PathBuf>,
    keep_artifacts: bool,
    help: bool,
}

fn parse_args(args: impl IntoIterator<Item = String>) -> Result<Args, String> {
    let mut parsed = Args {
        oracle_bin: None,
        subject_bin: None,
        whisperdump_bin: None,
        clickhouse_url: "http://127.0.0.1:8123".to_string(),
        clickhouse_user: None,
        clickhouse_password: None,
        report_path: None,
        work_dir: None,
        keep_artifacts: false,
        help: false,
    };
    let mut iter = args.into_iter();
    while let Some(arg) = iter.next() {
        let (flag, inline) = match arg.split_once('=') {
            Some((flag, value)) if flag.starts_with('-') => {
                (flag.to_string(), Some(value.to_string()))
            }
            _ => (arg.clone(), None),
        };
        let mut value_for = |flag: &str| -> Result<String, String> {
            if let Some(value) = inline.clone() {
                return Ok(value);
            }
            iter.next()
                .ok_or_else(|| format!("flag {flag} requires a value"))
        };
        match flag.as_str() {
            "-h" | "-help" | "--help" => parsed.help = true,
            "--oracle-bin" => parsed.oracle_bin = Some(PathBuf::from(value_for("--oracle-bin")?)),
            "--subject-bin" => {
                parsed.subject_bin = Some(PathBuf::from(value_for("--subject-bin")?))
            }
            "--whisperdump-bin" => {
                parsed.whisperdump_bin = Some(PathBuf::from(value_for("--whisperdump-bin")?))
            }
            "--clickhouse-url" => parsed.clickhouse_url = value_for("--clickhouse-url")?,
            "--clickhouse-user" => parsed.clickhouse_user = Some(value_for("--clickhouse-user")?),
            "--clickhouse-password" => {
                parsed.clickhouse_password = Some(value_for("--clickhouse-password")?)
            }
            "--report" => parsed.report_path = Some(PathBuf::from(value_for("--report")?)),
            "--work-dir" => parsed.work_dir = Some(PathBuf::from(value_for("--work-dir")?)),
            "--keep-artifacts" => parsed.keep_artifacts = true,
            other => {
                return Err(format!(
                    "unknown argument {other:?}; run with --help for usage"
                ));
            }
        }
    }
    Ok(parsed)
}

fn main() -> ExitCode {
    let args = match parse_args(std::env::args().skip(1)) {
        Ok(args) => args,
        Err(error) => {
            eprintln!("go-carbon-parity: {error}");
            return ExitCode::from(2);
        }
    };
    if args.help {
        print!("{USAGE}");
        return ExitCode::SUCCESS;
    }
    let required = |value: Option<PathBuf>, flag: &str| -> Result<PathBuf, String> {
        value.ok_or_else(|| format!("missing required flag {flag}"))
    };
    let config = match (
        required(args.oracle_bin, "--oracle-bin"),
        required(args.subject_bin, "--subject-bin"),
        required(args.whisperdump_bin, "--whisperdump-bin"),
    ) {
        (Ok(oracle_bin), Ok(subject_bin), Ok(whisperdump_bin)) => RunConfig {
            oracle_bin,
            subject_bin,
            whisperdump_bin,
            clickhouse_url: args.clickhouse_url,
            clickhouse_user: args.clickhouse_user,
            clickhouse_password: args.clickhouse_password,
            report_path: args.report_path,
            work_dir: args.work_dir,
            keep_artifacts: args.keep_artifacts,
        },
        (Err(error), _, _) | (_, Err(error), _) | (_, _, Err(error)) => {
            eprintln!("go-carbon-parity: {error}");
            return ExitCode::from(2);
        }
    };

    let report = match run(&config) {
        Ok(report) => report,
        Err(error) => {
            eprintln!("go-carbon-parity: {error}");
            return ExitCode::from(1);
        }
    };

    println!(
        "oracle go-carbon {} ({}) reference_now={}",
        report.oracle, report.oracle_commit, report.reference_now
    );
    for scenario in &report.scenarios {
        println!(
            "[{}] {} ({}, expected={}, oracle={}, subject={})",
            scenario.status,
            scenario.name,
            scenario.scope,
            scenario.expected_series,
            scenario.oracle_series,
            scenario.subject_series
        );
        for difference in &scenario.differences {
            println!("  {}: {}", difference.kind, difference.counterexample);
        }
    }
    println!(
        "summary: in_contract={}/{} passed, failed={}, documented_differences={}, unexpected_differences={}",
        report.summary.in_contract_passed,
        report.summary.in_contract_scenarios,
        report.summary.in_contract_failed,
        report.summary.documented_differences,
        report.summary.unexpected_differences
    );
    if report.summary.unexpected_differences > 0 || report.summary.in_contract_failed > 0 {
        ExitCode::from(1)
    } else {
        ExitCode::SUCCESS
    }
}
