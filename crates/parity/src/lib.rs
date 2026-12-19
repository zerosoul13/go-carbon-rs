//! Black-box parity harness for `go-carbon-rs` against the upstream Go oracle.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::io::Write;
use std::net::{TcpListener, TcpStream, UdpSocket};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use ureq::Agent;

pub const ORACLE_VERSION: &str = "v0.19.1";
pub const ORACLE_COMMIT: &str = "9a857e8fb988b2ca75d15669d789f617ab014328";
const SINGLE_ARCHIVE_SCHEMA: &str = "[default]\npattern = .*\nretentions = 60s:1h\n";
const MULTI_ARCHIVE_SCHEMA: &str = "[default]\npattern = .*\nretentions = 60s:1h,300s:1d\n";
const STORAGE_AGGREGATION: &str = r#"[average]
pattern = ^multi\.avg\.
xFilesFactor = 0.5
aggregationMethod = average

[sum]
pattern = ^multi\.sum\.
xFilesFactor = 0.5
aggregationMethod = sum

[min]
pattern = ^multi\.min\.
xFilesFactor = 0.5
aggregationMethod = min

[max]
pattern = ^multi\.max\.
xFilesFactor = 0.5
aggregationMethod = max

[last]
pattern = ^multi\.last\.
xFilesFactor = 0.5
aggregationMethod = last

[avg-alias]
pattern = ^multi\.avgalias\.
xFilesFactor = 0.5
aggregationMethod = avg

[boundary]
pattern = ^multi\.boundary\.
xFilesFactor = 0.6
aggregationMethod = average

[strict]
pattern = ^multi\.strict\.
xFilesFactor = 0.8
aggregationMethod = average

[half]
pattern = ^multi\.half\.
xFilesFactor = 0.5
aggregationMethod = average
"#;

#[derive(Debug, Clone)]
pub struct RunConfig {
    pub oracle_bin: PathBuf,
    pub subject_bin: PathBuf,
    pub whisperdump_bin: PathBuf,
    pub clickhouse_url: String,
    pub clickhouse_user: Option<String>,
    pub clickhouse_password: Option<String>,
    pub report_path: Option<PathBuf>,
    pub work_dir: Option<PathBuf>,
    pub keep_artifacts: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct PointKey {
    pub timestamp: i64,
    pub value_bits: u64,
}

impl PointKey {
    fn new(timestamp: i64, value: f64) -> Self {
        Self {
            timestamp,
            value_bits: value.to_bits(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Difference {
    pub metric: String,
    pub kind: String,
    pub expected: Option<Vec<PointKey>>,
    pub oracle: Vec<PointKey>,
    pub subject: Vec<PointKey>,
    pub counterexample: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScenarioResult {
    pub name: String,
    pub scope: String,
    pub description: String,
    pub expected_series: usize,
    pub oracle_series: usize,
    pub subject_series: usize,
    pub status: String,
    pub differences: Vec<Difference>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Summary {
    pub in_contract_scenarios: usize,
    pub in_contract_passed: usize,
    pub in_contract_failed: usize,
    pub documented_differences: usize,
    pub unexpected_differences: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Report {
    pub schema_version: u32,
    pub oracle: String,
    pub oracle_commit: String,
    pub reference_now: i64,
    pub scenarios: Vec<ScenarioResult>,
    pub deliberate_differences: Vec<Difference>,
    pub unexpected_differences: Vec<Difference>,
    pub summary: Summary,
}

#[derive(Debug, Clone, Copy)]
enum ExpectedSubject {
    Empty,
    Single {
        metric: &'static str,
        timestamp_offset: i64,
        value: f64,
    },
}

#[derive(Debug, Clone)]
struct ScenarioSpec {
    name: &'static str,
    scope: &'static str,
    description: &'static str,
    prefixes: &'static [&'static str],
    expected_subject: Option<ExpectedSubject>,
}

const SCENARIOS: &[ScenarioSpec] = &[
    ScenarioSpec {
        name: "tcp_plaintext_values",
        scope: "in_contract",
        description: "TCP plaintext values, Go float forms, negative zero, and infinities",
        prefixes: &["tcp.basic.", "tcp.float.", "tcp.edge."],
        expected_subject: None,
    },
    ScenarioSpec {
        name: "tcp_alignment_and_duplicates",
        scope: "in_contract",
        description: "Epoch alignment and newest-timestamp/last-input duplicate resolution",
        prefixes: &["tcp.align.", "tcp.repeat"],
        expected_subject: None,
    },
    ScenarioSpec {
        name: "tcp_future_timestamp",
        scope: "in_contract",
        description: "A future timestamp within retention is stored and aligned",
        prefixes: &["tcp.future"],
        expected_subject: None,
    },
    ScenarioSpec {
        name: "udp_plaintext",
        scope: "in_contract",
        description: "UDP lines, invalid lines, and a trailing fragment without newline",
        prefixes: &["udp.one", "udp.after", "udp.two", "udp.trailing"],
        expected_subject: None,
    },
    ScenarioSpec {
        name: "pickle_protocols_0_to_5",
        scope: "in_contract",
        description: "Python pickle protocols 0 through 5 over the framed pickle listener",
        prefixes: &[
            "pickle.p0",
            "pickle.p1",
            "pickle.p2",
            "pickle.p3",
            "pickle.p4",
            "pickle.p5",
        ],
        expected_subject: None,
    },
    ScenarioSpec {
        name: "pickle_multi_series_and_merges",
        scope: "in_contract",
        description: "Multi-point series, duplicate timestamps, repeated series names, and tuple top level",
        prefixes: &[
            "pickle.multi",
            "pickle.merge",
            "pickle.other",
            "pickle.tuple",
        ],
        expected_subject: None,
    },
    ScenarioSpec {
        name: "pickle_strings_and_skips",
        scope: "in_contract",
        description: "Numeric strings, NaN/Inf skipping, and rejected malformed shapes",
        prefixes: &["pickle.strings", "pickle.skips", "pickle.bad"],
        expected_subject: None,
    },
    ScenarioSpec {
        name: "tags_normalization",
        scope: "in_contract",
        description: "go-carbon tagged metric ordering, duplicate-key resolution, and invalid segments",
        prefixes: &["tags.multi", "tags.dup", "tags.invalid"],
        expected_subject: None,
    },
    ScenarioSpec {
        name: "metric_name_normalization",
        scope: "in_contract",
        description: "Untagged names map to the Whisper-path identity Graphite exposes: empty dot segments collapse, leading dots drop, slashes become dots, trailing dots stay",
        prefixes: &["edge.name."],
        expected_subject: None,
    },
    ScenarioSpec {
        name: "invalid_inputs_and_retention_drops",
        scope: "in_contract",
        description: "Malformed plaintext, trailing TCP fragments, out-of-retention-only series, and bad frames produce no stored points",
        prefixes: &[
            "tcp.invalid.",
            "tcp.trailing",
            "tcp.retention.old",
            "udp.bad",
            "pickle.bad",
            "tags.invalid",
        ],
        expected_subject: None,
    },
    ScenarioSpec {
        name: "pickle_protocol0_unicode_metric_name",
        scope: "deliberate_difference",
        description: "Protocol 0 UNICODE (V) encodes non-ASCII as raw Latin-1; Rust decodes 0xfc to UTF-8 ü while upstream og-rek replaces it with U+FFFD (protocol 2+ UTF-8 names match)",
        prefixes: &["pk4.p0."],
        expected_subject: None,
    },
    ScenarioSpec {
        name: "pickle_negative_integer_value",
        scope: "deliberate_difference",
        description: "Upstream og-rek decodes BININT -1 as 4294967295; Rust preserves -1",
        prefixes: &["deliberate.negative_value"],
        expected_subject: Some(ExpectedSubject::Single {
            metric: "deliberate.negative_value",
            timestamp_offset: -120,
            value: -1.0,
        }),
    },
    ScenarioSpec {
        name: "pickle_negative_timestamp",
        scope: "deliberate_difference",
        description: "Upstream wraps a negative timestamp to uint32 and creates an empty Whisper file; Rust rejects the frame",
        prefixes: &["deliberate.negative_timestamp"],
        expected_subject: Some(ExpectedSubject::Empty),
    },
    ScenarioSpec {
        name: "pickle_bigint_value_2p63",
        scope: "deliberate_difference",
        description: "Upstream wraps value 2**63 to int64 (-9.223372036854776e18); Rust preserves 9.223372036854776e18",
        prefixes: &["deliberate.pk.val.pos63$"],
        expected_subject: Some(ExpectedSubject::Single {
            metric: "deliberate.pk.val.pos63",
            timestamp_offset: -120,
            value: 9.223372036854776e18,
        }),
    },
    ScenarioSpec {
        name: "pickle_bigint_value_2p64m1",
        scope: "deliberate_difference",
        description: "Upstream truncates value 2**64-1 to int64 (-1.0); Rust preserves 1.8446744073709552e19",
        prefixes: &["deliberate.pk.val.pos64m1$"],
        expected_subject: Some(ExpectedSubject::Single {
            metric: "deliberate.pk.val.pos64m1",
            timestamp_offset: -120,
            value: 1.8446744073709552e19,
        }),
    },
    ScenarioSpec {
        name: "pickle_bigint_value_2p64",
        scope: "deliberate_difference",
        description: "Upstream truncates value 2**64 to int64 (0.0); Rust preserves 1.8446744073709552e19",
        prefixes: &["deliberate.pk.val.pos64$"],
        expected_subject: Some(ExpectedSubject::Single {
            metric: "deliberate.pk.val.pos64",
            timestamp_offset: -120,
            value: 1.8446744073709552e19,
        }),
    },
    ScenarioSpec {
        name: "pickle_bigint_value_2p100",
        scope: "deliberate_difference",
        description: "Upstream truncates value 2**100 to int64 (0.0); Rust preserves 1.2676506002282294e30",
        prefixes: &["deliberate.pk.val.pos100$"],
        expected_subject: Some(ExpectedSubject::Single {
            metric: "deliberate.pk.val.pos100",
            timestamp_offset: -120,
            value: 1.2676506002282294e30,
        }),
    },
    ScenarioSpec {
        name: "pickle_bigint_value_neg2p100",
        scope: "deliberate_difference",
        description: "Upstream truncates value -2**100 to int64 (0.0); Rust preserves -1.2676506002282294e30",
        prefixes: &["deliberate.pk.val.neg100$"],
        expected_subject: Some(ExpectedSubject::Single {
            metric: "deliberate.pk.val.neg100",
            timestamp_offset: -120,
            value: -1.2676506002282294e30,
        }),
    },
    ScenarioSpec {
        name: "pickle_bigint_timestamp_2p64",
        scope: "deliberate_difference",
        description: "Upstream wraps timestamp 2**64 + T to in-retention int64 time and stores it; Rust rejects the frame",
        prefixes: &["deliberate.pk.ts.huge64$"],
        expected_subject: Some(ExpectedSubject::Empty),
    },
    ScenarioSpec {
        name: "pickle_bigint_timestamp_2p100",
        scope: "deliberate_difference",
        description: "Upstream wraps timestamp 2**100 + T to in-retention int64 time and stores it; Rust rejects the frame",
        prefixes: &["deliberate.pk.ts.big100$"],
        expected_subject: Some(ExpectedSubject::Empty),
    },
    ScenarioSpec {
        name: "retention_boundary_upstream_quirk",
        scope: "deliberate_difference",
        description: "Upstream go-whisper drops an entire batch when the oldest point is outside retention; Rust keeps in-retention points",
        prefixes: &["deliberate.retention_boundary"],
        expected_subject: Some(ExpectedSubject::Single {
            metric: "deliberate.retention_boundary",
            timestamp_offset: -120,
            value: 1.0,
        }),
    },
];

type ScenarioOutcome = (Vec<ScenarioResult>, Vec<Difference>, Vec<Difference>);

pub fn run(config: &RunConfig) -> Result<Report, String> {
    let reference_now = unix_now();
    let base = reference_now - reference_now % 60;
    let work_root = make_work_root(config)?;
    validate_binaries(config)?;
    let outcome = (|| -> Result<ScenarioOutcome, String> {
        let core = run_core(config, &work_root, reference_now, base)?;
        let multi = run_storage_aggregation(config, &work_root, reference_now, base)?;
        let mut scenarios = core;
        scenarios.push(multi.scenario);
        let mut deliberate = Vec::new();
        let mut unexpected = Vec::new();
        for scenario in &scenarios {
            if scenario.scope == "deliberate_difference" {
                for difference in &scenario.differences {
                    if scenario.status == "fail" || difference.kind == "subject_behavior_drift" {
                        unexpected.push(difference.clone());
                    } else {
                        deliberate.push(difference.clone());
                    }
                }
            } else if scenario.status != "pass" {
                unexpected.extend(scenario.differences.iter().cloned());
            }
        }
        unexpected.extend(multi.unexpected);
        Ok((scenarios, deliberate, unexpected))
    })();
    match outcome {
        Ok((scenarios, deliberate_differences, unexpected_differences)) => {
            let in_contract: Vec<&ScenarioResult> = scenarios
                .iter()
                .filter(|scenario| scenario.scope == "in_contract")
                .collect();
            let passed = in_contract
                .iter()
                .filter(|scenario| scenario.status == "pass")
                .count();
            let summary = Summary {
                in_contract_scenarios: in_contract.len(),
                in_contract_passed: passed,
                in_contract_failed: in_contract.len().saturating_sub(passed),
                documented_differences: deliberate_differences.len(),
                unexpected_differences: unexpected_differences.len(),
            };
            let unexpected_count = summary.unexpected_differences;
            let report = Report {
                schema_version: 1,
                oracle: ORACLE_VERSION.to_string(),
                oracle_commit: ORACLE_COMMIT.to_string(),
                reference_now,
                scenarios,
                deliberate_differences,
                unexpected_differences,
                summary,
            };
            if let Some(path) = &config.report_path {
                if let Some(parent) = path
                    .parent()
                    .filter(|parent| !parent.as_os_str().is_empty())
                {
                    fs::create_dir_all(parent)
                        .map_err(|error| format!("cannot create report directory: {error}"))?;
                }
                let json = serde_json::to_vec_pretty(&report)
                    .map_err(|error| format!("cannot serialize parity report: {error}"))?;
                fs::write(path, json).map_err(|error| {
                    format!("cannot write parity report {}: {error}", path.display())
                })?;
            }
            if unexpected_count == 0 && !config.keep_artifacts {
                let _ = fs::remove_dir_all(&work_root);
            }
            Ok(report)
        }
        Err(error) => {
            let _ = fs::write(work_root.join("error.txt"), format!("{error}\n"));
            Err(format!("{error} (artifacts: {})", work_root.display()))
        }
    }
}

fn validate_binaries(config: &RunConfig) -> Result<(), String> {
    for (label, path) in [
        ("oracle binary", &config.oracle_bin),
        ("subject binary", &config.subject_bin),
        ("whisperdump binary", &config.whisperdump_bin),
    ] {
        if !path.is_file() {
            return Err(format!("{label} not found: {}", path.display()));
        }
    }
    Ok(())
}

fn make_work_root(config: &RunConfig) -> Result<PathBuf, String> {
    let root = match &config.work_dir {
        Some(path) => path.clone(),
        None => {
            let nanos = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|duration| duration.as_nanos())
                .unwrap_or_default();
            std::env::temp_dir().join(format!("go-carbon-parity-{}-{nanos}", std::process::id()))
        }
    };
    fs::create_dir_all(&root).map_err(|error| {
        format!(
            "cannot create parity work directory {}: {error}",
            root.display()
        )
    })?;
    Ok(root)
}

fn unix_now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_secs() as i64)
        .unwrap_or(0)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct DumpSeries {
    name: String,
    #[serde(default)]
    points: Vec<DumpPoint>,
    #[serde(default)]
    archives: Vec<DumpArchive>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct DumpPoint {
    timestamp: i64,
    value_bits: String,
    #[serde(default)]
    value: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct DumpArchive {
    seconds_per_point: i64,
    #[serde(default)]
    points: Vec<DumpPoint>,
}

struct PairOutput {
    dump: Vec<DumpSeries>,
    subject: BTreeMap<String, Vec<PointKey>>,
    subject_rollups: BTreeMap<(String, u32), Vec<PointKey>>,
}

impl PairOutput {
    fn oracle_map(&self, archive_index: usize) -> BTreeMap<String, Vec<PointKey>> {
        let mut map = BTreeMap::new();
        for series in &self.dump {
            let points = series
                .archives
                .get(archive_index)
                .map(|archive| archive.points.as_slice())
                .unwrap_or(series.points.as_slice());
            let converted = points_to_keys(points);
            if !converted.is_empty() {
                map.insert(series.name.clone(), converted);
            }
        }
        map
    }

    fn oracle_all_names(&self) -> BTreeSet<String> {
        self.dump.iter().map(|series| series.name.clone()).collect()
    }
}

fn points_to_keys(points: &[DumpPoint]) -> Vec<PointKey> {
    let mut out: Vec<PointKey> = points
        .iter()
        .filter_map(|point| {
            point
                .value_bits
                .parse::<u64>()
                .ok()
                .map(|value_bits| PointKey {
                    timestamp: point.timestamp,
                    value_bits,
                })
        })
        .collect();
    out.sort();
    out
}

struct ClickHouse {
    base_url: String,
    user: Option<String>,
    password: Option<String>,
    agent: Agent,
}

impl ClickHouse {
    fn new(url: &str, user: Option<String>, password: Option<String>) -> Result<Self, String> {
        let base_url = url.trim().trim_end_matches('/').to_string();
        if !base_url.starts_with("http://") {
            return Err(format!("ClickHouse URL must start with http://: {url:?}"));
        }
        let agent_config = Agent::config_builder()
            .timeout_global(Some(Duration::from_secs(20)))
            .http_status_as_error(false)
            .build();
        Ok(Self {
            base_url,
            user,
            password,
            agent: Agent::new_with_config(agent_config),
        })
    }

    fn execute(&self, sql: &str) -> Result<String, String> {
        let url = format!("{}/", self.base_url);
        let mut request = self
            .agent
            .post(&url)
            .content_type("text/plain; charset=utf-8");
        if let Some(user) = &self.user {
            request = request.header("X-ClickHouse-User", user.as_str());
        }
        if let Some(password) = &self.password {
            request = request.header("X-ClickHouse-Key", password.as_str());
        }
        let mut response = request
            .send(sql.as_bytes())
            .map_err(|error| format!("ClickHouse request failed: {error}"))?;
        let status = response.status().as_u16();
        let text = response.body_mut().read_to_string().unwrap_or_default();
        if status >= 400 {
            return Err(format!("ClickHouse HTTP {status}: {}", text.trim()));
        }
        Ok(text)
    }
}

struct PortReservation {
    oracle_tcp_udp: u16,
    oracle_pickle: u16,
    subject_tcp_udp: u16,
    subject_pickle: u16,
    _tcp: Vec<TcpListener>,
    _udp: Vec<UdpSocket>,
}

impl PortReservation {
    fn reserve() -> Result<Self, String> {
        let oracle_tcp = TcpListener::bind(("127.0.0.1", 0))
            .map_err(|error| format!("cannot reserve oracle TCP port: {error}"))?;
        let oracle_tcp_udp = oracle_tcp
            .local_addr()
            .map_err(|error| format!("cannot read oracle TCP port: {error}"))?
            .port();
        let oracle_udp = UdpSocket::bind(("127.0.0.1", oracle_tcp_udp))
            .map_err(|error| format!("cannot reserve oracle UDP port: {error}"))?;
        let subject_tcp = TcpListener::bind(("127.0.0.1", 0))
            .map_err(|error| format!("cannot reserve subject TCP port: {error}"))?;
        let subject_tcp_udp = subject_tcp
            .local_addr()
            .map_err(|error| format!("cannot read subject TCP port: {error}"))?
            .port();
        let subject_udp = UdpSocket::bind(("127.0.0.1", subject_tcp_udp))
            .map_err(|error| format!("cannot reserve subject UDP port: {error}"))?;
        let oracle_pickle = TcpListener::bind(("127.0.0.1", 0))
            .map_err(|error| format!("cannot reserve oracle pickle port: {error}"))?;
        let oracle_pickle = oracle_pickle
            .local_addr()
            .map_err(|error| format!("cannot read oracle pickle port: {error}"))?
            .port();
        let subject_pickle = TcpListener::bind(("127.0.0.1", 0))
            .map_err(|error| format!("cannot reserve subject pickle port: {error}"))?;
        let subject_pickle = subject_pickle
            .local_addr()
            .map_err(|error| format!("cannot read subject pickle port: {error}"))?
            .port();
        Ok(Self {
            oracle_tcp_udp,
            oracle_pickle,
            subject_tcp_udp,
            subject_pickle,
            _tcp: vec![oracle_tcp, subject_tcp],
            _udp: vec![oracle_udp, subject_udp],
        })
    }
}

struct PairEnv {
    oracle_whisper_dir: PathBuf,
    oracle_pickle: u16,
    subject_pickle: u16,
    oracle_tcp: u16,
    oracle_udp: u16,
    subject_tcp: u16,
    subject_udp: u16,
    oracle: Option<Child>,
    subject: Option<Child>,
    clickhouse: ClickHouse,
    db: String,
    keep_database: bool,
    db_dropped: bool,
}

impl PairEnv {
    fn start(
        config: &RunConfig,
        work_dir: &Path,
        name: &str,
        schema: &str,
        aggregation: Option<&str>,
    ) -> Result<Self, String> {
        if work_dir.exists() {
            fs::remove_dir_all(work_dir).map_err(|error| {
                format!(
                    "cannot clear parity work directory {}: {error}",
                    work_dir.display()
                )
            })?;
        }
        let oracle_dir = work_dir.join("oracle");
        let subject_dir = work_dir.join("subject");
        let oracle_whisper_dir = oracle_dir.join("whisper");
        fs::create_dir_all(&oracle_whisper_dir)
            .map_err(|error| format!("cannot create oracle whisper directory: {error}"))?;
        fs::create_dir_all(oracle_dir.join("tags"))
            .map_err(|error| format!("cannot create oracle tags directory: {error}"))?;
        fs::create_dir_all(&subject_dir)
            .map_err(|error| format!("cannot create subject work directory: {error}"))?;

        let oracle_schema = oracle_dir.join("storage-schemas.conf");
        let subject_schema = subject_dir.join("storage-schemas.conf");
        fs::write(&oracle_schema, schema)
            .map_err(|error| format!("cannot write oracle schema: {error}"))?;
        fs::write(&subject_schema, schema)
            .map_err(|error| format!("cannot write subject schema: {error}"))?;
        let oracle_aggregation = oracle_dir.join("storage-aggregation.conf");
        let subject_aggregation = subject_dir.join("storage-aggregation.conf");
        let aggregation_paths = if let Some(text) = aggregation {
            fs::write(&oracle_aggregation, text)
                .map_err(|error| format!("cannot write oracle aggregation: {error}"))?;
            fs::write(&subject_aggregation, text)
                .map_err(|error| format!("cannot write subject aggregation: {error}"))?;
            (
                Some(oracle_aggregation.as_path()),
                Some(subject_aggregation.as_path()),
            )
        } else {
            (None, None)
        };

        let ports = PortReservation::reserve()?;
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|duration| duration.as_nanos())
            .map_err(|error| format!("system clock before Unix epoch: {error}"))?;
        let db = format!(
            "go_carbon_parity_{}_{}_{name}",
            std::process::id(),
            nanos % 1_000_000_000
        );
        let oracle_conf = oracle_dir.join("go-carbon.conf");
        let subject_conf = subject_dir.join("go-carbon.conf");
        let oracle_conf_text = oracle_config(
            &oracle_whisper_dir,
            &oracle_schema,
            aggregation_paths.0,
            &oracle_dir.join("tags"),
            ports.oracle_tcp_udp,
            ports.oracle_pickle,
        );
        let subject_conf_text = subject_config(
            &oracle_whisper_dir,
            &subject_schema,
            aggregation_paths.1,
            &oracle_dir.join("tags"),
            ports.subject_tcp_udp,
            ports.subject_pickle,
            SubjectClickHouse {
                url: &config.clickhouse_url,
                database: &db,
                user: config.clickhouse_user.as_deref(),
                password: config.clickhouse_password.as_deref(),
            },
        );
        fs::write(&oracle_conf, oracle_conf_text)
            .map_err(|error| format!("cannot write oracle config: {error}"))?;
        fs::write(&subject_conf, subject_conf_text)
            .map_err(|error| format!("cannot write subject config: {error}"))?;
        let oracle_tcp = ports.oracle_tcp_udp;
        let oracle_udp = ports.oracle_tcp_udp;
        let oracle_pickle = ports.oracle_pickle;
        let subject_tcp = ports.subject_tcp_udp;
        let subject_udp = ports.subject_tcp_udp;
        let subject_pickle = ports.subject_pickle;
        drop(ports);

        let clickhouse = ClickHouse::new(
            &config.clickhouse_url,
            config.clickhouse_user.clone(),
            config.clickhouse_password.clone(),
        )?;
        clickhouse.execute(&format!("DROP DATABASE IF EXISTS {db} SYNC"))?;
        clickhouse.execute(&format!("CREATE DATABASE {db}"))?;

        let oracle_log_path = oracle_dir.join("oracle.log");
        let subject_log_path = subject_dir.join("subject.log");
        let oracle_log = File::create(&oracle_log_path)
            .map_err(|error| format!("cannot create oracle log: {error}"))?;
        let subject_log = File::create(&subject_log_path)
            .map_err(|error| format!("cannot create subject log: {error}"))?;
        let oracle = Command::new(&config.oracle_bin)
            .arg("-config")
            .arg(&oracle_conf)
            .stdin(Stdio::null())
            .stdout(Stdio::from(
                oracle_log.try_clone().map_err(|error| error.to_string())?,
            ))
            .stderr(Stdio::from(oracle_log))
            .spawn()
            .map_err(|error| {
                format!(
                    "cannot start oracle {}: {error}",
                    config.oracle_bin.display()
                )
            })?;
        let subject = Command::new(&config.subject_bin)
            .arg("-config")
            .arg(&subject_conf)
            .stdin(Stdio::null())
            .stdout(Stdio::from(
                subject_log.try_clone().map_err(|error| error.to_string())?,
            ))
            .stderr(Stdio::from(subject_log))
            .spawn()
            .map_err(|error| {
                format!(
                    "cannot start subject {}: {error}",
                    config.subject_bin.display()
                )
            })?;

        let mut env = Self {
            oracle_whisper_dir,
            oracle_pickle,
            subject_pickle,
            oracle_tcp,
            oracle_udp,
            subject_tcp,
            subject_udp,
            oracle: Some(oracle),
            subject: Some(subject),
            clickhouse,
            db,
            keep_database: config.keep_artifacts,
            db_dropped: false,
        };
        env.wait_ready(&oracle_log_path, &subject_log_path)?;
        Ok(env)
    }

    fn wait_ready(&mut self, oracle_log: &Path, subject_log: &Path) -> Result<(), String> {
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            if let Some(child) = self.oracle.as_mut()
                && let Some(status) = child.try_wait().map_err(|error| error.to_string())?
            {
                return Err(format!(
                    "oracle exited during startup ({status}): {}",
                    tail_file(oracle_log)
                ));
            }
            if let Some(child) = self.subject.as_mut()
                && let Some(status) = child.try_wait().map_err(|error| error.to_string())?
            {
                return Err(format!(
                    "subject exited during startup ({status}): {}",
                    tail_file(subject_log)
                ));
            }
            let oracle_ready = TcpStream::connect(("127.0.0.1", self.oracle_tcp)).is_ok()
                && TcpStream::connect(("127.0.0.1", self.oracle_pickle)).is_ok();
            let subject_ready = TcpStream::connect(("127.0.0.1", self.subject_tcp)).is_ok()
                && TcpStream::connect(("127.0.0.1", self.subject_pickle)).is_ok();
            if oracle_ready && subject_ready {
                return Ok(());
            }
            if Instant::now() >= deadline {
                return Err(format!(
                    "timed out waiting for listeners; oracle log: {}; subject log: {}",
                    tail_file(oracle_log),
                    tail_file(subject_log)
                ));
            }
            thread::sleep(Duration::from_millis(50));
        }
    }

    fn wait_quiescent(&self) -> Result<(), String> {
        let started = Instant::now();
        let deadline = started + Duration::from_secs(25);
        let mut last = (usize::MAX, usize::MAX);
        let mut stable = 0usize;
        loop {
            thread::sleep(Duration::from_millis(200));
            let rows = self.subject_row_count()?;
            let files = count_whisper_files(&self.oracle_whisper_dir)?;
            if (rows, files) == last {
                stable += 1;
            } else {
                stable = 0;
                last = (rows, files);
            }
            if started.elapsed() >= Duration::from_millis(1200) && stable >= 4 {
                return Ok(());
            }
            if Instant::now() >= deadline {
                return Err(format!(
                    "timed out waiting for parity data to settle (rows={rows}, whisper_files={files})"
                ));
            }
        }
    }

    fn subject_row_count(&self) -> Result<usize, String> {
        let raw = self
            .clickhouse
            .execute(&format!("SELECT count() FROM {}.metrics FINAL", self.db))?;
        let rollups = self.clickhouse.execute(&format!(
            "SELECT count() FROM {}.metrics_rollups FINAL",
            self.db
        ))?;
        let raw = raw
            .trim()
            .parse::<usize>()
            .map_err(|error| format!("cannot parse ClickHouse row count {raw:?}: {error}"))?;
        let rollups = rollups.trim().parse::<usize>().map_err(|error| {
            format!("cannot parse ClickHouse rollup count {rollups:?}: {error}")
        })?;
        Ok(raw + rollups)
    }

    fn finish(&mut self, config: &RunConfig, now: i64) -> Result<PairOutput, String> {
        if let Some(child) = self.oracle.as_mut() {
            terminate_child(child)?;
        }
        if let Some(child) = self.subject.as_mut() {
            terminate_child(child)?;
        }
        self.oracle = None;
        self.subject = None;
        let dump_text = Command::new(&config.whisperdump_bin)
            .arg("-root")
            .arg(&self.oracle_whisper_dir)
            .arg("-now")
            .arg(now.to_string())
            .output()
            .map_err(|error| format!("cannot run whisperdump: {error}"))?;
        if !dump_text.status.success() {
            return Err(format!(
                "whisperdump failed ({}): {}",
                dump_text.status,
                String::from_utf8_lossy(&dump_text.stderr).trim()
            ));
        }
        let dump: Vec<DumpSeries> = serde_json::from_slice(&dump_text.stdout)
            .map_err(|error| format!("cannot parse whisperdump JSON: {error}"))?;
        let subject_sql = format!(
            "SELECT metric, toUnixTimestamp(timestamp), reinterpretAsUInt64(value) FROM {}.metrics FINAL ORDER BY metric, timestamp FORMAT TabSeparated",
            self.db
        );
        let text = self.clickhouse.execute(&subject_sql)?;
        let subject = parse_subject_rows(&text)?;
        let rollup_sql = format!(
            "SELECT metric, step, toUnixTimestamp(timestamp), reinterpretAsUInt64(value) FROM {}.metrics_rollups FINAL ORDER BY metric, step, timestamp FORMAT TabSeparated",
            self.db
        );
        let rollup_text = self.clickhouse.execute(&rollup_sql)?;
        let subject_rollups = parse_rollup_rows(&rollup_text)?;
        if !self.keep_database && !self.db_dropped {
            self.clickhouse
                .execute(&format!("DROP DATABASE IF EXISTS {} SYNC", self.db))?;
            self.db_dropped = true;
        }
        Ok(PairOutput {
            dump,
            subject,
            subject_rollups,
        })
    }
}

impl Drop for PairEnv {
    fn drop(&mut self) {
        if let Some(child) = self.oracle.as_mut() {
            let _ = terminate_child(child);
        }
        if let Some(child) = self.subject.as_mut() {
            let _ = terminate_child(child);
        }
        if !self.keep_database && !self.db_dropped {
            let _ = self
                .clickhouse
                .execute(&format!("DROP DATABASE IF EXISTS {} SYNC", self.db));
            self.db_dropped = true;
        }
    }
}

fn parse_subject_rows(text: &str) -> Result<BTreeMap<String, Vec<PointKey>>, String> {
    let mut map: BTreeMap<String, Vec<PointKey>> = BTreeMap::new();
    for (line_number, line) in text.lines().enumerate() {
        if line.is_empty() {
            continue;
        }
        let mut parts = line.split('\t');
        let metric = parts
            .next()
            .ok_or_else(|| format!("line {}: missing metric", line_number + 1))?;
        let timestamp = parts
            .next()
            .ok_or_else(|| format!("line {}: missing timestamp", line_number + 1))?
            .parse::<i64>()
            .map_err(|error| format!("line {}: bad timestamp: {error}", line_number + 1))?;
        let value_bits = parts
            .next()
            .ok_or_else(|| format!("line {}: missing value bits", line_number + 1))?
            .parse::<u64>()
            .map_err(|error| format!("line {}: bad value bits: {error}", line_number + 1))?;
        map.entry(metric.to_string()).or_default().push(PointKey {
            timestamp,
            value_bits,
        });
    }
    for points in map.values_mut() {
        points.sort();
    }
    Ok(map)
}

fn parse_rollup_rows(text: &str) -> Result<BTreeMap<(String, u32), Vec<PointKey>>, String> {
    let mut map: BTreeMap<(String, u32), Vec<PointKey>> = BTreeMap::new();
    for (line_number, line) in text.lines().enumerate() {
        if line.is_empty() {
            continue;
        }
        let mut parts = line.split('\t');
        let metric = parts
            .next()
            .ok_or_else(|| format!("rollup line {}: missing metric", line_number + 1))?;
        let step = parts
            .next()
            .ok_or_else(|| format!("rollup line {}: missing step", line_number + 1))?
            .parse::<u32>()
            .map_err(|error| format!("rollup line {}: bad step: {error}", line_number + 1))?;
        let timestamp = parts
            .next()
            .ok_or_else(|| format!("rollup line {}: missing timestamp", line_number + 1))?
            .parse::<i64>()
            .map_err(|error| format!("rollup line {}: bad timestamp: {error}", line_number + 1))?;
        let value_bits = parts
            .next()
            .ok_or_else(|| format!("rollup line {}: missing value bits", line_number + 1))?
            .parse::<u64>()
            .map_err(|error| format!("rollup line {}: bad value bits: {error}", line_number + 1))?;
        map.entry((metric.to_string(), step))
            .or_default()
            .push(PointKey {
                timestamp,
                value_bits,
            });
    }
    for points in map.values_mut() {
        points.sort();
    }
    Ok(map)
}

fn count_whisper_files(root: &Path) -> Result<usize, String> {
    if !root.exists() {
        return Ok(0);
    }
    let mut count = 0usize;
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in
            fs::read_dir(&dir).map_err(|error| format!("cannot read {}: {error}", dir.display()))?
        {
            let entry = entry.map_err(|error| format!("cannot read directory entry: {error}"))?;
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else if path.extension().is_some_and(|ext| ext == "wsp") {
                count += 1;
            }
        }
    }
    Ok(count)
}

fn tail_file(path: &Path) -> String {
    fs::read_to_string(path)
        .map(|text| {
            let lines: Vec<&str> = text.lines().rev().take(12).collect();
            lines.into_iter().rev().collect::<Vec<_>>().join("\n")
        })
        .unwrap_or_else(|_| "<unreadable>".to_string())
}

fn terminate_child(child: &mut Child) -> Result<(), String> {
    if let Some(status) = child.try_wait().map_err(|error| error.to_string())? {
        let _ = status;
        return Ok(());
    }
    let pid = child.id();
    let status = Command::new("kill")
        .arg("-TERM")
        .arg(pid.to_string())
        .status()
        .map_err(|error| format!("cannot send SIGTERM to child {pid}: {error}"))?;
    if !status.success() {
        let _ = child.kill();
    }
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if child
            .try_wait()
            .map_err(|error| error.to_string())?
            .is_some()
        {
            return Ok(());
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            return Ok(());
        }
        thread::sleep(Duration::from_millis(50));
    }
}

fn oracle_config(
    whisper_dir: &Path,
    schema_path: &Path,
    aggregation_path: Option<&Path>,
    tags_dir: &Path,
    port: u16,
    pickle_port: u16,
) -> String {
    let aggregation = aggregation_path.map(path_string).unwrap_or_default();
    format!(
        r#"[common]
user = ""
max-cpu = 1
metric-interval = "1m0s"
metric-endpoint = "local"

[whisper]
enabled = true
data-dir = "{whisper_dir}"
schemas-file = "{schema_path}"
aggregation-file = "{aggregation}"
workers = 1
max-updates-per-second = 0
sparse-create = false
physical-size-factor = 0.75
flock = false
compressed = false
hash-filenames = false
remove-empty-file = false
online-migration = false

[cache]
max-size = 1000000
write-strategy = "max"
bloom-size = 0

[udp]
listen = "127.0.0.1:{port}"
enabled = true
buffer-size = 0

[tcp]
listen = "127.0.0.1:{port}"
enabled = true
buffer-size = 0

[pickle]
listen = "127.0.0.1:{pickle_port}"
max-message-size = 67108864
enabled = true
buffer-size = 0

[tags]
enabled = true
tagdb-url = "http://127.0.0.1:1"
local-dir = "{tags_dir}"
tagdb-timeout = "50ms"

[carbonlink]
enabled = false
[grpc]
enabled = false
[carbonserver]
enabled = false
[dump]
enabled = false
[pprof]
listen = "127.0.0.1:0"
enabled = false
[prometheus]
enabled = false
endpoint = "/metrics"

[[logging]]
logger = ""
file = "stdout"
level = "error"
encoding = "console"
"#,
        whisper_dir = path_string(whisper_dir),
        schema_path = path_string(schema_path),
        aggregation = aggregation,
        tags_dir = path_string(tags_dir),
    )
}

struct SubjectClickHouse<'a> {
    url: &'a str,
    database: &'a str,
    user: Option<&'a str>,
    password: Option<&'a str>,
}

fn subject_config(
    whisper_dir: &Path,
    schema_path: &Path,
    aggregation_path: Option<&Path>,
    tags_dir: &Path,
    port: u16,
    pickle_port: u16,
    clickhouse: SubjectClickHouse<'_>,
) -> String {
    let aggregation = aggregation_path.map(path_string).unwrap_or_default();
    let mut auth = String::new();
    if let Some(user) = clickhouse.user {
        auth.push_str(&format!("user = \"{}\"\n", toml_escape(user)));
    }
    if let Some(password) = clickhouse.password {
        auth.push_str(&format!("password = \"{}\"\n", toml_escape(password)));
    }
    format!(
        r#"[common]
user = ""
max-cpu = 1
metric-interval = "1m0s"
metric-endpoint = "local"

[whisper]
enabled = true
data-dir = "{whisper_dir}"
schemas-file = "{schema_path}"
aggregation-file = "{aggregation}"
workers = 1
max-updates-per-second = 0
sparse-create = false
physical-size-factor = 0.75
flock = false
compressed = false
hash-filenames = false
remove-empty-file = false
online-migration = false

[cache]
max-size = 1000000
write-strategy = "max"
bloom-size = 0

[udp]
listen = "127.0.0.1:{port}"
enabled = true
buffer-size = 0

[tcp]
listen = "127.0.0.1:{port}"
enabled = true
buffer-size = 0

[pickle]
listen = "127.0.0.1:{pickle_port}"
max-message-size = 67108864
enabled = true
buffer-size = 0

[tags]
enabled = true
tagdb-url = "http://127.0.0.1:1"
local-dir = "{tags_dir}"
tagdb-timeout = "50ms"

[carbonlink]
enabled = false
[grpc]
enabled = false
[carbonserver]
enabled = false
[dump]
enabled = false
[pprof]
listen = "127.0.0.1:0"
enabled = false
[prometheus]
enabled = false
endpoint = "/metrics"

[[logging]]
logger = ""
file = "stdout"
level = "error"
encoding = "console"

[clickhouse]
url = "{clickhouse_url}"
database = "{database}"
table = "metrics"
{auth}batch-size = 1000
flush-interval = "100ms"
timeout = "5s"
connect-retries = 10
connect-retry-interval = "100ms"
ttl = "0s"
auto-migrate = true
"#,
        whisper_dir = path_string(whisper_dir),
        schema_path = path_string(schema_path),
        aggregation = aggregation,
        tags_dir = path_string(tags_dir),
        clickhouse_url = toml_escape(clickhouse.url),
        database = clickhouse.database,
        auth = auth,
    )
}

fn path_string(path: &Path) -> String {
    toml_escape(&path.to_string_lossy())
}

fn toml_escape(value: &str) -> String {
    value.replace('\\', "\\\\").replace('"', "\\\"")
}

fn run_core(
    config: &RunConfig,
    work_root: &Path,
    now: i64,
    base: i64,
) -> Result<Vec<ScenarioResult>, String> {
    let mut env = PairEnv::start(
        config,
        &work_root.join("core"),
        "core",
        SINGLE_ARCHIVE_SCHEMA,
        None,
    )?;
    let tcp = core_tcp_payload(now, base);
    send_tcp(env.oracle_tcp, tcp.as_bytes())?;
    send_tcp(env.subject_tcp, tcp.as_bytes())?;
    let udp = core_udp_payload(base);
    send_udp(env.oracle_udp, udp.as_bytes())?;
    send_udp(env.subject_udp, udp.as_bytes())?;
    send_udp(env.oracle_udp, b"udp.bad\n")?;
    send_udp(env.subject_udp, b"udp.bad\n")?;

    let pickle_frames = core_pickle_frames(base);
    send_framed_batch(env.oracle_pickle, &pickle_frames)?;
    send_framed_batch(env.subject_pickle, &pickle_frames)?;

    let mut invalid_shape = vec![vec![(
        "pickle.bad".to_string(),
        vec![PicklePoint {
            timestamp: PickleScalar::Int(base - 300),
            value: PickleScalar::Float(1.0),
        }],
    )]];
    if let Some(series) = invalid_shape.pop() {
        let mut malformed = Vec::new();
        for (name, _) in series {
            malformed.push((name, vec![PickleScalar::Int(base - 300)]));
        }
        let payload = encode_bad_pickle_shape(&malformed);
        send_frame(env.oracle_pickle, &payload)?;
        send_frame(env.subject_pickle, &payload)?;
    }

    let negative_value = encode_pickle(
        2,
        &[(
            "deliberate.negative_value".to_string(),
            vec![PicklePoint {
                timestamp: PickleScalar::Int(base - 120),
                value: PickleScalar::Int(-1),
            }],
        )],
        false,
    );
    send_frame(env.oracle_pickle, &negative_value)?;
    send_frame(env.subject_pickle, &negative_value)?;

    let negative_timestamp = encode_pickle(
        2,
        &[(
            "deliberate.negative_timestamp".to_string(),
            vec![PicklePoint {
                timestamp: PickleScalar::Int(-1),
                value: PickleScalar::Float(1.5),
            }],
        )],
        false,
    );
    send_frame(env.oracle_pickle, &negative_timestamp)?;
    send_frame(env.subject_pickle, &negative_timestamp)?;

    for (name, value) in [
        ("deliberate.pk.val.pos63", 1i128 << 63),
        ("deliberate.pk.val.pos64m1", (1i128 << 64) - 1),
        ("deliberate.pk.val.pos64", 1i128 << 64),
        ("deliberate.pk.val.pos100", 1i128 << 100),
        ("deliberate.pk.val.neg100", -(1i128 << 100)),
    ] {
        let frame = encode_pickle(
            2,
            &[(
                name.to_string(),
                vec![PicklePoint {
                    timestamp: PickleScalar::Int(base - 120),
                    value: PickleScalar::BigInt(value),
                }],
            )],
            false,
        );
        send_frame(env.oracle_pickle, &frame)?;
        send_frame(env.subject_pickle, &frame)?;
    }

    for (name, timestamp) in [
        (
            "deliberate.pk.ts.huge64",
            (1i128 << 64) + i128::from(base - 60),
        ),
        (
            "deliberate.pk.ts.big100",
            (1i128 << 100) + i128::from(base - 60),
        ),
    ] {
        let frame = encode_pickle(
            2,
            &[(
                name.to_string(),
                vec![PicklePoint {
                    timestamp: PickleScalar::BigInt(timestamp),
                    value: PickleScalar::Float(4.5),
                }],
            )],
            false,
        );
        send_frame(env.oracle_pickle, &frame)?;
        send_frame(env.subject_pickle, &frame)?;
    }

    let protocol0_unicode = encode_pickle(
        0,
        &[(
            "pk4.p0.ü".to_string(),
            vec![PicklePoint {
                timestamp: PickleScalar::Int(base - 120),
                value: PickleScalar::Float(8.5),
            }],
        )],
        false,
    );
    send_frame(env.oracle_pickle, &protocol0_unicode)?;
    send_frame(env.subject_pickle, &protocol0_unicode)?;

    env.wait_quiescent()?;
    let mut output = env.finish(config, now)?;
    let oracle_map = output.oracle_map(0);
    let subject_map = std::mem::take(&mut output.subject);
    let oracle_names = output.oracle_all_names();
    let expected = expected_core_series(base);

    let mut results = Vec::new();
    for spec in SCENARIOS {
        let oracle_scoped = filter_map(&oracle_map, spec.prefixes);
        let subject_scoped = filter_map(&subject_map, spec.prefixes);
        let expected_scoped = filter_map(&expected, spec.prefixes);
        let differs = if spec.scope == "in_contract" {
            compare_in_contract(&oracle_scoped, &subject_scoped, &expected_scoped, spec.name)
        } else {
            let mut differences = compare_deliberate(
                spec.name,
                &oracle_scoped,
                &subject_scoped,
                &oracle_names,
                spec.prefixes,
            );
            if let Some(expectation) = spec.expected_subject {
                let expected_subject =
                    filter_map(&expected_subject_map(expectation, base), spec.prefixes);
                differences.extend(compare_subject_expectation(
                    spec.name,
                    &expected_subject,
                    &subject_scoped,
                ));
            }
            differences
        };
        let scope_text = spec.scope.to_string();
        let status = if spec.scope == "in_contract" {
            if differs.is_empty() {
                "pass".to_string()
            } else {
                "fail".to_string()
            }
        } else if differs
            .iter()
            .any(|difference| difference.kind == "subject_behavior_drift")
        {
            "fail".to_string()
        } else if differs.is_empty() {
            "parity_observed".to_string()
        } else {
            "documented_difference".to_string()
        };
        results.push(ScenarioResult {
            name: spec.name.to_string(),
            scope: scope_text,
            description: spec.description.to_string(),
            expected_series: expected_scoped.len(),
            oracle_series: oracle_scoped.len(),
            subject_series: subject_scoped.len(),
            status,
            differences: differs,
        });
    }
    Ok(results)
}

fn normalize_scenario_prefix(name: &str) -> &str {
    name
}

fn filter_map(
    map: &BTreeMap<String, Vec<PointKey>>,
    prefixes: &[&str],
) -> BTreeMap<String, Vec<PointKey>> {
    let mut out = BTreeMap::new();
    for (name, points) in map {
        if points.is_empty() {
            continue;
        }
        let base = normalize_scenario_prefix(name);
        if prefixes
            .iter()
            .any(|prefix| match prefix.strip_suffix('$') {
                Some(exact) => base == exact || name == exact,
                None => base.starts_with(prefix) || name.starts_with(prefix),
            })
        {
            out.insert(name.clone(), points.clone());
        }
    }
    out
}

fn compare_in_contract(
    oracle: &BTreeMap<String, Vec<PointKey>>,
    subject: &BTreeMap<String, Vec<PointKey>>,
    expected: &BTreeMap<String, Vec<PointKey>>,
    scenario: &str,
) -> Vec<Difference> {
    let mut keys: BTreeSet<&String> = BTreeSet::new();
    keys.extend(oracle.keys());
    keys.extend(subject.keys());
    keys.extend(expected.keys());
    let mut differences = Vec::new();
    for key in keys {
        let mut expected_points = expected.get(key).cloned().unwrap_or_default();
        expected_points.sort();
        let oracle_points = oracle.get(key).cloned().unwrap_or_default();
        let subject_points = subject.get(key).cloned().unwrap_or_default();
        if oracle_points != subject_points {
            differences.push(Difference {
                metric: key.clone(),
                kind: "oracle_subject_mismatch".to_string(),
                expected: expected.get(key).cloned(),
                oracle: oracle_points.clone(),
                subject: subject_points.clone(),
                counterexample: counterexample_line(scenario, key, &oracle_points, &subject_points),
            });
        }
        if oracle_points != expected_points {
            differences.push(Difference {
                metric: key.clone(),
                kind: "oracle_expected_mismatch".to_string(),
                expected: Some(expected_points.clone()),
                oracle: oracle_points.clone(),
                subject: subject_points.clone(),
                counterexample: counterexample_line(
                    scenario,
                    key,
                    &expected_points,
                    &oracle_points,
                ),
            });
        }
        if subject_points != expected_points {
            differences.push(Difference {
                metric: key.clone(),
                kind: "subject_expected_mismatch".to_string(),
                expected: Some(expected_points.clone()),
                oracle: oracle_points.clone(),
                subject: subject_points.clone(),
                counterexample: counterexample_line(
                    scenario,
                    key,
                    &expected_points,
                    &subject_points,
                ),
            });
        }
    }
    differences
}

fn expected_subject_map(
    expectation: ExpectedSubject,
    base: i64,
) -> BTreeMap<String, Vec<PointKey>> {
    let mut map = BTreeMap::new();
    if let ExpectedSubject::Single {
        metric,
        timestamp_offset,
        value,
    } = expectation
    {
        map.insert(
            metric.to_string(),
            vec![PointKey::new(base + timestamp_offset, value)],
        );
    }
    map
}

fn compare_subject_expectation(
    scenario: &str,
    expected: &BTreeMap<String, Vec<PointKey>>,
    actual: &BTreeMap<String, Vec<PointKey>>,
) -> Vec<Difference> {
    let mut keys: BTreeSet<&String> = BTreeSet::new();
    keys.extend(expected.keys());
    keys.extend(actual.keys());
    let mut differences = Vec::new();
    for key in keys {
        let expected_points = expected.get(key).cloned().unwrap_or_default();
        let actual_points = actual.get(key).cloned().unwrap_or_default();
        if expected_points != actual_points {
            let actual_text = format_points(&actual_points);
            differences.push(Difference {
                metric: key.clone(),
                kind: "subject_behavior_drift".to_string(),
                expected: Some(expected_points.clone()),
                oracle: Vec::new(),
                subject: actual_points,
                counterexample: format!(
                    "{scenario}: subject behavior drift for {key}: expected={} actual={actual_text}",
                    format_points(&expected_points)
                ),
            });
        }
    }
    differences
}

fn compare_deliberate(
    scenario: &str,
    oracle: &BTreeMap<String, Vec<PointKey>>,
    subject: &BTreeMap<String, Vec<PointKey>>,
    oracle_names: &BTreeSet<String>,
    prefixes: &[&str],
) -> Vec<Difference> {
    let mut keys: BTreeSet<&String> = BTreeSet::new();
    keys.extend(oracle.keys());
    keys.extend(subject.keys());
    let mut differences = Vec::new();
    for key in keys {
        let oracle_points = oracle.get(key).cloned().unwrap_or_default();
        let subject_points = subject.get(key).cloned().unwrap_or_default();
        if oracle_points != subject_points {
            differences.push(Difference {
                metric: key.clone(),
                kind: "oracle_subject_mismatch".to_string(),
                expected: None,
                oracle: oracle_points.clone(),
                subject: subject_points.clone(),
                counterexample: counterexample_line(scenario, key, &oracle_points, &subject_points),
            });
        }
    }
    for name in oracle_names {
        if prefixes.iter().any(|prefix| name.starts_with(prefix))
            && !oracle.contains_key(name)
            && !subject.contains_key(name)
        {
            differences.push(Difference {
                metric: name.clone(),
                kind: "oracle_empty_series_only".to_string(),
                expected: None,
                oracle: Vec::new(),
                subject: Vec::new(),
                counterexample: format!(
                    "{scenario}: oracle created an empty Whisper series for {name}, while the Rust subject produced no series or rows"
                ),
            });
        }
    }
    differences
}

fn counterexample_line(
    scenario: &str,
    metric: &str,
    expected_or_left: &[PointKey],
    actual_or_right: &[PointKey],
) -> String {
    format!(
        "{scenario}: metric {metric} differs: left={} right={}",
        format_points(expected_or_left),
        format_points(actual_or_right)
    )
}

fn format_points(points: &[PointKey]) -> String {
    if points.is_empty() {
        return "[]".to_string();
    }
    let rendered: Vec<String> = points
        .iter()
        .map(|point| format!("({},0x{:016x})", point.timestamp, point.value_bits))
        .collect();
    format!("[{}]", rendered.join(","))
}

struct MultiResult {
    scenario: ScenarioResult,
    unexpected: Vec<Difference>,
}

fn run_storage_aggregation(
    config: &RunConfig,
    work_root: &Path,
    now: i64,
    base: i64,
) -> Result<MultiResult, String> {
    let mut env = PairEnv::start(
        config,
        &work_root.join("multi"),
        "multi",
        MULTI_ARCHIVE_SCHEMA,
        Some(STORAGE_AGGREGATION),
    )?;
    let anchor = base - base.rem_euclid(300);
    let bucket_start = anchor - 300;
    let mut payload = String::new();
    for metric in [
        "multi.avg.gauge",
        "multi.sum.gauge",
        "multi.min.gauge",
        "multi.max.gauge",
        "multi.last.gauge",
        "multi.avgalias.gauge",
        "multi.default.gauge",
    ] {
        for index in 0..5i64 {
            payload.push_str(&format!(
                "{metric} {:.1} {}\n",
                10.0 * (index as f64 + 1.0),
                bucket_start + 60 * index
            ));
        }
    }
    for metric in ["multi.boundary.gauge", "multi.strict.gauge"] {
        for index in 0..3i64 {
            payload.push_str(&format!(
                "{metric} {:.1} {}\n",
                10.0 * (index as f64 + 1.0),
                bucket_start + 60 * index
            ));
        }
    }
    for index in 0..2i64 {
        payload.push_str(&format!(
            "multi.half.gauge {:.1} {}\n",
            10.0 * (index as f64 + 1.0),
            bucket_start + 60 * index
        ));
    }
    send_tcp(env.oracle_tcp, payload.as_bytes())?;
    send_tcp(env.subject_tcp, payload.as_bytes())?;
    env.wait_quiescent()?;
    let output = env.finish(config, now)?;
    let oracle_first = output.oracle_map(0);
    let oracle_second = output.oracle_map(1);
    let subject = &output.subject;
    let subject_rollups: BTreeMap<String, Vec<PointKey>> = output
        .subject_rollups
        .iter()
        .filter(|((_, step), _)| *step == 300)
        .map(|((metric, _), points)| (metric.clone(), points.clone()))
        .collect();
    let (expected_first, expected_second) = expected_storage_aggregation_series(bucket_start);
    let prefixes = &["multi."];
    let expected_first = filter_map(&expected_first, prefixes);
    let expected_second = filter_map(&expected_second, prefixes);
    let oracle_first_scoped = filter_map(&oracle_first, prefixes);
    let oracle_second_scoped = filter_map(&oracle_second, prefixes);
    let subject_scoped = filter_map(subject, prefixes);
    let subject_rollups_scoped = filter_map(&subject_rollups, prefixes);
    let mut differences = compare_in_contract(
        &oracle_first_scoped,
        &subject_scoped,
        &expected_first,
        "storage_aggregation_raw_points",
    );
    differences.extend(compare_in_contract(
        &oracle_second_scoped,
        &subject_rollups_scoped,
        &expected_second,
        "storage_aggregation_rollups",
    ));
    let unexpected = Vec::new();
    let status = if differences.is_empty() {
        "pass".to_string()
    } else {
        "fail".to_string()
    };
    Ok(MultiResult {
        scenario: ScenarioResult {
            name: "storage_aggregation_rollups".to_string(),
            scope: "in_contract".to_string(),
            description:
                "storage-aggregation.conf methods and xFilesFactor reproduce go-whisper lower-archive rollups in ClickHouse"
                    .to_string(),
            expected_series: expected_first.len() + expected_second.len(),
            oracle_series: oracle_first_scoped.len() + oracle_second_scoped.len(),
            subject_series: subject_scoped.len() + subject_rollups_scoped.len(),
            status,
            differences,
        },
        unexpected,
    })
}

fn expected_storage_aggregation_series(
    bucket_start: i64,
) -> (
    BTreeMap<String, Vec<PointKey>>,
    BTreeMap<String, Vec<PointKey>>,
) {
    let mut raw = BTreeMap::new();
    let mut rollups = BTreeMap::new();
    let full = [
        "multi.avg.gauge",
        "multi.sum.gauge",
        "multi.min.gauge",
        "multi.max.gauge",
        "multi.last.gauge",
        "multi.avgalias.gauge",
        "multi.default.gauge",
    ];
    let points_for = |count: usize| -> Vec<PointKey> {
        (0..count)
            .map(|index| {
                PointKey::new(
                    bucket_start + 60 * index as i64,
                    10.0 * (index as f64 + 1.0),
                )
            })
            .collect()
    };
    for metric in full {
        raw.insert(metric.to_string(), points_for(5));
    }
    for metric in ["multi.boundary.gauge", "multi.strict.gauge"] {
        raw.insert(metric.to_string(), points_for(3));
    }
    raw.insert("multi.half.gauge".to_string(), points_for(2));
    for (metric, value) in [
        ("multi.avg.gauge", 30.0),
        ("multi.sum.gauge", 150.0),
        ("multi.min.gauge", 10.0),
        ("multi.max.gauge", 50.0),
        ("multi.last.gauge", 50.0),
        ("multi.avgalias.gauge", 30.0),
        ("multi.default.gauge", 30.0),
        ("multi.boundary.gauge", 20.0),
    ] {
        rollups.insert(metric.to_string(), vec![PointKey::new(bucket_start, value)]);
    }
    (raw, rollups)
}

fn expected_core_series(base: i64) -> BTreeMap<String, Vec<PointKey>> {
    let mut map = BTreeMap::new();
    let mut add = |name: &str, points: &[(i64, f64)]| {
        map.insert(
            name.to_string(),
            points
                .iter()
                .map(|(timestamp, value)| PointKey::new(*timestamp, *value))
                .collect(),
        );
    };
    add("tcp.basic.one", &[(base - 120, 1.5)]);
    add("tcp.basic.two", &[(base - 180, -2.25)]);
    add("tcp.float.hex", &[(base - 240, 3.0)]);
    add("tcp.float.underscore", &[(base - 300, 1_000.0)]);
    add("tcp.float.inf", &[(base - 360, f64::NEG_INFINITY)]);
    add("tcp.align.one", &[(base - 420, 3.0)]);
    add("tcp.align.two", &[(base - 480, 8.0)]);
    add("tcp.align.floatts", &[(base - 60, 5.0)]);
    add("tcp.edge.zero", &[(base - 540, -0.0)]);
    add("tcp.edge.large", &[(base - 600, 1e300)]);
    add("tcp.repeat", &[(base - 660, 6.0)]);
    add("tcp.future", &[(base + 180, 7.0)]);
    add("udp.one", &[(base - 120, 11.0)]);
    add("udp.after", &[(base - 180, 14.0)]);
    add("udp.two", &[(base - 240, 12.0)]);
    add("udp.trailing", &[(base - 300, 13.0)]);
    for proto in 0..=5i64 {
        add(
            &format!("pickle.p{proto}"),
            &[(base - 60 * (proto + 2), 1.5 + proto as f64)],
        );
    }
    add("pickle.multi", &[(base - 420, 2.0)]);
    add("pickle.merge", &[(base - 480, 9.0)]);
    add("pickle.other", &[(base - 540, 8.0)]);
    add("pickle.strings", &[(base - 300, 2.5)]);
    add("pickle.skips", &[(base - 240, 4.0)]);
    add("pickle.tuple", &[(base - 300, 5.0)]);
    add("tags.multi;tag1=alpha;tag2=beta", &[(base - 120, 2.5)]);
    add("tags.dup;tag1=value3;tag2=value.2", &[(base - 180, 3.5)]);
    add("edge.name.empty.seg", &[(base - 120, 21.0)]);
    add("edge.name.lead.seg", &[(base - 180, 22.0)]);
    add("edge.name.slash.seg", &[(base - 240, 23.0)]);
    add("edge.name.trail.", &[(base - 300, 24.0)]);
    add("edge.name.leading", &[(base - 360, 25.0)]);
    add("edge.name.leadslash", &[(base - 420, 26.0)]);
    map
}

fn core_tcp_payload(now: i64, base: i64) -> String {
    let mut payload = String::new();
    for line in [
        format!("tcp.basic.one 1.5 {}\n", base - 120),
        format!("tcp.basic.two -2.25 {}\n", base - 180),
        format!("tcp.float.hex 0x1.8p1 {}\n", base - 240),
        format!("tcp.float.underscore 1_000 {}\n", base - 300),
        format!("tcp.float.inf -inf {}\n", base - 360),
        format!("tcp.align.one 1 {}\n", base - 420 + 5),
        format!("tcp.align.one 2 {}\n", base - 420 + 40),
        format!("tcp.align.one 3 {}\n", base - 420 + 40),
        format!("tcp.align.two 8 {}\n", base - 480 + 50),
        format!("tcp.align.two 4 {}\n", base - 480 + 10),
        format!("tcp.align.floatts 5 {}.9\n", base - 60),
        format!("tcp.edge.zero -0 {}\n", base - 540),
        format!("tcp.edge.large 1e300 {}\n", base - 600),
        format!("tcp.repeat 5 {}\n", base - 660),
        format!("tcp.repeat 6 {}\n", base - 660),
        format!("tcp.future 7 {}\n", base + 180),
        format!("tcp.retention.old 9 {}\n", now - 7200),
        format!("tags.multi;tag2=beta;tag1=alpha 2.5 {}\n", base - 120),
        format!(
            "tags.dup;tag1=value2;tag2=value.2;tag1=value3 3.5 {}\n",
            base - 180
        ),
        format!("tags.invalid;noequals 1 {}\n", base - 120),
        format!("tags.invalid;=v 1 {}\n", base - 120),
        format!("edge.name.empty..seg 21 {}\n", base - 120),
        format!("edge.name.lead...seg 22 {}\n", base - 180),
        format!("edge.name.slash/seg 23 {}\n", base - 240),
        format!("edge.name.trail.. 24 {}\n", base - 300),
        format!(".edge.name.leading 25 {}\n", base - 360),
        format!("/edge.name.leadslash 26 {}\n", base - 420),
        "badline\n".to_string(),
        format!("tcp.invalid.nan nan {}\n", base - 120),
        "tcp.invalid.ts 1 nan\n".to_string(),
        "a.b 1 2 extra\n".to_string(),
        "\n".to_string(),
        format!("deliberate.retention_boundary 1.0 {}\n", base - 120),
        format!("deliberate.retention_boundary 2.0 {}\n", now - 7200),
    ] {
        payload.push_str(&line);
    }
    payload.push_str(&format!("tcp.trailing 99 {}", base - 120));
    payload
}

fn core_udp_payload(base: i64) -> String {
    format!(
        "udp.one 11 {}\nudp.bad\nudp.after 14 {}\nudp.two 12 {}\nudp.trailing 13 {}",
        base - 120,
        base - 180,
        base - 240,
        base - 300
    )
}

#[derive(Debug, Clone)]
enum PickleScalar {
    Int(i64),
    BigInt(i128),
    Float(f64),
    Text(String),
}

#[derive(Debug, Clone)]
struct PicklePoint {
    timestamp: PickleScalar,
    value: PickleScalar,
}

fn core_pickle_frames(base: i64) -> Vec<Vec<u8>> {
    let mut frames = Vec::new();
    for proto in 0..=5u8 {
        frames.push(encode_pickle(
            proto,
            &[(
                format!("pickle.p{proto}"),
                vec![PicklePoint {
                    timestamp: PickleScalar::Int(base - 60 * (i64::from(proto) + 2)),
                    value: PickleScalar::Float(1.5 + f64::from(proto)),
                }],
            )],
            false,
        ));
    }
    frames.push(encode_pickle(
        2,
        &[
            (
                "pickle.multi".to_string(),
                vec![
                    PicklePoint {
                        timestamp: PickleScalar::Int(base - 420),
                        value: PickleScalar::Float(1.0),
                    },
                    PicklePoint {
                        timestamp: PickleScalar::Int(base - 420),
                        value: PickleScalar::Float(4.0),
                    },
                    PicklePoint {
                        timestamp: PickleScalar::Int(base - 390),
                        value: PickleScalar::Float(2.0),
                    },
                ],
            ),
            (
                "pickle.merge".to_string(),
                vec![PicklePoint {
                    timestamp: PickleScalar::Int(base - 480),
                    value: PickleScalar::Float(7.0),
                }],
            ),
            (
                "pickle.other".to_string(),
                vec![PicklePoint {
                    timestamp: PickleScalar::Int(base - 540),
                    value: PickleScalar::Float(8.0),
                }],
            ),
            (
                "pickle.merge".to_string(),
                vec![PicklePoint {
                    timestamp: PickleScalar::Int(base - 450),
                    value: PickleScalar::Float(9.0),
                }],
            ),
        ],
        false,
    ));
    frames.push(encode_pickle(
        2,
        &[(
            "pickle.strings".to_string(),
            vec![PicklePoint {
                timestamp: PickleScalar::Text((base - 300).to_string()),
                value: PickleScalar::Text("2.5".to_string()),
            }],
        )],
        false,
    ));
    frames.push(encode_pickle(
        2,
        &[(
            "pickle.skips".to_string(),
            vec![
                PicklePoint {
                    timestamp: PickleScalar::Int(base - 300),
                    value: PickleScalar::Float(f64::NAN),
                },
                PicklePoint {
                    timestamp: PickleScalar::Int(base - 240),
                    value: PickleScalar::Float(4.0),
                },
                PicklePoint {
                    timestamp: PickleScalar::Int(base - 180),
                    value: PickleScalar::Float(f64::INFINITY),
                },
            ],
        )],
        false,
    ));
    frames.push(encode_pickle(
        2,
        &[(
            "pickle.tuple".to_string(),
            vec![PicklePoint {
                timestamp: PickleScalar::Int(base - 300),
                value: PickleScalar::Float(5.0),
            }],
        )],
        true,
    ));
    frames
}

fn encode_bad_pickle_shape(series: &[(String, Vec<PickleScalar>)]) -> Vec<u8> {
    let mut out = vec![0x80, 2, b']'];
    for (name, scalars) in series {
        out.push(b'(');
        push_binunicode_4(&mut out, name.as_bytes());
        out.push(b't');
        for scalar in scalars {
            push_scalar(&mut out, scalar, 2);
        }
        out.push(b't');
        out.push(b'a');
    }
    out.push(b'.');
    out
}

fn encode_pickle(protocol: u8, series: &[(String, Vec<PicklePoint>)], top_tuple: bool) -> Vec<u8> {
    // go-carbon's pickle parser (lomik/graphite-pickle) accepts a flat sequence:
    // [(metric, (timestamp, value), (timestamp, value), ...), ...]
    // where the top-level container and each series may be a list or a tuple.
    let mut body = Vec::new();
    if top_tuple {
        body.push(b'(');
    } else if protocol == 0 {
        body.extend_from_slice(b"(l");
    } else {
        body.push(b']');
    }
    for (name, points) in series {
        body.push(b'(');
        if protocol == 0 {
            body.push(b'V');
            push_unicode_0(&mut body, name);
            body.push(b'\n');
        } else {
            push_binunicode_4(&mut body, name.as_bytes());
        }
        for point in points {
            body.push(b'(');
            if protocol == 0 {
                push_scalar_0(&mut body, &point.timestamp);
                push_scalar_0(&mut body, &point.value);
            } else {
                push_scalar(&mut body, &point.timestamp, protocol);
                push_scalar(&mut body, &point.value, protocol);
            }
            body.push(b't');
        }
        body.push(b't');
        if !top_tuple {
            body.push(b'a');
        }
    }
    if top_tuple {
        body.push(b't');
    }
    body.push(b'.');

    if protocol >= 4 {
        let mut out = vec![0x80, protocol, 0x95];
        out.extend_from_slice(&(body.len() as u64).to_le_bytes());
        out.extend_from_slice(&body);
        out
    } else {
        let mut out = vec![0x80, protocol];
        out.extend_from_slice(&body);
        out
    }
}

fn push_binunicode_4(out: &mut Vec<u8>, bytes: &[u8]) {
    out.push(b'X');
    out.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
    out.extend_from_slice(bytes);
}

/// Python pickle protocol 0 encodes `str` with raw-unicode-escape: code points
/// up to U+00FF are written as raw Latin-1 bytes, backslash is escaped as
/// `\`, and larger code points use `\uXXXX` (or a UTF-16 surrogate pair).
fn push_unicode_0(out: &mut Vec<u8>, text: &str) {
    for ch in text.chars() {
        let code = ch as u32;
        if ch == '\\' {
            out.extend_from_slice(b"\\u005c");
        } else if code <= 0xFF {
            out.push(code as u8);
        } else if code <= 0xFFFF {
            out.extend_from_slice(format!("\\u{code:04x}").as_bytes());
        } else {
            let mut units = [0u16; 2];
            for unit in ch.encode_utf16(&mut units) {
                out.extend_from_slice(format!("\\u{unit:04x}").as_bytes());
            }
        }
    }
}

fn push_scalar_0(out: &mut Vec<u8>, scalar: &PickleScalar) {
    match scalar {
        PickleScalar::Int(value) => {
            out.push(b'I');
            out.extend_from_slice(value.to_string().as_bytes());
            out.push(b'\n');
        }
        PickleScalar::BigInt(value) => {
            out.push(b'I');
            out.extend_from_slice(value.to_string().as_bytes());
            out.push(b'\n');
        }
        PickleScalar::Float(value) => {
            out.push(b'F');
            out.extend_from_slice(format!("{value:?}").as_bytes());
            out.push(b'\n');
        }
        PickleScalar::Text(value) => {
            out.push(b'V');
            push_unicode_0(out, value);
            out.push(b'\n');
        }
    }
}

fn minimal_signed_bytes(value: i128) -> Vec<u8> {
    let mut bytes = Vec::new();
    let mut remaining = value;
    loop {
        bytes.push((remaining & 0xff) as u8);
        remaining >>= 8;
        let sign_set = bytes.last().is_some_and(|byte| byte & 0x80 != 0);
        if (remaining == 0 && !sign_set) || (remaining == -1 && sign_set) {
            return bytes;
        }
    }
}

fn push_pickle_int(out: &mut Vec<u8>, value: i128) {
    if let Ok(i32_value) = i32::try_from(value) {
        out.push(b'J');
        out.extend_from_slice(&i32_value.to_le_bytes());
        return;
    }
    let bytes = minimal_signed_bytes(value);
    if bytes.len() <= usize::from(u8::MAX) {
        out.push(0x8a);
        out.push(bytes.len() as u8);
    } else {
        out.push(0x8b);
        out.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
    }
    out.extend_from_slice(&bytes);
}

fn push_scalar(out: &mut Vec<u8>, scalar: &PickleScalar, protocol: u8) {
    match scalar {
        PickleScalar::Int(value) => push_pickle_int(out, i128::from(*value)),
        PickleScalar::BigInt(value) => push_pickle_int(out, *value),
        PickleScalar::Float(value) => {
            out.push(b'G');
            out.extend_from_slice(&value.to_bits().to_be_bytes());
        }
        PickleScalar::Text(value) => {
            if protocol >= 4 && value.len() < 256 {
                out.push(0x8c);
                out.push(value.len() as u8);
                out.extend_from_slice(value.as_bytes());
            } else {
                push_binunicode_4(out, value.as_bytes());
            }
        }
    }
}

fn send_tcp(port: u16, payload: &[u8]) -> Result<(), String> {
    let mut stream = TcpStream::connect(("127.0.0.1", port))
        .map_err(|error| format!("cannot connect to TCP port {port}: {error}"))?;
    stream
        .write_all(payload)
        .map_err(|error| format!("cannot write TCP port {port}: {error}"))?;
    let _ = stream.shutdown(std::net::Shutdown::Write);
    Ok(())
}

fn send_udp(port: u16, payload: &[u8]) -> Result<(), String> {
    let socket = UdpSocket::bind(("127.0.0.1", 0))
        .map_err(|error| format!("cannot bind UDP client socket: {error}"))?;
    socket
        .send_to(payload, ("127.0.0.1", port))
        .map_err(|error| format!("cannot send UDP datagram to {port}: {error}"))?;
    Ok(())
}

fn send_frame(port: u16, payload: &[u8]) -> Result<(), String> {
    let mut stream = TcpStream::connect(("127.0.0.1", port))
        .map_err(|error| format!("cannot connect to pickle port {port}: {error}"))?;
    let length = u32::try_from(payload.len())
        .map_err(|_| format!("pickle frame is too large: {} bytes", payload.len()))?;
    stream
        .write_all(&length.to_be_bytes())
        .map_err(|error| format!("cannot write pickle frame header: {error}"))?;
    stream
        .write_all(payload)
        .map_err(|error| format!("cannot write pickle frame body: {error}"))?;
    Ok(())
}

fn send_framed_batch(port: u16, frames: &[Vec<u8>]) -> Result<(), String> {
    let mut stream = TcpStream::connect(("127.0.0.1", port))
        .map_err(|error| format!("cannot connect to pickle port {port}: {error}"))?;
    for frame in frames {
        let length = u32::try_from(frame.len())
            .map_err(|_| format!("pickle frame is too large: {} bytes", frame.len()))?;
        stream
            .write_all(&length.to_be_bytes())
            .map_err(|error| format!("cannot write pickle frame header: {error}"))?;
        stream
            .write_all(frame)
            .map_err(|error| format!("cannot write pickle frame body: {error}"))?;
    }
    let _ = stream.shutdown(std::net::Shutdown::Write);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn protocol_zero_encoder_writes_latin1_unicode_name() {
        let payload = encode_pickle(
            0,
            &[(
                "pk4.p0.ü".to_string(),
                vec![PicklePoint {
                    timestamp: PickleScalar::Int(100),
                    value: PickleScalar::Float(1.5),
                }],
            )],
            false,
        );
        assert!(
            payload
                .windows(10)
                .any(|window| window == b"Vpk4.p0.\xfc\n"),
            "protocol-0 encoder must write the raw Latin-1 byte for ü: {payload:?}"
        );
        assert!(
            !payload
                .windows(10)
                .any(|window| window == b"pk4.p0.\xc3\xbc")
        );
    }

    #[test]
    fn protocol_zero_encoder_escapes_non_latin1_code_points() {
        let mut out = Vec::new();
        push_unicode_0(&mut out, "ü€\\");
        assert_eq!(out, b"\xfc\\u20ac\\u005c");
    }
}
