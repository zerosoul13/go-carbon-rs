//! go-carbon compatible TOML configuration with explicit errors for out-of-scope features.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::time::Duration;

use serde::Deserialize;
use serde::de::{self, Deserializer};

use crate::duration;
use crate::schemas;

const DEFAULT_DATABASE: &str = "graphite";
const DEFAULT_TABLE: &str = "metrics";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigError {
    pub key: String,
    pub message: String,
}

impl ConfigError {
    pub fn new(key: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            key: key.into(),
            message: message.into(),
        }
    }

    pub fn unsupported(key: &str, value: impl fmt::Display) -> Self {
        Self::new(
            key,
            format!("unsupported setting ({value}); this slice does not implement it"),
        )
    }
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "config {}: {}", self.key, self.message)
    }
}

impl std::error::Error for ConfigError {}

/// A named warning for a go-carbon setting that is accepted for configuration
/// compatibility but deliberately has no runtime effect in this ClickHouse port.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigWarning {
    pub key: String,
    pub message: String,
}

impl ConfigWarning {
    pub fn new(key: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            key: key.into(),
            message: message.into(),
        }
    }
}

impl fmt::Display for ConfigWarning {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "warning: {}: {}", self.key, self.message)
    }
}

const ADR_INERT_SETTINGS: &str = "docs/adr/0001-inert-go-carbon-config-exclusions.md";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReceiverProtocol {
    Tcp,
    Udp,
    Pickle,
}

impl ReceiverProtocol {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Tcp => "tcp",
            Self::Udp => "udp",
            Self::Pickle => "pickle",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReceiverSpec {
    pub name: String,
    pub protocol: ReceiverProtocol,
    pub listen: String,
    pub buffer_size: usize,
    pub max_message_size: u32,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "kebab-case")]
pub struct Config {
    pub common: CommonConfig,
    pub whisper: WhisperConfig,
    pub cache: CacheConfig,
    pub udp: UdpConfig,
    pub tcp: TcpConfig,
    pub pickle: PickleConfig,
    pub receiver: BTreeMap<String, toml::Table>,
    pub carbonlink: toml::Table,
    pub grpc: toml::Table,
    pub tags: TagsConfig,
    pub carbonserver: toml::Table,
    pub dump: toml::Table,
    pub pprof: PprofConfig,
    pub logging: Vec<toml::Table>,
    pub prometheus: PrometheusConfig,
    pub tracing: toml::Table,
    pub clickhouse: ClickHouseConfig,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            common: CommonConfig::default(),
            whisper: WhisperConfig::default(),
            cache: CacheConfig::default(),
            udp: UdpConfig::default(),
            tcp: TcpConfig::default(),
            pickle: PickleConfig::default(),
            receiver: BTreeMap::new(),
            carbonlink: toml::Table::new(),
            grpc: toml::Table::new(),
            tags: TagsConfig::default(),
            carbonserver: toml::Table::new(),
            dump: toml::Table::new(),
            pprof: PprofConfig::default(),
            logging: Vec::new(),
            prometheus: PrometheusConfig::default(),
            tracing: toml::Table::new(),
            clickhouse: ClickHouseConfig::default(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "kebab-case")]
pub struct CommonConfig {
    pub user: String,
    pub logfile: Option<String>,
    pub log_level: Option<String>,
    pub graph_prefix: String,
    #[serde(deserialize_with = "deserialize_duration")]
    pub metric_interval: Duration,
    pub metric_endpoint: String,
    pub max_cpu: usize,
}

impl Default for CommonConfig {
    fn default() -> Self {
        Self {
            user: "carbon".into(),
            logfile: None,
            log_level: None,
            graph_prefix: "carbon.agents.{host}".into(),
            metric_interval: Duration::from_secs(60),
            metric_endpoint: "local".into(),
            max_cpu: 1,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "kebab-case")]
pub struct WhisperConfig {
    pub data_dir: String,
    pub schemas_file: String,
    pub aggregation_file: String,
    pub quotas_file: String,
    pub workers: usize,
    pub max_updates_per_second: usize,
    pub sparse_create: bool,
    pub physical_size_factor: f32,
    pub flock: bool,
    pub compressed: bool,
    pub enabled: bool,
    pub hash_filenames: bool,
    pub remove_empty_file: bool,
    pub online_migration: bool,
    pub online_migration_rate: usize,
    pub online_migration_global_scope: String,
}

impl Default for WhisperConfig {
    fn default() -> Self {
        Self {
            data_dir: "/var/lib/graphite/whisper/".into(),
            schemas_file: "/etc/go-carbon/storage-schemas.conf".into(),
            aggregation_file: String::new(),
            quotas_file: String::new(),
            workers: 1,
            max_updates_per_second: 0,
            sparse_create: false,
            physical_size_factor: 0.75,
            flock: false,
            compressed: false,
            enabled: true,
            hash_filenames: true,
            remove_empty_file: false,
            online_migration: false,
            online_migration_rate: 5,
            online_migration_global_scope: String::new(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "kebab-case")]
pub struct CacheConfig {
    pub max_size: u64,
    pub write_strategy: String,
    pub bloom_size: u64,
}

impl Default for CacheConfig {
    fn default() -> Self {
        Self {
            max_size: 1_000_000,
            write_strategy: "max".into(),
            bloom_size: 0,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "kebab-case")]
pub struct UdpConfig {
    pub listen: String,
    pub enabled: bool,
    pub buffer_size: usize,
}

impl Default for UdpConfig {
    fn default() -> Self {
        Self {
            listen: ":2003".into(),
            enabled: true,
            buffer_size: 0,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "kebab-case")]
pub struct TcpConfig {
    pub listen: String,
    pub enabled: bool,
    pub buffer_size: usize,
    pub compression: String,
}

impl Default for TcpConfig {
    fn default() -> Self {
        Self {
            listen: ":2003".into(),
            enabled: true,
            buffer_size: 0,
            compression: String::new(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "kebab-case")]
pub struct PickleConfig {
    pub listen: String,
    pub max_message_size: u32,
    pub enabled: bool,
    pub buffer_size: usize,
}

impl Default for PickleConfig {
    fn default() -> Self {
        Self {
            listen: ":2004".into(),
            max_message_size: 67_108_864,
            enabled: true,
            buffer_size: 0,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "kebab-case")]
pub struct TagsConfig {
    pub enabled: bool,
    pub tagdb_url: String,
    #[serde(deserialize_with = "deserialize_duration")]
    pub tagdb_timeout: Duration,
    pub tagdb_chunk_size: usize,
    pub tagdb_update_interval: u64,
    pub local_dir: String,
}

impl Default for TagsConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            tagdb_url: "http://127.0.0.1:8000".into(),
            tagdb_timeout: Duration::from_secs(1),
            tagdb_chunk_size: 32,
            tagdb_update_interval: 100,
            local_dir: "/var/lib/graphite/tagging/".into(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "kebab-case")]
pub struct PprofConfig {
    pub listen: String,
    pub enabled: bool,
}

impl Default for PprofConfig {
    fn default() -> Self {
        Self {
            listen: "127.0.0.1:7007".into(),
            enabled: false,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "kebab-case")]
pub struct PrometheusConfig {
    pub enabled: bool,
    pub endpoint: String,
    pub labels: BTreeMap<String, String>,
    pub listen: Option<String>,
}

impl Default for PrometheusConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            endpoint: "/metrics".into(),
            labels: BTreeMap::new(),
            listen: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "kebab-case")]
pub struct ClickHouseConfig {
    pub url: String,
    pub database: String,
    pub table: String,
    pub user: Option<String>,
    pub password: Option<String>,
    pub batch_size: usize,
    #[serde(deserialize_with = "deserialize_duration")]
    pub flush_interval: Duration,
    #[serde(deserialize_with = "deserialize_duration")]
    pub timeout: Duration,
    pub connect_retries: usize,
    #[serde(deserialize_with = "deserialize_duration")]
    pub connect_retry_interval: Duration,
    #[serde(deserialize_with = "deserialize_duration")]
    pub ttl: Duration,
    pub auto_migrate: bool,
}

impl Default for ClickHouseConfig {
    fn default() -> Self {
        Self {
            url: "http://127.0.0.1:8123".into(),
            database: DEFAULT_DATABASE.into(),
            table: DEFAULT_TABLE.into(),
            user: None,
            password: None,
            batch_size: 5000,
            flush_interval: Duration::from_secs(1),
            timeout: Duration::from_secs(10),
            connect_retries: 10,
            connect_retry_interval: Duration::from_secs(1),
            ttl: Duration::ZERO,
            auto_migrate: true,
        }
    }
}

fn deserialize_duration<'de, D>(deserializer: D) -> Result<Duration, D::Error>
where
    D: Deserializer<'de>,
{
    let value = String::deserialize(deserializer)?;
    duration::parse(&value).map_err(de::Error::custom)
}

impl Config {
    pub fn load_with_env(path: Option<&str>) -> Result<Self, ConfigError> {
        let mut config = Self::load(path)?;
        config.apply_clickhouse_env()?;
        Ok(config)
    }

    /// Applies the documented ClickHouse connection mapping without changing
    /// the classic go-carbon TOML shape. Empty user/password values unset them.
    pub fn apply_clickhouse_env(&mut self) -> Result<(), ConfigError> {
        self.apply_clickhouse_env_with(|key| std::env::var(key).ok())
    }

    pub fn apply_clickhouse_env_with<F>(&mut self, lookup: F) -> Result<(), ConfigError>
    where
        F: Fn(&str) -> Option<String>,
    {
        let mapped = |specific: &str, generic: &str| lookup(specific).or_else(|| lookup(generic));
        if let Some(value) = mapped("GO_CARBON_CLICKHOUSE_URL", "CLICKHOUSE_URL") {
            self.clickhouse.url = value;
        }
        if let Some(value) = mapped("GO_CARBON_CLICKHOUSE_DATABASE", "CLICKHOUSE_DATABASE") {
            self.clickhouse.database = value;
        }
        if let Some(value) = mapped("GO_CARBON_CLICKHOUSE_TABLE", "CLICKHOUSE_TABLE") {
            self.clickhouse.table = value;
        }
        if let Some(value) = mapped("GO_CARBON_CLICKHOUSE_USER", "CLICKHOUSE_USER") {
            self.clickhouse.user = (!value.is_empty()).then_some(value);
        }
        if let Some(value) = mapped("GO_CARBON_CLICKHOUSE_PASSWORD", "CLICKHOUSE_PASSWORD") {
            self.clickhouse.password = (!value.is_empty()).then_some(value);
        }
        self.validate()
    }

    pub fn load(path: Option<&str>) -> Result<Self, ConfigError> {
        let config = match path.filter(|p| !p.is_empty()) {
            Some(path) => {
                let body = std::fs::read_to_string(path).map_err(|error| {
                    ConfigError::new("config", format!("cannot read {path:?}: {error}"))
                })?;
                Self::parse_str(&body)?
            }
            None => Self::default(),
        };
        config.validate()?;
        Ok(config)
    }

    pub fn parse_str(body: &str) -> Result<Self, ConfigError> {
        // go-carbon accepts both `[logging]` and `[[logging]]` by rewriting the former.
        let normalized = body
            .lines()
            .map(|line| {
                if line.trim() == "[logging]" {
                    "[[logging]]"
                } else {
                    line
                }
            })
            .collect::<Vec<_>>()
            .join("\n");
        let raw: toml::Table = toml::from_str(&normalized)
            .map_err(|error| ConfigError::new("toml", error.to_string()))?;
        for section in ["persister", "rewriter", "rewriters"] {
            if raw.contains_key(section) {
                let message = if section == "persister" {
                    format!(
                        "unsupported section: go-carbon v0.19.1 has no [persister] section; Whisper persister options live under [whisper] and are excluded under the ClickHouse sink ({ADR_INERT_SETTINGS})"
                    )
                } else {
                    format!(
                        "unsupported section: go-carbon v0.19.1 has no metric-name rewriter configuration; rewriters are excluded ({ADR_INERT_SETTINGS})"
                    )
                };
                return Err(ConfigError::new(section, message));
            }
        }
        let config: Config = toml::from_str(&normalized)
            .map_err(|error| ConfigError::new("toml", error.to_string()))?;
        config.validate()?;
        Ok(config)
    }

    pub fn validate(&self) -> Result<(), ConfigError> {
        self.validate_common()?;
        // Match go-carbon's error precedence: an invalid cache write strategy is
        // reported before unrelated section checks such as whisper.enabled.
        self.validate_cache()?;
        self.validate_whisper()?;
        self.validate_receivers()?;
        self.validate_out_of_scope()?;
        self.validate_clickhouse()?;
        self.validate_metrics()?;
        Ok(())
    }

    fn validate_common(&self) -> Result<(), ConfigError> {
        if !self.common.metric_endpoint.is_empty() && self.common.metric_endpoint != "local" {
            return Err(ConfigError::unsupported(
                "common.metric-endpoint",
                format!(
                    "{:?}; only \"\" and \"local\" are supported",
                    self.common.metric_endpoint
                ),
            ));
        }
        Ok(())
    }

    fn validate_whisper(&self) -> Result<(), ConfigError> {
        if !self.whisper.enabled {
            return Err(ConfigError::unsupported(
                "whisper.enabled",
                "false; the ClickHouse sink replaces Whisper and cannot be disabled",
            ));
        }
        if self.whisper.workers == 0 {
            return Err(ConfigError::unsupported(
                "whisper.workers",
                "0; must be at least 1",
            ));
        }
        if self.whisper.schemas_file.is_empty() {
            return Err(ConfigError::new(
                "whisper.schemas-file",
                "must not be empty",
            ));
        }
        if !self.whisper.quotas_file.is_empty() {
            return Err(ConfigError::unsupported(
                "whisper.quotas-file",
                format!("{:?}; quotas are out of scope", self.whisper.quotas_file),
            ));
        }
        if self.whisper.compressed {
            return Err(ConfigError::unsupported(
                "whisper.compressed",
                "true; Whisper compression does not apply to ClickHouse",
            ));
        }
        if self.whisper.online_migration {
            return Err(ConfigError::unsupported(
                "whisper.online-migration",
                "true; Whisper file migration is out of scope",
            ));
        }
        Ok(())
    }

    fn validate_cache(&self) -> Result<(), ConfigError> {
        if let Err(diagnostic) = config_policy::check_write_strategy(&self.cache.write_strategy) {
            return Err(ConfigError::new(
                diagnostic.key,
                format!(
                    "unknown strategy {:?}; {} \"max\", \"sorted\" or \"noop\"",
                    self.cache.write_strategy, diagnostic.hint
                ),
            ));
        }
        if self.cache.bloom_size != 0 {
            return Err(ConfigError::unsupported(
                "cache.bloom-size",
                format!(
                    "{}; bloom filter cache is out of scope",
                    self.cache.bloom_size
                ),
            ));
        }
        Ok(())
    }

    fn validate_receivers(&self) -> Result<(), ConfigError> {
        if self.tcp.enabled {
            validate_listen("tcp.listen", &self.tcp.listen)?;
            if !self.tcp.compression.is_empty() {
                return Err(ConfigError::unsupported(
                    "tcp.compression",
                    format!(
                        "{:?}; compressed TCP input is out of scope",
                        self.tcp.compression
                    ),
                ));
            }
        }
        if self.udp.enabled {
            validate_listen("udp.listen", &self.udp.listen)?;
        }
        if self.pickle.enabled {
            validate_listen("pickle.listen", &self.pickle.listen)?;
        }
        self.receiver_specs()?;
        Ok(())
    }

    fn validate_out_of_scope(&self) -> Result<(), ConfigError> {
        // The reference go-carbon configuration enables `[carbonserver]`.
        // The ingestion port accepts that section for config compatibility but
        // does not serve it; Graphite query APIs are provided by graphite-api
        // (BRO-4). The remaining out-of-scope sections stay explicit errors.
        let _ = table_enabled(&self.carbonserver, "carbonserver")?;
        if table_enabled(&self.carbonlink, "carbonlink")? {
            return Err(ConfigError::unsupported(
                "carbonlink.enabled",
                "true; carbonlink recent-point cache queries are out of scope; graph queries read ClickHouse through graphite-api (docs/adr/0001-carbonlink-out-of-scope.md)",
            ));
        }
        for (section, table) in [("grpc", &self.grpc), ("tracing", &self.tracing)] {
            if table_enabled(table, section)? {
                return Err(ConfigError::unsupported(
                    &format!("{section}.enabled"),
                    "true; this section is out of scope for the ingestion slice",
                ));
            }
        }
        if self.pprof.enabled {
            return Err(ConfigError::unsupported(
                "pprof.enabled",
                "true; pprof endpoints are out of scope (its listen address hosts /metrics)",
            ));
        }
        Ok(())
    }

    fn validate_clickhouse(&self) -> Result<(), ConfigError> {
        let url = self.clickhouse.url.trim();
        if url.is_empty() {
            return Err(ConfigError::new("clickhouse.url", "must not be empty"));
        }
        if !url.starts_with("http://") {
            return Err(ConfigError::unsupported(
                "clickhouse.url",
                format!("{url:?}; only plain http:// endpoints are supported"),
            ));
        }
        if url.contains('?') || url.contains('#') {
            return Err(ConfigError::new(
                "clickhouse.url",
                "must not contain a query string or fragment",
            ));
        }
        if let Some((_, rest)) = url.split_once("://")
            && rest
                .split('/')
                .next()
                .is_some_and(|authority| authority.contains('@'))
        {
            return Err(ConfigError::new(
                "clickhouse.url",
                "must not embed credentials; use clickhouse.user and clickhouse.password",
            ));
        }
        validate_identifier("clickhouse.database", &self.clickhouse.database)?;
        validate_identifier("clickhouse.table", &self.clickhouse.table)?;
        if self.clickhouse.batch_size == 0 {
            return Err(ConfigError::new(
                "clickhouse.batch-size",
                "must be at least 1",
            ));
        }
        for (key, value) in [
            ("clickhouse.flush-interval", self.clickhouse.flush_interval),
            ("clickhouse.timeout", self.clickhouse.timeout),
            (
                "clickhouse.connect-retry-interval",
                self.clickhouse.connect_retry_interval,
            ),
        ] {
            if value.is_zero() {
                return Err(ConfigError::new(key, "must be greater than zero"));
            }
        }
        if self.clickhouse.ttl.subsec_nanos() != 0 {
            return Err(ConfigError::new(
                "clickhouse.ttl",
                "must be a whole number of seconds (or 0s)",
            ));
        }
        Ok(())
    }

    fn validate_metrics(&self) -> Result<(), ConfigError> {
        if self.prometheus.enabled {
            if !self.prometheus.endpoint.starts_with('/')
                || self.prometheus.endpoint.contains(char::is_whitespace)
                || self.prometheus.endpoint.contains('?')
                || self.prometheus.endpoint.contains('#')
            {
                return Err(ConfigError::new(
                    "prometheus.endpoint",
                    "must be an absolute path without whitespace, query, or fragment",
                ));
            }
            if matches!(self.prometheus.endpoint.as_str(), "/health" | "/readyz") {
                return Err(ConfigError::new(
                    "prometheus.endpoint",
                    "must not collide with the built-in /health or /readyz endpoint",
                ));
            }
            let listen = self
                .prometheus
                .listen
                .as_deref()
                .unwrap_or(&self.pprof.listen);
            validate_listen("prometheus.listen", listen)?;
            let reserved: BTreeSet<&str> =
                ["protocol", "result", "reason", "le"].into_iter().collect();
            for key in self.prometheus.labels.keys() {
                if !is_metric_label_name(key) {
                    return Err(ConfigError::new(
                        "prometheus.labels",
                        format!("invalid label name {key:?}"),
                    ));
                }
                if reserved.contains(key.as_str()) {
                    return Err(ConfigError::new(
                        "prometheus.labels",
                        format!("label {key:?} collides with a built-in metric label"),
                    ));
                }
            }
        }
        Ok(())
    }

    /// Named warnings for settings accepted for classic go-carbon compatibility
    /// that are deliberately excluded under the ClickHouse sink. Settings that
    /// equal their go-carbon defaults are not reported because choosing the
    /// default does not request different behaviour; every non-default ignored
    /// value produces a warning naming its TOML path and the exclusion ADR.
    pub fn compatibility_warnings(&self) -> Vec<ConfigWarning> {
        let mut warnings = Vec::new();
        let adr = ADR_INERT_SETTINGS;
        let mut warn = |key: &str, message: String| {
            warnings.push(ConfigWarning::new(key, message));
        };

        if table_flag(&self.carbonserver, "enabled") {
            warn(
                "carbonserver.enabled",
                format!(
                    "accepted for starter-config compatibility but not served; Graphite query/render APIs are delegated to graphite-api (BRO-4) over ClickHouse ({adr})"
                ),
            );
        }

        if self.tags.enabled {
            warn(
                "tags.tagdb",
                format!(
                    "tagdb sync is excluded under the ClickHouse sink: tagdb-url, tagdb-timeout, tagdb-chunk-size, tagdb-update-interval, and local-dir are accepted for compatibility only; tagged-name normalization still applies and tag queries are served by graphite-api (BRO-4) ({adr})"
                ),
            );
        }

        if !self.whisper.aggregation_file.is_empty() {
            warn(
                "whisper.aggregation-file",
                "validated but not applied; Whisper-style multi-archive rollups are not implemented (tracked by BRO-30; docs/contract/drop-in.md section 6)"
                    .into(),
            );
        }

        let whisper = &self.whisper;
        if whisper.data_dir.trim_end_matches('/') != "/var/lib/graphite/whisper" {
            warn(
                "whisper.data-dir",
                format!(
                    "accepted for go-carbon compatibility but no Whisper files are written; ClickHouse ([clickhouse]) is the storage sink (Whisper persister option; {adr})"
                ),
            );
        }
        if whisper.workers != 1 {
            warn(
                "whisper.workers",
                format!(
                    "accepted for go-carbon compatibility but has no effect; ClickHouse batching uses [clickhouse] batch-size and flush-interval (Whisper persister option; {adr})"
                ),
            );
        }
        if whisper.max_updates_per_second != 0 {
            warn(
                "whisper.max-updates-per-second",
                format!(
                    "accepted for go-carbon compatibility but has no effect; ClickHouse flushes are bounded by [clickhouse] batch-size and flush-interval (Whisper persister option; {adr})"
                ),
            );
        }
        if whisper.sparse_create {
            warn(
                "whisper.sparse-create",
                format!(
                    "accepted for go-carbon compatibility but has no effect; ClickHouse does not create sparse Whisper files ({adr})"
                ),
            );
        }
        if (whisper.physical_size_factor - 0.75).abs() > f32::EPSILON {
            warn(
                "whisper.physical-size-factor",
                format!(
                    "accepted for go-carbon compatibility but has no effect under the ClickHouse sink ({adr})"
                ),
            );
        }
        if whisper.flock {
            warn(
                "whisper.flock",
                format!(
                    "accepted for go-carbon compatibility but has no effect; ClickHouse replaces Whisper file locking ({adr})"
                ),
            );
        }
        if !whisper.hash_filenames {
            warn(
                "whisper.hash-filenames",
                format!(
                    "accepted for go-carbon compatibility but has no effect; ClickHouse stores the metric name directly ({adr})"
                ),
            );
        }
        if whisper.remove_empty_file {
            warn(
                "whisper.remove-empty-file",
                format!(
                    "accepted for go-carbon compatibility but has no effect; ClickHouse replaces Whisper files ({adr})"
                ),
            );
        }
        if whisper.online_migration_rate != 5 {
            warn(
                "whisper.online-migration-rate",
                format!(
                    "accepted for go-carbon compatibility but has no effect under the ClickHouse sink; Whisper file migration is excluded ({adr})"
                ),
            );
        }
        if !whisper.online_migration_global_scope.is_empty() {
            warn(
                "whisper.online-migration-global-scope",
                format!(
                    "accepted for go-carbon compatibility but has no effect under the ClickHouse sink; Whisper file migration is excluded ({adr})"
                ),
            );
        }

        if self.common.logfile.is_some() {
            warn(
                "common.logfile",
                format!(
                    "accepted for go-carbon compatibility but not applied; the binary logs to stderr ({adr})"
                ),
            );
        }
        if self.common.log_level.is_some() {
            warn(
                "common.log-level",
                format!(
                    "accepted for go-carbon compatibility but not applied; the binary logs to stderr ({adr})"
                ),
            );
        }
        if self.common.graph_prefix != "carbon.agents.{host}" {
            warn(
                "common.graph-prefix",
                format!(
                    "accepted for go-carbon compatibility but internal Graphite metrics are not emitted; metrics use [prometheus] ({adr})"
                ),
            );
        }
        if self.common.metric_interval != Duration::from_secs(60) {
            warn(
                "common.metric-interval",
                format!(
                    "accepted for go-carbon compatibility but internal Graphite metrics are not emitted; metrics use [prometheus] ({adr})"
                ),
            );
        }
        if self.common.max_cpu != 1 {
            warn(
                "common.max-cpu",
                format!(
                    "accepted for go-carbon compatibility but does not limit Rust threads or CPUs ({adr})"
                ),
            );
        }
        if !self.common.user.is_empty() && self.common.user != "carbon" {
            warn(
                "common.user",
                format!(
                    "accepted for go-carbon compatibility but privilege dropping is not performed; run under a supervisor as the intended user ({adr})"
                ),
            );
        }
        if table_flag(&self.dump, "enabled") {
            warn(
                "dump.enabled",
                format!(
                    "accepted for go-carbon compatibility but USR2 dump/restore is not implemented (tracked by BRO-35; {adr})"
                ),
            );
        }
        if !self.logging.is_empty() {
            warn(
                "logging",
                format!(
                    "[[logging]] entries are accepted for go-carbon compatibility but not applied; the binary logs to stderr ({adr})"
                ),
            );
        }

        warnings
    }

    pub fn receiver_specs(&self) -> Result<Vec<ReceiverSpec>, ConfigError> {
        let mut specs = Vec::new();
        if self.udp.enabled {
            specs.push(ReceiverSpec {
                name: "udp".into(),
                protocol: ReceiverProtocol::Udp,
                listen: self.udp.listen.clone(),
                buffer_size: self.udp.buffer_size,
                max_message_size: 0,
            });
        }
        if self.tcp.enabled {
            if !self.tcp.compression.is_empty() {
                return Err(ConfigError::unsupported(
                    "tcp.compression",
                    format!(
                        "{:?}; compressed TCP input is out of scope",
                        self.tcp.compression
                    ),
                ));
            }
            specs.push(ReceiverSpec {
                name: "tcp".into(),
                protocol: ReceiverProtocol::Tcp,
                listen: self.tcp.listen.clone(),
                buffer_size: self.tcp.buffer_size,
                max_message_size: 0,
            });
        }
        if self.pickle.enabled {
            specs.push(ReceiverSpec {
                name: "pickle".into(),
                protocol: ReceiverProtocol::Pickle,
                listen: self.pickle.listen.clone(),
                buffer_size: self.pickle.buffer_size,
                max_message_size: self.pickle.max_message_size,
            });
        }

        for (name, raw) in &self.receiver {
            if name.is_empty() {
                return Err(ConfigError::new(
                    "receiver",
                    "receiver name must not be empty",
                ));
            }
            let protocol_value = raw
                .get("protocol")
                .ok_or_else(|| {
                    ConfigError::new(format!("receiver.{name}.protocol"), "protocol is required")
                })?
                .as_str()
                .ok_or_else(|| {
                    ConfigError::new(
                        format!("receiver.{name}.protocol"),
                        "protocol must be a string",
                    )
                })?;
            let protocol_key = format!("receiver.{name}.protocol");
            let enabled = match raw.get("enabled") {
                None => true,
                Some(value) => value.as_bool().ok_or_else(|| {
                    ConfigError::new(format!("receiver.{name}.enabled"), "must be a boolean")
                })?,
            };
            let protocol = match protocol_value.to_ascii_lowercase().as_str() {
                "tcp" => ReceiverProtocol::Tcp,
                "udp" => ReceiverProtocol::Udp,
                "pickle" => ReceiverProtocol::Pickle,
                other => {
                    if !enabled {
                        continue;
                    }
                    return Err(ConfigError::unsupported(
                        &protocol_key,
                        format!("{other:?}; only tcp, udp, and pickle receivers are supported"),
                    ));
                }
            };
            if !enabled {
                continue;
            }

            let mut options = raw.clone();
            options.remove("protocol");
            options.remove("enabled");
            let spec = match protocol {
                ReceiverProtocol::Tcp => {
                    let tcp: TcpConfig = toml::Value::Table(options).try_into().map_err(
                        |error: toml::de::Error| {
                            ConfigError::new(format!("receiver.{name}"), error.to_string())
                        },
                    )?;
                    if !tcp.compression.is_empty() {
                        return Err(ConfigError::unsupported(
                            &format!("receiver.{name}.compression"),
                            format!(
                                "{:?}; compressed TCP input is out of scope",
                                tcp.compression
                            ),
                        ));
                    }
                    validate_listen(&format!("receiver.{name}.listen"), &tcp.listen)?;
                    ReceiverSpec {
                        name: name.clone(),
                        protocol,
                        listen: tcp.listen,
                        buffer_size: tcp.buffer_size,
                        max_message_size: 0,
                    }
                }
                ReceiverProtocol::Udp => {
                    options.remove("log-incomplete");
                    let udp: UdpConfig = toml::Value::Table(options).try_into().map_err(
                        |error: toml::de::Error| {
                            ConfigError::new(format!("receiver.{name}"), error.to_string())
                        },
                    )?;
                    validate_listen(&format!("receiver.{name}.listen"), &udp.listen)?;
                    ReceiverSpec {
                        name: name.clone(),
                        protocol,
                        listen: udp.listen,
                        buffer_size: udp.buffer_size,
                        max_message_size: 0,
                    }
                }
                ReceiverProtocol::Pickle => {
                    let pickle: PickleConfig = toml::Value::Table(options).try_into().map_err(
                        |error: toml::de::Error| {
                            ConfigError::new(format!("receiver.{name}"), error.to_string())
                        },
                    )?;
                    validate_listen(&format!("receiver.{name}.listen"), &pickle.listen)?;
                    ReceiverSpec {
                        name: name.clone(),
                        protocol,
                        listen: pickle.listen,
                        buffer_size: pickle.buffer_size,
                        max_message_size: pickle.max_message_size,
                    }
                }
            };
            specs.push(spec);
        }
        Ok(specs)
    }

    pub fn load_schemas(&self) -> Result<schemas::SchemaSet, String> {
        let schemas = schemas::Schemas::read(&self.whisper.schemas_file)?;
        let aggregations = if self.whisper.aggregation_file.is_empty() {
            schemas::Aggregations::default()
        } else {
            schemas::Aggregations::read(&self.whisper.aggregation_file).map_err(|error| {
                if error.starts_with("cannot read aggregation-file") {
                    error
                } else {
                    format!("invalid aggregation-file: {error}")
                }
            })?
        };
        Ok(schemas::SchemaSet {
            schemas,
            aggregations,
        })
    }

    pub fn prometheus_listen(&self) -> Option<&str> {
        if !self.prometheus.enabled {
            return None;
        }
        Some(
            self.prometheus
                .listen
                .as_deref()
                .unwrap_or(&self.pprof.listen),
        )
    }

    pub fn default_config_toml() -> String {
        format!(
            r#"[common]
user = "carbon"
graph-prefix = "carbon.agents.{{host}}"
metric-endpoint = "local"
metric-interval = "1m0s"
max-cpu = 1

[whisper]
data-dir = "/var/lib/graphite/whisper"
schemas-file = "/etc/go-carbon/storage-schemas.conf"
aggregation-file = ""
workers = 1
max-updates-per-second = 0
sparse-create = false
physical-size-factor = 0.75
flock = false
compressed = false
enabled = true
hash-filenames = true
remove-empty-file = false
online-migration = false

[cache]
max-size = 1000000
write-strategy = "max"
bloom-size = 0

[udp]
listen = ":2003"
enabled = true
buffer-size = 0

[tcp]
listen = ":2003"
enabled = true
buffer-size = 0
compression = ""

[pickle]
listen = ":2004"
max-message-size = 67108864
enabled = true
buffer-size = 0

[tags]
enabled = false

[carbonlink]
enabled = false

[grpc]
enabled = false

[carbonserver]
enabled = false

[pprof]
listen = "127.0.0.1:7007"
enabled = false

[prometheus]
enabled = false
endpoint = "/metrics"

[clickhouse]
url = "http://127.0.0.1:8123"
database = "{DEFAULT_DATABASE}"
table = "{DEFAULT_TABLE}"
batch-size = 5000
flush-interval = "1s"
timeout = "10s"
connect-retries = 10
connect-retry-interval = "1s"
ttl = "0s"
auto-migrate = true
"#
        )
    }
}

fn table_enabled(table: &toml::Table, section: &str) -> Result<bool, ConfigError> {
    match table.get("enabled") {
        None => Ok(false),
        Some(value) => value
            .as_bool()
            .ok_or_else(|| ConfigError::new(format!("{section}.enabled"), "must be a boolean")),
    }
}

fn table_flag(table: &toml::Table, key: &str) -> bool {
    table
        .get(key)
        .and_then(toml::Value::as_bool)
        .unwrap_or(false)
}

fn is_identifier(value: &str) -> bool {
    let mut chars = value.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    (first.is_ascii_alphabetic() || first == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

fn validate_identifier(key: &str, value: &str) -> Result<(), ConfigError> {
    if is_identifier(value) {
        Ok(())
    } else {
        Err(ConfigError::new(
            key,
            format!("{value:?} must be a plain ClickHouse identifier ([A-Za-z_][A-Za-z0-9_]*)"),
        ))
    }
}

fn validate_listen(key: &str, value: &str) -> Result<(), ConfigError> {
    let Some((_, port)) = value.rsplit_once(':') else {
        return Err(ConfigError::new(
            key,
            format!("{value:?} must be host:port or :port"),
        ));
    };
    if port.is_empty() || port.parse::<u16>().is_err() {
        return Err(ConfigError::new(
            key,
            format!("{value:?} has an invalid port"),
        ));
    }
    Ok(())
}

fn is_metric_label_name(name: &str) -> bool {
    !name.is_empty()
        && name
            .chars()
            .enumerate()
            .all(|(i, c)| c == '_' || c.is_ascii_alphanumeric() && (i > 0 || !c.is_ascii_digit()))
}

/// Go's net.Listen accepts `:2003`; Rust's socket addresses need an explicit host.
pub fn normalize_listen(address: &str) -> String {
    if address.starts_with(':') {
        format!("0.0.0.0{address}")
    } else {
        address.to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_defaults_and_empty_config() {
        let config = Config::parse_str("").unwrap();
        assert_eq!(config.tcp.listen, ":2003");
        assert_eq!(config.pickle.listen, ":2004");
        assert_eq!(
            config.whisper.schemas_file,
            "/etc/go-carbon/storage-schemas.conf"
        );
        assert_eq!(config.clickhouse.database, "graphite");
        assert_eq!(config.clickhouse.batch_size, 5000);
        assert!(
            config
                .receiver_specs()
                .unwrap()
                .iter()
                .any(|r| r.name == "pickle")
        );
    }

    #[test]
    fn parses_upstream_shapes_and_clickhouse_mapping() {
        let config = Config::parse_str(
            r#"
[common]
metric-endpoint = "local"
metric-interval = "30s"
graph-prefix = "test"

[whisper]
schemas-file = "schemas.conf"
aggregation-file = ""
workers = 4
flock = true
hash-filenames = true
enabled = true

[cache]
max-size = 100
write-strategy = "sorted"

[tcp]
listen = "0.0.0.0:2003"
compression = ""

[udp]
listen = "0.0.0.0:2003"

[pickle]
listen = "0.0.0.0:2004"
max-message-size = 1024

[tags]
enabled = true
tagdb-url = "http://127.0.0.1:8000"

[receiver.tcp2]
protocol = "tcp"
listen = "0.0.0.0:2013"

[carbonlink]
enabled = false
[carbonserver]
enabled = false
[grpc]
enabled = false
[prometheus]
enabled = true
endpoint = "/metrics"
labels = { env = "demo" }
[clickhouse]
url = "http://clickhouse:8123"
database = "graphite"
table = "metrics"
batch-size = 10
flush-interval = "500ms"
"#,
        )
        .unwrap();
        assert_eq!(config.common.metric_interval, Duration::from_secs(30));
        assert_eq!(config.cache.write_strategy, "sorted");
        assert_eq!(config.pickle.max_message_size, 1024);
        let specs = config.receiver_specs().unwrap();
        assert_eq!(specs.len(), 4);
        assert!(
            specs
                .iter()
                .any(|s| s.name == "tcp2" && s.listen.ends_with(":2013"))
        );
        assert_eq!(config.prometheus_listen(), Some("127.0.0.1:7007"));
        assert_eq!(config.clickhouse.flush_interval, Duration::from_millis(500));
    }

    #[test]
    fn accepts_reference_go_carbon_configuration() {
        let config = Config::parse_str(
            r#"
[common]
user = ""
graph-prefix = "carbon.agents.golden"
metric-endpoint = ""
max-cpu = 1

[whisper]
data-dir = "/var/lib/graphite/whisper"
schemas-file = "storage-schemas.conf"
aggregation-file = "storage-aggregation.conf"
workers = 1
enabled = true
hash-filenames = true

[cache]
max-size = 1000000
write-strategy = "max"

[tcp]
listen = "0.0.0.0:2003"
enabled = true

[udp]
listen = "127.0.0.1:0"
enabled = false

[pickle]
listen = "0.0.0.0:2004"
max-message-size = 67108864
enabled = true

[carbonlink]
listen = "127.0.0.1:0"
enabled = false

[grpc]
listen = "127.0.0.1:0"
enabled = false

[tags]
enabled = true
tagdb-url = "http://graphite-web:80"
local-dir = "/var/lib/graphite/tagging"
tagdb-update-interval = 1

[carbonserver]
listen = "0.0.0.0:48080"
enabled = true
scan-frequency = "1s"
query-cache-enabled = false
find-cache-enabled = false
trigram-index = false
trie-index = true
realtime-index = 1
no-service-when-index-is-not-ready = false

[dump]
enabled = false

[pprof]
enabled = false

[[logging]]
logger = ""
file = "stdout"
level = "error"
encoding = "console"
"#,
        )
        .unwrap();
        assert_eq!(config.tcp.listen, "0.0.0.0:2003");
        assert_eq!(config.pickle.listen, "0.0.0.0:2004");
        assert_eq!(config.cache.write_strategy, "max");
        assert!(config.tags.enabled);
        assert!(config.whisper.enabled);
        assert!(
            config
                .carbonserver
                .get("enabled")
                .and_then(toml::Value::as_bool)
                == Some(true)
        );
        assert_eq!(config.receiver_specs().unwrap().len(), 2);
    }

    #[test]
    fn invalid_write_strategy_diagnostic_matches_contract() {
        let error = Config::parse_str(
            r#"
[whisper]
enabled = false

[cache]
write-strategy = "bogus"
"#,
        )
        .unwrap_err();
        let message = error.to_string().to_lowercase();
        assert!(message.contains("write-strategy"), "{message}");
        assert!(message.contains("support only"), "{message}");
    }

    #[test]
    fn named_errors_for_out_of_scope_settings() {
        let cases = [
            ("[grpc]\nenabled = true\n", "grpc.enabled"),
            ("[carbonlink]\nenabled = true\n", "carbonlink.enabled"),
            ("[tracing]\nenabled = true\n", "tracing.enabled"),
            ("[pprof]\nenabled = true\n", "pprof.enabled"),
            ("[tcp]\ncompression = \"gzip\"\n", "tcp.compression"),
            ("[cache]\nbloom-size = 5\n", "cache.bloom-size"),
            (
                "[common]\nmetric-endpoint = \"tcp://127.0.0.1:2003\"\n",
                "common.metric-endpoint",
            ),
            ("[whisper]\ncompressed = true\n", "whisper.compressed"),
            (
                "[whisper]\nonline-migration = true\n",
                "whisper.online-migration",
            ),
            (
                "[receiver.http]\nprotocol = \"http\"\nlisten = \":2007\"\n",
                "receiver.http.protocol",
            ),
            (
                "[clickhouse]\nurl = \"https://clickhouse:8443\"\n",
                "clickhouse.url",
            ),
            (
                "[clickhouse]\ndatabase = \"graphite; DROP TABLE x\"\n",
                "clickhouse.database",
            ),
            ("[clickhouse]\ntable = \"metrics\"\nunknown = 1\n", "toml"),
        ];
        for (body, key) in cases {
            let error = Config::parse_str(body).unwrap_err();
            assert!(
                error.key.contains(key) || error.to_string().contains(key),
                "{body:?} produced {error}"
            );
        }
    }

    #[test]
    fn carbonlink_disabled_is_accepted_and_enabled_is_rejected_by_name() {
        let disabled = Config::parse_str(
            r#"
[carbonlink]
listen = "127.0.0.1:7002"
enabled = false
read-timeout = "30s"
"#,
        )
        .unwrap();
        assert_eq!(
            disabled
                .carbonlink
                .get("enabled")
                .and_then(toml::Value::as_bool),
            Some(false)
        );

        let error = Config::parse_str(
            r#"
[carbonlink]
listen = "127.0.0.1:7002"
enabled = true
"#,
        )
        .unwrap_err();
        assert_eq!(error.key, "carbonlink.enabled");
        let message = error.to_string();
        assert!(message.contains("carbonlink"), "{message}");
        assert!(message.contains("ClickHouse"), "{message}");
        assert!(
            message.contains("docs/adr/0001-carbonlink-out-of-scope.md"),
            "{message}"
        );
    }

    #[test]
    fn accepts_disabled_out_of_scope_receivers() {
        let config = Config::parse_str(
            r#"
[receiver.http]
protocol = "http"
listen = ":2007"
enabled = false
"#,
        )
        .unwrap();
        assert_eq!(config.receiver_specs().unwrap().len(), 3);
    }

    #[test]
    fn default_toml_round_trips() {
        let body = Config::default_config_toml();
        let config = Config::parse_str(&body).unwrap();
        assert_eq!(config.clickhouse.url, "http://127.0.0.1:8123");
        assert!(!config.prometheus.enabled);
    }

    #[test]
    fn clickhouse_env_overrides_are_validated() {
        let mut config = Config::parse_str("[clickhouse]\nbatch-size = 10\n").unwrap();
        config
            .apply_clickhouse_env_with(|key| match key {
                "GO_CARBON_CLICKHOUSE_URL" => Some("http://clickhouse:8123".into()),
                "GO_CARBON_CLICKHOUSE_DATABASE" => Some("graphite_stack".into()),
                "GO_CARBON_CLICKHOUSE_TABLE" => Some("metrics".into()),
                "GO_CARBON_CLICKHOUSE_USER" => Some("brownfield".into()),
                "GO_CARBON_CLICKHOUSE_PASSWORD" => Some("demo".into()),
                _ => None,
            })
            .unwrap();
        assert_eq!(config.clickhouse.url, "http://clickhouse:8123");
        assert_eq!(config.clickhouse.database, "graphite_stack");
        assert_eq!(config.clickhouse.user.as_deref(), Some("brownfield"));
        assert_eq!(config.clickhouse.password.as_deref(), Some("demo"));

        let mut invalid = Config::parse_str("").unwrap();
        let error = invalid
            .apply_clickhouse_env_with(|key| {
                (key == "GO_CARBON_CLICKHOUSE_DATABASE").then_some("bad;name".into())
            })
            .unwrap_err();
        assert_eq!(error.key, "clickhouse.database");
    }

    #[test]
    fn default_config_has_no_inert_warnings() {
        let config = Config::parse_str("").unwrap();
        assert!(config.compatibility_warnings().is_empty());
        let config = Config::parse_str(&Config::default_config_toml()).unwrap();
        assert!(config.compatibility_warnings().is_empty());
    }

    #[test]
    fn reference_shaped_config_warns_for_excluded_delegations() {
        let config = Config::parse_str(
            r#"
[common]
user = ""
graph-prefix = "carbon.agents.golden"

[whisper]
data-dir = "/var/lib/graphite/whisper"
schemas-file = "storage-schemas.conf"
aggregation-file = "storage-aggregation.conf"
workers = 1
enabled = true
hash-filenames = true

[tags]
enabled = true
tagdb-url = "http://graphite-web:80"
local-dir = "/var/lib/graphite/tagging"
tagdb-update-interval = 1

[carbonserver]
listen = "0.0.0.0:48080"
enabled = true

[[logging]]
logger = ""
file = "stdout"
level = "error"
encoding = "console"
"#,
        )
        .unwrap();
        let warnings = config.compatibility_warnings();
        let keys = warnings.iter().map(|w| w.key.as_str()).collect::<Vec<_>>();
        assert!(keys.contains(&"carbonserver.enabled"), "{keys:?}");
        assert!(keys.contains(&"tags.tagdb"), "{keys:?}");
        assert!(keys.contains(&"whisper.aggregation-file"), "{keys:?}");
        assert!(keys.contains(&"common.graph-prefix"), "{keys:?}");
        assert!(keys.contains(&"logging"), "{keys:?}");
        assert!(!keys.contains(&"common.user"), "{keys:?}");
        assert!(!keys.contains(&"whisper.data-dir"), "{keys:?}");

        let tags = warnings.iter().find(|w| w.key == "tags.tagdb").unwrap();
        for option in [
            "tagdb-url",
            "tagdb-timeout",
            "tagdb-chunk-size",
            "tagdb-update-interval",
            "local-dir",
        ] {
            assert!(tags.message.contains(option), "{tags}");
        }
        assert!(tags.message.contains("graphite-api"), "{tags}");
        assert!(tags.message.contains(ADR_INERT_SETTINGS), "{tags}");

        let carbonserver = warnings
            .iter()
            .find(|w| w.key == "carbonserver.enabled")
            .unwrap();
        assert!(
            carbonserver.message.contains("graphite-api"),
            "{carbonserver}"
        );
        assert!(
            carbonserver.message.contains(ADR_INERT_SETTINGS),
            "{carbonserver}"
        );

        let aggregation = warnings
            .iter()
            .find(|w| w.key == "whisper.aggregation-file")
            .unwrap();
        assert!(aggregation.message.contains("BRO-30"), "{aggregation}");
        assert!(!aggregation.message.contains("excluded"), "{aggregation}");
    }

    #[test]
    fn non_default_whisper_persister_options_warn_by_name() {
        let config = Config::parse_str(
            r#"
[whisper]
enabled = true
data-dir = "/srv/whisper"
workers = 4
max-updates-per-second = 100
sparse-create = true
physical-size-factor = 0.5
flock = true
hash-filenames = false
remove-empty-file = true
online-migration-rate = 9
online-migration-global-scope = "xff"
"#,
        )
        .unwrap();
        let warnings = config.compatibility_warnings();
        let keys = warnings.iter().map(|w| w.key.as_str()).collect::<Vec<_>>();
        for expected in [
            "whisper.data-dir",
            "whisper.workers",
            "whisper.max-updates-per-second",
            "whisper.sparse-create",
            "whisper.physical-size-factor",
            "whisper.flock",
            "whisper.hash-filenames",
            "whisper.remove-empty-file",
            "whisper.online-migration-rate",
            "whisper.online-migration-global-scope",
        ] {
            assert!(keys.contains(&expected), "{expected} missing from {keys:?}");
            let warning = warnings.iter().find(|w| w.key == expected).unwrap();
            assert!(warning.message.contains("ClickHouse"), "{warning}");
            assert!(warning.message.contains(ADR_INERT_SETTINGS), "{warning}");
        }
    }

    #[test]
    fn common_and_dump_inert_warnings_are_named() {
        let config = Config::parse_str(
            r#"
[common]
user = "graphite"
logfile = "/var/log/go-carbon.log"
log-level = "debug"
graph-prefix = "carbon.custom"
metric-interval = "10s"
max-cpu = 4

[dump]
enabled = true
path = "/var/lib/graphite/dump/"
"#,
        )
        .unwrap();
        let warnings = config.compatibility_warnings();
        let keys = warnings.iter().map(|w| w.key.as_str()).collect::<Vec<_>>();
        for expected in [
            "common.user",
            "common.logfile",
            "common.log-level",
            "common.graph-prefix",
            "common.metric-interval",
            "common.max-cpu",
            "dump.enabled",
        ] {
            assert!(keys.contains(&expected), "{expected} missing from {keys:?}");
            let warning = warnings.iter().find(|w| w.key == expected).unwrap();
            assert!(warning.message.contains(ADR_INERT_SETTINGS), "{warning}");
        }
        let dump = warnings.iter().find(|w| w.key == "dump.enabled").unwrap();
        assert!(dump.message.contains("BRO-35"), "{dump}");
    }

    #[test]
    fn rewriter_and_persister_sections_are_rejected_by_name() {
        for (body, key) in [
            ("[persister]\nenabled = false\n", "persister"),
            ("[rewriter]\npattern = \"^old/\"\n", "rewriter"),
            ("[[rewriters]]\nname = \"rename\"\n", "rewriters"),
        ] {
            let error = Config::parse_str(body).unwrap_err();
            assert_eq!(error.key, key);
            assert!(error.message.contains("unsupported section"), "{error}");
            assert!(
                error.message.contains("inert-go-carbon-config-exclusions"),
                "{error}"
            );
        }
    }

    #[test]
    fn clickhouse_generic_env_fallback_prefers_explicit_names() {
        let mut config = Config::parse_str("").unwrap();
        config
            .apply_clickhouse_env_with(|key| match key {
                "CLICKHOUSE_URL" => Some("http://stack-clickhouse:8123".into()),
                "CLICKHOUSE_DATABASE" => Some("stack_db".into()),
                "CLICKHOUSE_TABLE" => Some("stack_metrics".into()),
                "CLICKHOUSE_USER" => Some("stack_user".into()),
                "CLICKHOUSE_PASSWORD" => Some("stack_password".into()),
                "GO_CARBON_CLICKHOUSE_TABLE" => Some("specific_metrics".into()),
                _ => None,
            })
            .unwrap();
        assert_eq!(config.clickhouse.url, "http://stack-clickhouse:8123");
        assert_eq!(config.clickhouse.database, "stack_db");
        assert_eq!(config.clickhouse.table, "specific_metrics");
        assert_eq!(config.clickhouse.user.as_deref(), Some("stack_user"));
        assert_eq!(
            config.clickhouse.password.as_deref(),
            Some("stack_password")
        );
    }
}
