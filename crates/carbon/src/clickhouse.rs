//! Minimal ClickHouse HTTP client and RowBinary encoder used by the ingestion slice.

use std::collections::HashSet;
use std::fmt::Write as _;
use std::time::Duration;

use ureq::Agent;

use crate::config::ClickHouseConfig;

#[derive(Clone, Debug, PartialEq)]
pub struct Row {
    pub name: String,
    pub timestamp: u32,
    pub value: f64,
}

impl Row {
    pub fn new(name: String, timestamp: u32, value: f64) -> Self {
        Self {
            name,
            timestamp,
            value,
        }
    }
}

/// A materialized lower-archive sample. `step` is the archive's
/// `seconds_per_point`, so archive rows at the same timestamp do not collide
/// with raw rows or with finer archives.
#[derive(Clone, Debug, PartialEq)]
pub struct RollupRow {
    pub name: String,
    pub step: u32,
    pub timestamp: u32,
    pub value: f64,
}

impl RollupRow {
    pub fn new(name: String, step: u32, timestamp: u32, value: f64) -> Self {
        Self {
            name,
            step,
            timestamp,
            value,
        }
    }
}

#[derive(Clone)]
pub struct ClickHouseClient {
    agent: Agent,
    base_url: String,
    database: String,
    table: String,
    user: Option<String>,
    password: Option<String>,
}

impl ClickHouseClient {
    pub fn from_config(config: &ClickHouseConfig) -> Result<Self, String> {
        let base_url = config.url.trim().trim_end_matches('/').to_string();
        if !base_url.starts_with("http://") {
            return Err(format!(
                "clickhouse.url {:?}: only plain http:// endpoints are supported",
                config.url
            ));
        }
        let agent_config = Agent::config_builder()
            .timeout_global(Some(config.timeout))
            .http_status_as_error(false)
            .build();
        Ok(Self {
            agent: Agent::new_with_config(agent_config),
            base_url,
            database: config.database.clone(),
            table: config.table.clone(),
            user: config.user.clone(),
            password: config.password.clone(),
        })
    }

    pub fn database(&self) -> &str {
        &self.database
    }

    pub fn table(&self) -> &str {
        &self.table
    }

    pub fn rollups_table(&self) -> String {
        format!("{}_rollups", self.table)
    }

    fn url(&self, query: Option<&str>) -> String {
        match query {
            Some(query) => format!("{}/?query={}", self.base_url, percent_encode(query)),
            None => format!("{}/", self.base_url),
        }
    }

    fn send(&self, url: &str, content_type: &str, body: &[u8]) -> Result<(u16, String), String> {
        let mut request = self.agent.post(url).content_type(content_type);
        if let Some(user) = &self.user {
            request = request.header("X-ClickHouse-User", user.as_str());
        }
        if let Some(password) = &self.password {
            request = request.header("X-ClickHouse-Key", password.as_str());
        }
        let mut response = request
            .send(body)
            .map_err(|error| format!("ClickHouse request failed: {error}"))?;
        let status = response.status().as_u16();
        let text = response.body_mut().read_to_string().unwrap_or_default();
        Ok((status, text))
    }

    /// Executes SQL without user data (DDL or SELECT). Returns the response body.
    pub fn execute(&self, sql: &str) -> Result<String, String> {
        let (status, text) =
            self.send(&self.url(None), "text/plain; charset=utf-8", sql.as_bytes())?;
        if status >= 400 {
            return Err(format!("ClickHouse HTTP {status}: {}", text.trim()));
        }
        Ok(text)
    }

    pub fn query(&self, sql: &str) -> Result<String, String> {
        self.execute(sql)
    }

    /// Liveness probe used by the `/readyz` endpoint.
    pub fn ping(&self) -> bool {
        self.execute("SELECT 1").is_ok()
    }

    /// Inserts rows using `FORMAT RowBinary`. Returns `(rows, bytes)`.
    pub fn insert_rows(&self, rows: &[Row]) -> Result<(usize, usize), String> {
        if rows.is_empty() {
            return Ok((0, 0));
        }
        let encoded = encode_rows(rows);
        let query = format!(
            "INSERT INTO {}.{} (metric, timestamp, value) FORMAT RowBinary",
            self.database, self.table
        );
        let (status, text) = self.send(
            &self.url(Some(&query)),
            "application/octet-stream",
            &encoded,
        )?;
        if status >= 400 {
            return Err(format!("ClickHouse HTTP {status}: {}", text.trim()));
        }
        Ok((rows.len(), encoded.len()))
    }

    /// Inserts materialized archive rows into `<table>_rollups`.
    pub fn insert_rollup_rows(&self, rows: &[RollupRow]) -> Result<(usize, usize), String> {
        if rows.is_empty() {
            return Ok((0, 0));
        }
        let encoded = encode_rollup_rows(rows);
        let query = format!(
            "INSERT INTO {}.{} (metric, step, timestamp, value) FORMAT RowBinary",
            self.database,
            self.rollups_table()
        );
        let (status, text) = self.send(
            &self.url(Some(&query)),
            "application/octet-stream",
            &encoded,
        )?;
        if status >= 400 {
            return Err(format!("ClickHouse HTTP {status}: {}", text.trim()));
        }
        Ok((rows.len(), encoded.len()))
    }

    /// Reads raw table rows for one metric in `[from, until)`, collapsed with
    /// `FINAL`. Returns `(timestamp, value, received_at_micros)` sorted by
    /// timestamp.
    pub fn query_metric_rows(
        &self,
        metric: &str,
        from: i64,
        until: i64,
    ) -> Result<Vec<(u32, f64, i64)>, String> {
        let table = self.table.clone();
        self.query_rows_from(&table, metric, None, from, until)
    }

    /// Reads materialized archive rows for one metric archive step in
    /// `[from, until)`, collapsed with `FINAL`.
    pub fn query_rollup_rows(
        &self,
        metric: &str,
        step: u32,
        from: i64,
        until: i64,
    ) -> Result<Vec<(u32, f64, i64)>, String> {
        let table = self.rollups_table();
        self.query_rows_from(&table, metric, Some(step), from, until)
    }

    fn query_rows_from(
        &self,
        table: &str,
        metric: &str,
        step: Option<u32>,
        from: i64,
        until: i64,
    ) -> Result<Vec<(u32, f64, i64)>, String> {
        if from >= until {
            return Ok(Vec::new());
        }
        let escaped = metric.replace('\\', "\\\\").replace('\'', "\\'");
        let filter = match step {
            Some(step) => format!(
                "metric = '{escaped}' AND step = {step} AND timestamp >= toDateTime({from}) AND timestamp < toDateTime({until})"
            ),
            None => format!(
                "metric = '{escaped}' AND timestamp >= toDateTime({from}) AND timestamp < toDateTime({until})"
            ),
        };
        let sql = format!(
            "SELECT toUnixTimestamp(timestamp), reinterpretAsUInt64(value), toUnixTimestamp64Micro(received_at) FROM {}.{table} FINAL WHERE {filter} ORDER BY timestamp FORMAT TabSeparated",
            self.database
        );
        let text = self.execute(&sql)?;
        let mut rows = Vec::new();
        for line in text.lines() {
            if line.is_empty() {
                continue;
            }
            let mut parts = line.split('\t');
            let timestamp = parts
                .next()
                .and_then(|value| value.parse::<i64>().ok())
                .and_then(|value| u32::try_from(value).ok())
                .ok_or_else(|| format!("invalid ClickHouse row timestamp in {line:?}"))?;
            let value = parts
                .next()
                .and_then(|value| value.parse::<u64>().ok())
                .map(f64::from_bits)
                .ok_or_else(|| format!("invalid ClickHouse row value in {line:?}"))?;
            let received_at = parts
                .next()
                .and_then(|value| value.parse::<i64>().ok())
                .unwrap_or(0);
            rows.push((timestamp, value, received_at));
        }
        Ok(rows)
    }

    fn migrations_table(&self) -> String {
        format!("{}.go_carbon_migrations", self.database)
    }

    /// Applies idempotent schema migrations and configures optional table TTL.
    /// Returns the migration identifiers applied by this call.
    pub fn migrate(&self, ttl: Duration) -> Result<Vec<String>, String> {
        self.execute(&format!("CREATE DATABASE IF NOT EXISTS {}", self.database))?;
        let migrations_table = self.migrations_table();
        self.execute(&format!(
            "CREATE TABLE IF NOT EXISTS {migrations_table} (migration String, applied_at DateTime('UTC') DEFAULT now()) ENGINE = MergeTree ORDER BY migration"
        ))?;
        let applied_text = self.execute(&format!(
            "SELECT migration FROM {migrations_table} FORMAT TabSeparated"
        ))?;
        let applied: HashSet<&str> = applied_text.lines().collect();
        let rollups_table = self.rollups_table();
        let ttl_seconds = ttl.as_secs();
        let migrations = [
            (
                format!("{}:{}:0001_create_metrics", self.database, self.table),
                create_metrics_table_sql(&self.database, &self.table, ttl_seconds),
            ),
            (
                format!("{}:{}:0002_create_rollups", self.database, self.table),
                create_rollups_table_sql(&self.database, &self.table, ttl_seconds),
            ),
        ];
        let mut newly_applied = Vec::new();
        for (migration_id, sql) in &migrations {
            if !applied.contains(migration_id.as_str()) {
                self.execute(sql)?;
                let escaped = migration_id.replace('\\', "\\\\").replace('\'', "\\'");
                self.execute(&format!(
                    "INSERT INTO {migrations_table} (migration) VALUES ('{escaped}')"
                ))?;
                newly_applied.push(migration_id.clone());
            }
        }
        if ttl_seconds > 0 {
            for table in [&self.table, &rollups_table] {
                self.execute(&format!(
                    "ALTER TABLE {}.{table} MODIFY TTL timestamp + toIntervalSecond({ttl_seconds})",
                    self.database
                ))?;
            }
        }
        Ok(newly_applied)
    }

    /// Verifies an existing table is reachable without changing schema.
    pub fn verify_table(&self) -> Result<(), String> {
        self.execute(&format!(
            "SELECT 1 FROM {}.{} LIMIT 0",
            self.database, self.table
        ))?;
        Ok(())
    }

    /// Verifies the materialized archive table is reachable.
    pub fn verify_rollups_table(&self) -> Result<(), String> {
        self.execute(&format!(
            "SELECT 1 FROM {}.{} LIMIT 0",
            self.database,
            self.rollups_table()
        ))?;
        Ok(())
    }
}

pub fn create_metrics_table_sql(database: &str, table: &str, ttl_seconds: u64) -> String {
    let ttl = if ttl_seconds > 0 {
        format!(" TTL timestamp + toIntervalSecond({ttl_seconds}) DELETE")
    } else {
        String::new()
    };
    format!(
        "CREATE TABLE IF NOT EXISTS {database}.{table} (\
            metric String, \
            value Float64, \
            timestamp DateTime('UTC'), \
            received_at DateTime64(3, 'UTC') DEFAULT now64(3)\
        ) ENGINE = ReplacingMergeTree(received_at) PARTITION BY toYYYYMM(timestamp) ORDER BY (metric, timestamp){ttl} SETTINGS ttl_only_drop_parts = 1"
    )
}

pub fn create_rollups_table_sql(database: &str, table: &str, ttl_seconds: u64) -> String {
    let ttl = if ttl_seconds > 0 {
        format!(" TTL timestamp + toIntervalSecond({ttl_seconds}) DELETE")
    } else {
        String::new()
    };
    format!(
        "CREATE TABLE IF NOT EXISTS {database}.{table}_rollups (\
            metric String, \
            step UInt32, \
            timestamp DateTime('UTC'), \
            value Float64, \
            received_at DateTime64(3, 'UTC') DEFAULT now64(3)\
        ) ENGINE = ReplacingMergeTree(received_at) PARTITION BY toYYYYMM(timestamp) ORDER BY (metric, step, timestamp){ttl} SETTINGS ttl_only_drop_parts = 1"
    )
}

pub fn encode_rows(rows: &[Row]) -> Vec<u8> {
    let estimated = rows.iter().map(|row| row.name.len() + 4 + 8 + 2).sum();
    let mut out = Vec::with_capacity(estimated);
    for row in rows {
        encode_string(&mut out, &row.name);
        out.extend_from_slice(&row.timestamp.to_le_bytes());
        out.extend_from_slice(&row.value.to_le_bytes());
    }
    out
}

pub fn encode_rollup_rows(rows: &[RollupRow]) -> Vec<u8> {
    let estimated = rows.iter().map(|row| row.name.len() + 4 + 4 + 8 + 2).sum();
    let mut out = Vec::with_capacity(estimated);
    for row in rows {
        encode_string(&mut out, &row.name);
        out.extend_from_slice(&row.step.to_le_bytes());
        out.extend_from_slice(&row.timestamp.to_le_bytes());
        out.extend_from_slice(&row.value.to_le_bytes());
    }
    out
}

fn encode_string(out: &mut Vec<u8>, value: &str) {
    let mut length = value.len() as u64;
    loop {
        let mut byte = (length & 0x7f) as u8;
        length >>= 7;
        if length != 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if length == 0 {
            break;
        }
    }
    out.extend_from_slice(value.as_bytes());
}

fn percent_encode(value: &str) -> String {
    let mut out = String::with_capacity(value.len() + 8);
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            out.push(char::from(byte));
        } else {
            let _ = write!(out, "%{byte:02X}");
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::sync::{Arc, Mutex};
    use std::thread;

    #[test]
    fn encodes_row_binary() {
        let rows = vec![
            Row::new("a".into(), 100, 1.5),
            Row::new("b.c".into(), 0x0102_0304, -2.0),
        ];
        let encoded = encode_rows(&rows);
        assert_eq!(&encoded[..2], &[1, b'a']);
        assert_eq!(&encoded[2..6], &100u32.to_le_bytes());
        assert_eq!(&encoded[6..14], &1.5f64.to_le_bytes());
        let offset = 14;
        assert_eq!(&encoded[offset..offset + 4], &[3, b'b', b'.', b'c']);
        assert_eq!(
            &encoded[offset + 4..offset + 8],
            &0x0102_0304u32.to_le_bytes()
        );
        assert_eq!(&encoded[offset + 8..offset + 16], &(-2.0f64).to_le_bytes());
    }

    #[test]
    fn encodes_long_string_length_as_varint() {
        let name = "x".repeat(300);
        let encoded = encode_rows(&[Row::new(name.clone(), 1, 2.0)]);
        // 300 = 0b1_0010_1100 -> low 7 bits 0x2c | 0x80, then 0x02
        assert_eq!(&encoded[..2], &[0xac, 0x02]);
        assert_eq!(&encoded[2..2 + 300], name.as_bytes());
    }

    #[test]
    fn encodes_rollup_row_binary_and_schema() {
        let rows = vec![RollupRow::new("a.b".into(), 300, 100, 30.0)];
        let encoded = encode_rollup_rows(&rows);
        assert_eq!(&encoded[..4], &[3, b'a', b'.', b'b']);
        assert_eq!(&encoded[4..8], &300u32.to_le_bytes());
        assert_eq!(&encoded[8..12], &100u32.to_le_bytes());
        assert_eq!(&encoded[12..20], &30.0f64.to_le_bytes());

        let sql = create_rollups_table_sql("graphite", "metrics", 0);
        assert!(sql.contains("metrics_rollups"));
        assert!(sql.contains("step UInt32"));
        assert!(sql.contains("ORDER BY (metric, step, timestamp)"));
        assert!(sql.contains("ReplacingMergeTree(received_at)"));
        assert!(!sql.contains("TTL"));
        let sql = create_rollups_table_sql("graphite", "metrics", 60);
        assert!(sql.contains("TTL timestamp + toIntervalSecond(60) DELETE"));
    }

    #[test]
    fn schema_matches_stack_contract_and_optional_ttl() {
        let sql = create_metrics_table_sql("graphite", "metrics", 0);
        assert!(sql.contains("metric String"));
        assert!(sql.contains("value Float64"));
        assert!(sql.contains("timestamp DateTime('UTC')"));
        assert!(sql.contains("received_at DateTime64(3, 'UTC') DEFAULT now64(3)"));
        assert!(sql.contains("ENGINE = ReplacingMergeTree(received_at)"));
        assert!(sql.contains("ORDER BY (metric, timestamp)"));
        assert!(!sql.contains("TTL"));

        let sql = create_metrics_table_sql("graphite", "metrics", 2_592_000);
        assert!(sql.contains("TTL timestamp + toIntervalSecond(2592000) DELETE"));
        assert!(sql.contains("SETTINGS ttl_only_drop_parts = 1"));
    }

    #[test]
    fn posts_row_binary_insert_with_auth_headers() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let captured: Arc<Mutex<Vec<u8>>> = Arc::new(Mutex::new(Vec::new()));
        let captured_thread = captured.clone();
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut request = Vec::new();
            let mut buf = [0u8; 1024];
            loop {
                let n = stream.read(&mut buf).unwrap();
                if n == 0 {
                    break;
                }
                request.extend_from_slice(&buf[..n]);
                if let Some(end) = request.windows(4).position(|w| w == b"\r\n\r\n") {
                    let headers = String::from_utf8_lossy(&request[..end]).to_lowercase();
                    let length = headers
                        .lines()
                        .find_map(|line| line.strip_prefix("content-length:"))
                        .and_then(|value| value.trim().parse::<usize>().ok())
                        .unwrap_or(0);
                    while request.len() < end + 4 + length {
                        let n = stream.read(&mut buf).unwrap();
                        if n == 0 {
                            break;
                        }
                        request.extend_from_slice(&buf[..n]);
                    }
                    break;
                }
            }
            *captured_thread.lock().unwrap() = request;
            let response = "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
            stream.write_all(response.as_bytes()).unwrap();
        });

        let config = ClickHouseConfig {
            url: format!("http://127.0.0.1:{port}"),
            user: Some("alice".into()),
            password: Some("secret".into()),
            ..ClickHouseConfig::default()
        };
        let client = ClickHouseClient::from_config(&config).unwrap();
        let (rows, bytes) = client
            .insert_rows(&[Row::new("a.b".into(), 123, 4.5)])
            .unwrap();
        server.join().unwrap();
        assert_eq!((rows, bytes), (1, 1 + 3 + 4 + 8));
        let request = String::from_utf8_lossy(&captured.lock().unwrap()).to_string();
        assert!(request.contains("POST /?query=INSERT%20INTO%20graphite.metrics"));
        assert!(request.contains("x-clickhouse-user: alice"));
        assert!(request.contains("x-clickhouse-key: secret"));
        assert!(request.contains("content-type: application/octet-stream"));
    }
}
