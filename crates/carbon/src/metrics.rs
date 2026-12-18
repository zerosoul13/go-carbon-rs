//! Process-local Prometheus metrics and a small HTTP exposition server.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::thread::{self, JoinHandle};
use std::time::Duration;

pub const VERSION: &str = env!("CARGO_PKG_VERSION");

const HISTOGRAM_BUCKETS: [f64; 11] = [
    0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
];
const HISTOGRAM_BUCKET_LABELS: [&str; 12] = [
    "0.005", "0.01", "0.025", "0.05", "0.1", "0.25", "0.5", "1", "2.5", "5", "10", "+Inf",
];

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Protocol {
    Tcp,
    Udp,
    Pickle,
}

impl Protocol {
    pub const ALL: [Self; 3] = [Self::Tcp, Self::Udp, Self::Pickle];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Tcp => "tcp",
            Self::Udp => "udp",
            Self::Pickle => "pickle",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum DropReason {
    InvalidName,
    TagsNormalize,
    CacheOverflow,
    NoSchema,
    Retention,
    TimestampRange,
    ShutdownUnflushed,
}

impl DropReason {
    pub const ALL: [Self; 7] = [
        Self::InvalidName,
        Self::TagsNormalize,
        Self::CacheOverflow,
        Self::NoSchema,
        Self::Retention,
        Self::TimestampRange,
        Self::ShutdownUnflushed,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::InvalidName => "invalid_name",
            Self::TagsNormalize => "tags_normalize",
            Self::CacheOverflow => "cache_overflow",
            Self::NoSchema => "no_schema",
            Self::Retention => "retention",
            Self::TimestampRange => "timestamp_range",
            Self::ShutdownUnflushed => "shutdown_unflushed",
        }
    }
}

struct Histogram {
    buckets: [AtomicU64; HISTOGRAM_BUCKETS.len()],
    sum_nanos: AtomicU64,
    count: AtomicU64,
}

impl Default for Histogram {
    fn default() -> Self {
        Self {
            buckets: std::array::from_fn(|_| AtomicU64::new(0)),
            sum_nanos: AtomicU64::new(0),
            count: AtomicU64::new(0),
        }
    }
}

impl Histogram {
    fn observe(&self, duration: Duration) {
        let seconds = duration.as_secs_f64();
        for (index, bucket) in HISTOGRAM_BUCKETS.iter().enumerate() {
            if seconds <= *bucket {
                self.buckets[index].fetch_add(1, Ordering::Relaxed);
            }
        }
        self.count.fetch_add(1, Ordering::Relaxed);
        self.sum_nanos.fetch_add(
            duration.as_nanos().min(u128::from(u64::MAX)) as u64,
            Ordering::Relaxed,
        );
    }
}

pub struct Metrics {
    received_tcp: AtomicU64,
    received_udp: AtomicU64,
    accepted: AtomicU64,
    rejected_parse: AtomicU64,
    rejected_invalid: AtomicU64,
    rejected_invalid_name: AtomicU64,
    rejected_retention: AtomicU64,
    rejected_queue_full: AtomicU64,
    cache_points: AtomicI64,
    persister_backlog_points: AtomicI64,
    batch_rows: AtomicU64,
    write_errors: AtomicU64,
    batches_written: AtomicU64,
    write_duration: Histogram,
}

impl Default for Metrics {
    fn default() -> Self {
        Self::new()
    }
}

impl Metrics {
    pub fn new() -> Self {
        Self {
            received_tcp: AtomicU64::new(0),
            received_udp: AtomicU64::new(0),
            accepted: AtomicU64::new(0),
            rejected_parse: AtomicU64::new(0),
            rejected_invalid: AtomicU64::new(0),
            rejected_invalid_name: AtomicU64::new(0),
            rejected_retention: AtomicU64::new(0),
            rejected_queue_full: AtomicU64::new(0),
            cache_points: AtomicI64::new(0),
            persister_backlog_points: AtomicI64::new(0),
            batch_rows: AtomicU64::new(0),
            write_errors: AtomicU64::new(0),
            batches_written: AtomicU64::new(0),
            write_duration: Histogram::default(),
        }
    }

    pub fn record_received(&self, protocol: Protocol, count: u64) {
        if count == 0 {
            return;
        }
        match protocol {
            Protocol::Tcp => {
                self.received_tcp.fetch_add(count, Ordering::Relaxed);
            }
            Protocol::Udp => {
                self.received_udp.fetch_add(count, Ordering::Relaxed);
            }
            Protocol::Pickle => {}
        }
    }

    pub fn record_accepted(&self, _protocol: Protocol, count: u64) {
        if count > 0 {
            self.accepted.fetch_add(count, Ordering::Relaxed);
        }
    }

    pub fn record_rejected(&self, _protocol: Protocol, count: u64) {
        if count > 0 {
            self.rejected_parse.fetch_add(count, Ordering::Relaxed);
        }
    }

    pub fn record_dropped(&self, reason: DropReason, count: u64) {
        if count == 0 {
            return;
        }
        let counter = match reason {
            DropReason::InvalidName => &self.rejected_invalid_name,
            DropReason::TagsNormalize | DropReason::NoSchema | DropReason::TimestampRange => {
                &self.rejected_invalid
            }
            DropReason::Retention => &self.rejected_retention,
            DropReason::CacheOverflow | DropReason::ShutdownUnflushed => &self.rejected_queue_full,
        };
        counter.fetch_add(count, Ordering::Relaxed);
    }

    pub fn cache_added(&self, count: i64) {
        self.cache_points.fetch_add(count, Ordering::Relaxed);
        self.persister_backlog_points
            .fetch_add(count, Ordering::Relaxed);
    }

    pub fn cache_popped(&self, count: i64) {
        self.cache_points.fetch_sub(count, Ordering::Relaxed);
    }

    pub fn cache_requeued(&self, count: i64) {
        self.cache_points.fetch_add(count, Ordering::Relaxed);
    }

    pub fn backlog_resolved(&self, count: i64) {
        self.persister_backlog_points
            .fetch_sub(count, Ordering::Relaxed);
    }

    pub fn record_flush_success(&self, rows: u64, _bytes: u64, duration: Duration) {
        self.write_duration.observe(duration);
        self.batch_rows.fetch_add(rows, Ordering::Relaxed);
        self.batches_written.fetch_add(1, Ordering::Relaxed);
        self.backlog_resolved(rows as i64);
    }

    pub fn record_flush_error(&self, _duration: Duration) {
        self.write_errors.fetch_add(1, Ordering::Relaxed);
    }

    pub fn cache_points(&self) -> i64 {
        self.cache_points.load(Ordering::Relaxed).max(0)
    }

    pub fn persister_backlog_points(&self) -> i64 {
        self.persister_backlog_points.load(Ordering::Relaxed).max(0)
    }

    pub fn render(&self, extra_labels: &BTreeMap<String, String>) -> String {
        let mut out = String::new();
        out.push_str(
            "# HELP brownfield_ingest_points_received_total Carbon plaintext points received by protocol.\n",
        );
        out.push_str("# TYPE brownfield_ingest_points_received_total counter\n");
        write_sample(
            &mut out,
            "brownfield_ingest_points_received_total",
            &[("protocol", "tcp".to_string())],
            extra_labels,
            self.received_tcp.load(Ordering::Relaxed) as f64,
        );
        write_sample(
            &mut out,
            "brownfield_ingest_points_received_total",
            &[("protocol", "udp".to_string())],
            extra_labels,
            self.received_udp.load(Ordering::Relaxed) as f64,
        );

        out.push_str(
            "# HELP brownfield_ingest_points_accepted_total Points accepted by validation and queued for ClickHouse.\n",
        );
        out.push_str("# TYPE brownfield_ingest_points_accepted_total counter\n");
        write_sample(
            &mut out,
            "brownfield_ingest_points_accepted_total",
            &[],
            extra_labels,
            self.accepted.load(Ordering::Relaxed) as f64,
        );

        out.push_str(
            "# HELP brownfield_ingest_points_rejected_total Points rejected before reaching ClickHouse, by reason.\n",
        );
        out.push_str("# TYPE brownfield_ingest_points_rejected_total counter\n");
        for (reason, counter) in [
            ("parse", &self.rejected_parse),
            ("invalid", &self.rejected_invalid),
            ("invalid_name", &self.rejected_invalid_name),
            ("retention", &self.rejected_retention),
            ("queue_full", &self.rejected_queue_full),
        ] {
            write_sample(
                &mut out,
                "brownfield_ingest_points_rejected_total",
                &[("reason", reason.to_string())],
                extra_labels,
                counter.load(Ordering::Relaxed) as f64,
            );
        }

        out.push_str(
            "# HELP brownfield_ingest_clickhouse_rows_written_total Rows written to ClickHouse.\n",
        );
        out.push_str("# TYPE brownfield_ingest_clickhouse_rows_written_total counter\n");
        write_sample(
            &mut out,
            "brownfield_ingest_clickhouse_rows_written_total",
            &[],
            extra_labels,
            self.batch_rows.load(Ordering::Relaxed) as f64,
        );

        out.push_str("# HELP brownfield_ingest_clickhouse_write_errors_total Failed ClickHouse write attempts.\n");
        out.push_str("# TYPE brownfield_ingest_clickhouse_write_errors_total counter\n");
        write_sample(
            &mut out,
            "brownfield_ingest_clickhouse_write_errors_total",
            &[],
            extra_labels,
            self.write_errors.load(Ordering::Relaxed) as f64,
        );

        out.push_str("# HELP brownfield_ingest_clickhouse_batches_written_total Successful ClickHouse batches.\n");
        out.push_str("# TYPE brownfield_ingest_clickhouse_batches_written_total counter\n");
        write_sample(
            &mut out,
            "brownfield_ingest_clickhouse_batches_written_total",
            &[],
            extra_labels,
            self.batches_written.load(Ordering::Relaxed) as f64,
        );

        out.push_str(
            "# HELP brownfield_ingest_queue_depth Points waiting to be written to ClickHouse.\n",
        );
        out.push_str("# TYPE brownfield_ingest_queue_depth gauge\n");
        write_sample(
            &mut out,
            "brownfield_ingest_queue_depth",
            &[],
            extra_labels,
            self.persister_backlog_points() as f64,
        );

        out.push_str("# HELP brownfield_ingest_clickhouse_write_duration_seconds ClickHouse batch write duration.\n");
        out.push_str("# TYPE brownfield_ingest_clickhouse_write_duration_seconds histogram\n");
        let count = self.write_duration.count.load(Ordering::Relaxed);
        for (index, label) in HISTOGRAM_BUCKET_LABELS.iter().enumerate() {
            let value = if index < HISTOGRAM_BUCKETS.len() {
                self.write_duration.buckets[index].load(Ordering::Relaxed)
            } else {
                count
            };
            write_sample(
                &mut out,
                "brownfield_ingest_clickhouse_write_duration_seconds_bucket",
                &[("le", (*label).to_string())],
                extra_labels,
                value as f64,
            );
        }
        let sum_seconds =
            self.write_duration.sum_nanos.load(Ordering::Relaxed) as f64 / 1_000_000_000.0;
        write_sample(
            &mut out,
            "brownfield_ingest_clickhouse_write_duration_seconds_sum",
            &[],
            extra_labels,
            sum_seconds,
        );
        write_sample(
            &mut out,
            "brownfield_ingest_clickhouse_write_duration_seconds_count",
            &[],
            extra_labels,
            count as f64,
        );

        out.push_str("# HELP brownfield_ingest_build_info Build information.\n");
        out.push_str("# TYPE brownfield_ingest_build_info gauge\n");
        write_sample(
            &mut out,
            "brownfield_ingest_build_info",
            &[
                ("component", "ingest".to_string()),
                ("version", VERSION.to_string()),
            ],
            extra_labels,
            1.0,
        );

        out
    }
}

fn escape_label_value(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for character in value.chars() {
        match character {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            other => out.push(other),
        }
    }
    out
}

fn write_sample(
    out: &mut String,
    name: &str,
    builtin: &[(&str, String)],
    extra: &BTreeMap<String, String>,
    value: f64,
) {
    out.push_str(name);
    if !builtin.is_empty() || !extra.is_empty() {
        out.push('{');
        let mut first = true;
        for (key, val) in builtin {
            if !first {
                out.push(',');
            }
            first = false;
            let _ = write!(out, "{key}=\"{}\"", escape_label_value(val));
        }
        for (key, val) in extra {
            if !first {
                out.push(',');
            }
            first = false;
            let _ = write!(out, "{key}=\"{}\"", escape_label_value(val));
        }
        out.push('}');
    }
    if value.is_nan() {
        out.push_str(" NaN");
    } else if value.is_infinite() {
        out.push_str(if value.is_sign_positive() {
            " +Inf"
        } else {
            " -Inf"
        });
    } else {
        let _ = write!(out, " {value}");
    }
    out.push('\n');
}

/// Readiness probe used by `/readyz`. `Ok(())` means the ingest process can
/// serve traffic AND persist accepted points to ClickHouse; `Err` carries the
/// human-readable reason exposed in the 503 response body.
pub type ReadyCheck = Arc<dyn Fn() -> Result<(), String> + Send + Sync>;

pub struct MetricsServer {
    addr: SocketAddr,
    stop: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

impl MetricsServer {
    pub fn start(
        bind: &str,
        endpoint: &str,
        labels: BTreeMap<String, String>,
        metrics: Arc<Metrics>,
    ) -> Result<Self, String> {
        Self::start_with_ready(bind, endpoint, labels, metrics, None)
    }

    pub fn start_with_ready(
        bind: &str,
        endpoint: &str,
        labels: BTreeMap<String, String>,
        metrics: Arc<Metrics>,
        ready: Option<ReadyCheck>,
    ) -> Result<Self, String> {
        let listener = TcpListener::bind(crate::config::normalize_listen(bind))
            .map_err(|error| format!("cannot bind metrics server on {bind:?}: {error}"))?;
        let addr = listener
            .local_addr()
            .map_err(|error| format!("metrics server address: {error}"))?;
        listener
            .set_nonblocking(true)
            .map_err(|error| format!("metrics server nonblocking: {error}"))?;
        let stop = Arc::new(AtomicBool::new(false));
        let thread_stop = stop.clone();
        let endpoint = endpoint.to_string();
        let thread = thread::spawn(move || {
            while !thread_stop.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((stream, _)) => {
                        let endpoint = endpoint.clone();
                        let labels = labels.clone();
                        let metrics = metrics.clone();
                        let ready = ready.clone();
                        thread::spawn(move || {
                            let _ = handle_connection(
                                stream,
                                &endpoint,
                                &labels,
                                &metrics,
                                ready.as_ref(),
                            );
                        });
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(20));
                    }
                    Err(_) => thread::sleep(Duration::from_millis(20)),
                }
            }
        });
        Ok(Self {
            addr,
            stop,
            thread: Some(thread),
        })
    }

    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn stop(mut self) {
        self.stop_inner();
    }

    fn stop_inner(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

impl Drop for MetricsServer {
    fn drop(&mut self) {
        self.stop_inner();
    }
}

fn handle_connection(
    mut stream: TcpStream,
    endpoint: &str,
    labels: &BTreeMap<String, String>,
    metrics: &Metrics,
    ready: Option<&ReadyCheck>,
) -> std::io::Result<()> {
    stream.set_read_timeout(Some(Duration::from_secs(2)))?;
    stream.set_write_timeout(Some(Duration::from_secs(2)))?;
    let mut buffer = Vec::with_capacity(1024);
    let mut chunk = [0u8; 1024];
    while !buffer.windows(4).any(|window| window == b"\r\n\r\n") {
        if buffer.len() > 16 * 1024 {
            return write_response(
                &mut stream,
                431,
                "Request Header Fields Too Large",
                "text/plain; charset=utf-8",
                b"request too large\n",
                false,
            );
        }
        let read = stream.read(&mut chunk)?;
        if read == 0 {
            return Ok(());
        }
        buffer.extend_from_slice(&chunk[..read]);
    }
    let Some(header_end) = buffer.windows(4).position(|window| window == b"\r\n\r\n") else {
        return Ok(());
    };
    let headers = String::from_utf8_lossy(&buffer[..header_end]);
    let Some(request_line) = headers.lines().next() else {
        return write_response(
            &mut stream,
            400,
            "Bad Request",
            "text/plain; charset=utf-8",
            b"bad request\n",
            false,
        );
    };
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or_default();
    let target = parts.next().unwrap_or_default();
    let target = if let Some(rest) = target
        .strip_prefix("http://")
        .or_else(|| target.strip_prefix("https://"))
    {
        rest.find('/').map_or("/", |index| &rest[index..])
    } else {
        target
    };
    let path = target.split(['?', '#']).next().unwrap_or_default();
    let head_only = method == "HEAD";
    if !(method == "GET" || head_only) {
        return write_response(
            &mut stream,
            405,
            "Method Not Allowed",
            "text/plain; charset=utf-8",
            b"method not allowed\n",
            false,
        );
    }
    if path == endpoint {
        let body = metrics.render(labels);
        write_response(
            &mut stream,
            200,
            "OK",
            "text/plain; version=0.0.4; charset=utf-8",
            body.as_bytes(),
            head_only,
        )
    } else if path == "/health" || path == "/healthz" {
        write_response(
            &mut stream,
            200,
            "OK",
            "text/plain; charset=utf-8",
            b"ok\n",
            head_only,
        )
    } else if path == "/readyz" {
        let check = match ready {
            Some(check) => check(),
            None => Ok(()),
        };
        match check {
            Ok(()) => write_response(
                &mut stream,
                200,
                "OK",
                "text/plain; charset=utf-8",
                b"ready\n",
                head_only,
            ),
            Err(reason) => {
                let body = format!("not ready: {reason}\n");
                write_response(
                    &mut stream,
                    503,
                    "Service Unavailable",
                    "text/plain; charset=utf-8",
                    body.as_bytes(),
                    head_only,
                )
            }
        }
    } else {
        write_response(
            &mut stream,
            404,
            "Not Found",
            "text/plain; charset=utf-8",
            b"not found\n",
            head_only,
        )
    }
}

fn write_response(
    stream: &mut TcpStream,
    status: u16,
    reason: &str,
    content_type: &str,
    body: &[u8],
    head_only: bool,
) -> std::io::Result<()> {
    let header = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(header.as_bytes())?;
    if !head_only {
        stream.write_all(body)?;
    }
    stream.flush()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{BufRead, BufReader};

    #[test]
    fn renders_contract_metrics() {
        let metrics = Metrics::new();
        metrics.record_received(Protocol::Tcp, 4);
        metrics.record_received(Protocol::Udp, 2);
        metrics.record_received(Protocol::Pickle, 7);
        metrics.record_accepted(Protocol::Tcp, 3);
        metrics.record_rejected(Protocol::Udp, 1);
        metrics.record_dropped(DropReason::InvalidName, 1);
        metrics.record_dropped(DropReason::Retention, 2);
        metrics.cache_added(5);
        metrics.cache_popped(5);
        metrics.record_flush_success(4, 128, Duration::from_millis(10));
        let mut labels = BTreeMap::new();
        labels.insert("env".to_string(), "test".to_string());
        let rendered = metrics.render(&labels);
        assert!(
            rendered.contains(
                "brownfield_ingest_points_received_total{protocol=\"tcp\",env=\"test\"} 4"
            )
        );
        assert!(
            rendered.contains(
                "brownfield_ingest_points_received_total{protocol=\"udp\",env=\"test\"} 2"
            )
        );
        assert!(!rendered.contains("go_carbon_"));
        assert!(!rendered.contains("protocol=\"pickle\""));
        assert!(rendered.contains("brownfield_ingest_points_accepted_total{env=\"test\"} 3"));
        assert!(
            rendered.contains(
                "brownfield_ingest_points_rejected_total{reason=\"parse\",env=\"test\"} 1"
            )
        );
        assert!(rendered.contains(
            "brownfield_ingest_points_rejected_total{reason=\"retention\",env=\"test\"} 2"
        ));
        assert!(rendered.contains(
            "brownfield_ingest_points_rejected_total{reason=\"invalid\",env=\"test\"} 0"
        ));
        assert!(rendered.contains(
            "brownfield_ingest_points_rejected_total{reason=\"invalid_name\",env=\"test\"} 1"
        ));
        assert!(rendered.contains(
            "brownfield_ingest_points_rejected_total{reason=\"queue_full\",env=\"test\"} 0"
        ));
        assert!(rendered.contains("brownfield_ingest_queue_depth{env=\"test\"} 1"));
        assert!(
            rendered.contains("brownfield_ingest_clickhouse_rows_written_total{env=\"test\"} 4")
        );
        assert!(
            rendered.contains("brownfield_ingest_clickhouse_batches_written_total{env=\"test\"} 1")
        );
        assert!(
            rendered.contains("brownfield_ingest_clickhouse_write_errors_total{env=\"test\"} 0")
        );
        assert!(
            rendered.contains(
                "brownfield_ingest_clickhouse_write_duration_seconds_count{env=\"test\"} 1"
            )
        );
        assert!(rendered.contains(
            "brownfield_ingest_build_info{component=\"ingest\",version=\"0.1.0\",env=\"test\"} 1"
        ));
        assert!(rendered.contains("le=\"+Inf\""));
    }

    #[test]
    fn serves_metrics_and_health() {
        let metrics = Arc::new(Metrics::new());
        metrics.record_accepted(Protocol::Pickle, 1);
        let server =
            MetricsServer::start("127.0.0.1:0", "/metrics", BTreeMap::new(), metrics).unwrap();
        let addr = server.addr();
        let request = |path: &str| {
            let mut stream = TcpStream::connect(addr).unwrap();
            write!(stream, "GET {path} HTTP/1.1\r\nHost: localhost\r\n\r\n").unwrap();
            let mut reader = BufReader::new(stream);
            let mut status = String::new();
            reader.read_line(&mut status).unwrap();
            let mut body = String::new();
            reader.read_to_string(&mut body).unwrap();
            (status, body)
        };
        let (status, body) = request("/metrics");
        assert!(status.contains("200"));
        assert!(body.contains("brownfield_ingest_points_accepted_total 1"));
        let (status, body) = request("/health");
        assert!(status.contains("200"));
        assert!(body.ends_with("ok\n"));
        let (status, body) = request("/healthz");
        assert!(status.contains("200"));
        assert!(body.ends_with("ok\n"));
        let (status, body) = request("/readyz");
        assert!(status.contains("200"));
        assert!(body.ends_with("ready\n"));
        let (status, _) = request("/missing");
        assert!(status.contains("404"));
        server.stop();
    }

    #[test]
    fn readyz_reflects_clickhouse_readiness() {
        let metrics = Arc::new(Metrics::new());
        let reason: Arc<std::sync::Mutex<Option<String>>> = Arc::new(std::sync::Mutex::new(Some(
            "ClickHouse writes failing".into(),
        )));
        let check_reason = reason.clone();
        let server = MetricsServer::start_with_ready(
            "127.0.0.1:0",
            "/metrics",
            BTreeMap::new(),
            metrics,
            Some(Arc::new(move || {
                match check_reason.lock().unwrap().clone() {
                    Some(reason) => Err(reason),
                    None => Ok(()),
                }
            })),
        )
        .unwrap();
        let addr = server.addr();
        let request = |path: &str| {
            let mut stream = TcpStream::connect(addr).unwrap();
            write!(stream, "GET {path} HTTP/1.1\r\nHost: localhost\r\n\r\n").unwrap();
            let mut reader = BufReader::new(stream);
            let mut status = String::new();
            reader.read_line(&mut status).unwrap();
            let mut body = String::new();
            reader.read_to_string(&mut body).unwrap();
            (status, body)
        };
        let (status, body) = request("/readyz");
        assert!(status.contains("503"));
        assert!(body.contains("not ready: ClickHouse writes failing"));
        *reason.lock().unwrap() = None;
        let (status, body) = request("/readyz");
        assert!(status.contains("200"));
        assert!(body.ends_with("ready\n"));
        server.stop();
    }
}
