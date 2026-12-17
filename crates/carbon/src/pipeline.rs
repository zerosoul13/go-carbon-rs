//! In-memory cache, tag normalization, schema matching, retention, alignment, and ClickHouse batching.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::clickhouse::{ClickHouseClient, Row};
use crate::config::Config;
use crate::metrics::{DropReason, Metrics, Protocol};
use crate::schemas::{Schema, Schemas, go_mod};
use crate::tags;

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Point {
    pub timestamp: i64,
    pub value: f64,
}

#[derive(Debug, Clone)]
pub struct IngestBatch {
    pub protocol: Protocol,
    pub name: Vec<u8>,
    pub points: Vec<Point>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WriteStrategy {
    Max,
    Sorted,
    Noop,
}

#[derive(Clone)]
struct PipelineConfig {
    tags_enabled: bool,
    max_cache_size: u64,
    write_strategy: WriteStrategy,
    batch_size: usize,
    flush_interval: Duration,
    connect_retries: usize,
    connect_retry_interval: Duration,
    ttl: Duration,
    auto_migrate: bool,
}

struct CacheState {
    series: BTreeMap<String, Vec<Point>>,
    size: u64,
}

pub struct Pipeline {
    config: PipelineConfig,
    schemas: Schemas,
    clickhouse: ClickHouseClient,
    metrics: Arc<Metrics>,
    cache: Mutex<CacheState>,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct FlushOutcome {
    pub rows_written: usize,
    pub rows_dropped: usize,
}

#[derive(Debug, Default, Clone, PartialEq)]
pub struct AlignResult {
    pub rows: Vec<(u32, Point)>,
    pub dropped: BTreeMap<DropReason, u64>,
}

impl Pipeline {
    pub fn new(
        config: &Config,
        schemas: Schemas,
        metrics: Arc<Metrics>,
    ) -> Result<Arc<Self>, String> {
        let write_strategy = match config.cache.write_strategy.as_str() {
            "max" => WriteStrategy::Max,
            "sorted" => WriteStrategy::Sorted,
            "noop" => WriteStrategy::Noop,
            other => {
                return Err(format!(
                    "cache.write-strategy {other:?}: expected max, sorted, or noop"
                ));
            }
        };
        let clickhouse = ClickHouseClient::from_config(&config.clickhouse)?;
        Ok(Arc::new(Self {
            config: PipelineConfig {
                tags_enabled: config.tags.enabled,
                max_cache_size: config.cache.max_size,
                write_strategy,
                batch_size: config.clickhouse.batch_size,
                flush_interval: config.clickhouse.flush_interval,
                connect_retries: config.clickhouse.connect_retries,
                connect_retry_interval: config.clickhouse.connect_retry_interval,
                ttl: config.clickhouse.ttl,
                auto_migrate: config.clickhouse.auto_migrate,
            },
            schemas,
            clickhouse,
            metrics,
            cache: Mutex::new(CacheState {
                series: BTreeMap::new(),
                size: 0,
            }),
        }))
    }

    pub fn metrics(&self) -> Arc<Metrics> {
        self.metrics.clone()
    }

    pub fn flush_interval(&self) -> Duration {
        self.config.flush_interval
    }

    pub fn clickhouse(&self) -> &ClickHouseClient {
        &self.clickhouse
    }

    pub fn prepare_schema(&self) -> Result<Vec<String>, String> {
        if self.config.auto_migrate {
            self.clickhouse.migrate(self.config.ttl)
        } else {
            self.clickhouse.verify_table()?;
            Ok(Vec::new())
        }
    }

    pub fn prepare_schema_with_retries(&self) -> Result<Vec<String>, String> {
        let attempts = self.config.connect_retries.saturating_add(1);
        let mut last_error = String::new();
        for attempt in 1..=attempts {
            match self.prepare_schema() {
                Ok(applied) => return Ok(applied),
                Err(error) => {
                    last_error = error;
                    if attempt < attempts {
                        eprintln!(
                            "go-carbon-rs: ClickHouse not ready (attempt {attempt}/{attempts}): {last_error}"
                        );
                        thread::sleep(self.config.connect_retry_interval);
                    }
                }
            }
        }
        Err(format!(
            "ClickHouse schema preparation failed after {attempts} attempts: {last_error}"
        ))
    }

    /// Adds one receiver batch to the cache, mirroring go-carbon's cache.Add checks.
    pub fn add_batch(&self, batch: IngestBatch) {
        let count = batch.points.len();
        if count == 0 {
            return;
        }
        let Ok(raw_name) = String::from_utf8(batch.name) else {
            self.metrics
                .record_dropped(DropReason::InvalidName, count as u64);
            return;
        };
        let name = if self.config.tags_enabled {
            match tags::normalize(&raw_name) {
                Ok(normalized) => normalized,
                Err(_) => {
                    self.metrics
                        .record_dropped(DropReason::TagsNormalize, count as u64);
                    return;
                }
            }
        } else {
            raw_name
        };

        {
            let mut cache = lock_cache(&self.cache);
            if self.config.max_cache_size > 0 && cache.size > self.config.max_cache_size {
                drop(cache);
                self.metrics
                    .record_dropped(DropReason::CacheOverflow, count as u64);
                return;
            }
            cache.series.entry(name).or_default().extend(batch.points);
            cache.size += count as u64;
        }
        self.metrics.cache_added(count as i64);
    }

    pub fn cache_len(&self) -> u64 {
        lock_cache(&self.cache).size
    }

    fn pop_series(&self) -> Option<(String, Vec<Point>)> {
        let mut cache = lock_cache(&self.cache);
        let key = match self.config.write_strategy {
            WriteStrategy::Max => cache
                .series
                .iter()
                .max_by(|(left_key, left), (right_key, right)| {
                    left.len()
                        .cmp(&right.len())
                        .then_with(|| right_key.cmp(left_key))
                })
                .map(|(key, _)| key.clone())?,
            WriteStrategy::Sorted => cache
                .series
                .iter()
                .min_by(|(left_key, left), (right_key, right)| {
                    let left_time = left.first().map(|point| point.timestamp);
                    let right_time = right.first().map(|point| point.timestamp);
                    left_time
                        .cmp(&right_time)
                        .then_with(|| left_key.cmp(right_key))
                })
                .map(|(key, _)| key.clone())?,
            WriteStrategy::Noop => cache.series.keys().next().cloned()?,
        };
        let points = cache.series.remove(&key)?;
        cache.size = cache.size.saturating_sub(points.len() as u64);
        let count = points.len();
        drop(cache);
        self.metrics.cache_popped(count as i64);
        Some((key, points))
    }

    fn requeue(&self, winners: BTreeMap<String, Vec<Point>>) {
        let mut total = 0usize;
        {
            let mut cache = lock_cache(&self.cache);
            for (name, points) in winners {
                total += points.len();
                let added = points.len() as u64;
                if let Some(existing) = cache.series.get_mut(&name) {
                    let mut combined = points;
                    combined.append(existing);
                    *existing = combined;
                } else {
                    cache.series.insert(name, points);
                }
                cache.size += added;
            }
        }
        self.metrics.cache_requeued(total as i64);
    }

    /// Drains pending series into ClickHouse batches until the cache is empty or a write fails.
    pub fn flush_once(&self, now: i64) -> Result<FlushOutcome, String> {
        let mut outcome = FlushOutcome::default();
        loop {
            let mut rows: Vec<Row> = Vec::new();
            let mut winners: BTreeMap<String, Vec<Point>> = BTreeMap::new();
            let mut cycle_popped = 0usize;
            let mut cycle_dropped = 0usize;
            let mut cycle_resolved = 0usize;

            while rows.len() < self.config.batch_size {
                let Some((name, points)) = self.pop_series() else {
                    break;
                };
                cycle_popped += points.len();
                let Some(schema) = self.schemas.match_metric(&name) else {
                    self.metrics
                        .record_dropped(DropReason::NoSchema, points.len() as u64);
                    cycle_dropped += points.len();
                    cycle_resolved += points.len();
                    continue;
                };
                let aligned = align_points(schema, &points, now);
                let dropped_here: usize =
                    aligned.dropped.values().map(|count| *count as usize).sum();
                for (reason, count) in aligned.dropped {
                    self.metrics.record_dropped(reason, count);
                }
                let kept = aligned.rows.len();
                let duplicates = points.len().saturating_sub(dropped_here + kept);
                cycle_dropped += dropped_here;
                cycle_resolved += dropped_here + duplicates;
                for (timestamp, raw_point) in aligned.rows {
                    rows.push(Row::new(name.clone(), timestamp, raw_point.value));
                    winners.entry(name.clone()).or_default().push(raw_point);
                }
            }

            if rows.is_empty() {
                if cycle_resolved > 0 {
                    self.metrics.backlog_resolved(cycle_resolved as i64);
                }
                outcome.rows_dropped += cycle_dropped;
                if cycle_popped == 0 {
                    break;
                }
                if self.cache_len() == 0 {
                    break;
                }
                continue;
            }

            if cycle_resolved > 0 {
                self.metrics.backlog_resolved(cycle_resolved as i64);
            }

            let started = Instant::now();
            match self.clickhouse.insert_rows(&rows) {
                Ok((_, bytes)) => {
                    let elapsed = started.elapsed();
                    self.metrics
                        .record_flush_success(rows.len() as u64, bytes as u64, elapsed);
                    outcome.rows_written += rows.len();
                    outcome.rows_dropped += cycle_dropped;
                }
                Err(error) => {
                    let elapsed = started.elapsed();
                    self.metrics.record_flush_error(elapsed);
                    self.requeue(winners);
                    return Err(error);
                }
            }

            if self.cache_len() == 0 {
                break;
            }
        }
        Ok(outcome)
    }

    /// Clears any remaining cache entries after shutdown retries are exhausted.
    pub fn discard_pending(&self) -> u64 {
        let mut cache = lock_cache(&self.cache);
        let points = cache.size;
        cache.series.clear();
        cache.size = 0;
        drop(cache);
        self.metrics
            .record_dropped(DropReason::ShutdownUnflushed, points);
        self.metrics.backlog_resolved(points as i64);
        points
    }
}

fn lock_cache(cache: &Mutex<CacheState>) -> std::sync::MutexGuard<'_, CacheState> {
    cache
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

pub fn align_points(schema: &Schema, points: &[Point], now: i64) -> AlignResult {
    let mut winners: BTreeMap<u32, (i64, usize, Point)> = BTreeMap::new();
    let mut dropped: BTreeMap<DropReason, u64> = BTreeMap::new();
    for (sequence, point) in points.iter().copied().enumerate() {
        if !(0..=i64::from(u32::MAX)).contains(&point.timestamp) {
            *dropped.entry(DropReason::TimestampRange).or_insert(0) += 1;
            continue;
        }
        let Some(archive) = schema.archive_for(point.timestamp, now) else {
            *dropped.entry(DropReason::Retention).or_insert(0) += 1;
            continue;
        };
        let step = archive.seconds_per_point;
        if step <= 0 {
            *dropped.entry(DropReason::Retention).or_insert(0) += 1;
            continue;
        }
        let aligned = point.timestamp - go_mod(point.timestamp, step);
        let Ok(timestamp) = u32::try_from(aligned) else {
            *dropped.entry(DropReason::TimestampRange).or_insert(0) += 1;
            continue;
        };
        let order = (point.timestamp, sequence);
        match winners.get(&timestamp) {
            Some((existing_timestamp, existing_sequence, _))
                if (*existing_timestamp, *existing_sequence) > order => {}
            _ => {
                winners.insert(timestamp, (point.timestamp, sequence, point));
            }
        }
    }
    AlignResult {
        rows: winners
            .into_iter()
            .map(|(timestamp, (_, _, point))| (timestamp, point))
            .collect(),
        dropped,
    }
}

pub fn unix_now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_secs() as i64)
        .unwrap_or(0)
}

pub fn spawn_persister(pipeline: Arc<Pipeline>, stop: Arc<AtomicBool>) -> thread::JoinHandle<()> {
    thread::spawn(move || {
        let interval = pipeline.flush_interval();
        while !stop.load(Ordering::Relaxed) {
            if let Err(error) = pipeline.flush_once(unix_now()) {
                eprintln!("go-carbon-rs: ClickHouse flush failed: {error}");
            }
            let wait_started = Instant::now();
            while wait_started.elapsed() < interval && !stop.load(Ordering::Relaxed) {
                let remaining = interval.saturating_sub(wait_started.elapsed());
                thread::sleep(remaining.min(Duration::from_millis(50)));
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schemas::Retention;
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::sync::atomic::AtomicUsize;

    fn schema(retentions: &[(i64, i64)]) -> Schema {
        let definitions = retentions
            .iter()
            .map(|(precision, points)| Retention {
                seconds_per_point: *precision,
                points: *points,
            })
            .collect();
        Schema {
            name: "test".into(),
            pattern_source: ".*".into(),
            pattern: regex::Regex::new(".*").unwrap(),
            retentions: {
                let mut values: Vec<Retention> = definitions;
                values.sort_by_key(|r| r.seconds_per_point);
                values
            },
            priority: 0,
            compressed: None,
            migration: None,
            file_index: 0,
        }
    }

    #[test]
    fn aligns_and_keeps_newest_last_wins() {
        let schema = schema(&[(60, 60)]);
        let now = 1_000_000;
        let points = vec![
            Point {
                timestamp: now - 10,
                value: 1.0,
            },
            Point {
                timestamp: now - 5,
                value: 2.0,
            },
            Point {
                timestamp: now - 60,
                value: 3.0,
            },
        ];
        let aligned = align_points(&schema, &points, now);
        assert_eq!(aligned.rows.len(), 2);
        assert_eq!(aligned.rows[0].0 as i64, (now - 60) - go_mod(now - 60, 60));
        assert_eq!(aligned.rows[0].1.value, 3.0);
        assert_eq!(aligned.rows[1].0 as i64, (now - 10) - go_mod(now - 10, 60));
        assert_eq!(aligned.rows[1].1.value, 2.0);

        // Same timestamp: the later point in input order wins.
        let same = vec![
            Point {
                timestamp: 120,
                value: 1.0,
            },
            Point {
                timestamp: 120,
                value: 9.0,
            },
        ];
        let aligned = align_points(&schema, &same, 120);
        assert_eq!(aligned.rows[0].1.value, 9.0);
    }

    #[test]
    fn drops_out_of_retention_and_out_of_range_timestamps() {
        let schema = schema(&[(60, 10)]); // 600s total retention
        let now = 10_000;
        let points = vec![
            Point {
                timestamp: now - 601,
                value: 1.0,
            },
            Point {
                timestamp: -1,
                value: 2.0,
            },
            Point {
                timestamp: i64::MAX,
                value: 3.0,
            },
        ];
        let aligned = align_points(&schema, &points, now);
        assert!(aligned.rows.is_empty());
        assert_eq!(aligned.dropped[&DropReason::Retention], 1);
        assert_eq!(aligned.dropped[&DropReason::TimestampRange], 2);
    }

    #[test]
    fn selects_lower_archive_for_older_points() {
        let schema = schema(&[(60, 10), (300, 100)]); // 600s / 30000s
        let now = 50_000;
        let recent = align_points(
            &schema,
            &[Point {
                timestamp: now - 30,
                value: 1.0,
            }],
            now,
        );
        assert_eq!(recent.rows[0].0 as i64, (now - 30) - go_mod(now - 30, 60));
        let older = align_points(
            &schema,
            &[Point {
                timestamp: now - 1000,
                value: 2.0,
            }],
            now,
        );
        assert_eq!(older.rows[0].0 as i64, now - 1000 - go_mod(now - 1000, 300));
    }

    fn test_config(clickhouse_url: String) -> Config {
        let mut config = Config::default();
        config.clickhouse.url = clickhouse_url;
        config.clickhouse.batch_size = 100;
        config.clickhouse.flush_interval = Duration::from_millis(10);
        config.clickhouse.connect_retries = 0;
        config.clickhouse.auto_migrate = false;
        config
    }

    fn fake_server(statuses: Vec<u16>) -> (String, Arc<AtomicUsize>, thread::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let requests = Arc::new(AtomicUsize::new(0));
        let counter = requests.clone();
        let handle = thread::spawn(move || {
            for status in statuses {
                let (mut stream, _) = listener.accept().unwrap();
                let mut request = Vec::new();
                let mut buffer = [0u8; 4096];
                loop {
                    let read = stream.read(&mut buffer).unwrap();
                    if read == 0 {
                        break;
                    }
                    request.extend_from_slice(&buffer[..read]);
                    if let Some(end) = request.windows(4).position(|window| window == b"\r\n\r\n") {
                        let headers = String::from_utf8_lossy(&request[..end]).to_lowercase();
                        let length = headers
                            .lines()
                            .find_map(|line| line.strip_prefix("content-length:"))
                            .and_then(|value| value.trim().parse::<usize>().ok())
                            .unwrap_or(0);
                        while request.len() < end + 4 + length {
                            let read = stream.read(&mut buffer).unwrap();
                            if read == 0 {
                                break;
                            }
                            request.extend_from_slice(&buffer[..read]);
                        }
                        break;
                    }
                }
                counter.fetch_add(1, Ordering::SeqCst);
                let reason = if status < 400 { "OK" } else { "ERROR" };
                let response = format!(
                    "HTTP/1.1 {status} {reason}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                );
                stream.write_all(response.as_bytes()).unwrap();
            }
        });
        (format!("http://{addr}"), requests, handle)
    }

    fn test_pipeline(config: Config, metrics: Arc<Metrics>) -> Arc<Pipeline> {
        let schemas = Schemas::parse("[default]\npattern = .*\nretentions = 60s:3600s\n").unwrap();
        Pipeline::new(&config, schemas, metrics).unwrap()
    }

    #[test]
    fn flush_writes_rows_resolves_backlog_and_accounts_drops() {
        let (url, requests, server) = fake_server(vec![200]);
        let config = test_config(url);
        let metrics = Arc::new(Metrics::new());
        let pipeline = test_pipeline(config, metrics.clone());
        let now = 10_000;
        pipeline.add_batch(IngestBatch {
            protocol: Protocol::Tcp,
            name: b"a.b".to_vec(),
            points: vec![
                Point {
                    timestamp: now - 10,
                    value: 1.5,
                },
                Point {
                    timestamp: now - 70,
                    value: 2.5,
                },
            ],
        });
        pipeline.add_batch(IngestBatch {
            protocol: Protocol::Tcp,
            name: b"gone.metric".to_vec(),
            points: vec![Point {
                timestamp: now - 4000,
                value: 9.0,
            }],
        });
        let outcome = pipeline.flush_once(now).unwrap();
        server.join().unwrap();
        assert_eq!(requests.load(Ordering::SeqCst), 1);
        assert_eq!(outcome.rows_written, 2);
        assert_eq!(outcome.rows_dropped, 1);
        assert_eq!(pipeline.cache_len(), 0);
        let rendered = metrics.render(&BTreeMap::new());
        assert!(rendered.contains("go_carbon_cache_points 0"));
        assert!(rendered.contains("go_carbon_persister_backlog_points 0"));
        assert!(rendered.contains("go_carbon_points_dropped_total{reason=\"retention\"} 1"));
        assert!(rendered.contains("go_carbon_clickhouse_batch_rows_total 2"));
        assert!(rendered.contains("go_carbon_clickhouse_flushes_total{result=\"success\"} 1"));
    }

    #[test]
    fn failed_flush_requeues_points_and_preserves_backlog() {
        let (url, requests, server) = fake_server(vec![500, 200]);
        let config = test_config(url);
        let metrics = Arc::new(Metrics::new());
        let pipeline = test_pipeline(config, metrics.clone());
        let now = 10_000;
        pipeline.add_batch(IngestBatch {
            protocol: Protocol::Tcp,
            name: b"a.b".to_vec(),
            points: vec![
                Point {
                    timestamp: now - 10,
                    value: 1.5,
                },
                Point {
                    timestamp: now - 70,
                    value: 2.5,
                },
            ],
        });
        let error = pipeline.flush_once(now).unwrap_err();
        assert!(error.contains("500"), "{error}");
        assert_eq!(pipeline.cache_len(), 2);
        let rendered = metrics.render(&BTreeMap::new());
        assert!(rendered.contains("go_carbon_cache_points 2"));
        assert!(rendered.contains("go_carbon_persister_backlog_points 2"));
        assert!(rendered.contains("go_carbon_clickhouse_flushes_total{result=\"error\"} 1"));
        assert!(rendered.contains("go_carbon_clickhouse_write_errors_total 1"));

        let outcome = pipeline.flush_once(now).unwrap();
        server.join().unwrap();
        assert_eq!(requests.load(Ordering::SeqCst), 2);
        assert_eq!(outcome.rows_written, 2);
        assert_eq!(pipeline.cache_len(), 0);
        let rendered = metrics.render(&BTreeMap::new());
        assert!(rendered.contains("go_carbon_persister_backlog_points 0"));
        assert!(rendered.contains("go_carbon_clickhouse_flushes_total{result=\"success\"} 1"));
    }
}
