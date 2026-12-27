//! In-memory cache, tag normalization, schema matching, retention, alignment, and ClickHouse batching.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::aggregation::AggregationRule;
use crate::clickhouse::{ClickHouseClient, RollupRow, Row};
use crate::config::Config;
use crate::metrics::{DropReason, Metrics, Protocol};
use crate::schemas::{Schema, SchemaSet, go_mod};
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
    whisper_data_dir: String,
    whisper_root_len: usize,
    whisper_root_fits: bool,
    max_cache_size: u64,
    batch_size: usize,
    flush_interval: Duration,
    connect_retries: usize,
    connect_retry_interval: Duration,
    ttl: Duration,
    auto_migrate: bool,
}

/// A cached series plus the order-index values last published to `SeriesOrder`.
/// Appends update the point vector and mark the entry dirty; the ordered index
/// is repaired lazily before the next pop/flush, so repeated ingest batches for
/// the same series do not pay for tree updates on every line.
struct CacheEntry {
    points: Vec<Point>,
    indexed_len: usize,
    indexed_first: Option<i64>,
    dirty: bool,
}

/// Series storage with a test-only probe for full-map scans. The `max` and
/// `sorted` write strategies keep an ordered index in `CacheState` so popping
/// a series never walks every entry under the cache lock.
struct SeriesMap {
    inner: BTreeMap<String, CacheEntry>,
}

impl SeriesMap {
    fn get_mut(&mut self, name: &str) -> Option<&mut CacheEntry> {
        self.inner.get_mut(name)
    }

    fn insert(&mut self, name: String, entry: CacheEntry) {
        self.inner.insert(name, entry);
    }

    fn remove(&mut self, name: &str) -> Option<CacheEntry> {
        self.inner.remove(name)
    }

    fn first_key(&self) -> Option<String> {
        self.inner.keys().next().cloned()
    }

    fn clear(&mut self) {
        self.inner.clear();
    }

    /// Iterates the whole map. Kept out of the flush hot path: `max` and
    /// `sorted` use `SeriesOrder`, and the regression tests assert this is
    /// never called while popping series.
    #[allow(dead_code)]
    fn iter(&self) -> impl Iterator<Item = (&String, &CacheEntry)> {
        #[cfg(test)]
        test_scan_probe::record_full_map_iter();
        self.inner.iter()
    }

    #[cfg(test)]
    fn contains_key(&self, name: &str) -> bool {
        self.inner.contains_key(name)
    }

    #[cfg(test)]
    fn index(&self, name: &str) -> &Vec<Point> {
        &self.inner[name].points
    }
}

#[cfg(test)]
mod test_scan_probe {
    use std::cell::Cell;

    thread_local! {
        static FULL_MAP_ITERATIONS: Cell<usize> = const { Cell::new(0) };
    }

    pub fn record_full_map_iter() {
        FULL_MAP_ITERATIONS.with(|count| count.set(count.get() + 1));
    }

    pub fn reset() {
        FULL_MAP_ITERATIONS.with(|count| count.set(0));
    }

    pub fn count() -> usize {
        FULL_MAP_ITERATIONS.with(Cell::get)
    }
}

/// Incremental write ordering over `CacheState::series`, mirrored into the
/// series map on every insert, requeue, and pop. `Max` orders ascending by
/// `(len, Reverse(name))` so `pop_last()` returns the longest series with the
/// lexicographically smallest name breaking ties, matching the previous
/// full-map `max_by` selector. `Sorted` orders ascending by
/// `(first_timestamp, name)` so `pop_first()` matches the previous `min_by`.
enum SeriesOrder {
    Max(BTreeSet<(usize, Reverse<String>)>),
    Sorted(BTreeSet<(Option<i64>, String)>),
    Noop,
}

impl SeriesOrder {
    fn new(strategy: WriteStrategy) -> Self {
        match strategy {
            WriteStrategy::Max => Self::Max(BTreeSet::new()),
            WriteStrategy::Sorted => Self::Sorted(BTreeSet::new()),
            WriteStrategy::Noop => Self::Noop,
        }
    }

    fn remove(&mut self, name: &str, len: usize, first: Option<i64>) {
        match self {
            Self::Max(index) => {
                index.remove(&(len, Reverse(name.to_string())));
            }
            Self::Sorted(index) => {
                index.remove(&(first, name.to_string()));
            }
            Self::Noop => {}
        }
    }

    fn insert(&mut self, name: &str, len: usize, first: Option<i64>) {
        match self {
            Self::Max(index) => {
                index.insert((len, Reverse(name.to_string())));
            }
            Self::Sorted(index) => {
                index.insert((first, name.to_string()));
            }
            Self::Noop => {}
        }
    }

    fn clear(&mut self) {
        match self {
            Self::Max(index) => index.clear(),
            Self::Sorted(index) => index.clear(),
            Self::Noop => {}
        }
    }
}

struct CacheState {
    series: SeriesMap,
    order: SeriesOrder,
    dirty: Vec<String>,
    size: u64,
}

impl CacheState {
    fn new(strategy: WriteStrategy) -> Self {
        Self {
            series: SeriesMap {
                inner: BTreeMap::new(),
            },
            order: SeriesOrder::new(strategy),
            dirty: Vec::new(),
            size: 0,
        }
    }

    fn clean_dirty(&mut self) {
        if self.dirty.is_empty() {
            return;
        }
        for name in std::mem::take(&mut self.dirty) {
            let Some(entry) = self.series.get_mut(name.as_str()) else {
                continue;
            };
            if !entry.dirty {
                continue;
            }
            let new_len = entry.points.len();
            let new_first = entry.points.first().map(|point| point.timestamp);
            self.order
                .remove(&name, entry.indexed_len, entry.indexed_first);
            self.order.insert(&name, new_len, new_first);
            entry.indexed_len = new_len;
            entry.indexed_first = new_first;
            entry.dirty = false;
        }
    }

    fn add_series(&mut self, name: String, points: Vec<Point>) {
        if let Some(existing) = self.series.get_mut(name.as_str()) {
            existing.points.extend(points);
            if !matches!(self.order, SeriesOrder::Noop) && !existing.dirty {
                existing.dirty = true;
                self.dirty.push(name);
            }
            return;
        }
        let len = points.len();
        let first = points.first().map(|point| point.timestamp);
        self.order.insert(&name, len, first);
        self.series.insert(
            name,
            CacheEntry {
                points,
                indexed_len: len,
                indexed_first: first,
                dirty: false,
            },
        );
    }

    fn requeue_series(&mut self, name: String, points: Vec<Point>) {
        if let Some(existing) = self.series.get_mut(name.as_str()) {
            let mut combined = points;
            combined.append(&mut existing.points);
            existing.points = combined;
            if !matches!(self.order, SeriesOrder::Noop) && !existing.dirty {
                existing.dirty = true;
                self.dirty.push(name);
            }
            return;
        }
        let len = points.len();
        let first = points.first().map(|point| point.timestamp);
        self.order.insert(&name, len, first);
        self.series.insert(
            name,
            CacheEntry {
                points,
                indexed_len: len,
                indexed_first: first,
                dirty: false,
            },
        );
    }

    fn pop_series(&mut self) -> Option<(String, Vec<Point>)> {
        self.clean_dirty();
        let key = match &mut self.order {
            SeriesOrder::Max(index) => index.pop_last().map(|(_, Reverse(key))| key)?,
            SeriesOrder::Sorted(index) => index.pop_first().map(|(_, key)| key)?,
            SeriesOrder::Noop => self.series.first_key()?,
        };
        let entry = self.series.remove(&key)?;
        let points = entry.points;
        self.size = self.size.saturating_sub(points.len() as u64);
        Some((key, points))
    }

    fn clear(&mut self) {
        self.series.clear();
        self.order.clear();
        self.dirty.clear();
        self.size = 0;
    }
}

#[derive(Default)]
struct ReadinessState {
    schema_ready: bool,
    last_startup_error: Option<String>,
    last_flush_error: Option<String>,
}

pub struct Pipeline {
    config: PipelineConfig,
    schemas: SchemaSet,
    clickhouse: ClickHouseClient,
    metrics: Arc<Metrics>,
    cache: Mutex<CacheState>,
    readiness: Mutex<ReadinessState>,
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
        schemas: SchemaSet,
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
        let whisper_root = config.whisper.data_dir.trim_end_matches('/');
        let whisper_root_fits = whisper_root.is_empty()
            || whisper_root
                .split('/')
                .all(|part| part.len() <= MAX_WHISPER_FILENAME_BYTES);
        Ok(Arc::new(Self {
            config: PipelineConfig {
                tags_enabled: config.tags.enabled,
                whisper_data_dir: config.whisper.data_dir.clone(),
                whisper_root_len: whisper_root.len(),
                whisper_root_fits,
                max_cache_size: config.cache.max_size,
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
            cache: Mutex::new(CacheState::new(write_strategy)),
            readiness: Mutex::new(ReadinessState::default()),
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

    fn lock_readiness(&self) -> std::sync::MutexGuard<'_, ReadinessState> {
        self.readiness
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn record_startup_error(&self, error: &str) {
        self.lock_readiness().last_startup_error = Some(error.to_string());
    }

    fn mark_schema_ready(&self) {
        let mut readiness = self.lock_readiness();
        readiness.schema_ready = true;
        readiness.last_startup_error = None;
    }

    fn record_flush_result(&self, result: &Result<FlushOutcome, String>) {
        self.lock_readiness().last_flush_error = match result {
            Ok(_) => None,
            Err(error) => Some(error.clone()),
        };
    }

    /// Honest readiness for `/readyz` and container healthchecks.
    ///
    /// A container is ready only when the schema was prepared, the latest
    /// ClickHouse write succeeded (or no write has failed), and the configured
    /// table is still reachable. A `SELECT 1` ping alone would report healthy
    /// while every INSERT is failing, which is the false-green case this
    /// guards against.
    pub fn readiness(&self) -> Result<(), String> {
        {
            let state = self.lock_readiness();
            if !state.schema_ready {
                return Err(match &state.last_startup_error {
                    Some(error) => format!("ClickHouse schema not ready: {error}"),
                    None => "ClickHouse schema not ready".to_string(),
                });
            }
            if let Some(error) = &state.last_flush_error {
                return Err(format!("ClickHouse writes failing: {error}"));
            }
        }
        self.clickhouse
            .verify_table()
            .map_err(|error| format!("ClickHouse unavailable: {error}"))
    }

    pub fn prepare_schema(&self) -> Result<Vec<String>, String> {
        if self.config.auto_migrate {
            self.clickhouse.migrate(self.config.ttl)
        } else {
            self.clickhouse.verify_table()?;
            if self
                .schemas
                .schemas
                .list
                .iter()
                .any(|schema| schema.retentions.len() > 1)
            {
                self.clickhouse.verify_rollups_table()?;
            }
            Ok(Vec::new())
        }
    }

    pub fn prepare_schema_with_retries(&self) -> Result<Vec<String>, String> {
        let attempts = self.config.connect_retries.saturating_add(1);
        let mut last_error = String::new();
        for attempt in 1..=attempts {
            match self.prepare_schema() {
                Ok(applied) => {
                    self.mark_schema_ready();
                    return Ok(applied);
                }
                Err(error) => {
                    self.record_startup_error(&error);
                    last_error = error;
                    if attempt < attempts {
                        // Compose gates startup on ClickHouse health, so a
                        // healthy cold start logs nothing here. During a real
                        // outage log at a bounded cadence instead of stalling
                        // with a flood of per-second lines.
                        if attempt % 10 == 0 {
                            eprintln!(
                                "go-carbon-rs: ClickHouse not ready (attempt {attempt}/{attempts}): {last_error}"
                            );
                        }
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
        let protocol = batch.protocol;
        // Metric names containing invalid UTF-8 bytes are rejected as an
        // out-of-domain input (contract §6): ClickHouse String columns and the
        // Graphite HTTP/JSON query API are UTF-8, so raw non-UTF-8 names are
        // never stored. Dropped points are exposed by the named
        // `invalid_name` rejection reason (DEF-007).
        let Ok(raw_name) = String::from_utf8(batch.name) else {
            self.metrics
                .record_dropped(DropReason::InvalidName, count as u64);
            return;
        };
        if raw_name.len() > MAX_METRIC_NAME_BYTES {
            self.metrics
                .record_dropped(DropReason::InvalidName, count as u64);
            return;
        }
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
        // go-carbon's Whisper persister maps untagged metric names to paths by
        // replacing `.` with `/`, joining with the data directory, and the
        // Whisper dump/readback path turns separators back into `.`. That is
        // the name identity Graphite exposes, so ClickHouse must store it:
        // empty dot segments collapse, a leading dot disappears, literal `/`
        // becomes `.`, and a trailing dot is preserved (`dotcase.d..` ->
        // `dotcase.d.`). Tagged metrics use the `_tagged/` layout and keep
        // their canonical name unchanged.
        let tagged = self.config.tags_enabled && name.contains(';');
        // go-carbon's Whisper persister drops names whose file path cannot be
        // created (NUL byte, path over 4095 bytes, or a component over 255).
        // The backend is ClickHouse here, but accepted names must match the
        // oracle so storage and later discovery agree. The common canonical
        // dotted name is normalized and length-checked in one allocation-free
        // pass; unusual spellings take the full Whisper-path slow path.
        let name = if tagged {
            if !metric_path_fits(&self.config.whisper_data_dir, &name, true) {
                self.metrics
                    .record_dropped(DropReason::InvalidName, count as u64);
                return;
            }
            name
        } else {
            match canonical_untagged_path_fits(
                &name,
                self.config.whisper_root_len,
                self.config.whisper_root_fits,
            ) {
                Some(true) => name,
                Some(false) => {
                    self.metrics
                        .record_dropped(DropReason::InvalidName, count as u64);
                    return;
                }
                None => {
                    let normalized = oracle_metric_name(&name);
                    if !metric_path_fits(&self.config.whisper_data_dir, &normalized, false) {
                        self.metrics
                            .record_dropped(DropReason::InvalidName, count as u64);
                        return;
                    }
                    normalized
                }
            }
        };

        {
            let mut cache = lock_cache(&self.cache);
            if self.config.max_cache_size > 0 && cache.size > self.config.max_cache_size {
                drop(cache);
                self.metrics
                    .record_dropped(DropReason::CacheOverflow, count as u64);
                return;
            }
            cache.add_series(name, batch.points);
            cache.size += count as u64;
        }
        self.metrics.cache_added(count as i64);
        // Accepted means validated and queued for ClickHouse (metrics contract
        // §3.3), so count it only once the batch is in the cache. Points later
        // dropped during alignment still count as accepted; pre-queue drops
        // (invalid_name, tags_normalize, cache_overflow) count only as rejected.
        self.metrics.record_accepted(protocol, count as u64);
    }

    pub fn cache_len(&self) -> u64 {
        lock_cache(&self.cache).size
    }

    fn pop_series(&self) -> Option<(String, Vec<Point>)> {
        let mut cache = lock_cache(&self.cache);
        let (key, points) = cache.pop_series()?;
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
                cache.requeue_series(name, points);
                cache.size += added;
            }
        }
        self.metrics.cache_requeued(total as i64);
    }

    /// Drains pending series into ClickHouse batches until the cache is empty or a write fails.
    pub fn flush_once(&self, now: i64) -> Result<FlushOutcome, String> {
        let result = self.flush_once_inner(now);
        self.record_flush_result(&result);
        result
    }

    fn flush_once_inner(&self, now: i64) -> Result<FlushOutcome, String> {
        let mut outcome = FlushOutcome::default();
        loop {
            let mut rows: Vec<Row> = Vec::new();
            let mut rollup_rows: Vec<RollupRow> = Vec::new();
            let mut winners: BTreeMap<String, Vec<Point>> = BTreeMap::new();
            let mut cycle_popped = 0usize;
            let mut cycle_dropped = 0usize;
            let mut cycle_resolved = 0usize;

            while rows.len() < self.config.batch_size {
                let Some((name, points)) = self.pop_series() else {
                    break;
                };
                cycle_popped += points.len();
                let Some(schema) = self.schemas.schemas.match_metric(&name).cloned() else {
                    self.metrics
                        .record_dropped(DropReason::NoSchema, points.len() as u64);
                    cycle_dropped += points.len();
                    cycle_resolved += points.len();
                    continue;
                };
                let aligned = align_points_by_archive(&schema, &points, now);
                let dropped_here: usize =
                    aligned.dropped.values().map(|count| *count as usize).sum();
                for (reason, count) in &aligned.dropped {
                    self.metrics.record_dropped(*reason, *count);
                }
                let kept: usize = aligned.archives.iter().map(Vec::len).sum();
                let duplicates = points.len().saturating_sub(dropped_here + kept);
                cycle_dropped += dropped_here;
                cycle_resolved += dropped_here + duplicates;
                for archive_rows in &aligned.archives {
                    for (timestamp, raw_point) in archive_rows {
                        rows.push(Row::new(name.clone(), *timestamp, raw_point.value));
                        winners.entry(name.clone()).or_default().push(*raw_point);
                    }
                }
                if schema.retentions.len() > 1 {
                    let rule = self.schemas.aggregations.match_metric(&name).clone();
                    match self.compute_series_rollups(&name, &schema, &rule, &aligned, now) {
                        Ok(computed) => rollup_rows.extend(computed),
                        Err(error) => {
                            self.requeue(winners);
                            return Err(error);
                        }
                    }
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
                    if !rollup_rows.is_empty()
                        && let Err(error) = self.clickhouse.insert_rollup_rows(&rollup_rows)
                    {
                        let elapsed = started.elapsed();
                        self.metrics.record_flush_error(elapsed);
                        self.requeue(winners);
                        return Err(error);
                    }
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

    fn compute_series_rollups(
        &self,
        name: &str,
        schema: &Schema,
        rule: &AggregationRule,
        aligned: &AlignedArchives,
        now: i64,
    ) -> Result<Vec<RollupRow>, String> {
        let clickhouse = &self.clickhouse;
        let mut read_archive = |archive_index: usize, from: i64, until: i64| {
            if archive_index == 0 {
                let rows = clickhouse.query_metric_rows(name, from, until)?;
                Ok(rows
                    .into_iter()
                    .filter(|(timestamp, _, _)| {
                        schema.archive_index_for(i64::from(*timestamp), now) == Some(0)
                    })
                    .map(|(timestamp, value, _)| (timestamp, value))
                    .collect())
            } else {
                let step = u32::try_from(schema.retentions[archive_index].seconds_per_point)
                    .map_err(|_| {
                        format!(
                            "archive {archive_index} step does not fit u32: {}",
                            schema.retentions[archive_index].seconds_per_point
                        )
                    })?;
                let rows = clickhouse.query_rollup_rows(name, step, from, until)?;
                Ok(rows
                    .into_iter()
                    .map(|(timestamp, value, _)| (timestamp, value))
                    .collect())
            }
        };
        compute_rollups(name, schema, rule, aligned, now, &mut read_archive)
    }

    /// Clears any remaining cache entries after shutdown retries are exhausted.
    pub fn discard_pending(&self) -> u64 {
        let mut cache = lock_cache(&self.cache);
        let points = cache.size;
        cache.clear();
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

#[derive(Debug, Default, Clone, PartialEq)]
pub struct AlignedArchives {
    pub archives: Vec<Vec<(u32, Point)>>,
    pub dropped: BTreeMap<DropReason, u64>,
}

pub fn align_points_by_archive(schema: &Schema, points: &[Point], now: i64) -> AlignedArchives {
    let mut winners: Vec<BTreeMap<u32, (i64, usize, Point)>> =
        vec![BTreeMap::new(); schema.retentions.len()];
    let mut dropped: BTreeMap<DropReason, u64> = BTreeMap::new();
    for (sequence, point) in points.iter().copied().enumerate() {
        if !(0..=i64::from(u32::MAX)).contains(&point.timestamp) {
            *dropped.entry(DropReason::TimestampRange).or_insert(0) += 1;
            continue;
        }
        let Some(archive_index) = schema.archive_index_for(point.timestamp, now) else {
            *dropped.entry(DropReason::Retention).or_insert(0) += 1;
            continue;
        };
        let step = schema.retentions[archive_index].seconds_per_point;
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
        let target = &mut winners[archive_index];
        match target.get(&timestamp) {
            Some((existing_timestamp, existing_sequence, _))
                if (*existing_timestamp, *existing_sequence) > order => {}
            _ => {
                target.insert(timestamp, (point.timestamp, sequence, point));
            }
        }
    }
    let archives = winners
        .into_iter()
        .map(|archive| {
            archive
                .into_iter()
                .map(|(timestamp, (_, _, point))| (timestamp, point))
                .collect()
        })
        .collect();
    AlignedArchives { archives, dropped }
}

pub fn align_points(schema: &Schema, points: &[Point], now: i64) -> AlignResult {
    let aligned = align_points_by_archive(schema, points, now);
    let mut rows: Vec<(u32, Point)> = aligned
        .archives
        .into_iter()
        .flat_map(|archive| archive.into_iter())
        .collect();
    rows.sort_by_key(|(timestamp, _)| *timestamp);
    AlignResult {
        rows,
        dropped: aligned.dropped,
    }
}

fn propagate_interval(
    rule: &AggregationRule,
    higher_step: i64,
    lower_step: i64,
    lower_start: i64,
    higher_state: &BTreeMap<u32, f64>,
) -> Option<f64> {
    if higher_step <= 0 || lower_step <= 0 || lower_step % higher_step != 0 {
        return None;
    }
    let higher_points = lower_step / higher_step;
    if higher_points <= 0 {
        return None;
    }
    let mut known_values = Vec::with_capacity(higher_points as usize);
    for slot in 0..higher_points {
        let timestamp = lower_start.checked_add(slot * higher_step)?;
        let timestamp = u32::try_from(timestamp).ok()?;
        if let Some(value) = higher_state.get(&timestamp) {
            known_values.push(*value);
        }
    }
    if known_values.is_empty() {
        return None;
    }
    let known_percent = known_values.len() as f32 / higher_points as f32;
    if known_percent < rule.x_files_factor {
        return None;
    }
    Some(rule.method.aggregate(&known_values))
}

/// Applies go-whisper's multi-archive propagation for the points aligned in
/// one flush. `read_archive(archive_index, from, until)` reads persisted state
/// for an archive; writes from this flush are layered on top in order.
pub fn compute_rollups<F>(
    name: &str,
    schema: &Schema,
    rule: &AggregationRule,
    aligned: &AlignedArchives,
    _now: i64,
    read_archive: &mut F,
) -> Result<Vec<RollupRow>, String>
where
    F: FnMut(usize, i64, i64) -> Result<Vec<(u32, f64)>, String>,
{
    let archive_count = schema.retentions.len();
    if archive_count <= 1 {
        return Ok(Vec::new());
    }
    let mut overlay: Vec<BTreeMap<u32, f64>> = vec![BTreeMap::new(); archive_count];
    for (archive_index, rows) in aligned.archives.iter().enumerate() {
        for (timestamp, point) in rows {
            overlay[archive_index].insert(*timestamp, point.value);
        }
        if rows.is_empty() {
            continue;
        }
        let mut higher = archive_index;
        for lower in (archive_index + 1)..archive_count {
            let higher_step = schema.retentions[higher].seconds_per_point;
            let lower_step = schema.retentions[lower].seconds_per_point;
            let mut seen: BTreeSet<i64> = BTreeSet::new();
            let mut propagated_any = false;
            for (timestamp, _) in rows {
                let timestamp = i64::from(*timestamp);
                let lower_start = timestamp - go_mod(timestamp, lower_step);
                if !seen.insert(lower_start) {
                    continue;
                }
                let persisted = read_archive(higher, lower_start, lower_start + lower_step)?;
                let mut state: BTreeMap<u32, f64> = persisted
                    .into_iter()
                    .filter(|(ts, _)| {
                        let ts = i64::from(*ts);
                        ts >= lower_start && ts < lower_start + lower_step
                    })
                    .collect();
                for (ts, value) in &overlay[higher] {
                    let ts_i64 = i64::from(*ts);
                    if ts_i64 >= lower_start && ts_i64 < lower_start + lower_step {
                        state.insert(*ts, *value);
                    }
                }
                if let Some(value) =
                    propagate_interval(rule, higher_step, lower_step, lower_start, &state)
                    && let Ok(lower_start_u32) = u32::try_from(lower_start)
                {
                    overlay[lower].insert(lower_start_u32, value);
                    propagated_any = true;
                }
            }
            if !propagated_any {
                break;
            }
            higher = lower;
        }
    }
    let mut rows = Vec::new();
    for (archive_index, values) in overlay.iter().enumerate().skip(1) {
        let step =
            u32::try_from(schema.retentions[archive_index].seconds_per_point).map_err(|_| {
                format!(
                    "archive step does not fit u32: {}",
                    schema.retentions[archive_index].seconds_per_point
                )
            })?;
        for (timestamp, value) in values {
            rows.push(RollupRow::new(name.to_string(), step, *timestamp, *value));
        }
    }
    rows.sort_by(|left, right| {
        left.step
            .cmp(&right.step)
            .then(left.timestamp.cmp(&right.timestamp))
    });
    Ok(rows)
}

/// go-carbon refuses metric names longer than 4096 bytes at cache intake.
const MAX_METRIC_NAME_BYTES: usize = 4096;
/// Whisper path limits enforced by go-carbon's persister
/// (`helper.MaxWhisperPathLength` / `MaxWhisperFilenameLength`).
const MAX_WHISPER_PATH_BYTES: usize = 4095;
const MAX_WHISPER_FILENAME_BYTES: usize = 255;

/// The Whisper file path go-carbon v0.19.1 derives for an untagged metric,
/// relative to the data directory: `filepath.Join(root, replace(metric, ".",
/// "/") + ".wsp")` cleaned like Go's `filepath.Join`. Every literal `.` is
/// replaced before cleaning, so Go's `Clean` only collapses leading and
/// repeated separators here; a trailing dot becomes a trailing separator
/// before the `.wsp` basename and is preserved.
fn whisper_relative_path(metric: &str) -> String {
    let replaced = metric.replace('.', "/");
    let mut cleaned = String::with_capacity(replaced.len() + 4);
    let mut previous_slash = true;
    for ch in replaced.chars().chain(".wsp".chars()) {
        if ch == '/' {
            if previous_slash {
                continue;
            }
            previous_slash = true;
        } else {
            previous_slash = false;
        }
        cleaned.push(ch);
    }
    cleaned
}

/// True when the fast-path metric name is already its own Whisper-visible
/// identity: no separator rewrite (`/`), no leading dot (dropped), and no
/// empty interior/trailing dot segment (`..` collapsed). The common
/// `service.host.metric` shape takes this path with zero allocations.
fn already_oracle_metric_name(metric: &str) -> bool {
    !metric.starts_with('.') && !metric.contains('/') && !metric.contains("..")
}

/// The metric name Graphite exposes after go-carbon stores an untagged metric
/// in Whisper and the store is read back (`filepath.Rel`, drop `.wsp`, map
/// path separators to `.`).
fn oracle_metric_name(metric: &str) -> String {
    let relative = whisper_relative_path(metric);
    relative
        .strip_suffix(".wsp")
        .unwrap_or(&relative)
        .replace('/', ".")
}

/// Single-pass canonical-name check for an untagged metric. Returns `Some(fits)`
/// for names that need no Whisper-path rewriting (ordinary dotted names), and
/// `None` when the full normalization/cleaning path is required (literal `/`,
/// leading dot, or empty dot segment). A NUL byte rejects regardless because
/// normalization never removes it.
fn canonical_untagged_path_fits(metric: &str, root_len: usize, root_fits: bool) -> Option<bool> {
    let bytes = metric.as_bytes();
    let mut segment = 0usize;
    let mut max_nonfinal = 0usize;
    let mut previous_dot = false;
    for (index, byte) in bytes.iter().copied().enumerate() {
        match byte {
            0 => return Some(false),
            b'/' => return None,
            b'.' => {
                if index == 0 || previous_dot {
                    return None;
                }
                max_nonfinal = max_nonfinal.max(segment);
                segment = 0;
                previous_dot = true;
            }
            _ => {
                segment += 1;
                previous_dot = false;
            }
        }
    }
    if !root_fits {
        return Some(false);
    }
    if max_nonfinal.max(segment + 4) > MAX_WHISPER_FILENAME_BYTES {
        return Some(false);
    }
    let relative_len = bytes.len() + 4;
    let full_len = if root_len == 0 {
        relative_len
    } else {
        root_len + 1 + relative_len
    };
    Some(full_len <= MAX_WHISPER_PATH_BYTES)
}

/// Allocation-free path-limit check for an already canonical metric.
fn canonical_metric_path_fits(data_dir: &str, metric: &str) -> bool {
    let root = data_dir.trim_end_matches('/');
    let root_fits = root.is_empty()
        || root
            .split('/')
            .all(|part| part.len() <= MAX_WHISPER_FILENAME_BYTES);
    canonical_untagged_path_fits(metric, root.len(), root_fits).unwrap_or(false)
}

/// Whether go-carbon's Whisper persister would create a file for `metric`
/// under `data_dir`. Tagged names use the hashed `_tagged/` path and always
/// fit in practice; untagged names use the cleaned whisper relative path.
fn metric_path_fits(data_dir: &str, metric: &str, tagged: bool) -> bool {
    if metric.as_bytes().contains(&0) {
        return false;
    }
    if tagged {
        return true;
    }
    if already_oracle_metric_name(metric) {
        return canonical_metric_path_fits(data_dir, metric);
    }
    metric_path_fits_cleaned(data_dir, metric)
}

fn metric_path_fits_cleaned(data_dir: &str, metric: &str) -> bool {
    let relative = whisper_relative_path(metric);
    let root = data_dir.trim_end_matches('/');
    let full = if root.is_empty() {
        relative
    } else {
        format!("{root}/{relative}")
    };
    if full.len() > MAX_WHISPER_PATH_BYTES {
        return false;
    }
    full.split('/')
        .all(|part| part.len() <= MAX_WHISPER_FILENAME_BYTES)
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
    use crate::aggregation::{AggregationMethod, Aggregations};
    use crate::schemas::{Retention, Schemas};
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
        let schemas = SchemaSet {
            schemas: Schemas::parse("[default]\npattern = .*\nretentions = 60s:3600s\n").unwrap(),
            aggregations: Aggregations::default(),
        };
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
        assert!(rendered.contains("brownfield_ingest_queue_depth 0"));
        assert!(
            rendered.contains("brownfield_ingest_points_rejected_total{reason=\"retention\"} 1")
        );
        assert!(rendered.contains("brownfield_ingest_clickhouse_rows_written_total 2"));
        assert!(rendered.contains("brownfield_ingest_clickhouse_batches_written_total 1"));
        // All three batches were validated and queued, so they count as
        // accepted even though one point was dropped during alignment.
        assert!(rendered.contains("brownfield_ingest_points_accepted_total 3"));
    }

    fn test_point(timestamp: i64) -> Point {
        Point {
            timestamp,
            value: 1.0,
        }
    }

    #[test]
    fn add_batch_counts_accepted_only_after_validation_and_cache_insert() {
        let mut config = test_config("http://127.0.0.1:1".into());
        config.tags.enabled = true;
        let metrics = Arc::new(Metrics::new());
        let pipeline = test_pipeline(config, metrics.clone());

        pipeline.add_batch(IngestBatch {
            protocol: Protocol::Tcp,
            name: b"bad\xff".to_vec(),
            points: vec![test_point(100), test_point(101)],
        });
        pipeline.add_batch(IngestBatch {
            protocol: Protocol::Udp,
            name: b"bad;noequals".to_vec(),
            points: vec![test_point(102)],
        });
        let rendered = metrics.render(&BTreeMap::new());
        assert!(rendered.contains("brownfield_ingest_points_accepted_total 0"));
        assert!(
            rendered.contains("brownfield_ingest_points_rejected_total{reason=\"invalid_name\"} 2")
        );
        assert!(rendered.contains("brownfield_ingest_points_rejected_total{reason=\"invalid\"} 1"));

        pipeline.add_batch(IngestBatch {
            protocol: Protocol::Tcp,
            name: b"valid.metric".to_vec(),
            points: vec![test_point(100), test_point(101)],
        });
        let rendered = metrics.render(&BTreeMap::new());
        assert!(rendered.contains("brownfield_ingest_points_accepted_total 2"));
        assert_eq!(pipeline.cache_len(), 2);
    }

    #[test]
    fn pre_queue_cache_overflow_drop_is_not_counted_as_accepted() {
        let mut config = test_config("http://127.0.0.1:1".into());
        config.cache.max_size = 2;
        let metrics = Arc::new(Metrics::new());
        let pipeline = test_pipeline(config, metrics.clone());

        pipeline.add_batch(IngestBatch {
            protocol: Protocol::Tcp,
            name: b"a.b".to_vec(),
            points: vec![test_point(100), test_point(101), test_point(102)],
        });
        let rendered = metrics.render(&BTreeMap::new());
        assert!(rendered.contains("brownfield_ingest_points_accepted_total 3"));

        pipeline.add_batch(IngestBatch {
            protocol: Protocol::Tcp,
            name: b"c.d".to_vec(),
            points: vec![test_point(103)],
        });
        let rendered = metrics.render(&BTreeMap::new());
        assert!(rendered.contains("brownfield_ingest_points_accepted_total 3"));
        assert!(
            rendered.contains("brownfield_ingest_points_rejected_total{reason=\"queue_full\"} 1")
        );
    }

    fn seed_series(pipeline: &Pipeline, name: &str, count: usize, first_timestamp: i64) {
        let points = (0..count)
            .map(|offset| Point {
                timestamp: first_timestamp + offset as i64,
                value: 1.0,
            })
            .collect();
        pipeline.add_batch(IngestBatch {
            protocol: Protocol::Tcp,
            name: name.as_bytes().to_vec(),
            points,
        });
    }

    #[test]
    fn max_strategy_pops_by_length_without_full_map_scan() {
        let pipeline = test_pipeline(
            test_config("http://127.0.0.1:1".into()),
            Arc::new(Metrics::new()),
        );
        let mut expected: Vec<(String, usize)> = Vec::new();
        for index in 0..2_000usize {
            let name = format!("metric.{index:05}");
            let len = (index % 23) + 1;
            seed_series(&pipeline, &name, len, 100);
            expected.push((name, len));
        }
        // Explicit length ties exercise the deterministic name tie-break.
        for name in ["tie.b", "tie.a", "tie.c"] {
            seed_series(&pipeline, name, 7, 100);
            expected.push((name.to_string(), 7));
        }
        expected.sort_by(|(left_name, left_len), (right_name, right_len)| {
            right_len
                .cmp(left_len)
                .then_with(|| left_name.cmp(right_name))
        });

        test_scan_probe::reset();
        let mut popped = Vec::with_capacity(expected.len());
        while let Some((name, points)) = pipeline.pop_series() {
            popped.push((name, points.len()));
        }

        assert_eq!(
            test_scan_probe::count(),
            0,
            "max pop must use the ordered index, not a full series-map scan"
        );
        assert_eq!(popped, expected);
        assert_eq!(pipeline.cache_len(), 0);
    }

    #[test]
    fn max_strategy_index_tracks_adds_and_requeues() {
        let pipeline = test_pipeline(
            test_config("http://127.0.0.1:1".into()),
            Arc::new(Metrics::new()),
        );
        seed_series(&pipeline, "a", 2, 100);
        seed_series(&pipeline, "b", 1, 100);
        seed_series(&pipeline, "a", 2, 200);
        test_scan_probe::reset();
        let (name, points) = pipeline.pop_series().unwrap();
        assert_eq!(name, "a");
        assert_eq!(points.len(), 4);
        assert_eq!(test_scan_probe::count(), 0);
        assert_eq!(pipeline.pop_series().unwrap().0, "b");
        assert!(pipeline.pop_series().is_none());

        seed_series(&pipeline, "c", 1, 100);
        seed_series(&pipeline, "d", 3, 100);
        pipeline.requeue(BTreeMap::from([
            ("c".to_string(), vec![test_point(50), test_point(51)]),
            ("d".to_string(), vec![test_point(50)]),
        ]));
        test_scan_probe::reset();
        assert_eq!(pipeline.pop_series().unwrap().0, "d");
        assert_eq!(pipeline.pop_series().unwrap().0, "c");
        assert_eq!(test_scan_probe::count(), 0);
    }

    #[test]
    fn sorted_strategy_pops_by_first_timestamp_without_full_map_scan() {
        let mut config = test_config("http://127.0.0.1:1".into());
        config.cache.write_strategy = "sorted".into();
        let pipeline = test_pipeline(config, Arc::new(Metrics::new()));
        let mut expected: Vec<(String, usize, i64)> = Vec::new();
        for index in 0..1_500usize {
            let name = format!("sorted.{index:05}");
            let first_timestamp = 1_000 + ((index * 37) % 101) as i64;
            let len = (index % 13) + 1;
            seed_series(&pipeline, &name, len, first_timestamp);
            expected.push((name, len, first_timestamp));
        }
        for name in ["sorted-tie.b", "sorted-tie.a"] {
            seed_series(&pipeline, name, 3, 1_000);
            expected.push((name.to_string(), 3, 1_000));
        }
        // Extending a series keeps its original first timestamp.
        seed_series(&pipeline, "sorted.first", 2, 1);
        seed_series(&pipeline, "sorted.first", 1, 5_000);
        expected.push(("sorted.first".to_string(), 3, 1));
        // Requeue prepends points, so the series' first timestamp moves.
        seed_series(&pipeline, "sorted.requeued", 2, 9_999);
        pipeline.requeue(BTreeMap::from([(
            "sorted.requeued".to_string(),
            vec![test_point(2), test_point(3)],
        )]));
        expected.push(("sorted.requeued".to_string(), 4, 2));

        expected.sort_by(|(left_name, _, left_first), (right_name, _, right_first)| {
            left_first
                .cmp(right_first)
                .then_with(|| left_name.cmp(right_name))
        });
        let expected: Vec<(String, usize)> = expected
            .into_iter()
            .map(|(name, len, _)| (name, len))
            .collect();

        test_scan_probe::reset();
        let mut popped = Vec::with_capacity(expected.len());
        while let Some((name, points)) = pipeline.pop_series() {
            popped.push((name, points.len()));
        }

        assert_eq!(
            test_scan_probe::count(),
            0,
            "sorted pop must use the ordered index, not a full series-map scan"
        );
        assert_eq!(popped, expected);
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
        assert!(rendered.contains("brownfield_ingest_queue_depth 2"));
        assert!(rendered.contains("brownfield_ingest_clickhouse_batches_written_total 0"));
        assert!(rendered.contains("brownfield_ingest_clickhouse_write_errors_total 1"));

        let outcome = pipeline.flush_once(now).unwrap();
        server.join().unwrap();
        assert_eq!(requests.load(Ordering::SeqCst), 2);
        assert_eq!(outcome.rows_written, 2);
        assert_eq!(pipeline.cache_len(), 0);
        let rendered = metrics.render(&BTreeMap::new());
        assert!(rendered.contains("brownfield_ingest_queue_depth 0"));
        assert!(rendered.contains("brownfield_ingest_clickhouse_batches_written_total 1"));
    }

    fn conditional_server(
        respond: impl Fn(&str) -> u16 + Send + Sync + 'static,
    ) -> (
        String,
        Arc<AtomicBool>,
        Arc<AtomicUsize>,
        thread::JoinHandle<()>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        listener.set_nonblocking(true).unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let stop_flag = stop.clone();
        let requests = Arc::new(AtomicUsize::new(0));
        let counter = requests.clone();
        let handle = thread::spawn(move || {
            while !stop_flag.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        let mut request = Vec::new();
                        let mut buffer = [0u8; 4096];
                        loop {
                            let read = stream.read(&mut buffer).unwrap_or(0);
                            if read == 0 {
                                break;
                            }
                            request.extend_from_slice(&buffer[..read]);
                            if let Some(end) =
                                request.windows(4).position(|window| window == b"\r\n\r\n")
                            {
                                let headers =
                                    String::from_utf8_lossy(&request[..end]).to_lowercase();
                                let length = headers
                                    .lines()
                                    .find_map(|line| line.strip_prefix("content-length:"))
                                    .and_then(|value| value.trim().parse::<usize>().ok())
                                    .unwrap_or(0);
                                while request.len() < end + 4 + length {
                                    let read = stream.read(&mut buffer).unwrap_or(0);
                                    if read == 0 {
                                        break;
                                    }
                                    request.extend_from_slice(&buffer[..read]);
                                }
                                break;
                            }
                        }
                        counter.fetch_add(1, Ordering::SeqCst);
                        let text = String::from_utf8_lossy(&request).to_lowercase();
                        let status = respond(&text);
                        let reason = if status < 400 { "OK" } else { "ERROR" };
                        let body = if status >= 400 { "fake failure" } else { "" };
                        let response = format!(
                            "HTTP/1.1 {status} {reason}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        );
                        let _ = stream.write_all(response.as_bytes());
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(2));
                    }
                    Err(_) => break,
                }
            }
        });
        (format!("http://{addr}"), stop, requests, handle)
    }

    #[test]
    fn readiness_is_not_false_green_when_select_succeeds_but_inserts_fail() {
        let fail_inserts = Arc::new(AtomicBool::new(true));
        let flag = fail_inserts.clone();
        let (url, stop, requests, server) = conditional_server(move |request| {
            if request.contains("insert") && fail_inserts.load(Ordering::SeqCst) {
                500
            } else {
                200
            }
        });
        let pipeline = test_pipeline(test_config(url), Arc::new(Metrics::new()));
        assert!(
            pipeline
                .readiness()
                .unwrap_err()
                .contains("schema not ready")
        );

        pipeline.prepare_schema_with_retries().unwrap();
        assert_eq!(pipeline.readiness(), Ok(()));

        let now = 10_000;
        pipeline.add_batch(IngestBatch {
            protocol: Protocol::Tcp,
            name: b"a.b".to_vec(),
            points: vec![Point {
                timestamp: now - 10,
                value: 1.5,
            }],
        });
        let error = pipeline.flush_once(now).unwrap_err();
        assert!(error.contains("500"), "{error}");
        let readiness = pipeline.readiness().unwrap_err();
        assert!(readiness.contains("writes failing"), "{readiness}");
        assert!(readiness.contains("500"), "{readiness}");

        flag.store(false, Ordering::SeqCst);
        pipeline.flush_once(now).unwrap();
        assert_eq!(pipeline.readiness(), Ok(()));
        assert!(requests.load(Ordering::SeqCst) >= 4);
        stop.store(true, Ordering::SeqCst);
        server.join().unwrap();
    }

    #[test]
    fn readiness_reports_startup_failure_and_unreachable_table() {
        let fail = Arc::new(AtomicBool::new(true));
        let flag = fail.clone();
        let (url, stop, _requests, server) = conditional_server(move |_| {
            if fail.load(Ordering::SeqCst) {
                503
            } else {
                200
            }
        });
        let pipeline = test_pipeline(test_config(url), Arc::new(Metrics::new()));
        let error = pipeline.prepare_schema_with_retries().unwrap_err();
        assert!(error.contains("503"), "{error}");
        let readiness = pipeline.readiness().unwrap_err();
        assert!(readiness.contains("schema not ready"), "{readiness}");
        assert!(readiness.contains("503"), "{readiness}");

        flag.store(false, Ordering::SeqCst);
        pipeline.prepare_schema_with_retries().unwrap();
        assert_eq!(pipeline.readiness(), Ok(()));

        flag.store(true, Ordering::SeqCst);
        let readiness = pipeline.readiness().unwrap_err();
        assert!(readiness.contains("ClickHouse unavailable"), "{readiness}");
        stop.store(true, Ordering::SeqCst);
        server.join().unwrap();
    }

    fn aggregation_rule(method: AggregationMethod, xff: f32) -> AggregationRule {
        AggregationRule {
            name: "test".into(),
            pattern_source: ".*".into(),
            pattern: Some(regex::Regex::new(".*").unwrap()),
            x_files_factor: xff,
            method,
            xff_migration: None,
            aggregation_migration: None,
        }
    }

    fn run_rollups(
        schema: &Schema,
        rule: &AggregationRule,
        points: &[Point],
        now: i64,
        persisted: &BTreeMap<(usize, u32), f64>,
    ) -> Vec<RollupRow> {
        let aligned = align_points_by_archive(schema, points, now);
        let mut read = |archive: usize, from: i64, until: i64| {
            Ok(persisted
                .iter()
                .filter(|((index, ts), _)| {
                    *index == archive && i64::from(*ts) >= from && i64::from(*ts) < until
                })
                .map(|((_, ts), value)| (*ts, *value))
                .collect())
        };
        compute_rollups("multi.test", schema, rule, &aligned, now, &mut read).unwrap()
    }

    fn bucket_points(now: i64, count: usize) -> Vec<Point> {
        (0..count)
            .map(|index| Point {
                timestamp: now - 300 + 60 * index as i64,
                value: 10.0 * (index as f64 + 1.0),
            })
            .collect()
    }

    #[test]
    fn materializes_default_average_rollup_like_go_whisper() {
        let schema = schema(&[(60, 60), (300, 288)]);
        let now = 100_200;
        let rule = aggregation_rule(AggregationMethod::Average, 0.5);
        let rows = run_rollups(
            &schema,
            &rule,
            &bucket_points(now, 5),
            now,
            &BTreeMap::new(),
        );
        assert_eq!(
            rows,
            vec![RollupRow::new("multi.test".into(), 300, 99_900, 30.0)]
        );
    }

    #[test]
    fn applies_each_aggregation_method() {
        let schema = schema(&[(60, 60), (300, 288)]);
        let now = 100_200;
        let points = bucket_points(now, 5);
        for (method, expected) in [
            (AggregationMethod::Average, 30.0),
            (AggregationMethod::Sum, 150.0),
            (AggregationMethod::Last, 50.0),
            (AggregationMethod::Max, 50.0),
            (AggregationMethod::Min, 10.0),
        ] {
            let rows = run_rollups(
                &schema,
                &aggregation_rule(method, 0.5),
                &points,
                now,
                &BTreeMap::new(),
            );
            assert_eq!(rows.len(), 1, "{method:?}");
            assert_eq!(rows[0].step, 300);
            assert_eq!(rows[0].timestamp, 99_900);
            assert_eq!(rows[0].value, expected, "{method:?}");
        }
    }

    #[test]
    fn requires_x_files_factor_at_float32_boundary() {
        let schema = schema(&[(60, 60), (300, 288)]);
        let now = 100_200;
        let three_of_five: Vec<Point> = bucket_points(now, 3);
        let rows = run_rollups(
            &schema,
            &aggregation_rule(AggregationMethod::Average, 0.6),
            &three_of_five,
            now,
            &BTreeMap::new(),
        );
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].value, 20.0);
        let rows = run_rollups(
            &schema,
            &aggregation_rule(AggregationMethod::Average, 0.8),
            &three_of_five,
            now,
            &BTreeMap::new(),
        );
        assert!(rows.is_empty());
        let two_of_five: Vec<Point> = bucket_points(now, 2);
        let rows = run_rollups(
            &schema,
            &aggregation_rule(AggregationMethod::Average, 0.5),
            &two_of_five,
            now,
            &BTreeMap::new(),
        );
        assert!(rows.is_empty());
    }

    #[test]
    fn uses_persisted_archive_state_when_a_bucket_spans_flushes() {
        let schema = schema(&[(60, 60), (300, 288)]);
        let now = 100_200;
        let rule = aggregation_rule(AggregationMethod::Average, 0.5);
        let first = bucket_points(now, 2);
        let first_aligned = align_points_by_archive(&schema, &first, now);
        let mut persisted = BTreeMap::new();
        for archive in &first_aligned.archives {
            for (timestamp, point) in archive {
                persisted.insert((0usize, *timestamp), point.value);
            }
        }
        let rest: Vec<Point> = bucket_points(now, 5).into_iter().skip(2).collect();
        let rows = run_rollups(&schema, &rule, &rest, now, &persisted);
        assert_eq!(
            rows,
            vec![RollupRow::new("multi.test".into(), 300, 99_900, 30.0)]
        );
    }

    #[test]
    fn leaves_existing_lower_archive_values_alone_when_xff_fails() {
        let schema = schema(&[(60, 60), (300, 288)]);
        let now = 100_200;
        let rule = aggregation_rule(AggregationMethod::Average, 0.5);
        let mut persisted = BTreeMap::new();
        persisted.insert((1usize, 99_900), 99.0);
        let rows = run_rollups(&schema, &rule, &bucket_points(now, 2), now, &persisted);
        assert!(rows.is_empty());
    }

    #[test]
    fn cascades_rollups_through_multiple_archives() {
        let schema = schema(&[(60, 60), (300, 288), (3600, 720)]);
        let now = 3_996_000;
        let old_point = Point {
            timestamp: now - 4_000,
            value: 2.0,
        };
        let aligned = align_points_by_archive(&schema, &[old_point], now);
        assert!(aligned.archives[0].is_empty());
        assert_eq!(aligned.archives[1].len(), 1);
        let direct_timestamp = aligned.archives[1][0].0;
        let mut persisted = BTreeMap::new();
        let hour_start = direct_timestamp as i64 - go_mod(i64::from(direct_timestamp), 3600);
        for slot in 0..12 {
            let timestamp = hour_start as u32 + slot * 300;
            persisted.insert((1usize, timestamp), 2.0);
        }
        let rule = aggregation_rule(AggregationMethod::Average, 0.5);
        let mut read = |archive: usize, from: i64, until: i64| {
            Ok(persisted
                .iter()
                .filter(|((index, ts), _)| {
                    *index == archive && i64::from(*ts) >= from && i64::from(*ts) < until
                })
                .map(|((_, ts), value)| (*ts, *value))
                .collect())
        };
        let rows = compute_rollups("multi.test", &schema, &rule, &aligned, now, &mut read).unwrap();
        let direct: Vec<&RollupRow> = rows.iter().filter(|row| row.step == 300).collect();
        assert_eq!(
            direct,
            vec![&RollupRow::new(
                "multi.test".into(),
                300,
                direct_timestamp,
                2.0
            )]
        );
        let cascade: Vec<&RollupRow> = rows.iter().filter(|row| row.step == 3600).collect();
        assert_eq!(
            cascade,
            vec![&RollupRow::new(
                "multi.test".into(),
                3600,
                hour_start as u32,
                2.0
            )]
        );
    }

    #[test]
    fn rejects_metric_names_the_oracle_store_cannot_create() {
        let root = "/tmp/whisper";
        assert!(metric_path_fits(
            root,
            &format!("long.{}", "x".repeat(250)),
            false
        ));
        assert!(metric_path_fits(
            root,
            &format!("long.{}", "x".repeat(251)),
            false
        ));
        assert!(!metric_path_fits(
            root,
            &format!("long.{}", "x".repeat(252)),
            false
        ));
        assert!(!metric_path_fits(
            root,
            &format!("long.{}", "x".repeat(255)),
            false
        ));
        assert!(metric_path_fits(root, "some.metric", false));
        assert!(!metric_path_fits(root, "some.metric\0x", false));
        assert!(!metric_path_fits(root, &"a".repeat(4097), false));
        assert!(metric_path_fits(
            root,
            "tagged.metric;host=web1;host=web2",
            true
        ));
        assert!(metric_path_fits(
            root,
            &format!("a.{}", "y".repeat(255 - 4)),
            false
        ));
    }

    #[test]
    fn canonical_path_check_classifies_slow_names_and_nul() {
        assert_eq!(canonical_untagged_path_fits("a.b", 10, true), Some(true));
        assert_eq!(canonical_untagged_path_fits("", 10, true), Some(true));
        assert_eq!(
            canonical_untagged_path_fits("a.b\0c", 10, true),
            Some(false)
        );
        assert_eq!(canonical_untagged_path_fits("a.b", 10, false), Some(false));
        assert_eq!(canonical_untagged_path_fits(".a", 10, true), None);
        assert_eq!(canonical_untagged_path_fits("a..b", 10, true), None);
        assert_eq!(canonical_untagged_path_fits("a/b", 10, true), None);
    }

    #[test]
    fn canonical_path_fit_fast_path_matches_cleaned_path() {
        let metrics = [
            "a".to_string(),
            "a.b".to_string(),
            "a.b.c".to_string(),
            "a.".to_string(),
            long_metric("long.", 250),
            long_metric("long.", 251),
            long_metric("a.", 255 - 4),
            format!("{}.{}", "x".repeat(250), "y".repeat(250)),
        ];
        let dirs = [
            String::new(),
            "/tmp/whisper".to_string(),
            "/tmp/whisper/".to_string(),
            format!("/{}", "d".repeat(255)),
            format!("/{}", "d".repeat(256)),
            format!("/{}/whisper", "d".repeat(254)),
        ];
        for data_dir in &dirs {
            for metric in &metrics {
                if already_oracle_metric_name(metric) {
                    assert_eq!(
                        canonical_metric_path_fits(data_dir, metric),
                        metric_path_fits_cleaned(data_dir, metric),
                        "data_dir={data_dir:?} metric={metric:?}"
                    );
                }
            }
        }
    }

    fn long_metric(prefix: &str, len: usize) -> String {
        format!("{prefix}{}", "x".repeat(len))
    }

    #[test]
    fn normalizes_untagged_metric_names_like_the_oracle_whisper_path() {
        // Expected values are whisperdump names for go-carbon v0.19.1 files
        // created from each input name (see BRO-51 oracle probe).
        let cases = [
            ("dotcase.a..b", "dotcase.a.b"),
            ("dotcase...c", "dotcase.c"),
            ("dotcase.d..", "dotcase.d."),
            ("dotcase.bad..dots", "dotcase.bad.dots"),
            ("qa..p.seg", "qa.p.seg"),
            (".qa.p.lead", "qa.p.lead"),
            ("qa.p.slash/x", "qa.p.slash.x"),
            ("trail/", "trail."),
            ("/lead/slash", "lead.slash"),
            ("a//b", "a.b"),
            ("a.", "a."),
            (".a", "a"),
            ("a/b.", "a.b."),
            ("a..b..c", "a.b.c"),
            ("a.b/c.d", "a.b.c.d"),
            ("a::b", "a::b"),
            ("a\\b", "a\\b"),
            ("some.metric", "some.metric"),
            ("ü..ñ", "ü.ñ"),
            ("....a", "a"),
            ("...", ""),
        ];
        for (input, expected) in cases {
            assert_eq!(oracle_metric_name(input), expected, "{input:?}");
        }
    }

    #[test]
    fn add_batch_normalizes_oracle_visible_names_and_merges_variants() {
        let config = test_config("http://127.0.0.1:1".into());
        let pipeline = test_pipeline(config, Arc::new(Metrics::new()));
        for (raw, expected) in [
            ("dotcase.a..b", "dotcase.a.b"),
            ("dotcase...c", "dotcase.c"),
            ("dotcase.d..", "dotcase.d."),
            ("qa..p.seg", "qa.p.seg"),
            (".qa.p.lead", "qa.p.lead"),
            ("qa.p.slash/x", "qa.p.slash.x"),
        ] {
            pipeline.add_batch(IngestBatch {
                protocol: Protocol::Tcp,
                name: raw.as_bytes().to_vec(),
                points: vec![Point {
                    timestamp: 60,
                    value: 1.0,
                }],
            });
            let cache = pipeline.cache.lock().unwrap();
            assert!(
                cache.series.contains_key(expected),
                "{raw:?} -> {expected:?}"
            );
            assert!(!cache.series.contains_key(raw), "{raw:?} stored raw");
        }
        // Raw and oracle-normalized spellings merge into one series.
        for raw in ["merge.a..b", "merge.a.b"] {
            pipeline.add_batch(IngestBatch {
                protocol: Protocol::Tcp,
                name: raw.as_bytes().to_vec(),
                points: vec![Point {
                    timestamp: 120,
                    value: 2.0,
                }],
            });
        }
        let cache = pipeline.cache.lock().unwrap();
        assert_eq!(cache.series.index("merge.a.b").len(), 2);
    }

    #[test]
    fn tagged_metrics_keep_their_canonical_name() {
        let mut config = test_config("http://127.0.0.1:1".into());
        config.tags.enabled = true;
        let pipeline = test_pipeline(config, Arc::new(Metrics::new()));
        pipeline.add_batch(IngestBatch {
            protocol: Protocol::Tcp,
            name: b"tag..ged;b=2;a=1".to_vec(),
            points: vec![Point {
                timestamp: 60,
                value: 1.0,
            }],
        });
        let cache = pipeline.cache.lock().unwrap();
        assert!(cache.series.contains_key("tag..ged;a=1;b=2"));
        assert!(!cache.series.contains_key("tag.ged;a=1;b=2"));
    }
}
