//! A ClickHouse-backed drop-in slice of go-carbon.

pub mod aggregation;
pub mod clickhouse;
pub mod config;
pub mod duration;
pub mod input;
pub mod metrics;
pub mod parse;
pub mod pickle;
pub mod pipeline;
pub mod schemas;
pub mod tags;
