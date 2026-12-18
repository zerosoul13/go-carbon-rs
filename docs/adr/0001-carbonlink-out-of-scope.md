# ADR 0001: Carbonlink recent-point cache queries are out of scope

- Status: Accepted
- Date: 2026-12-18
- Owner: Carbon Engineer (BRO-31)
- Related: contract §6 explicit exclusions, `crates/carbon/src/config.rs`,
  `README.md` configuration compatibility and compatibility matrix

## Context

graphite-web and graphite-api query a carbon daemon's carbonlink server for
points that are still buffered in its in-memory cache, so a render can include
the newest samples before they are persisted. In the pinned go-carbon v0.19.1
oracle (`9a857e8fb988b2ca75d15669d789f617ab014328`), `cache/carbonlink.go` serves a
length-prefixed TCP protocol whose requests and replies are pickled Python
objects; the configuration is `[carbonlink]` with `listen`, `enabled` and
`read-timeout` (reference default `127.0.0.1:7002`, `enabled = true`). The
`cache.grpc` API is a separate surface.

go-carbon-rs keeps accepted points in memory only as a ClickHouse write batch
(`[clickhouse] flush-interval`, default 1s, and `batch-size`, default 5000) and
flushes them to ClickHouse. The Brownfield query tier, graphite-api-rs, reads
ClickHouse directly as its storage finder; the stack configuration sets
`CARBONLINK_HOSTS = []`. The scorecard row `cache.carbonlink` was catalogued as
a gap until this decision.

## Decision

1. **Do not serve carbonlink.** go-carbon-rs does not open a carbonlink listener
   and does not expose its pending write batch for external reads.
2. **Reject enabling it by name.** `[carbonlink] enabled = true` fails
   configuration validation and startup with the named error
   `carbonlink.enabled`, pointing at this ADR. `[carbonlink] enabled = false` (or
   an absent `enabled` key) is accepted for reference-config compatibility, as
   are the oracle's `listen` and `read-timeout` keys; they have no effect.
3. **Define the recent-point read path.** Dashboards read recent points through
   graphite-api-rs against ClickHouse. A point becomes queryable after the next
   successful `[clickhouse] flush-interval` tick (default 1s), or during the
   graceful shutdown flush. A failed ClickHouse write is not silently dropped:
   the batch is requeued until it succeeds or shutdown reports the flush error.
4. **Record the exclusion in the contract.** The stack contract lists carbonlink
   recent-point cache queries in §2 (explicit exclusions), and this ADR is the
   component-level record. No carbonlink parity scenario is required.

## Consequences

- Deployments that point graphite-web at a carbon daemon's carbonlink server must
  be updated during cutover to use graphite-api-rs/ClickHouse instead; they
  should not configure `[carbonlink] enabled = true` for go-carbon-rs.
- Recent-point freshness is bounded by `[clickhouse] flush-interval` rather than
  by carbonlink's in-memory cache. Operators needing tighter freshness can lower
  `flush-interval`, trading write batching for query freshness.
- Existing starter configurations that keep `[carbonlink] enabled = false`
  continue to validate without edits.
- `cache.carbonlink` is out of scope for the go-carbon-rs drop-in claim and is
  removed from the in-scope VDC denominator. This exclusion does not cover the
  separate gRPC API or any other protocol row.
