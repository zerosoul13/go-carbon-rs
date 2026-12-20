# Proof status by contract clause (go-carbon-rs)

One row per normative clause of the stack
[drop-in contract v0.1.0](https://github.com/zerosoul13/graphite-rs-stack/blob/main/docs/contract/drop-in.md),
with clauses owned by another component marked **Out of scope** and linked to
the contract ownership rules. Status vocabulary is the shared README Proof Wall
vocabulary (**Proven drop-in / Tested (proof pending) / Partial / Gap / Out of scope**).
`DROP-CFG-02` is **Proven drop-in** via a machine-checked Lean implementation-refinement
theorem tied to the Rust source hashes. All other clauses remain **Tested (proof
pending)** or **Partial**: their Lean proofs cover the contract model only and
implementation refinement is not proved.

What implementation refinement means, the model-to-code proof plan, cost, and
change control are recorded in
[graphite-rs-stack ADR 0002](https://github.com/zerosoul13/graphite-rs-stack/blob/main/docs/adr/0002-lean-implementation-refinement-proof-bar.md)
and the
[Lean implementation-refinement plan](https://github.com/zerosoul13/graphite-rs-stack/blob/main/docs/plan/lean-implementation-refinement.md).
This table is checked by `scripts/proof_freshness.py` in graphite-rs-stack CI
and in this repository's PR workflow. Update it in the same change as any
contract clause or behavioural evidence change.

| Clause | Requirement | Proof obligation | Lean model | Refinement | Evidence | Status |
| --- | --- | --- | --- | --- | --- | --- |
| `DROP-ING-01` | Plaintext gauge records are accepted and stored with timestamp and value unchanged. | refinement (stateful) | model scope only: `parse_finite_some`, `applyRecord_valid_updates`, `insert_last_write_wins` | none (model-to-code link not started) | Conformance signal `plaintext-gauge`; parity `tcp_plaintext_values`, `udp_plaintext`, and `metric_name_normalization`; BRO-51 adversarial corpus: NUL/over-long name drops match and empty/leading-dot/slash metric names normalize to the oracle's Whisper-path identity (`name-edge-dot-segments`, `name-edge-leading-dot-and-slash`; BRO-51/DEF-006). | **Tested (proof pending)** |
| `DROP-ING-02` | Malformed plaintext lines are rejected without corrupting valid records; non-numeric and `NaN` values or timestamps are rejected, numeric infinities are accepted as the oracle does, and numeric fractional timestamps are accepted and truncated to int64 seconds. | refinement (stateful) | model scope only: `nan_value_rejected`, `nonnumeric_value_rejected`, `nan_timestamp_rejected`, `nonnumeric_timestamp_rejected`, `fractional_timestamp_truncated`, `malformed_record_isolated`, `applyRecord_preserves_other_metric` | none (model-to-code link not started) | Conformance signal `malformed-lines`; parity `invalid_inputs_and_retention_drops`, `tcp_alignment_and_duplicates`. | **Tested (proof pending)** |
| `DROP-ING-03` | Pickle protocol 2 length-prefixed framing is accepted; duplicate timestamps are last-write-wins. | refinement (stateful) | none (no Lean model for pickle decoding yet) | none (model-to-code link not started) | Conformance signal `pickle-ingest`; parity `pickle_protocols_0_to_5`, `pickle_multi_series_and_merges`, `pickle_strings_and_skips`; documented deliberate differences for negative/big-integer values and huge integer timestamps versus the oracle in [`reports/parity-report.json`](../reports/parity-report.json); unit tests pin them in [`crates/carbon/src/pickle.rs`](../crates/carbon/src/pickle.rs); deliberate-difference parity `pickle_protocol0_unicode_metric_name` with fixtures `crates/carbon/testdata/pickle_protocol0_unicode.bin`, `crates/carbon/testdata/pickle_protocol2_unicode.bin`, and `crates/carbon/testdata/pickle_protocol4_unicode.bin`. | **Tested (proof pending)** |
| `DROP-TIME-01` | Out-of-order points are accepted and returned in timestamp order; duplicate timestamps are last-write-wins. | refinement (stateful) | model scope only: `insert_last_write_wins`, `insert_twice_last_wins`, `insert_dedupes_timestamp`, `effectiveSamples_sorted` | none (model-to-code link not started) | Conformance signal `timestamp-duplicates`; parity `tcp_alignment_and_duplicates`. | **Tested (proof pending)** |
| `DROP-TIME-02` | Out-of-retention points do not overwrite or appear in queries for recent data. | refinement (stateful) | model scope only: `old_sample_not_visible`, `old_ingest_preserves_recent_value` | none (model-to-code link not started) | Conformance signal `out-of-retention`; parity `invalid_inputs_and_retention_drops`. | **Tested (proof pending)** |
| `DROP-TIME-03` | Future-dated samples are not visible through render queries. | refinement (stateful) | model scope only: `future_sample_not_visible` | none (model-to-code link not started) | Conformance signal `future-clipped`; parity `tcp_future_timestamp`; render-side clamp is in graphite-api-rs. | **Tested (proof pending)** |
| `DROP-TAG-01` | Canonical tagged names sort keys lexicographically, keep the last duplicate, and include `name` in `tags`. | refinement (pure) | model scope only: `canonical_last_duplicate_wins`, `canonical_sorted`, `canonical_web1_last_duplicate_wins`, `canonical_web1_sorted` | none (model-to-code link not started) | Conformance signal `tags-normalization`; parity `tags_normalization`. | **Tested (proof pending)** |
| `DROP-TAG-02` | `seriesByTag` selects matching canonical series and malformed tag segments reject the record. | refinement (pure) | model scope only: `invalid_segment_rejected`, `invalid_segment_rejects_record`, `selectByTags_mem_iff`, `seriesByTag_host_web1`, `seriesByTag_invalid_name_empty` | none (model-to-code link not started) | Conformance signal `tags-normalization`; parity `tags_normalization`; `seriesByTag` query serving is owned by graphite-api-rs. | **Tested (proof pending)** |
| `DROP-STO-01` | Accepted samples persist raw values in ClickHouse; duplicate writes collapse last-write-wins. | refinement (stateful) | model scope only: `storage_duplicate_last_write_wins`, `storage_duplicate_effective_row_count` | none (model-to-code link not started) | Conformance signal `clickhouse-stored-values`. | **Tested (proof pending)** |
| `DROP-STO-02` | Effective retention makes out-of-retention samples unobservable. | refinement (stateful) | model scope only: `storage_old_point_not_rendered`, `old_sample_not_visible` | none (model-to-code link not started) | Conformance signal `out-of-retention`; retention enforced at ingest (`crates/carbon/src/schemas.rs`, `crates/carbon/src/pipeline.rs`). | **Tested (proof pending)** |
| `DROP-STO-03` | `storage-aggregation.conf` methods (`average`/`avg`, `sum`, `min`, `max`, `last`), `xFilesFactor`, and multi-archive propagation reproduce the oracle's lower-archive values. | refinement (stateful) | model scope only: `aggregationMethod_average_fixture`, `aggregationMethod_sum_fixture`, `aggregationMethod_last_fixture`, `aggregationMethod_max_fixture`, `aggregationMethod_min_fixture`, `xff_three_of_five_at_half_propagates`, `xff_three_of_five_at_six_tenths_propagates`, `xff_three_of_five_below_eight_tenths`, `xff_two_of_five_below_half`, `fixture_average_rollup`, `fixture_sum_rollup`, `fixture_last_rollup`, `fixture_max_rollup`, `fixture_min_rollup`, `fixture_boundary_rollup`, `fixture_strict_no_rollup`, `fixture_half_no_rollup`, `cascade_stops_when_lower_fails`, `cascade_continues_when_lower_propagates` | none (model-to-code link not started) | Parity `storage_aggregation_rollups` in [`reports/parity-report.json`](../reports/parity-report.json); unit tests cover parsing, methods, xFilesFactor, persisted archive state, and cascade (`crates/carbon/src/aggregation.rs`, `crates/carbon/src/pipeline.rs`). | **Tested (proof pending)** |
| `DROP-CFG-01` | The reference go-carbon configuration is accepted. | refinement (pure) | model scope only: `reference_config_shape`, `reference_config_accepted` | none (model-to-code link not started) | Conformance signal `config-valid`; inert compatibility settings emit named warnings and named exclusions are recorded in [`docs/adr/0001-inert-go-carbon-config-exclusions.md`](adr/0001-inert-go-carbon-config-exclusions.md). | **Tested (proof pending)** |
| `DROP-CFG-02` | Unsupported cache write strategy is rejected with the required diagnostics. | refinement (pure) | `invalid_write_strategy_rejected`, `model_accepted_iff`, `model_rejected_iff` | `refines_DROP_CFG_02` (`Refinement/ConfigPolicy.lean`; translated `RustImpl/GoCarbonRs/ConfigPolicy`; manifest `refinement-manifest.json`) | Conformance signal `config-invalid`; pure-core unit tests in `crates/config-policy/src/lib.rs`; config contract signals; named section rejections unit-tested by `rewriter_and_persister_sections_are_rejected_by_name` in `crates/carbon/src/config.rs` ([ADR 0001](adr/0001-inert-go-carbon-config-exclusions.md)). | **Proven drop-in** |
| `DROP-API-01` | Graphite render JSON response shape matches the oracle. | none (out of scope for this component) | none | none | Owned by graphite-api-rs — [contract §3.1](https://github.com/zerosoul13/graphite-rs-stack/blob/main/docs/contract/drop-in.md#31-profiles-and-claimed-capabilities). | **Out of scope** |
| `DROP-API-02` | Query grid and null padding follow `(from, until]` semantics. | none (out of scope for this component) | none | none | Owned by graphite-api-rs — [contract §3.1](https://github.com/zerosoul13/graphite-rs-stack/blob/main/docs/contract/drop-in.md#31-profiles-and-claimed-capabilities). | **Out of scope** |
| `DROP-API-03` | Returned series identity and target names match Graphite. | none (out of scope for this component) | none | none | Owned by graphite-api-rs — [contract §3.1](https://github.com/zerosoul13/graphite-rs-stack/blob/main/docs/contract/drop-in.md#31-profiles-and-claimed-capabilities). | **Out of scope** |
| `DROP-VAL-01` | Counters are stored numerically and `nonNegativeDerivative` follows the pinned reset rule. | none (out of scope for this component) | none | none | Owned by graphite-api-rs — [contract §3.1](https://github.com/zerosoul13/graphite-rs-stack/blob/main/docs/contract/drop-in.md#31-profiles-and-claimed-capabilities). | **Out of scope** |
| `DROP-FN-01` | Combine functions align operands and follow pinned missing-operand behavior. | none (out of scope for this component) | none | none | Owned by graphite-api-rs — [contract §3.1](https://github.com/zerosoul13/graphite-rs-stack/blob/main/docs/contract/drop-in.md#31-profiles-and-claimed-capabilities). | **Out of scope** |
| `DROP-FN-02` | Value and alias transforms preserve timestamps and produce expected names. | none (out of scope for this component) | none | none | Owned by graphite-api-rs — [contract §3.1](https://github.com/zerosoul13/graphite-rs-stack/blob/main/docs/contract/drop-in.md#31-profiles-and-claimed-capabilities). | **Out of scope** |
| `DROP-FN-03` | Gap functions carry values forward or replace nulls as specified. | none (out of scope for this component) | none | none | Owned by graphite-api-rs — [contract §3.1](https://github.com/zerosoul13/graphite-rs-stack/blob/main/docs/contract/drop-in.md#31-profiles-and-claimed-capabilities). | **Out of scope** |
| `DROP-FN-04` | Counter function semantics follow section 4.6. | none (out of scope for this component) | none | none | Owned by graphite-api-rs — [contract §3.1](https://github.com/zerosoul13/graphite-rs-stack/blob/main/docs/contract/drop-in.md#31-profiles-and-claimed-capabilities). | **Out of scope** |
| `DROP-FN-05` | `summarize` groups samples into epoch-aligned buckets. | none (out of scope for this component) | none | none | Owned by graphite-api-rs — [contract §3.1](https://github.com/zerosoul13/graphite-rs-stack/blob/main/docs/contract/drop-in.md#31-profiles-and-claimed-capabilities). | **Out of scope** |
| `DROP-FN-06` | `movingAverage` follows the profile override and trailing window. | none (out of scope for this component) | none | none | Owned by graphite-api-rs — [contract §3.1](https://github.com/zerosoul13/graphite-rs-stack/blob/main/docs/contract/drop-in.md#31-profiles-and-claimed-capabilities). | **Out of scope** |
| `DROP-FN-07` | Canonical function names match Graphite exactly. | none (out of scope for this component) | none | none | Owned by graphite-api-rs — [contract §3.1](https://github.com/zerosoul13/graphite-rs-stack/blob/main/docs/contract/drop-in.md#31-profiles-and-claimed-capabilities). | **Out of scope** |

Model-level Lean citations are **model scope only** and do not satisfy
**Proven drop-in** without a machine-checked refinement proof linked to the
Rust source; `DROP-CFG-02` has one (`refines_DROP_CFG_02`). Conformance and
parity are executable evidence, not proof.

Carbonlink recent-point cache queries (`cache.carbonlink`) are an explicit
contract §2 exclusion recorded in
[ADR 0001](adr/0001-carbonlink-out-of-scope.md), not a normative clause, so they
have no proof-status row. `[carbonlink] enabled = true` fails startup with the
named `carbonlink.enabled` error.

Metric names containing invalid UTF-8 bytes are an explicit contract §6
exclusion: ClickHouse `String` columns and the Graphite HTTP/JSON query API are
UTF-8, so go-carbon-rs rejects and drops these points with the named
`brownfield_ingest_points_rejected_total{reason="invalid_name"}` counter instead
of storing raw bytes. These pre-queue drops do not increment
`brownfield_ingest_points_accepted_total`, which counts only validated points
queued in `Pipeline::add_batch` (DEF-011). Regression tests cover plaintext and
pickle (`crates/carbon/src/input.rs`); NUL-byte and over-long names the oracle's
Whisper writer refuses remain dropped alike.

Cache flush selection for `[cache] write-strategy = "max"` and `"sorted"` uses
an incrementally maintained ordered index in `CacheState` instead of scanning
the full series map on every cache pop (DEF-017, BRO-204). Pop order and the
deterministic name tie-break are unchanged, so no contract clause status or
Lean proof claim moves; regression tests
`max_strategy_pops_by_length_without_full_map_scan`,
`sorted_strategy_pops_by_first_timestamp_without_full_map_scan`, and
`max_strategy_index_tracks_adds_and_requeues` in
`crates/carbon/src/pipeline.rs` pin order parity and the non-scanning path. The
352k-series `queue_full` reproduction is recorded in `CHANGELOG.md`.
