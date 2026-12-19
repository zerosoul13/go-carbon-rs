# ADR 0001: Explicit exclusions for accepted-but-inert go-carbon configuration

- Status: Accepted
- Date: 2026-12-18
- Owner: Carbon Engineer (BRO-32)
- Oracle: `go-graphite/go-carbon` v0.19.1 (`9a857e8fb988b2ca75d15669d789f617ab014328`)
- Related: [drop-in contract §6](https://github.com/zerosoul13/graphite-rs-stack/blob/main/docs/contract/drop-in.md#6-explicit-exclusions),
  `crates/carbon/src/config.rs`, `crates/carbon/src/main.rs`,
  BRO-4 (graphite-api-rs), BRO-30
  (rollups), BRO-35 (USR2 dump/restore)

## Context

`go-carbon-rs` accepts classic go-carbon TOML for configuration compatibility
(contract `DROP-CFG-01`) but replaces the Whisper persister with a ClickHouse
sink and serves Graphite HTTP queries through `graphite-api-rs`. Several
go-carbon sections and options were parsed, or silently accepted in open tables,
without having any runtime effect. Operators could not tell from startup output
whether a setting had been applied.

This ADR records one disposition for every accepted-but-inert setting listed in
BRO-32: implement, reject at startup with a named error, or exclude explicitly.
Because the reference configuration in
`signals/config-valid/go-carbon.conf` sets `[carbonserver] enabled = true`,
`[tags] enabled = true`, and Whisper/tagdb compatibility fields, these settings
must remain *accepted*; they are therefore excluded with named warnings instead
of being rejected. A rejected setting breaks `DROP-CFG-01` unless it was
already rejected by `deny_unknown_fields`.

The pinned oracle v0.19.1 has no `[persister]` configuration section and no
metric-name rewriter configuration surface. Its Whisper persister options live
under `[whisper]`. Metric-name rewriters are a `carbon-relay-ng` / Graphite
function, not a `go-carbon` setting; `carbon-relay-rs` refuses relay rewriters at
startup.

## Decision

1. **`[carbonserver]` — excluded; delegated to `graphite-api-rs` (BRO-4).**
   The section is accepted so the starter configuration and parity fixtures load
   unmodified. `go-carbon-rs` does not listen on `carbonserver.listen` or serve
   Graphite query/render/tag APIs; `graphite-api-rs` serves them from ClickHouse.
   When `carbonserver.enabled = true`, startup and `-check-config` emit a named
   warning for `carbonserver.enabled` pointing at this ADR and BRO-4.
   The section remains an open compatibility table; unknown keys inside it are
   not interpreted by this binary.

2. **`tagdb-*` under `[tags]` — excluded with a named warning.**
   Tagged metric name normalization is implemented when `tags.enabled = true`
   and remains in scope (DROP-TAG-01/02 ingest split). Tagdb synchronization and
   local tagdb storage (`tagdb-url`, `tagdb-timeout`, `tagdb-chunk-size`,
   `tagdb-update-interval`, `local-dir`) are excluded: there are no Whisper files
   to index and no graphite-web tagdb writes from this process; tag queries are
   served by `graphite-api-rs` from ClickHouse. When `tags.enabled = true`,
   startup and `-check-config` emit one named warning for `tags.tagdb` that
   lists all five tagdb options.

3. **Whisper persister options under `[whisper]` — excluded; non-default values
   warn by name.** With ClickHouse as the storage sink, the following options have
   no runtime effect: `data-dir`, `workers`, `max-updates-per-second`,
   `sparse-create`, `physical-size-factor`, `flock`, `hash-filenames`,
   `remove-empty-file`, `online-migration-rate`, and
   `online-migration-global-scope`. They remain accepted for configuration
   compatibility. Whenever a value differs from its go-carbon default (with
   `data-dir` compared ignoring a trailing slash), startup and `-check-config`
   emit a named warning for that TOML path. Existing hard rejections stay in
   place: `enabled = false`, non-empty `quotas-file`, `compressed = true`, and
   `online-migration = true`. `schemas-file` is read for effective retention.
   `aggregation-file` is applied to multi-archive rollups by BRO-30
   (`DROP-STO-03`); it is implemented, not an exclusion, and emits no warning.

4. **`[persister]` section — rejected with a named startup error.**
   The pinned go-carbon v0.19.1 configuration has no `[persister]` section.
   Supplying one now fails with `config persister: unsupported section ...`
   instead of a generic TOML unknown-field error, and points at `[whisper]` and
   this ADR.

5. **Metric-name rewriters — rejected with a named startup error; no go-carbon
   setting exists.** The pinned oracle defines no `rewriter`/`rewriters` section
   or key. Supplying a top-level `rewriter` or `rewriters` section or key fails
   at startup/`-check-config` with `config rewriter: unsupported section ...` or
   `config rewriters: unsupported section ...`. The Rust relay's own rewriter
   refusal is owned by `carbon-relay-rs` and unchanged.

6. **Other accepted compatibility fields (documented, warned where behaviour is
   requested).** `[common]` fields other than `metric-endpoint` (`user`, `logfile`,
   `log-level`, `graph-prefix`, `metric-interval`, `max-cpu`) are accepted for
   compatibility. Non-default values of `logfile`, `log-level`, `graph-prefix`,
   `metric-interval`, `max-cpu`, and a non-empty `user` other than `"carbon"`
   emit named warnings; `metric-endpoint` remains mapped to `[prometheus]`.
   `[dump] enabled = true` emits a warning naming BRO-35 for USR2 dump/restore.
   Non-empty `[[logging]]` entries emit a `logging` warning because the binary
   logs to stderr. Disabled `[carbonlink]`, `[grpc]`, and `[tracing]` sections
   are inert upstream too and need no warning.

7. **No new accept/reject decision for valid configurations.**
   Warnings go to stderr in both the `-check-config` path and normal startup;
   they do not change exit status. `signals/config-valid/go-carbon.conf` is still
   accepted and `signals/config-invalid/go-carbon.conf` is still rejected with
   `write-strategy` and `support only`. The only parse change is a clearer named
   error for sections that `deny_unknown_fields` already rejected.

## Consequences

- No listed setting is silently ignored: each is implemented, rejected with a
  named error, or accepted with a named warning that points to this ADR.
- Operators see the exclusions in `-check-config` output before cutover and at
  startup.
- The contract's C8 (`DROP-CFG-01`/`DROP-CFG-02`) accept/reject relation is
  unchanged, so the Lean configuration model is unchanged. Under BRO-14's
  implementation-refinement bar, adding warnings does not create a new pure
  clause obligation; if a future contract signal asserts warning text, that
  signal must be added with its own model and refinement proof.
- `[whisper] aggregation-file` rollups are implemented by BRO-30
  (`DROP-STO-03`) and are not an exclusion; `[dump]` remains tracked by BRO-35;
  `[carbonserver]` serving remains delegated to BRO-4.
