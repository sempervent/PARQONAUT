# Changelog

All notable changes to PARQONAUT are documented here.

Note: `v0.10.0`, `v0.11.0`, and `v0.12.0` were merged milestones on `main` following the `v0.9.2` GitHub Release tag. `v1.0.0-rc.1` is an unpublished release candidate: GitHub has no `v1.0.0-rc.1` tag or GitHub Release. The latest published GitHub Release remains `v0.9.2`.

## [1.0.0-rc.1] - 2026-11-19

First Release Candidate for PARQONAUT v1.0.0.

### Added

- **4-platform release validation, CycloneDX 1.6 SBOM & provenance** (`.github/workflows/release.yml`, `scripts/release/build-and-validate-sbom.py`, `scripts/release/verify-artifact.sh`): updated matrix runners (`ubuntu-24.04`, `ubuntu-24.04-arm`, `macos-15`, `macos-15-intel`), separated `workflow_dispatch` validation from tag-push draft release publication, enforced workspace/binary/archive/SBOM identity consistency, and added 12-step archive smoke tests including live `prqnt serve` + `/ui/`.
- **CI security enforcement & extended fuzzing** (`.github/workflows/ci.yml`, `.github/workflows/fuzz-extended.yml`, `scripts/fuzz/run-extended.sh`): added pinned `security-audit` CI job (`cargo audit` with 0 ignored vulnerabilities; `cargo deny check` retains the documented chrono `RUSTSEC-2026-0543` unmaintained ignore) and reproducible Linux `x86_64` nightly `cargo-fuzz` workflow (`18,076,045` executions over `1,574 s` across all 9 targets + `8,936,647`-exec baseline, `0` crashes; `docs/history/v1.0.0-rc.1/fuzz-results.md`).
- **PostgreSQL Docker Compose overlay & special-character credentials** (`compose.postgres.yaml`, `compose.yaml`, `crates/parqonaut-store/src/postgres_store.rs`, `scripts/postgres-compose-test.sh`): explicit `postgres` profile wiring with discrete `PARQONAUT_PG_*` options via `PgConnectOptions` (safe for `@ : / # ? %` passwords, fail-closed without SQLite fallback), separate `parqonaut_out` read-write volume, and automated Compose integration verification.
- **Qualification & contract-freeze records** (`docs/history/v1.0.0-rc.1/`): complete qualification plan, security results, fuzz results, release matrix, deployment validation, contract freeze, performance regression envelopes, 12-scenario failure-recovery matrix, acceptance record, and release notes.

### Fixed

- **SQLite `SQLITE_BUSY` snapshot-upgrade flakiness** (`crates/parqonaut-store/src/{sqlite_store,job_events_store,auth_store}.rs`): switched `SqliteScanStore` write transactions to `BEGIN IMMEDIATE` so concurrent event writes and cancellations wait on `busy_timeout` instead of failing mid-transaction upgrades.
- **Non-existent repair output path in `StoragePolicy`** (`crates/parqonaut-app/src/policy.rs`): canonicalizes the deepest existing ancestor for non-existent repair output directories while still rejecting `..` traversal segments.
- **`prqnt serve` environment configuration & container parity** (`crates/parqonaut-cli/src/serve.rs`, `Dockerfile`, `.dockerignore`): wired `PARQONAUT_DATABASE_URL`, `PARQONAUT_ALLOWED_LOCAL_ROOTS`, `PARQONAUT_ALLOWED_S3_BUCKETS`, and `PARQONAUT_ALLOWED_S3_PREFIXES`; updated `Dockerfile` builder to `rust:1.99-slim-bookworm` and tightened `.dockerignore`.
- **Criterion `repair_and_store` output directory** (`benches/stream-throughput/throughput.rs`): passes a non-existent child path inside `TempDir` so all 9 Criterion benchmarks execute cleanly.
- **Readiness `503` on store outage, `batch verify` `file://` URI, and `prqnt verify` `s3://` parity** (`crates/parqonaut-service`, `crates/parqonaut-orchestrator/src/verify.rs`, `crates/parqonaut-app/src/repair.rs`, `crates/parqonaut-cli`): `/api/v1/health/ready` now returns `503 service_unavailable` during DB outages with automatic recovery to `200`; `batch verify` parses `file://` and `s3://` URIs cleanly; `prqnt verify` validates `after` via `StoragePolicy` and supports `s3://` targets.
- **SQLite `RUSTSEC-2026-0459` & `url` `RUSTSEC-2026-0592` remediation + Syft SHA-256 pinning** (`Cargo.lock`, `deny.toml`, `.github/workflows/release.yml`): upgraded `libsqlite3-sys` to `0.40.0` (SQLite `3.54.1`) and `url` to `2.5.9`, removed advisory ignores, and verified `syft` `v1.57.2` via SHA-256 checksums instead of `curl | sh`.
- **2027-01-01 security upgrades** (`Cargo.toml`, `Cargo.lock`, `deny.toml`): upgraded `serde_json` to `1.0.157` (`RUSTSEC-2026-0649`, `RUSTSEC-2026-0650`, `RUSTSEC-2026-0659`) and Apache Arrow / Parquet to `60.3.0` (`RUSTSEC-2026-0595`); regenerated repair fixtures and canonical plan goldens; removed the stale `RUSTSEC-2024-0449` deny ignore. No advisory ignores were added for those IDs.

## [0.12.0] - 2026-11-19

Reliability, Distribution, and 1.0 Readiness milestone.

### Added

- **Historical database migration & backup/restore tests** (`crates/parqonaut-store/tests/migration_upgrade.rs`): automated forward-upgrade verification from v0.8 (`scan_jobs`), v0.9/v0.10 (`application_jobs`), and v0.11 schemas, SQLite WAL `VACUUM INTO` online backups, interrupted-migration recovery, and clean-instance restore
- **Performance & bounded-memory suite** (`crates/parqonaut-bench`, `benches/stream-throughput/throughput.rs`): Criterion benchmarks and release RSS profiler across scan, streaming CSV->Parquet, rewrite, fused transform, repair, batch scheduling, and SQLite event load
- **Property testing, fuzzing, and fault injection**: `proptest` suites (`parqonaut-types`, `parqonaut-client`, `parqonaut-repair`), 9 libFuzzer targets + seed corpora (`fuzz/`) with CI smoke execution (`fuzz_smoke`), and fault-injection suites (`chaos_backend`, `fault_injection`)
- **Supply-chain & reproducible distribution**: committed `Cargo.lock` with `--locked` CI enforcement, `deny.toml`, `.github/dependabot.yml`, least-privilege workflow `permissions`, `.github/workflows/release.yml` (Linux x86_64/aarch64 + macOS arm64/x86_64 archives, SHA-256 checksums, SBOM, provenance attestations, clean-env smoke tests), `Dockerfile`, `compose.yaml` (with optional `postgres` profile), and `docs/operations.md`
- **Public contract regression suite** (`crates/parqonaut-cli/tests/cli_contracts.rs`) and complete OpenAPI coverage including `/api/v1/health/live` and `/api/v1/health/ready`

### Fixed

- **Incremental UTF-8 SSE framing** (`crates/parqonaut-client/src/sse.rs`, `crates/parqonaut-service/src/ui/sse.js`): byte-oriented framing resilient to multibyte UTF-8 splits at arbitrary chunk boundaries, strict line/frame bounds (`512 KiB` / `2 MiB`), and mid-frame EOF error detection
- **Atomic job state + lifecycle event transitions** (`parqonaut-store`, `parqonaut-service`): single-transaction enqueue/claim/cancel/success/failure + event recording, unified flusher with `biased` critical-priority draining, canonical JSON idempotency hashing, bounded expired-key pruning, and SSE terminal catch-up pass
- **Graceful server shutdown** (`crates/parqonaut-service/src/server.rs`, `worker.rs`): signals background workers to stop claiming new jobs, drains in-flight workers, and flushes queued events on `SIGINT`/`SIGTERM`
- **Arrow IPC bounds validation** (`crates/parqonaut-plugin-host/src/batch_ipc.rs`): validates IPC stream metadata and body lengths before `arrow_ipc::reader::StreamReader` to prevent `capacity overflow` panics on negative/oversized lengths discovered by fuzzing
- **Event & HTTP error secret redaction** (`parqonaut-types`, `parqonaut-service`): strict `max_bytes` enforcement and Bearer/`token=`/`password=`/`secret=` redaction in `sanitize_event_message`, plus sanitization of internal `Store`/`Internal` errors in HTTP responses
- **Directory merge & manifest/payload version checks**: `prqnt merge` recursively resolves `.parquet` files inside directories; `ExecutionManifest::read_json` and `decode_durable_payload` reject unsupported schema versions

## [0.11.0] - 2026-11-18

Operator Console and Interactive Operations: shared operational events, `prqnt tui`, bundled `/ui/` web dashboard, and idempotent operator workflows.

### Added

- **Durable job-event journal** (`application_job_events`, SQLite + Postgres migrations) with per-job monotonic sequence cursors, bounded recording channel (`PARQONAUT_EVENT_CHANNEL_CAPACITY`), coalescing under backpressure, and configurable retention (`PARQONAUT_MAX_EVENTS_PER_JOB`) preserving lifecycle/terminal events
- **Progress instrumentation** across scan, repair (`RepairExecutor::execute_with_progress`), batch (`BatchExecutor::run_with_progress`), and worker recovery/cancellation without fabricated percentages
- **HTTP event & console endpoints:** `GET /api/v1/jobs/{job_id}/events`, `GET /api/v1/jobs/{job_id}/events/stream` (SSE with `Last-Event-ID` resume and non-compressed streaming), `GET /api/v1/jobs/{job_id}/batch`, `GET /api/v1/overview`, `GET /api/v1/runs`, and `kind` filtering on `GET /api/v1/jobs`
- **`Idempotency-Key` safety** (`idempotency_keys` table, `409 Conflict` on payload mismatch) on scan, repair, batch repair, and batch resume submissions
- **`parqonaut-client`**: shared typed HTTP/SSE client and transport-neutral console/repair-review state model
- **`prqnt tui`** (`parqonaut-tui`): interactive Ratatui/Crossterm terminal console with Overview, Jobs, Findings, Repair Review, Batches, and Activity views, RBAC-gated mutations, and panic-safe RAII terminal restoration
- **Bundled `/ui/` web dashboard** in `parqonaut-service`: strict CSP (`script-src 'self'`), in-memory bearer auth only, XSS-safe DOM rendering, authenticated `fetch` SSE with polling fallback, light/dark themes, and explicit repair confirmation modal
- **Headless browser & E2E verification:** `just console-demo`, `just tui-demo`, `just ui-test`, `scripts/ui-browser-smoke.mjs`, `operator_console_e2e`, and `s3_operator_e2e`

## [0.10.0] - 2026-11-17

Plugin execution bridge, `parqonaut-*` namespace migration, and server/S3 execution hardening ([PR #12](https://github.com/sempervent/PARQONAUT/pull/12), merge commit `1631a3c`).

### Added

- Versioned plugin protocol v1 (`parqonaut-plugin-protocol`) and Python SDK (`python/parqonaut_plugins`)
- Subprocess plugin host (`parqonaut-plugin-host`) for scan analyzers and schema-preserving Arrow IPC batch transforms
- CLI plugin management (`prqnt plugin list|inspect|validate`, `prqnt scan --plugin`, `prqnt transform --spec` plugin steps)
- Opt-in server plugin policy, catalog API (`/api/v1/plugins`), digest-pinned durable scan jobs, and recovery revalidation
- Four-leg Local/S3 batch plugin topology matrix and S3 multipart cancellation/abort guarantees
- Complete active `parqonaut-*` crate namespace migration and `just naming-check`

### Fixed

- PATH-aware `PARQONAUT_PLUGIN_PYTHON` resolution, bounded stderr draining without EOF spin, RAII child/worker cleanup, and abort-before-commit guarantees on local and S3 batch failures
- See [v0.10.0 release notes](https://github.com/sempervent/PARQONAUT/blob/main/docs/history/v0.10.0/release-notes.md) and [acceptance record](https://github.com/sempervent/PARQONAUT/blob/main/docs/history/v0.10.0/acceptance.md)

## [0.9.2] - 2026-09-21

S3 multipart correctness at the default 5 MiB part boundary.

### Fixed

- **`MultipartAsyncWrite`**: do not re-buffer bytes when `poll_write` returns `Poll::Pending` during part flush; split full parts at the configured threshold and verify byte accounting on shutdown.

[0.9.2]: https://github.com/sempervent/PARQONAUT/releases/tag/v0.9.2

## [0.9.1] - 2026-09-20

Remote pipeline completeness: bounded streaming S3 publication and full local/S3 routing for convert, transform, and fused specs.

### Added

- Authoritative **6×4** remote pipeline matrix tests (`remote_pipeline_matrix`) on RustFS
- S3 publication regression tests (roundtrip, visibility, failure/retry, conditional create conflict)
- **`just pipeline-s3-demo`** — CSV drift → S3 convert → fused rewrite/partition with zero intermediate objects

### Fixed

- S3 multipart finalize on stream shutdown (committed objects visible after `finish`)
- **`prqnt convert`** remote Parquet sinks stream via `write_parquet_batch_stream` (no full-object buffer)

### Changed

- **`s3-integration`** CI job runs storage roundtrip, remote convert, and transform matrix tests

[0.9.1]: https://github.com/sempervent/PARQONAUT/releases/tag/v0.9.1

## [0.8.1] - 2026-09-20

Patch release correcting transform demo recipes; no intended runtime behavior change from v0.8.0.

### Fixed

- `just transform-demo` aligned with `prqnt` flags (`--output`, `--by`, Parquet glob for merge)
- S3 batch verify sees Parquet under committed publication prefixes; `s3-resume` demo uses non-overlapping sources

[0.8.1]: https://github.com/sempervent/PARQONAUT/releases/tag/v0.8.1

## [0.8.0] - 2026-09-20

Transform and streaming workflow release.

### Added

- `prqnt partition`, `prqnt merge`, `prqnt split`, and `prqnt transform --spec` (YAML pipelines)
- Typed spec compilation (`Spec` → `ExecutablePlan` → execution → `TransformReport`)
- Schema discovery, unification, and batch alignment in `prqnt convert` with conflict policies
- Resumable streaming conversion with checkpoint identity, stale detection, and staged output
- `parqonaut-workflow` progress and plan contracts; progress observer implementations
- Transform/stream fixtures, demos (`just transform-demo`, `stream-demo`, `stream-resume-demo`)
- Public docs: [transform](https://github.com/sempervent/PARQONAUT/blob/main/docs/transform.md), [streaming](https://github.com/sempervent/PARQONAUT/blob/main/docs/streaming.md), [roadmap](https://github.com/sempervent/PARQONAUT/blob/main/docs/roadmap.md)

### Changed

- Workspace version **0.8.0**; golden repair plans regenerated for version field

### Note

Apache Arrow / Parquet stack convergence remains planned for **v0.9.0** (see `docs/development/columnar-convergence-plan.md`).

[0.8.0]: https://github.com/sempervent/PARQONAUT/releases/tag/v0.8.0

## [0.7.1] - 2026-09-19

Documentation and delivery infrastructure release. No intended runtime behavior changes.

### Added

- GitHub Pages documentation site (mdBook)
- Documentation CI workflow and `just docs-build` / `just docs-check`
- Generated CLI reference (`cargo xtask docs cli`)
- OpenAPI and Rustdoc publishing as part of the site build
- Internal Markdown link checker

### Changed

- Reorganized public documentation navigation (`docs/SUMMARY.md`)
- README links to the canonical documentation site
- Release notes are committed before tagging (v0.7.1 discipline)

[0.7.1]: https://github.com/sempervent/PARQONAUT/releases/tag/v0.7.1

## [0.7.0] - 2026-09-19

Unified application server: CLI and HTTP share `parqonaut-app`; durable jobs for scan, repair, and batch orchestration.

### ADDED

- **`prqnt serve`** — PARQONAUT HTTP API at `/api/v1` (OpenAPI, metrics, health live/ready).
- **`parqonaut-app`** — transport-neutral scan, repair, and batch use cases.
- Durable **`application_jobs`** model (scan, repair, batch_repair, batch_resume) with lease/recovery and cancellation.
- Server storage policy (allowed local roots, S3 buckets/prefixes); `PRQNT_BOOTSTRAP_ADMIN_TOKEN`.
- API integration scripts (`scripts/api-test/`), `just api-test`, `api-demo`, `api-restart-demo`.
- CI jobs **`api-integration`** and **`postgres-integration`**.

### CHANGED

- CLI repair/batch commands delegate to **`parqonaut-app`** (scan already did).
- OpenAPI title **PARQONAUT API**; metrics namespace **`parqonaut_`**; new bearer tokens use **`prqnt_`** prefix.
- SQLite **`scan_jobs`** migrated to **`application_jobs`** (data preserved).

### SECURITY

- Default bind **127.0.0.1**; location policy enforced before storage I/O.

### DEFERRED

- Idempotency-Key, distributed workers, SDKs, web UI/TUI, TLS termination, plugin execution.

[0.7.0]: https://github.com/sempervent/PARQONAUT/releases/tag/v0.7.0

## [0.6.0] - 2026-09-19

Interface normalization: one public executable (`prqnt`), capability-oriented repository layout, and removal of legacy product entrypoints.

### BREAKING

- The `parqonaut` executable is renamed to **`prqnt`**. Update scripts, CI, and documentation accordingly. There is no compatibility alias.

### REMOVED

- `paraclete-http` legacy HTTP binary (service crate remains library-only; `prqnt serve` deferred).
- Product-scoped fixture generator binaries (`generate-phase2-fixtures`, `generate-phase3-fixtures`, `generate-phase4-fixtures`, `generate-phase5-fogbank-fixtures`, `generate-golden-plans`).

### CHANGED

- Developer automation consolidated under **`cargo xtask`** (fixtures, golden plans).
- Active tests, fixtures, scripts, Just targets, and CI jobs use capability names (`scan`, `repair`, `schema`, `orchestration`, `object-storage`, `s3-integration`) instead of numbered implementation phases.
- `paraclete-core` scan modules renamed: `scan_rules`, `scan_findings`, `schema_findings`; `evaluate_scan_rules` replaces `evaluate_phase1_rules`.
- CLI help describes PARQONAUT capabilities without predecessor engine branding.

### ADDED

- `scripts/check-active-naming.sh` and `just naming-check` (also wired into `just ci` and GitHub Actions).

[0.6.0]: https://github.com/sempervent/parqonaut/releases/tag/v0.6.0

## [0.4.1] - 2026-09-18

Release metadata correction only — no functional changes from v0.4.0.

### Fixed

- Workspace crate version aligned with the published `v0.4.0` release tag (`0.3.0` → `0.4.1`)
- `CHANGELOG.md` updated with missing release notes for v0.2.0–v0.4.0
- `README.md` updated to describe current Phase 4 capabilities and batch workflow

[0.4.1]: https://github.com/sempervent/parqonaut/releases/tag/v0.4.1

## [0.4.0] - 2026-09-18

Multi-dataset batch orchestration with bounded concurrency, durable journal, resume, and verification.

### Added

- `parqonaut-orchestrator` crate — batch plan contracts, scheduler, SQLite run journal, locking, resume
- `prqnt batch check|plan|repair|status|resume|verify` CLI commands with JSON output
- SHIPWRECK Phase 4 fixture fleet and integration tests
- Plan-bound authorization, output path mapping, and overlap detection for batch runs
- Cooperative SIGINT cancellation and idempotent resume semantics
- ADRs 0011–0014 and Phase 4 documentation
- `data/dummy.parquet` sample dataset for scan/inspect tests

[0.4.0]: https://github.com/sempervent/parqonaut/releases/tag/v0.4.0

## [0.3.0] - 2026-09-18

Policy-governed schema reconciliation and explicit authorization for review-required repairs.

### Added

- Deterministic schema compatibility model and lossless schema widening
- Explicit `--authorize` for ReviewRequired repair operations
- `prqnt doctor --policy`, `prqnt check`, `prqnt plan diff`
- Durable repair plan contract v1, execution manifests, staged publication
- FRANKENLAKE v2 laboratory fixtures and Phase 3 demo
- ADRs 0007–0010 and Phase 3 documentation

[0.3.0]: https://github.com/sempervent/parqonaut/releases/tag/v0.3.0

## [0.2.0] - 2026-09-18

Evidence-driven diagnose, plan, repair, and verify for single datasets.

### Added

- `parqonaut-repair` crate — scan → diagnose → plan → repair → verify pipeline
- Dataset fingerprints and stale-plan rejection
- Repair safety classification (Safe, ReviewRequired, Blocked)
- `prqnt doctor`, `prqnt plan`, `prqnt repair`, `prqnt verify`
- FRANKENLAKE Phase 2 fixtures and golden repair plans
- ADRs 0004–0006 and Phase 2 documentation

[0.2.0]: https://github.com/sempervent/parqonaut/releases/tag/v0.2.0

## [0.1.0] - 2026-09-18

Initial unified release consolidating Paraclete, parqknife, and streaming-parquet (maw).

### Added

- Cargo workspace with Paraclete-derived scan chassis (`paraclete-*` crates)
- `parqonaut-transform` — parqknife-derived inspect/rewrite/filter pipeline (Apache Arrow 54)
- `parqonaut-stream` — maw-derived streaming CSV/Parquet conversion (arrow2)
- Unified `prqnt` CLI with `scan`, `inspect`, `rewrite`, and `convert` commands
- End-to-end demo: CSV → Parquet → scan → rewrite → rescan (`just demo`)
- Integration tests covering all three engine families
- Fixtures, Python plugin contracts, and migration documentation
- GitHub Actions CI (fmt, clippy, test)
- Provenance and architecture ADRs

[0.1.0]: https://github.com/sempervent/parqonaut/releases/tag/v0.1.0
