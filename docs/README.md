# Diagnose and repair Parquet datasets

**PARQONAUT** — Parquet Analysis, Rewriting, Quality, Orchestration, Navigation, Auditing, Unification & Transformation

PARQONAUT helps teams **scan**, **diagnose**, **plan**, and **repair** Parquet on local disk or S3-compatible storage — without writing in place by default.

The CLI is **`prqnt`**. Optional **`prqnt serve`** exposes the same workflows over **`/api/v1`**.

See [Documentation edition](./doc-edition.md) for the Cargo/git version this book was built from (compare to your installed binary with `prqnt --version`).

## Safe forensic scan (read-only)

```bash
prqnt scan ./fixtures/orchestration/shipwreck/01-healthy/data.parquet
```

You get a forensic inventory and findings JSON on stdout / configured output — **no files modified**.

## Plan and repair on a disposable copy

```bash
prqnt doctor ./fixtures/orchestration/shipwreck/02-safe-repairs \
  --output /tmp/parqonaut-repair-out
```

`doctor` chains **scan → diagnose → plan**; with explicit authorization flags it can execute against a **separate output directory**. Review-required operations stay behind `--authorize <operation_id>` (see [Diagnosis and repair](./repair.md)).

## What you can do today

| Area | Examples |
|------|----------|
| **Scan** | Forensic inventory, findings, dataset identity |
| **Repair** | Evidence-bound plans, safe vs review-required operations, staged output |
| **Schema** | Reconciliation policies, explicit authorization for risky changes |
| **Batch** | Multi-dataset plans, bounded concurrency, resume, verification |
| **Object storage** | `s3://` scan and repair with `S3StorageBackend` (test credentials only in docs) |
| **Server** | Durable async jobs (scan, repair, batch), RBAC, OpenAPI |

## Install

```bash
git clone https://github.com/sempervent/PARQONAUT
cd PARQONAUT
cargo build --release --locked -p parqonaut-cli --bin prqnt
```

See [Installation](./installation.md) for source builds, `cargo install --git …`, and the published `v0.9.2` GitHub Release. `v1.0.0-rc.1` is an unpublished release candidate.

## Where to go next

- [Diagnosis and repair](./repair.md) — detect → plan → authorize → execute → verify
- [Getting started](./getting-started.md) — first successful scan and repair on fixtures
- [CLI overview](./cli.md) — commands and exit semantics
- [Application server](./server.md) — `prqnt serve`, jobs, and storage policy

## Boundaries and release state

Capability and safety boundaries change by release. Read [Documentation edition](./doc-edition.md) and [Changelog](./changelog.md) for the version this book was built from. The latest published GitHub Release is [v0.9.2](https://github.com/sempervent/PARQONAUT/releases/tag/v0.9.2); `v1.0.0-rc.1` remains an unpublished release candidate. Do not assume hosted Pages matches that Release tag without checking the edition table.
