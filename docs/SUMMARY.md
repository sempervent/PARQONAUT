# Summary

[Overview](./README.md)

- [Documentation edition](./doc-edition.md)

# Diagnose and repair Parquet datasets

- [Diagnosis and repair](./repair.md)
- [Scanning](./scan.md)
- [Repair model](./repair-model.md)
- [Repair planning](./repair-planning.md)
- [Repair policy](./repair-policy.md)

# Getting Started

- [Quick start](./getting-started.md)
- [Installation](./installation.md)

# CLI

- [Command overview](./cli.md)
- [Transform workflows](./transform.md)
- [Streaming conversion](./streaming.md)
- [Schema reconciliation](./schema-reconciliation.md)
- [Batch orchestration](./batch-orchestration.md)
- [Batch execution](./batch-execution.md)
- [Object storage](./object-storage.md)

# Plugins

- [Plugins](./plugins.md)
- [Plugin authoring](./plugin-authoring.md)

# Application Server

- [prqnt serve](./server.md)
- [HTTP API](./api.md)
- [Authentication](./authentication.md)
- [Durable jobs](./job-model.md)
- [Storage policy](./server-storage-policy.md)

# Operations

- [Operations runbook](./operations.md)
- [CI / prqnt check](./ci-policy.md)
- [Recovery and resume](./resume-recovery.md)
- [Remote publication](./remote-publication.md)
- [Remote recovery](./remote-recovery.md)

# Architecture

- [Architecture overview](./architecture.md)
- [Shared pipelines](./pipelines.md)
- [Storage architecture](./storage-architecture.md)
- [Repair plan contract](./plan-contract.md)
- [ADR index](./adr/README.md)
  - [ADR-0001: Consolidation strategy](./adr/ADR-0001-consolidation-strategy.md)
  - [ADR-0002: Coexisting Arrow/Parquet stacks](./adr/ADR-0002-coexisting-arrow-stacks.md)
  - [ADR-0003: Unified CLI architecture](./adr/ADR-0003-unified-cli-architecture.md)
  - [ADR-0004: Evidence-driven repair planning](./adr/ADR-0004-evidence-driven-repair-planning.md)
  - [ADR-0005: Repair safety classification](./adr/ADR-0005-repair-safety-classification.md)
  - [ADR-0006: Dataset fingerprint stale-plan rejection](./adr/ADR-0006-dataset-fingerprint-stale-plan-rejection.md)
  - [ADR-0007: Deterministic schema compatibility](./adr/ADR-0007-deterministic-schema-compatibility-model.md)
  - [ADR-0008: Authorization for ReviewRequired repairs](./adr/ADR-0008-explicit-authorization-for-review-required-repairs.md)
  - [ADR-0009: Durable repair plan contract](./adr/ADR-0009-durable-repair-plan-contract.md)
  - [ADR-0010: Staged publication and manifests](./adr/ADR-0010-staged-repair-publication-and-execution-manifests.md)
  - [ADR-0011: Batch orchestration boundary](./adr/ADR-0011-batch-orchestration-boundary.md)
  - [ADR-0012: Journaling and resume semantics](./adr/ADR-0012-journaling-and-resume-semantics.md)
  - [ADR-0013: Concurrency and overlap prevention](./adr/ADR-0013-concurrency-locking-and-overlap-prevention.md)
  - [ADR-0014: Plan-bound batch authorization](./adr/ADR-0014-plan-bound-batch-authorization.md)
  - [ADR-0015: Columnar stack convergence](./adr/ADR-0015-columnar-stack-convergence.md)
- [Provenance](./provenance.md)

# Reference

- [OpenAPI](./openapi.md)
- [CLI reference (generated)](./reference/cli.md)
- [Rust API (rustdoc)](./rust-api.md)
- [Changelog](./changelog.md)
- [Pre-1.0 roadmap](./roadmap.md)
- [Licensing](./licensing.md)

# Contributors

- [Contributing](./contributing.md)
