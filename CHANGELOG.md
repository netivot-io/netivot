# Changelog

All notable changes to **Netivot** will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [1.1.0] - 2026-12-28

### Added
- Flyway migrations `V8`–`V18`: transactional outbox lease fencing & exponential backoff (`next_retry_at`), multi-tenant registry (`tenants`), deterministic Feature Flags 2.0 & Canary Rollouts (`baseline_version`), monthly-partitioned `audit_log`, `task_queue`, `workflow_signals`, `human_tasks`, and `pg_trgm`/BRIN/keyset indexes.
- Air-gap safe CNCF Admin Console (`/admin`) with bundled local Tailwind CSS & Mermaid.js, RBAC/Tenant-lock via `/v1/auth/me`, Command Palette (`Ctrl+K`), Time-Travel Reset, Signal Inspector, Worker Task Simulator, and Observability Explorer.
- Optional gRPC server (`GRPC_PORT`), OpenFeature provider (`NetivotOpenFeatureProvider`), OPA fail-closed policy enforcement (`OpaPolicyEvaluator`), KEDA/SPIFFE Helm support, and offline fallback for `/docs` & `/asyncapi`.
- Structurizr C4 architecture model (`docs/architecture/workspace.dsl`), k6 benchmark harness (`benchmarks/k6-saga-load.js`), Docusaurus documentation (`website/`), and polyglot SDK repositories under `netivot-io`.
- Hardened CI/Release pipeline (Trivy CVE scan, SPDX SBOM attestation, Cosign signing, Helm OCI push) and SRE PromQL alerts.

## [1.0.0] - 2026-12-17

### Added
- Declarative YAML Saga Execution Coordinator (`task`, `async_wait`, `parallel`, `end`) with CEL (`dev.cel:cel`) transition evaluation and LIFO compensation.
- PostgreSQL 16 persistence with Flyway migrations (`V1`–`V7`), `FOR UPDATE SKIP LOCKED` workers (`TimeoutSchedulerWorker`, `ReaperWorker`, `OutboxPublisherWorker`, `RetentionWorker`), and CAS optimistic locking.
- Transactional Outbox with CloudEvents 1.0 webhook delivery.
- Logical multi-tenancy (`tenant_id`), LGPD field masking + AES-256-GCM encryption (`SensitiveDataProtector`), and JWT HS256 RBAC (`SEC_VIEWER`, `SEC_EXECUTOR`, `SEC_ADMIN`).
- OpenAPI 3.1 (`/docs`), embedded Admin Console (`/admin`), offline `WorkflowCli`, Kotlin Client SDK (`NetivotClient`), Helm Chart, and Grafana/Prometheus observability pack.
