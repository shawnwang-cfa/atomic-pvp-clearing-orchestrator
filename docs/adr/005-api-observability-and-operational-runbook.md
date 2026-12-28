# ADR-005: API Contract, Observability & Operational Runbook

- **Status**: Accepted (`v1.0.0`)
- **Date**: 2026-12-28
- **Deciders**: Shawn Wang

## Context

Production clearing desks, liquidity providers, and risk teams require tamper-proof webhook ingestion, strict idempotency semantics, real-time visibility into corridor cut-offs, and Prometheus alerts guaranteeing zero residual escrowed principal at rest.

## Decision

1. **Idempotent REST API (`internal/api`)**:
   - `POST /v1/settlements` mandates `Idempotency-Key` (`201 Created`, `200 OK` replay, `409 Conflict` hash mismatch, `422 Unprocessable Entity` RTGS cut-off or unsafe timelock).
   - `POST /v1/callbacks/{rail}` enforces constant-time `X-Webhook-Signature` HMAC-SHA256 verification (`401 Unauthorized` on tamper) and WAL-backed deduplication.
   - `GET /v1/corridors` and `GET /v1/audit/invariants` expose live RTGS operating windows and mathematical conservation proofs.
2. **Prometheus Alerting Surface (`GET /metrics`)**:
   - Export counters (`pvp_sagas_submitted_total`, `pvp_sagas_settled_total`, `pvp_sagas_refunded_total`, `pvp_sagas_aborted_total`, `pvp_forward_recoveries_total`, `pvp_reorgs_detected_total`, `pvp_duplicate_callbacks_dropped_total`, `pvp_rpc_retries_total`) and gauge `pvp_active_escrow_locked_micro_units{asset}`.
   - **Operational Runbook**:
     - Alert immediately if `pvp_active_escrow_locked_micro_units > 0` persists past `CancelAfter + 5m` -> invoke `POST /v1/settlements/{id}/reconcile`.
     - If `pvp_forward_recoveries_total` spikes -> inspect counterparty rail RPC health; **never** manually issue refunds on `REVEALING_LEG_B`, `LEG_B_SETTLED`, or `COMPLETING_LEG_A`.
3. **Graceful Startup & Shutdown (`cmd/orchestrator`)**:
   - Automatically executes `RecoverFromWAL()` (including torn-tail repair) before accepting HTTP traffic, and handles `SIGINT`/`SIGTERM` cleanly.

## Consequences

- **Positive**: Zero-dependency deployable binary with auditable operational invariants and instant interview demonstration via `make demo`.
- **Trade-off**: Production deployments should front `net/http` with mTLS/OAuth2 and replace local WAL files with replicated Raft/PostgreSQL storage if multi-region active-active HA is required.
