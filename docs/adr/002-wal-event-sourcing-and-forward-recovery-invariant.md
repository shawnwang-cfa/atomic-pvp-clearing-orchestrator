# ADR-002: Crash-Safe WAL, Event Sourcing & Forward-Recovery Invariant

- **Status**: Accepted (`v0.2.0`)
- **Date**: 2026-12-28
- **Deciders**: Shawn Wang

## Context

A distributed clearing coordinator bridging external ledgers cannot rely on RAM-only state. A `SIGKILL`, host OOM, or power loss occurring after revealing a secret preimage on Leg B—but before recording completion of Leg A—would cause naive coordinators to restart and attempt compensating Leg A, resulting in catastrophic **Herstatt split-settlement** (counterparty owns both legs).

## Decision

1. **CRC32 Append-Only WAL with Torn-Tail Recovery (`internal/wal`)**:
   - Frame every state mutation as a newline-delimited JSON record carrying a monotonic `LSN`, UTC timestamp, event type, `saga_id`, payload, and `CRC32-IEEE` checksum.
   - Flush with `fsync` on write in production mode.
   - On startup `Replay()`, automatically detect and truncate an incomplete/corrupted *final* tail record (simulating crash mid-`write()`), while returning `ErrWALCorrupted` on any non-tail corruption.
   - Persist optional checkpoint snapshots atomically via temp-file + `fsync` + `os.Rename`.
2. **WAL-Hydrated Idempotency & Callback Deduplication (`internal/idempotency`)**:
   - Persist both `Idempotency-Key` request hashes (`409 Conflict` on payload mismatch, `200 OK` replay on exact match) and processed rail webhook keys so retries arriving after a restart never double-lock or double-release.
3. **Post-Reveal Forward-Recovery Invariant (`internal/saga`)**:
   - Write `REVEALING_LEG_B` durably to the WAL **before** invoking `RailB.Release` (write-ahead reveal intent).
   - Hard-code in `Transition()` that once a saga enters `REVEALING_LEG_B`, `LEG_B_SETTLED`, or `COMPLETING_LEG_A`, any transition toward compensation/refund returns `ErrForwardRecoveryViolation`.
   - Single narrow exception: `REVEALING_LEG_B -> COMPENSATING_LEG_A` is permitted iff `LegB.State == REFUNDED && !LegB.PreimageRevealed` (cryptographically proving the secret never leaked).

## Consequences

- **Positive**: Deterministic crash recovery across every single intermediate state with zero risk of post-reveal split settlement.
- **Trade-off**: Synchronous `fsync` per transition adds disk commit latency; benchmarks in `v1.0.0` quantify both in-memory WAL and durable `fsync` WAL throughput explicitly.
