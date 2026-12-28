# ADR-004: Chaos Fault Injection & Zero-Stuck-Funds Verification Strategy

- **Status**: Accepted (`v0.4.0`)
- **Date**: 2026-12-28
- **Deciders**: Shawn Wang

## Context

Unit tests covering happy paths do not prove safety against real-world clearing anomalies: dropped TCP acknowledgments *after* ledger execution, shallow/deep blockchain reorganizations, unresponsive counterparties holding unsigned legs, concurrent webhook storms, and `SIGKILL` crashes leaving truncated WAL tails.

## Decision

Wrap every rail adapter inside `chaos.FaultInjectingRail` and run an automated **9-scenario verification harness** (`internal/chaos`, `cmd/chaos-runner`) on every CI run:

1. `RPC_DISCONNECT_BEFORE_EXEC` — repeated outages during Lock/Release.
2. `AMBIGUOUS_RPC_WRITE_AFTER_EXEC` — dropped responses *after* XRPL/EVM commit.
3. `EVM_SHALLOW_REORG_LOCK_EVICTION` — 3-block reorg evicting unfinalized Leg B lock.
4. `EVM_DEEP_REORG_POST_REVEAL_FORWARD` — reorg evicting Leg B `withdraw` post-reveal.
5. `UNILATERAL_COUNTERPARTY_TIMEOUT` — unsigned Leg B forcing XRPL `EscrowCancel` refund.
6. `DUPLICATE_OUT_OF_ORDER_CALLBACK_STORM` — 32 goroutines firing duplicate/stale/invalid-HMAC callbacks.
7. `MID_FLIGHT_CRASH_AND_TORN_WAL_RECOVERY` — 5 sagas killed at distinct states + corrupted partial WAL tail.
8. `CORRIDOR_CUTOFF_AND_POST_REVEAL_OUTAGE` — OSFI/PBoC pre-cutoff rejection + 3x post-reveal XRPL outage.
9. `MONTE_CARLO_CONCURRENT_CHAOS_200_SAGAS` — deterministic seeded (`20261228`) concurrent stress campaign across all 4 rails.

Every scenario asserts three non-negotiable invariants: **Zero Stuck Funds (`TotalEscrowed == 0`)**, **Zero Herstatt Split-Settlements**, and **Exact Supply Conservation across all 6 assets**.

## Consequences

- **Positive**: Reproducible, authentic scorecard generated directly into [`CHAOS_REPORT.md`](../../CHAOS_REPORT.md) and gated in GitHub Actions CI.
- **Trade-off**: Simulated clock advances bypass multi-hour real-time waits; live testnet chaos requires extending `FaultInjectingRail` around real XRPL/EVM RPC endpoints.
