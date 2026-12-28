# ADR-003: Multi-Rail Adapters, XRPL Escrow, EVM HTLC & Reorg Finality

- **Status**: Accepted (`v0.3.0`)
- **Date**: 2026-12-28
- **Deciders**: Shawn Wang

## Context

Institutional settlement increasingly bridges heterogeneous finality models:
- **Fiat RTGS** (`CNH-RMB-CLEARING`, `CAD-LYNX`, `USD-FEDWIRE`): Immediate clearing-center finality during operating hours, recallable earmarks before commitment, hard daily cut-offs.
- **Tokenized Treasury Custody** (`USTB`): 24/7 pledge/title-transfer DvP custody carrying CUSIP metadata.
- **XRPL Crypto-Condition Escrow** (`RLUSD`): Fast deterministic ledger finality with native `PREIMAGE-SHA-256` conditions and strict `CancelAfter` refund locks.
- **EVM HTLC** (`USDC`): Probabilistic finality requiring confirmation depth (`6` blocks default) and explicit protection against chain reorganizations.

## Decision

1. **Uniform `RailAdapter` Interface (`internal/rails`)**:
   - Standardize `Lock`, `Release`, `Refund`, `QueryTx`, `QueryLock`, `Balance`, `TotalEscrowed`, `TotalSupply`, and `Participants` across all four rails.
   - Make every mutation idempotent by `ClientOpID` so ambiguous RPC failures (`DropAfterExec`) never double-lock or double-release.
2. **Snapshot-Backed EVM Chain-Reorg Simulation (`internal/rails/evm_htlc.go`)**:
   - Store a full deep-copied state snapshot (`balances`, `contracts`, `txs`, `opReceipts`) at every canonical block.
   - `SimulateReorg(depth)` cleanly rolls back state, marks evicted transactions `TxOrphaned`, and mines replacement fork blocks—preserving exact supply conservation.
3. **Dual Strategy for Ambiguity vs. Reorg**:
   - **Ambiguous RPC Write (timeout/disconnect)**: Retry with the **same** `ClientOpID` to discover any already-committed receipt.
   - **Chain Reorg (`TxOrphaned`)**: Rotate to a fresh retry suffix (`:r<n>`) so the lock/release executes cleanly onto the new canonical fork.
4. **Pre-Reveal Finality Re-Check & Race-Safe Compensation**:
   - Inside `BOTH_LEGS_LOCKED`, re-query finality (`TxFinalized`) and `SafeToReveal` margins for **both** legs before writing the write-ahead reveal intent to WAL.
   - Inside `COMPENSATING_*`, always query `LegB` first; if a race condition settled `LegB`, pivot immediately to **Forward Recovery** (`LEG_B_SETTLED` → `COMPLETING_LEG_A`).
5. **64-Shard Concurrency & Strict Lock Hierarchy**:
   - Hash `saga_id` across 64 FNV-1a shards (`shard.mu` → `wal.mu` → `idem.mu` → `rail.mu`). Never invert locks; rails never call back into the orchestrator.

## Consequences

- **Positive**: Uniform orchestration across legacy RTGS, DvP custody, XRPL, and EVM with full parallelism across independent sagas and race-free safety under `-race`.
- **Trade-off**: Holding `shard.mu` during a saga's rail I/O serializes steps for that single saga (preventing conflicting concurrent transitions) while allowing 64 independent sagas to execute simultaneously.
