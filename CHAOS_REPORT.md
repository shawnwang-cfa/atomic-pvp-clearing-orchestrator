# Chaos & Fault Injection Scorecard (`v0.4.0`)

Generated directly from `go run ./cmd/chaos-runner --markdown` on `2026-12-28T04:53:32Z`.

- **Scenarios Passed**: **9 / 9**
- **Total Sagas Executed**: **213**
- **Total Stuck Funds**: **`0` micro-units (`$0.000000`)**
- **Total Herstatt Split-Settlements**: **`0`**
- **Total Conservation Violations**: **`0`**
- **Total Suite Duration**: `399ms`

| Scenario | Category | Status | Sagas | Settled | Refunded | Aborted | Faults Injected | Reorgs | Stuck Funds | Herstatt | Duration |
| :--- | :--- | :---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `RPC_DISCONNECT_BEFORE_EXEC` | Network Outage | **PASS** | 1 | 1 | 0 | 0 | 6 | 0 | `0` | `0` | `2ms` |
| `AMBIGUOUS_RPC_WRITE_AFTER_EXEC` | Ambiguous Commit | **PASS** | 1 | 1 | 0 | 0 | 3 | 0 | `0` | `0` | `1ms` |
| `EVM_SHALLOW_REORG_LOCK_EVICTION` | Chain Reorg | **PASS** | 1 | 1 | 0 | 0 | 0 | 1 | `0` | `0` | `1ms` |
| `EVM_DEEP_REORG_POST_REVEAL_FORWARD` | Chain Reorg | **PASS** | 1 | 1 | 0 | 0 | 1 | 1 | `0` | `0` | `1ms` |
| `UNILATERAL_COUNTERPARTY_TIMEOUT` | Timeout / Liveness | **PASS** | 1 | 0 | 1 | 0 | 1 | 0 | `0` | `0` | `0s` |
| `DUPLICATE_OUT_OF_ORDER_CALLBACK_STORM` | Concurrency / Idempotency | **PASS** | 1 | 1 | 0 | 0 | 1 | 0 | `0` | `0` | `2ms` |
| `MID_FLIGHT_CRASH_AND_TORN_WAL_RECOVERY` | Crash Recovery | **PASS** | 5 | 4 | 1 | 0 | 5 | 0 | `0` | `0` | `15ms` |
| `CORRIDOR_CUTOFF_AND_POST_REVEAL_OUTAGE` | RTGS Cut-Off / Forward Recovery | **PASS** | 2 | 1 | 0 | 1 | 3 | 0 | `0` | `0` | `1ms` |
| `MONTE_CARLO_CONCURRENT_CHAOS_200_SAGAS` | Randomized Stress Campaign | **PASS** | 200 | 188 | 12 | 0 | 173 | 2 | `0` | `0` | `374ms` |

## Scenario Notes

- **`RPC_DISCONNECT_BEFORE_EXEC`**: Injects 2x RPC drops on Lock & Release; verifies automatic idempotent convergence to SETTLED.
- **`AMBIGUOUS_RPC_WRITE_AFTER_EXEC`**: Drops TCP response AFTER XRPL EscrowCreate and EVM HTLC withdraw commit on-ledger; verifies zero double-lock/spend.
- **`EVM_SHALLOW_REORG_LOCK_EVICTION`**: Reorgs 3 EVM blocks while Leg B lock has 2 confirmations (<6 finality), evicts lock tx, detects TxOrphaned, re-locks & settles.
- **`EVM_DEEP_REORG_POST_REVEAL_FORWARD`**: Reorgs EVM withdraw tx AFTER preimage reveal; proves Forward Recovery re-submits withdraw on canonical fork without compensating.
- **`UNILATERAL_COUNTERPARTY_TIMEOUT`**: Initiator locks RLUSD on XRPL Escrow; counterparty stalls unsigned past deadline; EscrowCancel auto-refunds after CancelAfter.
- **`DUPLICATE_OUT_OF_ORDER_CALLBACK_STORM`**: 32 goroutines hammer duplicate, out-of-order, stale, and invalid-HMAC callbacks while saga settles race-free.
- **`MID_FLIGHT_CRASH_AND_TORN_WAL_RECOVERY`**: Kills orchestrator at 5 distinct mid-flight states (incl. post-reveal), appends torn partial WAL tail (SIGKILL), restarts cold & verifies 100% convergence.
- **`CORRIDOR_CUTOFF_AND_POST_REVEAL_OUTAGE`**: Sub-case A rejects CNH trade 15m before OSFI/PBoC cut-off; Sub-case B injects 3x XRPL outage post-EVM-reveal proving no split-settlement.
- **`MONTE_CARLO_CONCURRENT_CHAOS_200_SAGAS`**: Seeded (20261228) 200 concurrent PvP/DvP sagas across all 4 rails with random RPC drops, ambiguous writes, EVM reorgs, unilateral refusals & duplicate callback storms.
