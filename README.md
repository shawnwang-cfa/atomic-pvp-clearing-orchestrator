# atomic-pvp-clearing-orchestrator

[![CI](https://github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/actions/workflows/ci.yml/badge.svg)](https://github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/actions/workflows/ci.yml)
![Go 1.24](https://img.shields.io/badge/Go-1.24-00ADD8?logo=go&logoColor=white)
![Zero Dependencies](https://img.shields.io/badge/dependencies-zero%20(stdlib)-brightgreen)
![Release](https://img.shields.io/badge/version-v1.0.0-blue)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

An **institutional cross-border PvP & DvP atomic clearing orchestrator** eliminating **Herstatt settlement risk** across regional RTGS corridors (`CNH` **North American RMB Clearing Center — OSFI / PBoC framework**, `CAD` Payments Canada Lynx, `USD` US Fedwire), **tokenized US Treasuries (`USTB`)**, **XRPL `PREIMAGE-SHA-256` Crypto-Condition Escrows (`RLUSD`)**, and **EVM Hashed Timelock Contracts (`USDC`)**.

Built in **Go 1.24 with zero external dependencies** (pure stdlib) across 5 clean, tagged engineering milestones (`v0.1.0` → `v1.0.0`).

---

## Why This Matters (Domain + Distributed Systems Depth)

In cross-border FX and digital-asset clearing, **Herstatt Risk** (principal settlement risk) arises when Leg A settles irrevocably while Leg B fails, stalls past an RTGS timezone cut-off, or suffers a blockchain reorganization. Drawing on clearing-framework architecture for North America's first RMB clearing center (OSFI / PBoC oversight), this engine pairs **banking operational safeguards** with **hardcore distributed-systems guarantees**:

- **Cryptographic Cross-Chain Atomicity**: One CSPRNG 32-byte preimage simultaneously drives an **XRPL `PREIMAGE-SHA-256` DER Crypto-Condition Escrow** (`39`-byte condition / `36`-byte fulfillment) and an **EVM HTLC `bytes32` SHA-256 hashlock**, verified in constant time.
- **Asymmetric Timelock Safety Margin**: Hard-enforces $\text{CancelAfter}_A \ge \text{CancelAfter}_B + 110\text{m}$ (`90m` stagger + `15m` finality + `5m` NTP skew buffer) plus a `5m` pre-reveal safety margin prohibiting secret exposure near expiry.
- **Regional RTGS Cut-Off Guards**: Rejects `CNH-RMB-CLEARING`, `CAD-LYNX`, and `USD-FEDWIRE` trades *before* earmarking funds whenever inside the `30m` pre-cutoff safety buffer or closed hours/weekends.
- **Crash-Safe WAL & Post-Reveal Forward Recovery**: Every mutation hits a CRC32-checksummed WAL with automatic torn-tail truncation (`SIGKILL` mid-`write()`). Once `REVEALING_LEG_B` is durably logged, the FSM **forbids compensating Leg A** (`ErrForwardRecoveryViolation`) and deterministically drives forward to `SETTLED`.
- **Reorg-Safe Finality & Ambiguous-Write Idempotency**: Distinguishes *ambiguous RPC disconnects* (retry same `ClientOpID` — zero double-spend) from *blockchain reorgs* (`TxOrphaned` — rotate retry suffix onto canonical fork).

---

## Architecture

```mermaid
flowchart LR
    Client["Treasury / Bank Desk\n(Idempotency-Key · ISO 20022 UETR)"] --> API["REST API & HMAC Webhooks\n(Prometheus /metrics)"]
    API --> Guard["Corridor Cut-Off & Timelock Guard\n(OSFI/PBoC CNH · Lynx · Fedwire)"]
    Guard --> Saga["64-Shard Distributed Saga FSM\n(CRC32 WAL · Forward Recovery)"]
    Saga --> RailA["Leg A Rail\n(Fiat RTGS / USTB DvP / XRPL Escrow)"]
    Saga --> RailB["Leg B Rail\n(XRPL Escrow / EVM HTLC)"]
    Chaos["Chaos & Fault Injection Suite\n(RPC Drops · Reorgs · Crash/Torn-WAL)"] -. Proves Zero Stuck Funds .-> Saga
```

### Atomic Cross-Chain PvP Sequence & Forward Recovery

```mermaid
sequenceDiagram
    participant O as Orchestrator (WAL FSM)
    participant A as Leg A (XRPL Escrow · T_A)
    participant B as Leg B (EVM HTLC · T_B < T_A - 110m)

    O->>O: Generate 32B preimage S, H=SHA256(S) + Persist SAGA_CREATED
    O->>A: EscrowCreate(Condition(H), CancelAfter=T_A)
    A-->>O: Lock Finalized
    O->>B: newContract(Hashlock=H, Timelock=T_B)
    B-->>O: Lock Confirmed (6/6 Finality)
    O->>O: Re-check finality on A & B + SafeToReveal(now)
    O->>O: WAL fsync REVEALING_LEG_B (Point of No Return)
    O->>B: withdraw(lockB, S)  [Forward Recovery if RPC drops / reorg]
    B-->>O: Leg B SETTLED (S revealed)
    O->>A: EscrowFinish(lockA, Fulfillment(S))  [Compensation FORBIDDEN]
    A-->>O: Leg A SETTLED (0 Stuck Funds, 0 Herstatt Risk)
```

---

## Verified Chaos & Fault Injection Scorecard (`v0.4.0`)

Excerpt from [`CHAOS_REPORT.md`](CHAOS_REPORT.md) (`go run ./cmd/chaos-runner --markdown`, `2026-12-28T04:53:32Z`):

- **Scenarios Passed**: **`9 / 9`** | **Total Sagas**: **`213`** | **Total Stuck Funds**: **`0` (`$0.000000`)** | **Herstatt Violations**: **`0`** | **Conservation Errors**: **`0`** | **Duration**: `399ms`

| Scenario | Status | Sagas | Settled | Refunded | Aborted | Faults Injected | Reorgs | Stuck Funds | Herstatt |
| :--- | :---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `RPC_DISCONNECT_BEFORE_EXEC` | **PASS** | 1 | 1 | 0 | 0 | 6 | 0 | `0` | `0` |
| `AMBIGUOUS_RPC_WRITE_AFTER_EXEC` | **PASS** | 1 | 1 | 0 | 0 | 3 | 0 | `0` | `0` |
| `EVM_SHALLOW_REORG_LOCK_EVICTION` | **PASS** | 1 | 1 | 0 | 0 | 0 | 1 | `0` | `0` |
| `EVM_DEEP_REORG_POST_REVEAL_FORWARD` | **PASS** | 1 | 1 | 0 | 0 | 1 | 1 | `0` | `0` |
| `UNILATERAL_COUNTERPARTY_TIMEOUT` | **PASS** | 1 | 0 | 1 | 0 | 1 | 0 | `0` | `0` |
| `DUPLICATE_OUT_OF_ORDER_CALLBACK_STORM` | **PASS** | 1 | 1 | 0 | 0 | 1 | 0 | `0` | `0` |
| `MID_FLIGHT_CRASH_AND_TORN_WAL_RECOVERY` | **PASS** | 5 | 4 | 1 | 0 | 5 | 0 | `0` | `0` |
| `CORRIDOR_CUTOFF_AND_POST_REVEAL_OUTAGE` | **PASS** | 2 | 1 | 0 | 1 | 3 | 0 | `0` | `0` |
| `MONTE_CARLO_CONCURRENT_CHAOS_200_SAGAS` | **PASS** | 200 | 188 | 12 | 0 | 173 | 2 | `0` | `0` |

## Measured Performance (`v1.0.0`)

Excerpt from [`BENCHMARKS.md`](BENCHMARKS.md) (`go1.24.3 linux/amd64`, `Intel Xeon @ 2.30GHz`, `GOMAXPROCS=4`):

| Benchmark | Latency (`ns/op`) | Approx. Throughput | Memory (`B/op`) | Allocs |
| :--- | ---: | ---: | ---: | ---: |
| `BenchmarkCryptoConditionVerify-4` | **402.6 ns** (`0.40 µs`) | ~2,484,000 checks/sec | 32 B | 1 |
| `BenchmarkWALReplay1000Events-4` | **5,052,549 ns** (`5.05 ms`) | ~198,000 events/sec | 1,079,318 B | 17,759 |
| `BenchmarkAtomicPvPOrchestrationMemoryWAL-4` | **153,094 ns** (`153 µs`) | ~6,532 sagas/sec | 54,786 B | 339 |
| `BenchmarkAtomicPvPOrchestrationFsyncWAL-4` | **123,329,897 ns** (`123.3 ms`) | ~8.1 sagas/sec | 58,808 B | 379 |
| `BenchmarkParallelShardedPvP64Shards-4` | **145,707 ns** (`146 µs`) | ~6,863 sagas/sec | 57,149 B | 340 |

---

## Phased Engineering Roadmap

- [x] **Phase 1 (`v0.1.0`) — Core Domain, Cryptographic Conditions & Cut-Off Guard**: Overflow-safe 128-bit fixed-point math (`internal/fixed`), injected `Clock`/`FakeClock` (`internal/clock`), RFC `PREIMAGE-SHA-256` XRPL DER crypto-conditions + EVM SHA-256 hashlock + HMAC auth (`internal/crypto`), asymmetric timelock validator, OSFI/PBoC `CNH` / `CAD-LYNX` / `USD-FEDWIRE` cut-off guards (`internal/corridor`), canonical domain types (`internal/domain`), CI, and [`ADR-001`](docs/adr/001-herstatt-risk-crypto-conditions-and-timelock-invariants.md).
- [x] **Phase 2 (`v0.2.0`) — Crash-Safe WAL, Event-Sourced FSM & Idempotency Store**: CRC32 append-only WAL with torn-write tail recovery, atomic snapshots (`internal/wal`), durable idempotency & callback deduplication (`internal/idempotency`), forward-recovery invariant enforcement (`internal/saga`), and [`ADR-002`](docs/adr/002-wal-event-sourcing-and-forward-recovery-invariant.md).
- [x] **Phase 3 (`v0.3.0`) — Multi-Rail Adapters & Sharded Saga Orchestrator**: XRPL `EscrowCreate/Finish/Cancel`, EVM `HashedTimelockERC20` with block finality & chain-reorg rollback, Fiat RTGS earmark/settlement/recall, Tokenized Treasury DvP custody (`internal/rails`), 64-shard orchestrator (`internal/orchestrator`), and [`ADR-003`](docs/adr/003-multi-rail-adapters-xrpl-escrow-evm-htlc-and-reorg-finality.md).
- [x] **Phase 4 (`v0.4.0`) — Chaos & Fault Injection Suite**: 8 deterministic extreme fault scenarios + 200-saga concurrent randomized Monte Carlo campaign (`internal/chaos`, `cmd/chaos-runner`) proving **0 Stuck Funds, 0 Herstatt Split-Settlements, 0 Conservation Violations**, [`CHAOS_REPORT.md`](CHAOS_REPORT.md), and [`ADR-004`](docs/adr/004-chaos-fault-injection-and-zero-stuck-funds-proof.md).
- [x] **Phase 5 (`v1.0.0`) — REST API, Prometheus Metrics, Interactive Demo & Benchmarks**: Zero-dep HTTP API & HMAC webhooks (`internal/api`), production server (`cmd/orchestrator`), interactive walkthrough demo (`cmd/demo`), measured [`BENCHMARKS.md`](BENCHMARKS.md), and [`ADR-005`](docs/adr/005-api-observability-and-operational-runbook.md).

## REST API (`v1.0.0`)

| Method | Path | Purpose |
| :--- | :--- | :--- |
| `GET` | `/healthz` | Service health, active rails & latest WAL LSN |
| `GET` | `/metrics` | Prometheus counters & `pvp_active_escrow_locked_micro_units` gauge |
| `POST` | `/v1/settlements` | Submit PvP/DvP saga (`Idempotency-Key` required: `201` / `200` replay / `409` conflict / `422` cut-off or timelock) |
| `GET` | `/v1/settlements` | List sagas (optional `?state=` filter) |
| `GET` | `/v1/settlements/{id}` | Full saga snapshot, condition/hashlock & immutable transition history |
| `POST` | `/v1/settlements/{id}/reconcile` | Trigger deterministic reconciliation step |
| `POST` | `/v1/callbacks/{rail}` | HMAC-SHA256 authenticated rail webhook (`X-Webhook-Signature`, `401` on tamper) |
| `GET` | `/v1/corridors` | Live RTGS cut-off window status across all 6 corridors |
| `GET` | `/v1/audit/invariants` | Live conservation-of-value & zero-stuck-funds audit |

## Quickstart

```bash
make vet    # Static analysis
make test   # Unit + integration tests with -race and coverage
make chaos  # Full 9-scenario chaos & fault-injection suite
make bench  # Microsecond crypto, WAL replay & 64-shard throughput benchmarks
make demo   # End-to-end PvP, DvP, timeout-refund & torn-WAL recovery walkthrough
make run    # Start HTTP server on :8080 (with durable clearing.wal)
```

## License

MIT — © 2026 Shawn Wang
