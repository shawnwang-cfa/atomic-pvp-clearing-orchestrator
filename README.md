# atomic-pvp-clearing-orchestrator

[![CI](https://github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/actions/workflows/ci.yml/badge.svg)](https://github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/actions/workflows/ci.yml)
![Go 1.24](https://img.shields.io/badge/Go-1.24-00ADD8?logo=go&logoColor=white)
![Zero Dependencies](https://img.shields.io/badge/dependencies-zero%20(stdlib)-brightgreen)
![Release](https://img.shields.io/badge/version-v0.4.0-blue)

A **cross-border PvP & DvP atomic clearing orchestrator** designed to eliminate **Herstatt settlement risk** across asynchronous regional RTGS corridors (`CNH` North American RMB Clearing Center, `CAD` Lynx, `USD` Fedwire), tokenized US Treasuries (`USTB`), **XRPL PREIMAGE-SHA-256 Crypto-Condition Escrows** (`RLUSD`), and **EVM Hashed Timelock Contracts** (`USDC`).

Built in **Go 1.24 with zero external dependencies**, evolving across 5 versioned milestones (`v0.1.0` → `v1.0.0`).

---

## Architecture

```mermaid
flowchart LR
    Client["Treasury / Bank Desk\n(Idempotency-Key · ISO 20022 UETR)"] --> API["REST API & HMAC Webhooks\n(Prometheus /metrics)"]
    API --> Guard["Corridor Cut-Off & Timelock Guard\n(OSFI/PBoC CNH · Lynx · Fedwire)"]
    Guard --> Saga["64-Shard Distributed Saga FSM\n(WAL Event-Sourced · Forward Recovery)"]
    Saga --> RailA["Leg A Rail\n(Fiat RTGS / Tokenized USTB / XRPL Escrow)"]
    Saga --> RailB["Leg B Rail\n(XRPL Escrow / EVM HTLC)"]
    Chaos["Chaos & Fault Injection Suite\n(RPC Drops · Reorgs · Crash/Torn-WAL)"] -. Proves Zero Stuck Funds .-> Saga
```

## Phased Engineering Roadmap

- [x] **Phase 1 (`v0.1.0`) — Core Domain, Cryptographic Conditions & Cut-Off Guard**: Overflow-safe 128-bit fixed-point math (`internal/fixed`), injected `Clock`/`FakeClock` (`internal/clock`), RFC `PREIMAGE-SHA-256` XRPL DER crypto-conditions + EVM SHA-256 hashlock + HMAC auth (`internal/crypto`), asymmetric timelock validator, OSFI/PBoC `CNH` / `CAD-LYNX` / `USD-FEDWIRE` cut-off guards (`internal/corridor`), canonical domain types (`internal/domain`), CI, and [`ADR-001`](docs/adr/001-herstatt-risk-crypto-conditions-and-timelock-invariants.md).
- [x] **Phase 2 (`v0.2.0`) — Crash-Safe WAL, Event-Sourced FSM & Idempotency Store**: CRC32 append-only WAL with torn-write tail recovery, atomic snapshots (`internal/wal`), durable idempotency & callback deduplication (`internal/idempotency`), forward-recovery invariant enforcement (`internal/saga`), and [`ADR-002`](docs/adr/002-wal-event-sourcing-and-forward-recovery-invariant.md).
- [x] **Phase 3 (`v0.3.0`) — Multi-Rail Adapters & Sharded Saga Orchestrator**: XRPL `EscrowCreate/Finish/Cancel`, EVM `HashedTimelockERC20` with block finality & chain-reorg rollback, Fiat RTGS earmark/settlement/recall, Tokenized Treasury DvP custody (`internal/rails`), 64-shard orchestrator (`internal/orchestrator`), and [`ADR-003`](docs/adr/003-multi-rail-adapters-xrpl-escrow-evm-htlc-and-reorg-finality.md).
- [x] **Phase 4 (`v0.4.0`) — Chaos & Fault Injection Suite**: 8 deterministic extreme fault scenarios + 200-saga concurrent randomized Monte Carlo campaign (`internal/chaos`, `cmd/chaos-runner`) proving **0 Stuck Funds, 0 Herstatt Split-Settlements, 0 Conservation Violations**, [`CHAOS_REPORT.md`](CHAOS_REPORT.md), and [`ADR-004`](docs/adr/004-chaos-fault-injection-and-zero-stuck-funds-proof.md).
- [ ] **Phase 5 (`v1.0.0`) — REST API, Prometheus Metrics, Interactive Demo & Benchmarks**: Institutional HTTP API, `/metrics`, `cmd/demo`, measured `BENCHMARKS.md`, and `ADR-005`.

## Quickstart

```bash
make vet   # Static analysis
make test  # Unit tests + race detector + coverage
```

## License

MIT — © 2026 Shawn Wang
