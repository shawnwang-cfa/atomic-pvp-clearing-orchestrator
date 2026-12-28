# ADR-001: Herstatt Risk, Cross-Chain Crypto-Conditions & Asymmetric Timelocks

- **Status**: Accepted (`v0.1.0`)
- **Date**: 2026-12-28
- **Deciders**: Shawn Wang

## Context

In cross-border foreign-exchange and digital-asset clearing, **Herstatt Risk** (principal settlement risk) occurs when one leg of a transaction settles irrevocably while the counterparty leg fails, stalls at a regional RTGS cut-off, or suffers a blockchain reorganization. Traditional correspondent banking models (including the North American RMB Clearing Center framework under OSFI and PBoC oversight) bridge asynchronous timezones across `CNH`, `CAD` (Lynx), and `USD` (Fedwire). Bridging those rails with 24/7 tokenized Treasuries (`USTB`), XRPL Escrow (`RLUSD`), and EVM HTLCs (`USDC`) requires cryptographic binding and deterministic time-bounds.

## Decision

1. **Exact Fixed-Point Arithmetic (`internal/fixed`)**:
   - Represent all monetary amounts as signed `int64` micro-units (`1_000_000 = 1.000000`).
   - Perform `MulDiv` via 128-bit intermediate `math/bits.Mul64` / `bits.Div64` with explicit overflow detection.
2. **Unified Cross-Chain Secret Binding (`internal/crypto`)**:
   - Bind every saga to a single 32-byte CSPRNG preimage $S$:
     - **EVM HTLC (`bytes32`)**: $H = \text{SHA-256}(S)$
     - **XRPL Crypto-Condition (`PREIMAGE-SHA-256`, IETF `draft-thomas-crypto-conditions-02`)**:
       - Condition (39 bytes DER): `A0 25 80 20 <H> 81 01 20`
       - Fulfillment (36 bytes DER): `A0 22 80 20 <S>`
   - Verify all fulfillments, hashlocks, and webhook HMAC signatures using constant-time comparison (`crypto/subtle`).
3. **Asymmetric Timelock Safety Inequality**:
   - Enforce:
     $$\text{CancelAfter}_B \ge t_0 + W_{\min,\text{resp}}$$
     $$\text{CancelAfter}_A \ge \text{CancelAfter}_B + \Delta_{\text{stagger}} + \Delta_{\text{finality}} + \Delta_{\text{skew}}$$
   - Default institutional policy: `MinResponderWindow = 30m`, `MinStagger = 90m`, `FinalityBuffer = 15m`, `ClockSkewBuffer = 5m` (**110m minimum lead time** for Leg A after Leg B), plus a `5m` pre-reveal safety margin prohibiting secret revelation near expiry.
4. **Regional RTGS Pre-Cutoff Window Guard (`internal/corridor`)**:
   - Pre-validate operating schedules and reject new settlements inside the `30m` pre-cutoff safety buffer (`CNH-RMB-CLEARING`, `CAD-LYNX`, `USD-FEDWIRE`) *before* earmarking funds, preventing overnight trapped principal.

## Consequences

- **Positive**: Deterministic, zero-dependency cryptographic foundation matching native XRPL and EVM semantics while encoding real-world RTGS operational cut-offs.
- **Trade-off**: Callers must respect `America/Toronto` / `America/New_York` operating windows and conservative 110m+ stagger gaps; holiday calendars (e.g. Statutory/Golden Week closures) are cleanly extensible on `CorridorSpec`.
