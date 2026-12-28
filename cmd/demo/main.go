package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/chaos"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/clock"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/corridor"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/domain"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/fixed"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/orchestrator"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/rails"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/wal"
)

func main() {
	ctx := context.Background()
	start := time.Date(2026, 12, 28, 15, 0, 0, 0, time.UTC) // Mon 10:00 EST (Toronto open)
	clk := clock.NewFakeClock(start)
	reg := corridor.DefaultRegistry()

	rtgsRaw := rails.NewFiatRTGSRail("rtgs-demo", clk, reg)
	dvpRaw := rails.NewTokenizedTreasuryRail("dvp-demo", clk)
	xrplRaw := rails.NewXRPLEscrowRail("xrpl-demo", clk)
	evmRaw := rails.NewEVMHTLCRail("evm-demo", clk, 6)

	const bankPool = int64(100_000_000) * fixed.Scale
	rtgsRaw.Credit("BANK_OF_CHINA_TORONTO", "CNH", bankPool)
	dvpRaw.Credit("RBC_TREASURY", "USTB", bankPool)
	xrplRaw.Credit("RIPPLE_LIQUIDITY_HUB", "RLUSD", bankPool)
	evmRaw.Credit("CIRCLE_MINT_OPS", "USDC", bankPool)

	xrplFault := chaos.NewFaultInjectingRail(xrplRaw)
	evmFault := chaos.NewFaultInjectingRail(evmRaw)

	tmpDir, _ := os.MkdirTemp("", "pvp-demo-*")
	defer os.RemoveAll(tmpDir)
	walPath := filepath.Join(tmpDir, "demo.wal")
	w, _ := wal.NewFileWAL(walPath, true)

	orch, _ := orchestrator.New(orchestrator.Config{
		Clock:     clk,
		Corridors: reg,
		WAL:       w,
		Rails: map[domain.RailType]rails.RailAdapter{
			domain.RailFiatRTGS:          rtgsRaw,
			domain.RailTokenizedTreasury: dvpRaw,
			domain.RailXRPLEscrow:        xrplFault,
			domain.RailEVMHTLC:           evmFault,
		},
	})

	supply := map[string]int64{"CNH": bankPool, "USTB": bankPool, "RLUSD": bankPool, "USDC": bankPool}

	fmt.Println("==========================================================================")
	fmt.Println(" Atomic PvP / DvP Clearing Orchestrator — Institutional Walkthrough Demo")
	fmt.Println("==========================================================================")

	// 1. Cross-Border PvP: CNH (OSFI/PBoC RTGS) <-> RLUSD (XRPL Escrow)
	s1, _, _ := orch.SubmitAndExecute(ctx, domain.SettlementRequest{
		IdempotencyKey: "demo-pvp-cnh-rlusd",
		Mode:           domain.ModePvP,
		Reference:      "OSFI-PBOC-2026-001",
		LegA:           domain.LegSpec{CorridorID: "CNH-RMB-CLEARING", Rail: domain.RailFiatRTGS, Asset: "CNH", AmountMicro: 7_250_000 * fixed.Scale, Sender: "BANK_OF_CHINA_TORONTO", Receiver: "RIPPLE_LIQUIDITY_HUB"},
		LegB:           domain.LegSpec{CorridorID: "XRPL-RLUSD", Rail: domain.RailXRPLEscrow, Asset: "RLUSD", AmountMicro: 1_000_000 * fixed.Scale, Sender: "RIPPLE_LIQUIDITY_HUB", Receiver: "BANK_OF_CHINA_TORONTO"},
	})
	fmt.Printf("\n[1] Cross-Border PvP (CNH RTGS <-> RLUSD XRPL Escrow)\n")
	fmt.Printf("    Saga=%s | UETR=%s | State=%s\n", s1.ID, s1.UETR, s1.State)
	fmt.Printf("    Condition=%s... | LegA Tx=%s | LegB Tx=%s\n", s1.ConditionHex[:20], s1.LegA.ReleaseTxID, s1.LegB.ReleaseTxID)

	// 2. Institutional DvP: USTB (Tokenized Treasury) <-> USDC (EVM HTLC)
	s2, _, _ := orch.SubmitAndExecute(ctx, domain.SettlementRequest{
		IdempotencyKey: "demo-dvp-ustb-usdc",
		Mode:           domain.ModeDvP,
		LegA:           domain.LegSpec{CorridorID: "USTB-DVP-CUSTODY", Rail: domain.RailTokenizedTreasury, Asset: "USTB", AmountMicro: 5_000_000 * fixed.Scale, Sender: "RBC_TREASURY", Receiver: "CIRCLE_MINT_OPS", CUSIP: "912797USTB"},
		LegB:           domain.LegSpec{CorridorID: "EVM-USDC", Rail: domain.RailEVMHTLC, Asset: "USDC", AmountMicro: 5_000_000 * fixed.Scale, Sender: "CIRCLE_MINT_OPS", Receiver: "RBC_TREASURY"},
	})
	fmt.Printf("\n[2] Institutional DvP (USTB Custody <-> USDC EVM HTLC)\n")
	fmt.Printf("    Saga=%s | Hashlock=%s... | State=%s\n", s2.ID, s2.HashlockHex[:20], s2.State)

	// 3. Fault Injection: Unilateral Counterparty Timeout -> Safe Refund
	evmFault.QueueFaults("LOCK", chaos.FaultBlockLock, 1)
	s3, _, _ := orch.SubmitAndExecute(ctx, domain.SettlementRequest{
		IdempotencyKey: "demo-timeout-refund",
		Mode:           domain.ModePvP,
		LegA:           domain.LegSpec{CorridorID: "XRPL-RLUSD", Rail: domain.RailXRPLEscrow, Asset: "RLUSD", AmountMicro: 2_000_000 * fixed.Scale, Sender: "RIPPLE_LIQUIDITY_HUB", Receiver: "CIRCLE_MINT_OPS"},
		LegB:           domain.LegSpec{CorridorID: "EVM-USDC", Rail: domain.RailEVMHTLC, Asset: "USDC", AmountMicro: 2_000_000 * fixed.Scale, Sender: "CIRCLE_MINT_OPS", Receiver: "RIPPLE_LIQUIDITY_HUB"},
	})
	clk.Set(s3.LegA.CancelAfter.Add(time.Second))
	s3, _ = orch.Step(ctx, s3.ID)
	fmt.Printf("\n[3] Fault Demo — Counterparty Unsigned Timeout -> XRPL EscrowCancel\n")
	fmt.Printf("    Saga=%s | State=%s | LegA RefundTx=%s | Stuck RLUSD=$%s\n",
		s3.ID, s3.State, s3.LegA.RefundTxID, fixed.FormatAmount(xrplRaw.TotalEscrowed("RLUSD")))

	// 4. Fault Injection: Post-Reveal Crash + Torn WAL Tail -> Cold Forward Recovery
	xrplFault.QueueFaults("RELEASE", chaos.FaultDropBeforeExec, 1)
	s4, _, _ := orch.SubmitAndExecute(ctx, domain.SettlementRequest{
		IdempotencyKey: "demo-crash-forward",
		Mode:           domain.ModePvP,
		LegA:           domain.LegSpec{CorridorID: "XRPL-RLUSD", Rail: domain.RailXRPLEscrow, Asset: "RLUSD", AmountMicro: 3_000_000 * fixed.Scale, Sender: "RIPPLE_LIQUIDITY_HUB", Receiver: "CIRCLE_MINT_OPS"},
		LegB:           domain.LegSpec{CorridorID: "EVM-USDC", Rail: domain.RailEVMHTLC, Asset: "USDC", AmountMicro: 3_000_000 * fixed.Scale, Sender: "CIRCLE_MINT_OPS", Receiver: "RIPPLE_LIQUIDITY_HUB"},
	})
	_ = w.Close()
	f, _ := os.OpenFile(walPath, os.O_APPEND|os.O_WRONLY, 0o644)
	_, _ = f.Write([]byte(`{"lsn":999,"type":"TORN_TAIL`))
	_ = f.Close()

	w2, _ := wal.NewFileWAL(walPath, true)
	defer w2.Close()
	orch2, _ := orchestrator.New(orchestrator.Config{
		Clock:     clk,
		Corridors: reg,
		WAL:       w2,
		Rails: map[domain.RailType]rails.RailAdapter{
			domain.RailFiatRTGS:          rtgsRaw,
			domain.RailTokenizedTreasury: dvpRaw,
			domain.RailXRPLEscrow:        xrplFault,
			domain.RailEVMHTLC:           evmFault,
		},
	})
	stats, _ := orch2.RecoverFromWAL(ctx)
	s4Final, _ := orch2.GetSaga(s4.ID)
	fmt.Printf("\n[4] Fault Demo — Post-Reveal Crash + Torn WAL Tail -> Forward Recovery\n")
	fmt.Printf("    Truncated=%d bytes | Resumed=%d | Saga=%s | State=%s | ForwardRecovery=%v\n",
		stats.WALStats.TruncatedTailBytes, stats.InFlightResumed, s4Final.ID, s4Final.State, s4Final.ForwardRecovery)

	rep := orch2.VerifyInvariants(supply)
	fmt.Printf("\n[Audit] Healthy=%v | Total=%d | Settled=%d | Refunded=%d | Herstatt=%d | ConservationErrors=%d\n",
		rep.Healthy, rep.TotalSagas, rep.SettledCount, rep.RefundedCount, len(rep.HerstattViolations), len(rep.ConservationErrors))
}
