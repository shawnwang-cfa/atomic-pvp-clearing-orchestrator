package orchestrator

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/clock"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/corridor"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/crypto"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/domain"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/fixed"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/rails"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/wal"
)

type testEnv struct {
	clk     *clock.FakeClock
	rtgs    *rails.FiatRTGSRail
	dvp     *rails.TokenizedTreasuryRail
	xrpl    *rails.XRPLEscrowRail
	evm     *rails.EVMHTLCRail
	orch    *Orchestrator
	walPath string
	supply  map[string]int64
}

func newTestEnv(t *testing.T, start time.Time, diskWAL bool) *testEnv {
	t.Helper()
	clk := clock.NewFakeClock(start)
	reg := corridor.DefaultRegistry()
	rtgs := rails.NewFiatRTGSRail("rtgs", clk, reg)
	dvp := rails.NewTokenizedTreasuryRail("dvp", clk)
	xrpl := rails.NewXRPLEscrowRail("xrpl", clk)
	evm := rails.NewEVMHTLCRail("evm", clk, 6)

	rtgs.Credit("BOC_TORONTO", "CNH", 100_000_000*fixed.Scale)
	dvp.Credit("RBC_TREASURY", "USTB", 50_000_000*fixed.Scale)
	xrpl.Credit("RIPPLE_HUB", "RLUSD", 50_000_000*fixed.Scale)
	evm.Credit("CIRCLE_MINT", "USDC", 50_000_000*fixed.Scale)

	var w *wal.WAL
	var wp string
	if diskWAL {
		wp = filepath.Join(t.TempDir(), "clearing.wal")
		var err error
		w, err = wal.NewFileWAL(wp, true)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = w.Close() })
	} else {
		w = wal.NewMemoryWAL()
	}

	orch, err := New(Config{
		Clock:         clk,
		Corridors:     reg,
		WAL:           w,
		WebhookSecret: []byte("test-hmac-secret"),
		Rails: map[domain.RailType]rails.RailAdapter{
			domain.RailFiatRTGS:          rtgs,
			domain.RailTokenizedTreasury: dvp,
			domain.RailXRPLEscrow:        xrpl,
			domain.RailEVMHTLC:           evm,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return &testEnv{
		clk:     clk,
		rtgs:    rtgs,
		dvp:     dvp,
		xrpl:    xrpl,
		evm:     evm,
		orch:    orch,
		walPath: wp,
		supply: map[string]int64{
			"CNH":   100_000_000 * fixed.Scale,
			"USTB":  50_000_000 * fixed.Scale,
			"RLUSD": 50_000_000 * fixed.Scale,
			"USDC":  50_000_000 * fixed.Scale,
		},
	}
}

func TestEndToEndPvPDvPAndCrossChain(t *testing.T) {
	ctx := context.Background()
	// Monday Dec 28, 2026 15:00 UTC = 10:00 EST (CNH-RMB-CLEARING open).
	env := newTestEnv(t, time.Date(2026, 12, 28, 15, 0, 0, 0, time.UTC), true)

	// 1. Cross-border PvP: CNH (RTGS) <-> RLUSD (XRPL Escrow)
	s1, replay, err := env.orch.SubmitAndExecute(ctx, domain.SettlementRequest{
		IdempotencyKey: "pvp-cnh-rlusd-1",
		Mode:           domain.ModePvP,
		Reference:      "OSFI-PBOC-CNH-001",
		LegA:           domain.LegSpec{CorridorID: "CNH-RMB-CLEARING", Rail: domain.RailFiatRTGS, Asset: "CNH", AmountMicro: 7_200_000 * fixed.Scale, Sender: "BOC_TORONTO", Receiver: "RIPPLE_HUB"},
		LegB:           domain.LegSpec{CorridorID: "XRPL-RLUSD", Rail: domain.RailXRPLEscrow, Asset: "RLUSD", AmountMicro: 1_000_000 * fixed.Scale, Sender: "RIPPLE_HUB", Receiver: "BOC_TORONTO"},
	})
	if err != nil || replay || s1.State != domain.StateSettled {
		t.Fatalf("PvP CNH<->RLUSD failed: state=%s replay=%v err=%v", s1.State, replay, err)
	}

	// Idempotent replay returns exact same saga without double movement.
	s1Dup, replay, err := env.orch.SubmitAndExecute(ctx, domain.SettlementRequest{
		IdempotencyKey: "pvp-cnh-rlusd-1",
		Mode:           domain.ModePvP,
		Reference:      "OSFI-PBOC-CNH-001",
		LegA:           domain.LegSpec{CorridorID: "CNH-RMB-CLEARING", Rail: domain.RailFiatRTGS, Asset: "CNH", AmountMicro: 7_200_000 * fixed.Scale, Sender: "BOC_TORONTO", Receiver: "RIPPLE_HUB"},
		LegB:           domain.LegSpec{CorridorID: "XRPL-RLUSD", Rail: domain.RailXRPLEscrow, Asset: "RLUSD", AmountMicro: 1_000_000 * fixed.Scale, Sender: "RIPPLE_HUB", Receiver: "BOC_TORONTO"},
	})
	if err != nil || !replay || s1Dup.ID != s1.ID {
		t.Fatalf("expected idempotent replay %s, got id=%s replay=%v err=%v", s1.ID, s1Dup.ID, replay, err)
	}

	// 2. Institutional DvP: USTB (Tokenized Treasury) <-> USDC (EVM HTLC)
	s2, _, err := env.orch.SubmitAndExecute(ctx, domain.SettlementRequest{
		IdempotencyKey: "dvp-ustb-usdc-1",
		Mode:           domain.ModeDvP,
		LegA:           domain.LegSpec{CorridorID: "USTB-DVP-CUSTODY", Rail: domain.RailTokenizedTreasury, Asset: "USTB", AmountMicro: 5_000_000 * fixed.Scale, Sender: "RBC_TREASURY", Receiver: "CIRCLE_MINT", CUSIP: "912797USTB"},
		LegB:           domain.LegSpec{CorridorID: "EVM-USDC", Rail: domain.RailEVMHTLC, Asset: "USDC", AmountMicro: 5_000_000 * fixed.Scale, Sender: "CIRCLE_MINT", Receiver: "RBC_TREASURY"},
	})
	if err != nil || s2.State != domain.StateSettled {
		t.Fatalf("DvP USTB<->USDC failed: state=%s err=%v", s2.State, err)
	}

	// 3. Cross-chain Atomic PvP: RLUSD (XRPL) <-> USDC (EVM) sharing single SHA-256 preimage.
	s3, _, err := env.orch.SubmitAndExecute(ctx, domain.SettlementRequest{
		IdempotencyKey: "xchain-rlusd-usdc-1",
		Mode:           domain.ModePvP,
		LegA:           domain.LegSpec{CorridorID: "XRPL-RLUSD", Rail: domain.RailXRPLEscrow, Asset: "RLUSD", AmountMicro: 2_000_000 * fixed.Scale, Sender: "RIPPLE_HUB", Receiver: "CIRCLE_MINT"},
		LegB:           domain.LegSpec{CorridorID: "EVM-USDC", Rail: domain.RailEVMHTLC, Asset: "USDC", AmountMicro: 2_000_000 * fixed.Scale, Sender: "CIRCLE_MINT", Receiver: "RIPPLE_HUB"},
	})
	if err != nil || s3.State != domain.StateSettled {
		t.Fatalf("Cross-chain PvP failed: state=%s err=%v", s3.State, err)
	}

	rep := env.orch.VerifyInvariants(env.supply)
	if !rep.Healthy {
		t.Fatalf("invariant violation: %+v", rep)
	}
}

func TestCutoffRejectionAndUnsafeTimelock(t *testing.T) {
	ctx := context.Background()
	// 21:45 UTC = 16:45 EST -> inside 30m cut-off buffer for CNH-RMB-CLEARING.
	env := newTestEnv(t, time.Date(2026, 12, 28, 21, 45, 0, 0, time.UTC), false)

	s, _, err := env.orch.SubmitSettlement(ctx, domain.SettlementRequest{
		IdempotencyKey: "cutoff-1",
		Mode:           domain.ModePvP,
		LegA:           domain.LegSpec{CorridorID: "CNH-RMB-CLEARING", Rail: domain.RailFiatRTGS, Asset: "CNH", AmountMicro: 1_000_000 * fixed.Scale, Sender: "BOC_TORONTO", Receiver: "RIPPLE_HUB"},
		LegB:           domain.LegSpec{CorridorID: "XRPL-RLUSD", Rail: domain.RailXRPLEscrow, Asset: "RLUSD", AmountMicro: 140_000 * fixed.Scale, Sender: "RIPPLE_HUB", Receiver: "BOC_TORONTO"},
	})
	if !errors.Is(err, corridor.ErrCutoffBufferBreached) || s == nil || s.State != domain.StateAborted {
		t.Fatalf("expected ABORTED on cut-off breach, got state=%v err=%v", s, err)
	}

	// Inverted timelocks rejected prior to persisting locks.
	now := env.clk.Now()
	_, _, err = env.orch.SubmitSettlement(ctx, domain.SettlementRequest{
		IdempotencyKey:  "bad-tl-1",
		Mode:            domain.ModePvP,
		LegACancelAfter: now.Add(45 * time.Minute),
		LegBCancelAfter: now.Add(2 * time.Hour),
		LegA:            domain.LegSpec{CorridorID: "XRPL-RLUSD", Rail: domain.RailXRPLEscrow, Asset: "RLUSD", AmountMicro: 100 * fixed.Scale, Sender: "RIPPLE_HUB", Receiver: "CIRCLE_MINT"},
		LegB:            domain.LegSpec{CorridorID: "EVM-USDC", Rail: domain.RailEVMHTLC, Asset: "USDC", AmountMicro: 100 * fixed.Scale, Sender: "CIRCLE_MINT", Receiver: "RIPPLE_HUB"},
	})
	if !errors.Is(err, crypto.ErrUnsafeTimelockWindow) {
		t.Fatalf("expected ErrUnsafeTimelockWindow, got %v", err)
	}
}

func TestUnilateralCounterpartyTimeoutAndRefund(t *testing.T) {
	ctx := context.Background()
	start := time.Date(2026, 12, 28, 15, 0, 0, 0, time.UTC)
	env := newTestEnv(t, start, true)

	rec, _, err := env.orch.SubmitAndExecute(ctx, domain.SettlementRequest{
		IdempotencyKey:         "timeout-xrpl-1",
		Mode:                   domain.ModePvP,
		CounterpartyManualLock: true,
		LegA:                   domain.LegSpec{CorridorID: "XRPL-RLUSD", Rail: domain.RailXRPLEscrow, Asset: "RLUSD", AmountMicro: 3_000_000 * fixed.Scale, Sender: "RIPPLE_HUB", Receiver: "CIRCLE_MINT"},
		LegB:                   domain.LegSpec{CorridorID: "EVM-USDC", Rail: domain.RailEVMHTLC, Asset: "USDC", AmountMicro: 3_000_000 * fixed.Scale, Sender: "CIRCLE_MINT", Receiver: "RIPPLE_HUB"},
	})
	if err != nil || rec.State != domain.StateLockingLegB {
		t.Fatalf("expected waiting in LOCKING_LEG_B, got state=%s err=%v", rec.State, err)
	}

	// Advance past counterparty lock deadline (15m) -> enters COMPENSATING_LEG_A, waiting on XRPL CancelAfter.
	env.clk.Advance(20 * time.Minute)
	rec, err = env.orch.Step(ctx, rec.ID)
	if err != nil || rec.State != domain.StateCompensatingLegA {
		t.Fatalf("expected COMPENSATING_LEG_A, got state=%s err=%v", rec.State, err)
	}

	// Advance past LegA CancelAfter -> EscrowCancel fires, full funds returned.
	env.clk.Set(rec.LegA.CancelAfter.Add(time.Second))
	rec, err = env.orch.Step(ctx, rec.ID)
	if err != nil || rec.State != domain.StateRefunded {
		t.Fatalf("expected REFUNDED after CancelAfter, got state=%s err=%v", rec.State, err)
	}

	rep := env.orch.VerifyInvariants(env.supply)
	if !rep.Healthy || env.xrpl.Balance("RIPPLE_HUB", "RLUSD") != 50_000_000*fixed.Scale {
		t.Fatalf("expected clean full refund invariant, got %+v", rep)
	}
}
