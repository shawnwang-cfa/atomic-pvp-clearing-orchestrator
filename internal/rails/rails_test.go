package rails

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/clock"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/crypto"
)

func TestXRPLEscrowLifecycleAndTimelock(t *testing.T) {
	ctx := context.Background()
	start := time.Date(2026, 12, 28, 15, 0, 0, 0, time.UTC)
	fc := clock.NewFakeClock(start)
	xrpl := NewXRPLEscrowRail("xrpl-test", fc)
	xrpl.Credit("ALICE", "RLUSD", 1_000_000_000)

	secret, _ := crypto.GenerateSwapSecret()
	lockRec, err := xrpl.Lock(ctx, LockRequest{
		ClientOpID:  "op1",
		Asset:       "RLUSD",
		AmountMicro: 400_000_000,
		Sender:      "ALICE",
		Receiver:    "BOB",
		Condition:   secret.XRPLCondition,
		CancelAfter: start.Add(2 * time.Hour),
	})
	if err != nil {
		t.Fatal(err)
	}
	// Idempotent duplicate Lock must return identical receipt.
	dupRec, err := xrpl.Lock(ctx, LockRequest{
		ClientOpID:  "op1",
		Asset:       "RLUSD",
		AmountMicro: 400_000_000,
		Sender:      "ALICE",
		Receiver:    "BOB",
		Condition:   secret.XRPLCondition,
		CancelAfter: start.Add(2 * time.Hour),
	})
	if err != nil || dupRec.LockID != lockRec.LockID {
		t.Fatalf("idempotent lock failed: %+v err=%v", dupRec, err)
	}

	// Early EscrowCancel must fail.
	if _, err := xrpl.Refund(ctx, RefundRequest{LockID: lockRec.LockID}); !errors.Is(err, ErrTimelockNotExpired) {
		t.Fatalf("expected ErrTimelockNotExpired, got %v", err)
	}
	// Invalid fulfillment rejected.
	badSecret, _ := crypto.GenerateSwapSecret()
	if _, err := xrpl.Release(ctx, ReleaseRequest{LockID: lockRec.LockID, Fulfillment: badSecret.XRPLFulfillment}); !errors.Is(err, ErrInvalidPreimage) {
		t.Fatalf("expected ErrInvalidPreimage, got %v", err)
	}
	// Valid fulfillment settles and reveals preimage.
	if _, err := xrpl.Release(ctx, ReleaseRequest{LockID: lockRec.LockID, Fulfillment: secret.XRPLFulfillment}); err != nil {
		t.Fatal(err)
	}
	snap, _ := xrpl.QueryLock(ctx, lockRec.LockID)
	if snap.Status != LockSettled || len(snap.RevealedPreimage) != crypto.PreimageSize {
		t.Fatalf("unexpected settled lock snapshot: %+v", snap)
	}
	if xrpl.Balance("BOB", "RLUSD") != 400_000_000 || xrpl.TotalEscrowed("RLUSD") != 0 || xrpl.TotalSupply("RLUSD") != 1_000_000_000 {
		t.Fatal("XRPL conservation invariant broken")
	}

	// Test timeout cancel path.
	lock2, _ := xrpl.Lock(ctx, LockRequest{
		Asset:       "RLUSD",
		AmountMicro: 100_000_000,
		Sender:      "ALICE",
		Receiver:    "BOB",
		Condition:   secret.XRPLCondition,
		CancelAfter: start.Add(time.Hour),
	})
	fc.Advance(time.Hour)
	if _, err := xrpl.Refund(ctx, RefundRequest{LockID: lock2.LockID}); err != nil {
		t.Fatalf("expected refund after CancelAfter, got %v", err)
	}
	if xrpl.Balance("ALICE", "RLUSD") != 600_000_000 || xrpl.TotalEscrowed("RLUSD") != 0 {
		t.Fatal("XRPL refund balance mismatch")
	}
}

func TestEVMHTLCReorgRollbackAndConservation(t *testing.T) {
	ctx := context.Background()
	start := time.Date(2026, 12, 28, 15, 0, 0, 0, time.UTC)
	fc := clock.NewFakeClock(start)
	evm := NewEVMHTLCRail("evm-test", fc, 6)
	evm.SetAutoMineBlocks(1)
	evm.Credit("MM", "USDC", 1_000_000_000)

	secret, _ := crypto.GenerateSwapSecret()
	lockRec, err := evm.Lock(ctx, LockRequest{
		ClientOpID:  "evm-op1",
		Asset:       "USDC",
		AmountMicro: 500_000_000,
		Sender:      "MM",
		Receiver:    "BANK",
		Hashlock:    secret.Hashlock,
		CancelAfter: start.Add(time.Hour),
	})
	if err != nil {
		t.Fatal(err)
	}
	if lockRec.Finalized {
		t.Fatal("lock should not be finalized at 1 confirmation when required=6")
	}

	evm.MineBlocks(1) // now 2 confirmations
	res, err := evm.SimulateReorg(3)
	if err != nil || len(res.OrphanedTxIDs) != 1 || res.OrphanedTxIDs[0] != lockRec.TxID {
		t.Fatalf("unexpected reorg result: %+v err=%v", res, err)
	}
	st, _ := evm.QueryTx(ctx, lockRec.TxID)
	if st.Code != TxOrphaned {
		t.Fatalf("expected TxOrphaned, got %s", st.Code)
	}
	// Balance must be completely restored by reorg rollback!
	if evm.Balance("MM", "USDC") != 1_000_000_000 || evm.TotalEscrowed("USDC") != 0 || evm.TotalSupply("USDC") != 1_000_000_000 {
		t.Fatalf("reorg violated conservation: bal=%d esc=%d sup=%d",
			evm.Balance("MM", "USDC"), evm.TotalEscrowed("USDC"), evm.TotalSupply("USDC"))
	}
}

func TestFiatRTGSCutoffAndTreasuryDvP(t *testing.T) {
	ctx := context.Background()
	// 21:45 UTC = 16:45 EST -> inside 30m cut-off buffer for CNH-RMB-CLEARING.
	preCutoff := time.Date(2026, 12, 28, 21, 45, 0, 0, time.UTC)
	fc := clock.NewFakeClock(preCutoff)
	rtgs := NewFiatRTGSRail("rtgs-test", fc, nil)
	rtgs.Credit("BOC", "CNH", 10_000_000)

	if _, err := rtgs.Lock(ctx, LockRequest{
		CorridorID:  "CNH-RMB-CLEARING",
		Asset:       "CNH",
		AmountMicro: 1_000_000,
		Sender:      "BOC",
		Receiver:    "RBC",
	}); !errors.Is(err, ErrCutoffClosed) {
		t.Fatalf("expected ErrCutoffClosed, got %v", err)
	}

	// Tokenized Treasury DvP lifecycle.
	dvp := NewTokenizedTreasuryRail("dvp-test", fc)
	dvp.Credit("DEALER", "USTB", 5_000_000)
	l, err := dvp.Lock(ctx, LockRequest{Asset: "USTB", AmountMicro: 2_000_000, Sender: "DEALER", Receiver: "FUND", CUSIP: "912797ABC"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := dvp.Release(ctx, ReleaseRequest{LockID: l.LockID}); err != nil {
		t.Fatal(err)
	}
	if dvp.Balance("FUND", "USTB") != 2_000_000 || dvp.TotalEscrowed("USTB") != 0 || dvp.TotalSupply("USTB") != 5_000_000 {
		t.Fatal("DvP conservation failed")
	}
}
