package orchestrator

import (
	"context"
	"fmt"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/clock"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/corridor"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/domain"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/fixed"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/rails"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/wal"
)

func newBenchOrchestrator(b *testing.B, w *wal.WAL) *Orchestrator {
	b.Helper()
	clk := clock.NewFakeClock(time.Date(2026, 12, 28, 15, 0, 0, 0, time.UTC))
	reg := corridor.DefaultRegistry()
	rtgs := rails.NewFiatRTGSRail("rtgs", clk, reg)
	xrpl := rails.NewXRPLEscrowRail("xrpl", clk)
	evm := rails.NewEVMHTLCRail("evm", clk, 6)

	// Generous liquidity for sustained benchmark loops.
	const hugePool = int64(1_000_000_000) * fixed.Scale
	rtgs.Credit("BOC", "CNH", hugePool)
	xrpl.Credit("HUB", "RLUSD", hugePool)
	evm.Credit("MINT", "USDC", hugePool)

	orch, err := New(Config{
		Clock:     clk,
		Corridors: reg,
		WAL:       w,
		Rails: map[domain.RailType]rails.RailAdapter{
			domain.RailFiatRTGS:   rtgs,
			domain.RailXRPLEscrow: xrpl,
			domain.RailEVMHTLC:    evm,
		},
	})
	if err != nil {
		b.Fatal(err)
	}
	return orch
}

func BenchmarkAtomicPvPOrchestrationMemoryWAL(b *testing.B) {
	ctx := context.Background()
	orch := newBenchOrchestrator(b, wal.NewMemoryWAL())
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rec, _, err := orch.SubmitAndExecute(ctx, domain.SettlementRequest{
			IdempotencyKey: fmt.Sprintf("mem-%d", i),
			Mode:           domain.ModePvP,
			LegA:           domain.LegSpec{CorridorID: "CNH-RMB-CLEARING", Rail: domain.RailFiatRTGS, Asset: "CNH", AmountMicro: 100 * fixed.Scale, Sender: "BOC", Receiver: "HUB"},
			LegB:           domain.LegSpec{CorridorID: "XRPL-RLUSD", Rail: domain.RailXRPLEscrow, Asset: "RLUSD", AmountMicro: 14 * fixed.Scale, Sender: "HUB", Receiver: "BOC"},
		})
		if err != nil || rec.State != domain.StateSettled {
			b.Fatalf("bench failed: rec=%v err=%v", rec, err)
		}
	}
}

func BenchmarkAtomicPvPOrchestrationFsyncWAL(b *testing.B) {
	ctx := context.Background()
	w, err := wal.NewFileWAL(filepath.Join(b.TempDir(), "bench.wal"), true)
	if err != nil {
		b.Fatal(err)
	}
	defer w.Close()
	orch := newBenchOrchestrator(b, w)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rec, _, err := orch.SubmitAndExecute(ctx, domain.SettlementRequest{
			IdempotencyKey: fmt.Sprintf("fsync-%d", i),
			Mode:           domain.ModePvP,
			LegA:           domain.LegSpec{CorridorID: "CNH-RMB-CLEARING", Rail: domain.RailFiatRTGS, Asset: "CNH", AmountMicro: 100 * fixed.Scale, Sender: "BOC", Receiver: "HUB"},
			LegB:           domain.LegSpec{CorridorID: "XRPL-RLUSD", Rail: domain.RailXRPLEscrow, Asset: "RLUSD", AmountMicro: 14 * fixed.Scale, Sender: "HUB", Receiver: "BOC"},
		})
		if err != nil || rec.State != domain.StateSettled {
			b.Fatalf("fsync bench failed: rec=%v err=%v", rec, err)
		}
	}
}

func BenchmarkParallelShardedPvP64Shards(b *testing.B) {
	ctx := context.Background()
	orch := newBenchOrchestrator(b, wal.NewMemoryWAL())
	var seq atomic.Uint64
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			n := seq.Add(1)
			rec, _, err := orch.SubmitAndExecute(ctx, domain.SettlementRequest{
				IdempotencyKey: fmt.Sprintf("par-%d", n),
				Mode:           domain.ModePvP,
				LegA:           domain.LegSpec{CorridorID: "CNH-RMB-CLEARING", Rail: domain.RailFiatRTGS, Asset: "CNH", AmountMicro: 100 * fixed.Scale, Sender: "BOC", Receiver: "HUB"},
				LegB:           domain.LegSpec{CorridorID: "XRPL-RLUSD", Rail: domain.RailXRPLEscrow, Asset: "RLUSD", AmountMicro: 14 * fixed.Scale, Sender: "HUB", Receiver: "BOC"},
			})
			if err != nil || rec.State != domain.StateSettled {
				b.Errorf("parallel bench failed: rec=%v err=%v", rec, err)
				return
			}
		}
	})
}
