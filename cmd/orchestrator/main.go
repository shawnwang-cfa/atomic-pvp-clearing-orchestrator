package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/api"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/clock"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/corridor"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/domain"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/fixed"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/orchestrator"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/rails"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/wal"
)

func main() {
	addr := flag.String("addr", ":8080", "HTTP listen address")
	walPath := flag.String("wal", "./clearing.wal", "path to durable WAL file")
	webhookSecret := flag.String("webhook-secret", "dev-clearing-hmac-secret", "HMAC-SHA256 secret for rail webhooks")
	flag.Parse()

	clk := clock.RealClock{}
	reg := corridor.DefaultRegistry()
	rtgs := rails.NewFiatRTGSRail("rtgs-main", clk, reg)
	dvp := rails.NewTokenizedTreasuryRail("dvp-main", clk)
	xrpl := rails.NewXRPLEscrowRail("xrpl-main", clk)
	evm := rails.NewEVMHTLCRail("evm-main", clk, 6)

	// Seed institutional clearing accounts.
	const bankPool = int64(500_000_000) * fixed.Scale
	rtgs.Credit("BANK_OF_CHINA_TORONTO", "CNH", bankPool)
	rtgs.Credit("RBC_TREASURY", "CAD", bankPool)
	rtgs.Credit("CITADEL_DIGITAL", "USD", bankPool)
	dvp.Credit("RBC_TREASURY", "USTB", bankPool)
	xrpl.Credit("RIPPLE_LIQUIDITY_HUB", "RLUSD", bankPool)
	evm.Credit("CIRCLE_MINT_OPS", "USDC", bankPool)

	initialSupply := map[string]int64{
		"CNH":   bankPool,
		"CAD":   bankPool,
		"USD":   bankPool,
		"USTB":  bankPool,
		"RLUSD": bankPool,
		"USDC":  bankPool,
	}

	w, err := wal.NewFileWAL(*walPath, true)
	if err != nil {
		log.Fatalf("open WAL: %v", err)
	}
	defer func() { _ = w.Close() }()

	orch, err := orchestrator.New(orchestrator.Config{
		Clock:         clk,
		Corridors:     reg,
		WAL:           w,
		WebhookSecret: []byte(*webhookSecret),
		Rails: map[domain.RailType]rails.RailAdapter{
			domain.RailFiatRTGS:          rtgs,
			domain.RailTokenizedTreasury: dvp,
			domain.RailXRPLEscrow:        xrpl,
			domain.RailEVMHTLC:           evm,
		},
	})
	if err != nil {
		log.Fatalf("init orchestrator: %v", err)
	}

	recStats, err := orch.RecoverFromWAL(context.Background())
	if err != nil {
		log.Fatalf("WAL recovery failed: %v", err)
	}
	log.Printf("WAL recovery complete: replayed=%d truncated_tail=%d hydrated=%d resumed=%d",
		recStats.WALStats.RecordsReplayed, recStats.WALStats.TruncatedTailBytes, recStats.HydratedSagas, recStats.InFlightResumed)

	srv := api.NewServer(orch, clk, initialSupply)
	httpSrv := &http.Server{
		Addr:              *addr,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		log.Printf("atomic-pvp-clearing-orchestrator listening on %s (wal=%s)", *addr, *walPath)
		if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("listen: %v", err)
		}
	}()

	<-stop
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = httpSrv.Shutdown(ctx)
	log.Println("shutdown complete")
}
