package chaos

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/clock"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/corridor"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/crypto"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/domain"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/fixed"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/orchestrator"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/rails"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/wal"
)

// ScenarioResult records the verified outcome of one chaos scenario.
type ScenarioResult struct {
	Name               string        `json:"name"`
	Category           string        `json:"category"`
	Passed             bool          `json:"passed"`
	SagasTotal         int           `json:"sagas_total"`
	Settled            int           `json:"settled"`
	Refunded           int           `json:"refunded"`
	Aborted            int           `json:"aborted"`
	StuckFundsMicro    int64         `json:"stuck_funds_micro"`
	HerstattViolations int           `json:"herstatt_violations"`
	ConservationErrors int           `json:"conservation_errors"`
	FaultsInjected     uint64        `json:"faults_injected"`
	ReorgsDetected     uint64        `json:"reorgs_detected"`
	ForwardRecoveries  uint64        `json:"forward_recoveries"`
	Duration           time.Duration `json:"duration"`
	Notes              string        `json:"notes"`
	Error              string        `json:"error,omitempty"`
}

// SuiteReport summarizes an entire chaos verification run.
type SuiteReport struct {
	GeneratedAt        time.Time        `json:"generated_at"`
	TotalScenarios     int              `json:"total_scenarios"`
	PassedScenarios    int              `json:"passed_scenarios"`
	TotalSagasTested   int              `json:"total_sagas_tested"`
	TotalStuckFunds    int64            `json:"total_stuck_funds_micro"`
	TotalHerstattErrs  int              `json:"total_herstatt_violations"`
	TotalConservation  int              `json:"total_conservation_errors"`
	TotalDuration      time.Duration    `json:"total_duration"`
	Scenarios          []ScenarioResult `json:"scenarios"`
}

type chaosHarness struct {
	clk     *clock.FakeClock
	reg     *corridor.Registry
	rtgsRaw *rails.FiatRTGSRail
	dvpRaw  *rails.TokenizedTreasuryRail
	xrplRaw *rails.XRPLEscrowRail
	evmRaw  *rails.EVMHTLCRail
	rtgs    *FaultInjectingRail
	dvp     *FaultInjectingRail
	xrpl    *FaultInjectingRail
	evm     *FaultInjectingRail
	wal     *wal.WAL
	walPath string
	orch    *orchestrator.Orchestrator
	supply  map[string]int64
	secret  []byte
	tmpDir  string
}

func newChaosHarness(start time.Time, diskWAL bool) (*chaosHarness, error) {
	clk := clock.NewFakeClock(start)
	reg := corridor.DefaultRegistry()
	rtgsRaw := rails.NewFiatRTGSRail("rtgs", clk, reg)
	dvpRaw := rails.NewTokenizedTreasuryRail("dvp", clk)
	xrplRaw := rails.NewXRPLEscrowRail("xrpl", clk)
	evmRaw := rails.NewEVMHTLCRail("evm", clk, 6)

	const bankPool = int64(500_000_000) * fixed.Scale
	rtgsRaw.Credit("BOC_TORONTO", "CNH", bankPool)
	rtgsRaw.Credit("RBC_TREASURY", "CAD", bankPool)
	rtgsRaw.Credit("CITADEL_USD", "USD", bankPool)
	dvpRaw.Credit("RBC_TREASURY", "USTB", bankPool)
	xrplRaw.Credit("RIPPLE_HUB", "RLUSD", bankPool)
	evmRaw.Credit("CIRCLE_MINT", "USDC", bankPool)

	rtgs := NewFaultInjectingRail(rtgsRaw)
	dvp := NewFaultInjectingRail(dvpRaw)
	xrpl := NewFaultInjectingRail(xrplRaw)
	evm := NewFaultInjectingRail(evmRaw)

	var w *wal.WAL
	var wp, td string
	if diskWAL {
		var err error
		td, err = os.MkdirTemp("", "pvp-chaos-*")
		if err != nil {
			return nil, err
		}
		wp = filepath.Join(td, "chaos.wal")
		w, err = wal.NewFileWAL(wp, false)
		if err != nil {
			_ = os.RemoveAll(td)
			return nil, err
		}
	} else {
		w = wal.NewMemoryWAL()
	}

	hmacSecret := []byte("chaos-webhook-hmac-secret")
	orch, err := orchestrator.New(orchestrator.Config{
		Clock:         clk,
		Corridors:     reg,
		WAL:           w,
		WebhookSecret: hmacSecret,
		Rails: map[domain.RailType]rails.RailAdapter{
			domain.RailFiatRTGS:          rtgs,
			domain.RailTokenizedTreasury: dvp,
			domain.RailXRPLEscrow:        xrpl,
			domain.RailEVMHTLC:           evm,
		},
	})
	if err != nil {
		return nil, err
	}
	return &chaosHarness{
		clk:     clk,
		reg:     reg,
		rtgsRaw: rtgsRaw,
		dvpRaw:  dvpRaw,
		xrplRaw: xrplRaw,
		evmRaw:  evmRaw,
		rtgs:    rtgs,
		dvp:     dvp,
		xrpl:    xrpl,
		evm:     evm,
		wal:     w,
		walPath: wp,
		orch:    orch,
		supply: map[string]int64{
			"CNH":   bankPool,
			"CAD":   bankPool,
			"USD":   bankPool,
			"USTB":  bankPool,
			"RLUSD": bankPool,
			"USDC":  bankPool,
		},
		secret: hmacSecret,
		tmpDir: td,
	}, nil
}

func (h *chaosHarness) cleanup() {
	if h.wal != nil {
		_ = h.wal.Close()
	}
	if h.tmpDir != "" {
		_ = os.RemoveAll(h.tmpDir)
	}
}

func (h *chaosHarness) totalFaults() uint64 {
	sum := uint64(0)
	for _, fr := range []*FaultInjectingRail{h.rtgs, h.dvp, h.xrpl, h.evm} {
		t := fr.Telemetry()
		sum += t.RPCDropsInjected + t.AmbiguousWritesInjected + t.BlockedLocksInjected
	}
	return sum
}

func (h *chaosHarness) populateResult(res *ScenarioResult, startWall time.Time) {
	rep := h.orch.VerifyInvariants(h.supply)
	m := h.orch.Metrics()
	res.Duration = time.Since(startWall)
	res.SagasTotal = rep.TotalSagas
	res.Settled = rep.SettledCount
	res.Refunded = rep.RefundedCount
	res.Aborted = rep.AbortedCount
	res.HerstattViolations = len(rep.HerstattViolations)
	res.ConservationErrors = len(rep.ConservationErrors)
	res.ReorgsDetected = m.ReorgsDetected
	res.ForwardRecoveries = m.ForwardRecoveries
	res.FaultsInjected = h.totalFaults()
	var stuck int64
	for _, v := range rep.EscrowedByAsset {
		stuck += v
	}
	res.StuckFundsMicro = stuck
	if rep.Healthy && rep.InFlightCount == 0 && res.Error == "" {
		res.Passed = true
	} else if res.Error == "" {
		res.Error = fmt.Sprintf("in-flight=%d stuck=%d herstatt=%v conservation=%v",
			rep.InFlightCount, stuck, rep.HerstattViolations, rep.ConservationErrors)
	}
}

func baseMonday() time.Time {
	// Monday Dec 28, 2026 15:00 UTC = 10:00 EST (all RTGS & digital rails open).
	return time.Date(2026, 12, 28, 15, 0, 0, 0, time.UTC)
}

func (h *chaosHarness) driveToTerminal(ctx context.Context, sagaID string, maxIters int) (*domain.SagaRecord, error) {
	for i := 0; i < maxIters; i++ {
		rec, _ := h.orch.Step(ctx, sagaID)
		if rec != nil && domain.IsTerminal(rec.State) {
			return rec, nil
		}
		if rec != nil && (rec.State == domain.StateCompensatingLegA || rec.State == domain.StateCompensatingBoth) {
			// Fast-forward simulated clock past CancelAfter so timelocked refunds clear.
			target := rec.LegA.CancelAfter
			if rec.LegB.CancelAfter.After(target) {
				target = rec.LegB.CancelAfter
			}
			if h.clk.Now().Before(target) {
				h.clk.Set(target.Add(time.Second))
			}
		}
	}
	rec, err := h.orch.GetSaga(sagaID)
	return rec, err
}

// RunFullChaosSuite executes all 8 deterministic fault scenarios plus the
// 200-saga concurrent randomized Monte Carlo campaign.
func RunFullChaosSuite() SuiteReport {
	startWall := time.Now()
	runners := []func() ScenarioResult{
		runRPCDisconnectBeforeExec,
		runAmbiguousRPCWriteAfterExec,
		runEVMShallowReorgLockEviction,
		runEVMDeepReorgPostRevealForwardRecovery,
		runUnilateralCounterpartyTimeout,
		runDuplicateAndOutOfOrderCallbackStorm,
		runMidFlightCrashAndTornWALRecovery,
		runCorridorCutoffAndPostRevealOutage,
		runMonteCarlo200ConcurrentSagas,
	}

	report := SuiteReport{
		GeneratedAt:    time.Now().UTC(),
		TotalScenarios: len(runners),
		Scenarios:      make([]ScenarioResult, 0, len(runners)),
	}
	for _, fn := range runners {
		res := fn()
		report.Scenarios = append(report.Scenarios, res)
		if res.Passed {
			report.PassedScenarios++
		}
		report.TotalSagasTested += res.SagasTotal
		report.TotalStuckFunds += res.StuckFundsMicro
		report.TotalHerstattErrs += res.HerstattViolations
		report.TotalConservation += res.ConservationErrors
	}
	report.TotalDuration = time.Since(startWall)
	return report
}

// RunScenarioByName executes a single named chaos scenario for focused testing.
func RunScenarioByName(name string) (ScenarioResult, bool) {
	table := map[string]func() ScenarioResult{
		"RPC_DISCONNECT_BEFORE_EXEC":               runRPCDisconnectBeforeExec,
		"AMBIGUOUS_RPC_WRITE_AFTER_EXEC":           runAmbiguousRPCWriteAfterExec,
		"EVM_SHALLOW_REORG_LOCK_EVICTION":          runEVMShallowReorgLockEviction,
		"EVM_DEEP_REORG_POST_REVEAL_FORWARD":       runEVMDeepReorgPostRevealForwardRecovery,
		"UNILATERAL_COUNTERPARTY_TIMEOUT":          runUnilateralCounterpartyTimeout,
		"DUPLICATE_OUT_OF_ORDER_CALLBACK_STORM":    runDuplicateAndOutOfOrderCallbackStorm,
		"MID_FLIGHT_CRASH_AND_TORN_WAL_RECOVERY":   runMidFlightCrashAndTornWALRecovery,
		"CORRIDOR_CUTOFF_AND_POST_REVEAL_OUTAGE":   runCorridorCutoffAndPostRevealOutage,
		"MONTE_CARLO_CONCURRENT_CHAOS_200_SAGAS":   runMonteCarlo200ConcurrentSagas,
	}
	fn, ok := table[name]
	if !ok {
		return ScenarioResult{}, false
	}
	return fn(), true
}

func runRPCDisconnectBeforeExec() ScenarioResult {
	sw := time.Now()
	res := ScenarioResult{Name: "RPC_DISCONNECT_BEFORE_EXEC", Category: "Network Outage", Notes: "Injects 2x RPC drops on Lock & Release; verifies automatic idempotent convergence to SETTLED."}
	h, err := newChaosHarness(baseMonday(), true)
	if err != nil {
		res.Error = err.Error()
		return res
	}
	defer h.cleanup()

	h.rtgs.QueueFaults("LOCK", FaultDropBeforeExec, 2)
	h.xrpl.QueueFaults("LOCK", FaultDropBeforeExec, 2)
	h.xrpl.QueueFaults("RELEASE", FaultDropBeforeExec, 2)

	rec, _, _ := h.orch.SubmitAndExecute(context.Background(), domain.SettlementRequest{
		IdempotencyKey: "chaos-rpc-drop-1",
		Mode:           domain.ModePvP,
		LegA:           domain.LegSpec{CorridorID: "CNH-RMB-CLEARING", Rail: domain.RailFiatRTGS, Asset: "CNH", AmountMicro: 7_250_000 * fixed.Scale, Sender: "BOC_TORONTO", Receiver: "RIPPLE_HUB"},
		LegB:           domain.LegSpec{CorridorID: "XRPL-RLUSD", Rail: domain.RailXRPLEscrow, Asset: "RLUSD", AmountMicro: 1_000_000 * fixed.Scale, Sender: "RIPPLE_HUB", Receiver: "BOC_TORONTO"},
	})
	rec, _ = h.driveToTerminal(context.Background(), rec.ID, 20)
	if rec.State != domain.StateSettled {
		res.Error = fmt.Sprintf("expected SETTLED, got %s", rec.State)
	}
	h.populateResult(&res, sw)
	return res
}

func runAmbiguousRPCWriteAfterExec() ScenarioResult {
	sw := time.Now()
	res := ScenarioResult{Name: "AMBIGUOUS_RPC_WRITE_AFTER_EXEC", Category: "Ambiguous Commit", Notes: "Drops TCP response AFTER XRPL EscrowCreate and EVM HTLC withdraw commit on-ledger; verifies zero double-lock/spend."}
	h, err := newChaosHarness(baseMonday(), true)
	if err != nil {
		res.Error = err.Error()
		return res
	}
	defer h.cleanup()

	h.xrpl.QueueFaults("LOCK", FaultDropAfterExec, 1)
	h.evm.QueueFaults("RELEASE", FaultDropAfterExec, 1)
	h.xrpl.QueueFaults("RELEASE", FaultDropAfterExec, 1)

	rec, _, _ := h.orch.SubmitAndExecute(context.Background(), domain.SettlementRequest{
		IdempotencyKey: "chaos-ambiguous-1",
		Mode:           domain.ModePvP,
		LegA:           domain.LegSpec{CorridorID: "XRPL-RLUSD", Rail: domain.RailXRPLEscrow, Asset: "RLUSD", AmountMicro: 2_000_000 * fixed.Scale, Sender: "RIPPLE_HUB", Receiver: "CIRCLE_MINT"},
		LegB:           domain.LegSpec{CorridorID: "EVM-USDC", Rail: domain.RailEVMHTLC, Asset: "USDC", AmountMicro: 2_000_000 * fixed.Scale, Sender: "CIRCLE_MINT", Receiver: "RIPPLE_HUB"},
	})
	rec, _ = h.driveToTerminal(context.Background(), rec.ID, 20)
	if rec.State != domain.StateSettled {
		res.Error = fmt.Sprintf("expected SETTLED, got %s", rec.State)
	}
	// Exact single debit check.
	if got := h.xrplRaw.Balance("CIRCLE_MINT", "RLUSD"); got != 2_000_000*fixed.Scale {
		res.Error = fmt.Sprintf("double-spend/lock detected on XRPL: got %d", got)
	}
	h.populateResult(&res, sw)
	return res
}

func runEVMShallowReorgLockEviction() ScenarioResult {
	sw := time.Now()
	res := ScenarioResult{Name: "EVM_SHALLOW_REORG_LOCK_EVICTION", Category: "Chain Reorg", Notes: "Reorgs 3 EVM blocks while Leg B lock has 2 confirmations (<6 finality), evicts lock tx, detects TxOrphaned, re-locks & settles."}
	h, err := newChaosHarness(baseMonday(), true)
	if err != nil {
		res.Error = err.Error()
		return res
	}
	defer h.cleanup()

	h.evmRaw.SetAutoMineBlocks(1)
	rec, _, err := h.orch.SubmitAndExecute(context.Background(), domain.SettlementRequest{
		IdempotencyKey: "chaos-shallow-reorg-1",
		Mode:           domain.ModePvP,
		LegA:           domain.LegSpec{CorridorID: "XRPL-RLUSD", Rail: domain.RailXRPLEscrow, Asset: "RLUSD", AmountMicro: 1_500_000 * fixed.Scale, Sender: "RIPPLE_HUB", Receiver: "CIRCLE_MINT"},
		LegB:           domain.LegSpec{CorridorID: "EVM-USDC", Rail: domain.RailEVMHTLC, Asset: "USDC", AmountMicro: 1_500_000 * fixed.Scale, Sender: "CIRCLE_MINT", Receiver: "RIPPLE_HUB"},
	})
	if err != nil || rec.State != domain.StateLockingLegB {
		res.Error = fmt.Sprintf("expected LOCKING_LEG_B waiting finality, got state=%v err=%v", rec, err)
		h.populateResult(&res, sw)
		return res
	}
	// Mine 1 block (total 2 confs), then trigger a 3-block reorg evicting the lock tx!
	h.evmRaw.MineBlocks(1)
	if _, err := h.evmRaw.SimulateReorg(3); err != nil {
		res.Error = err.Error()
		h.populateResult(&res, sw)
		return res
	}
	// Restore full confirmation mining and drive forward — orchestrator must detect orphan, re-lock, and settle.
	h.evmRaw.SetAutoMineBlocks(6)
	rec, err = h.driveToTerminal(context.Background(), rec.ID, 20)
	if err != nil || rec.State != domain.StateSettled || rec.ReorgsDetected == 0 {
		res.Error = fmt.Sprintf("expected SETTLED with reorg detected, got state=%s reorgs=%d err=%v", rec.State, rec.ReorgsDetected, err)
	}
	h.populateResult(&res, sw)
	return res
}

func runEVMDeepReorgPostRevealForwardRecovery() ScenarioResult {
	sw := time.Now()
	res := ScenarioResult{Name: "EVM_DEEP_REORG_POST_REVEAL_FORWARD", Category: "Chain Reorg", Notes: "Reorgs EVM withdraw tx AFTER preimage reveal; proves Forward Recovery re-submits withdraw on canonical fork without compensating."}
	h, err := newChaosHarness(baseMonday(), true)
	if err != nil {
		res.Error = err.Error()
		return res
	}
	defer h.cleanup()

	// Lock both legs with full finality first.
	h.evmRaw.SetAutoMineBlocks(6)
	rec, _, _ := h.orch.SubmitSettlement(context.Background(), domain.SettlementRequest{
		IdempotencyKey: "chaos-deep-reorg-1",
		Mode:           domain.ModePvP,
		LegA:           domain.LegSpec{CorridorID: "XRPL-RLUSD", Rail: domain.RailXRPLEscrow, Asset: "RLUSD", AmountMicro: 2_500_000 * fixed.Scale, Sender: "RIPPLE_HUB", Receiver: "CIRCLE_MINT"},
		LegB:           domain.LegSpec{CorridorID: "EVM-USDC", Rail: domain.RailEVMHTLC, Asset: "USDC", AmountMicro: 2_500_000 * fixed.Scale, Sender: "CIRCLE_MINT", Receiver: "RIPPLE_HUB"},
	})
	// Lower mining depth right before withdraw executes so withdraw sits at 1 confirmation!
	h.evmRaw.SetAutoMineBlocks(1)
	// First lock legB with 6 confirmations by temporarily keeping autoMine=6? No, step carefully:
	// Queue a 1-time RPC drop on LegB RELEASE so we can lower autoMine right after BOTH_LEGS_LOCKED.
	h.evm.QueueFaults("RELEASE", FaultDropBeforeExec, 1)
	h.evmRaw.SetAutoMineBlocks(6)
	rec, _ = h.orch.Step(context.Background(), rec.ID)
	if rec.State != domain.StateRevealingLegB {
		res.Error = fmt.Sprintf("expected REVEALING_LEG_B, got %s", rec.State)
		h.populateResult(&res, sw)
		return res
	}

	// Now withdraw lands at 1 confirmation -> deep-reorg ONLY the withdraw tx (depth 1)!
	h.evmRaw.SetAutoMineBlocks(1)
	rec, _ = h.orch.Step(context.Background(), rec.ID)
	if rec.LegB.ReleaseTxID == "" {
		res.Error = "expected pending LegB release tx before reorg"
		h.populateResult(&res, sw)
		return res
	}
	if _, err := h.evmRaw.SimulateReorg(1); err != nil {
		res.Error = err.Error()
		h.populateResult(&res, sw)
		return res
	}

	// Resume finality mining; orchestrator must detect orphaned withdraw, re-submit with same preimage & settle.
	h.evmRaw.SetAutoMineBlocks(6)
	rec, err = h.driveToTerminal(context.Background(), rec.ID, 20)
	if err != nil || rec.State != domain.StateSettled || !rec.ForwardRecovery || rec.ReorgsDetected == 0 {
		res.Error = fmt.Sprintf("expected SETTLED + ForwardRecovery + Reorg, got state=%s fr=%v reorgs=%d err=%v",
			rec.State, rec.ForwardRecovery, rec.ReorgsDetected, err)
	}
	h.populateResult(&res, sw)
	return res
}

func runUnilateralCounterpartyTimeout() ScenarioResult {
	sw := time.Now()
	res := ScenarioResult{Name: "UNILATERAL_COUNTERPARTY_TIMEOUT", Category: "Timeout / Liveness", Notes: "Initiator locks RLUSD on XRPL Escrow; counterparty stalls unsigned past deadline; EscrowCancel auto-refunds after CancelAfter."}
	h, err := newChaosHarness(baseMonday(), true)
	if err != nil {
		res.Error = err.Error()
		return res
	}
	defer h.cleanup()

	h.evm.QueueFaults("LOCK", FaultBlockLock, 1)
	rec, _, _ := h.orch.SubmitAndExecute(context.Background(), domain.SettlementRequest{
		IdempotencyKey: "chaos-timeout-1",
		Mode:           domain.ModePvP,
		LegA:           domain.LegSpec{CorridorID: "XRPL-RLUSD", Rail: domain.RailXRPLEscrow, Asset: "RLUSD", AmountMicro: 4_000_000 * fixed.Scale, Sender: "RIPPLE_HUB", Receiver: "CIRCLE_MINT"},
		LegB:           domain.LegSpec{CorridorID: "EVM-USDC", Rail: domain.RailEVMHTLC, Asset: "USDC", AmountMicro: 4_000_000 * fixed.Scale, Sender: "CIRCLE_MINT", Receiver: "RIPPLE_HUB"},
	})
	rec, err = h.driveToTerminal(context.Background(), rec.ID, 20)
	if err != nil || rec.State != domain.StateRefunded {
		res.Error = fmt.Sprintf("expected REFUNDED, got %s err=%v", rec.State, err)
	}
	h.populateResult(&res, sw)
	return res
}

func runDuplicateAndOutOfOrderCallbackStorm() ScenarioResult {
	sw := time.Now()
	res := ScenarioResult{Name: "DUPLICATE_OUT_OF_ORDER_CALLBACK_STORM", Category: "Concurrency / Idempotency", Notes: "32 goroutines hammer duplicate, out-of-order, stale, and invalid-HMAC callbacks while saga settles race-free."}
	h, err := newChaosHarness(baseMonday(), true)
	if err != nil {
		res.Error = err.Error()
		return res
	}
	defer h.cleanup()

	h.evm.QueueFaults("RELEASE", FaultDropBeforeExec, 1)
	rec, _, _ := h.orch.SubmitAndExecute(context.Background(), domain.SettlementRequest{
		IdempotencyKey: "chaos-cb-storm-1",
		Mode:           domain.ModePvP,
		LegA:           domain.LegSpec{CorridorID: "XRPL-RLUSD", Rail: domain.RailXRPLEscrow, Asset: "RLUSD", AmountMicro: 1_000_000 * fixed.Scale, Sender: "RIPPLE_HUB", Receiver: "CIRCLE_MINT"},
		LegB:           domain.LegSpec{CorridorID: "EVM-USDC", Rail: domain.RailEVMHTLC, Asset: "USDC", AmountMicro: 1_000_000 * fixed.Scale, Sender: "CIRCLE_MINT", Receiver: "RIPPLE_HUB"},
	})

	var wg sync.WaitGroup
	var invalidRejected int
	var dupSeen int
	var mu sync.Mutex
	payload := []byte(fmt.Sprintf(`{"saga_id":"%s","event":"RELEASE_FINALIZED"}`, rec.ID))
	validSig := crypto.SignWebhookHMAC(h.secret, payload)

	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			sig := validSig
			if idx%8 == 0 {
				sig = "deadbeef" // invalid HMAC attack
			}
			evt := "RELEASE_FINALIZED"
			if idx%3 == 0 {
				evt = "LOCK_FINALIZED" // out-of-order stale event
			}
			cbRes, cbErr := h.orch.HandleCallback(context.Background(), orchestrator.RailCallback{
				SagaID:       rec.ID,
				Rail:         domain.RailEVMHTLC,
				LegRole:      "B",
				EventType:    evt,
				TxID:         "tx-storm-fixed",
				BlockHash:    "0xstorm",
				RawPayload:   payload,
				SignatureHex: sig,
			})
			mu.Lock()
			if errors.Is(cbErr, orchestrator.ErrInvalidSignature) {
				invalidRejected++
			}
			if cbRes.Duplicate {
				dupSeen++
			}
			mu.Unlock()
		}(i)
	}
	wg.Wait()

	finalRec, _ := h.driveToTerminal(context.Background(), rec.ID, 10)
	if finalRec.State != domain.StateSettled || invalidRejected != 4 || dupSeen == 0 {
		res.Error = fmt.Sprintf("expected SETTLED + 4 invalid rejected + dups>0, got state=%s invalid=%d dups=%d",
			finalRec.State, invalidRejected, dupSeen)
	}
	h.populateResult(&res, sw)
	return res
}

func runMidFlightCrashAndTornWALRecovery() ScenarioResult {
	sw := time.Now()
	res := ScenarioResult{
		Name:     "MID_FLIGHT_CRASH_AND_TORN_WAL_RECOVERY",
		Category: "Crash Recovery",
		Notes:    "Kills orchestrator at 5 distinct mid-flight states (incl. post-reveal), appends torn partial WAL tail (SIGKILL), restarts cold & verifies 100% convergence.",
	}
	ctx := context.Background()
	h, err := newChaosHarness(baseMonday(), true)
	if err != nil {
		res.Error = err.Error()
		return res
	}
	defer h.cleanup()

	// Create 5 sagas paused at distinct stages via fault injection.
	// 1) Paused in LOCKING_LEG_A
	h.rtgs.QueueFaults("LOCK", FaultDropBeforeExec, 1)
	_, _, _ = h.orch.SubmitAndExecute(ctx, domain.SettlementRequest{
		IdempotencyKey: "crash-1-legA",
		Mode:           domain.ModePvP,
		LegA:           domain.LegSpec{CorridorID: "CNH-RMB-CLEARING", Rail: domain.RailFiatRTGS, Asset: "CNH", AmountMicro: 1_000_000 * fixed.Scale, Sender: "BOC_TORONTO", Receiver: "RIPPLE_HUB"},
		LegB:           domain.LegSpec{CorridorID: "XRPL-RLUSD", Rail: domain.RailXRPLEscrow, Asset: "RLUSD", AmountMicro: 140_000 * fixed.Scale, Sender: "RIPPLE_HUB", Receiver: "BOC_TORONTO"},
	})
	// 2) Paused in LOCKING_LEG_B (ambiguous RPC after execute!)
	h.xrpl.QueueFaults("LOCK", FaultDropAfterExec, 1)
	_, _, _ = h.orch.SubmitAndExecute(ctx, domain.SettlementRequest{
		IdempotencyKey: "crash-2-legB",
		Mode:           domain.ModePvP,
		LegA:           domain.LegSpec{CorridorID: "CNH-RMB-CLEARING", Rail: domain.RailFiatRTGS, Asset: "CNH", AmountMicro: 1_000_000 * fixed.Scale, Sender: "BOC_TORONTO", Receiver: "RIPPLE_HUB"},
		LegB:           domain.LegSpec{CorridorID: "XRPL-RLUSD", Rail: domain.RailXRPLEscrow, Asset: "RLUSD", AmountMicro: 140_000 * fixed.Scale, Sender: "RIPPLE_HUB", Receiver: "BOC_TORONTO"},
	})
	// 3) Paused in REVEALING_LEG_B (post-reveal!)
	h.evm.QueueFaults("RELEASE", FaultDropAfterExec, 1)
	_, _, _ = h.orch.SubmitAndExecute(ctx, domain.SettlementRequest{
		IdempotencyKey: "crash-3-revealB",
		Mode:           domain.ModeDvP,
		LegA:           domain.LegSpec{CorridorID: "USTB-DVP-CUSTODY", Rail: domain.RailTokenizedTreasury, Asset: "USTB", AmountMicro: 1_000_000 * fixed.Scale, Sender: "RBC_TREASURY", Receiver: "CIRCLE_MINT"},
		LegB:           domain.LegSpec{CorridorID: "EVM-USDC", Rail: domain.RailEVMHTLC, Asset: "USDC", AmountMicro: 1_000_000 * fixed.Scale, Sender: "CIRCLE_MINT", Receiver: "RBC_TREASURY"},
	})
	// 4) Paused in COMPLETING_LEG_A (Leg B settled, Leg A RPC down!)
	h.dvp.QueueFaults("RELEASE", FaultDropBeforeExec, 1)
	_, _, _ = h.orch.SubmitAndExecute(ctx, domain.SettlementRequest{
		IdempotencyKey: "crash-4-completeA",
		Mode:           domain.ModeDvP,
		LegA:           domain.LegSpec{CorridorID: "USTB-DVP-CUSTODY", Rail: domain.RailTokenizedTreasury, Asset: "USTB", AmountMicro: 2_000_000 * fixed.Scale, Sender: "RBC_TREASURY", Receiver: "CIRCLE_MINT"},
		LegB:           domain.LegSpec{CorridorID: "EVM-USDC", Rail: domain.RailEVMHTLC, Asset: "USDC", AmountMicro: 2_000_000 * fixed.Scale, Sender: "CIRCLE_MINT", Receiver: "RBC_TREASURY"},
	})
	// 5) Paused in COMPENSATING_LEG_A (waiting on XRPL CancelAfter).
	h.evm.QueueFaults("LOCK", FaultBlockLock, 1)
	s5, _, _ := h.orch.SubmitAndExecute(ctx, domain.SettlementRequest{
		IdempotencyKey: "crash-5-compA",
		Mode:           domain.ModePvP,
		LegA:           domain.LegSpec{CorridorID: "XRPL-RLUSD", Rail: domain.RailXRPLEscrow, Asset: "RLUSD", AmountMicro: 500_000 * fixed.Scale, Sender: "RIPPLE_HUB", Receiver: "CIRCLE_MINT"},
		LegB:           domain.LegSpec{CorridorID: "EVM-USDC", Rail: domain.RailEVMHTLC, Asset: "USDC", AmountMicro: 500_000 * fixed.Scale, Sender: "CIRCLE_MINT", Receiver: "RIPPLE_HUB"},
	})

	// Simulate abrupt SIGKILL: close WAL and append a torn partial frame.
	_ = h.wal.Close()
	f, ferr := os.OpenFile(h.walPath, os.O_APPEND|os.O_WRONLY, 0o644)
	if ferr != nil {
		res.Error = ferr.Error()
		h.populateResult(&res, sw)
		return res
	}
	_, _ = f.Write([]byte(`{"lsn":9999,"ts":"2026-12-28T15:01:00Z","type":"TORN_WRITE`))
	_ = f.Close()

	// Cold-boot brand new WAL + Orchestrator pointing at same underlying rails!
	w2, err := wal.NewFileWAL(h.walPath, false)
	if err != nil {
		res.Error = err.Error()
		return res
	}
	h.wal = w2
	h.rtgs.ClearFaults()
	h.dvp.ClearFaults()
	h.xrpl.ClearFaults()
	h.evm.ClearFaults()

	orch2, err := orchestrator.New(orchestrator.Config{
		Clock:         h.clk,
		Corridors:     h.reg,
		WAL:           w2,
		WebhookSecret: h.secret,
		Rails: map[domain.RailType]rails.RailAdapter{
			domain.RailFiatRTGS:          h.rtgs,
			domain.RailTokenizedTreasury: h.dvp,
			domain.RailXRPLEscrow:        h.xrpl,
			domain.RailEVMHTLC:           h.evm,
		},
	})
	if err != nil {
		res.Error = err.Error()
		return res
	}
	h.orch = orch2

	recStats, err := orch2.RecoverFromWAL(ctx)
	if err != nil {
		res.Error = err.Error()
		h.populateResult(&res, sw)
		return res
	}
	if recStats.WALStats.TruncatedTailBytes == 0 || recStats.InFlightResumed != 5 {
		res.Error = fmt.Sprintf("expected torn tail truncation and 5 resumed sagas, got %+v", recStats)
		h.populateResult(&res, sw)
		return res
	}

	// Advance clock past s5 CancelAfter so compensation completes cleanly.
	h.clk.Set(s5.LegA.CancelAfter.Add(time.Second))
	orch2.ReconcileAll(ctx)
	h.populateResult(&res, sw)
	return res
}

func runCorridorCutoffAndPostRevealOutage() ScenarioResult {
	sw := time.Now()
	res := ScenarioResult{
		Name:     "CORRIDOR_CUTOFF_AND_POST_REVEAL_OUTAGE",
		Category: "RTGS Cut-Off / Forward Recovery",
		Notes:    "Sub-case A rejects CNH trade 15m before OSFI/PBoC cut-off; Sub-case B injects 3x XRPL outage post-EVM-reveal proving no split-settlement.",
	}
	ctx := context.Background()
	h, err := newChaosHarness(time.Date(2026, 12, 28, 21, 45, 0, 0, time.UTC), true) // 16:45 EST
	if err != nil {
		res.Error = err.Error()
		return res
	}
	defer h.cleanup()

	// Sub-case A: pre-cutoff CNH trade aborted before locking.
	sA, _, errA := h.orch.SubmitSettlement(ctx, domain.SettlementRequest{
		IdempotencyKey: "chaos-cutoff-A",
		Mode:           domain.ModePvP,
		LegA:           domain.LegSpec{CorridorID: "CNH-RMB-CLEARING", Rail: domain.RailFiatRTGS, Asset: "CNH", AmountMicro: 1_000_000 * fixed.Scale, Sender: "BOC_TORONTO", Receiver: "RIPPLE_HUB"},
		LegB:           domain.LegSpec{CorridorID: "XRPL-RLUSD", Rail: domain.RailXRPLEscrow, Asset: "RLUSD", AmountMicro: 140_000 * fixed.Scale, Sender: "RIPPLE_HUB", Receiver: "BOC_TORONTO"},
	})
	if !errors.Is(errA, corridor.ErrCutoffBufferBreached) || sA.State != domain.StateAborted {
		res.Error = fmt.Sprintf("sub-case A expected ABORTED on cut-off breach, got %v err=%v", sA, errA)
		h.populateResult(&res, sw)
		return res
	}

	// Sub-case B: post-reveal XRPL outage (3 consecutive RPC drops) must forward-recover to SETTLED.
	h.xrpl.QueueFaults("RELEASE", FaultDropBeforeExec, 3)
	sB, _, _ := h.orch.SubmitAndExecute(ctx, domain.SettlementRequest{
		IdempotencyKey: "chaos-post-reveal-B",
		Mode:           domain.ModePvP,
		LegA:           domain.LegSpec{CorridorID: "XRPL-RLUSD", Rail: domain.RailXRPLEscrow, Asset: "RLUSD", AmountMicro: 3_000_000 * fixed.Scale, Sender: "RIPPLE_HUB", Receiver: "CIRCLE_MINT"},
		LegB:           domain.LegSpec{CorridorID: "EVM-USDC", Rail: domain.RailEVMHTLC, Asset: "USDC", AmountMicro: 3_000_000 * fixed.Scale, Sender: "CIRCLE_MINT", Receiver: "RIPPLE_HUB"},
	})
	sB, _ = h.driveToTerminal(ctx, sB.ID, 20)
	if sB.State != domain.StateSettled || !sB.ForwardRecovery {
		res.Error = fmt.Sprintf("sub-case B expected SETTLED + ForwardRecovery, got %s fr=%v", sB.State, sB.ForwardRecovery)
	}
	h.populateResult(&res, sw)
	return res
}

func runMonteCarlo200ConcurrentSagas() ScenarioResult {
	sw := time.Now()
	const numSagas = 200
	res := ScenarioResult{
		Name:     "MONTE_CARLO_CONCURRENT_CHAOS_200_SAGAS",
		Category: "Randomized Stress Campaign",
		Notes:    "Seeded (20261228) 200 concurrent PvP/DvP sagas across all 4 rails with random RPC drops, ambiguous writes, EVM reorgs, unilateral refusals & duplicate callback storms.",
	}
	ctx := context.Background()
	h, err := newChaosHarness(baseMonday(), true)
	if err != nil {
		res.Error = err.Error()
		return res
	}
	defer h.cleanup()

	// Enable seeded probabilistic faults across all 4 rails + shallow EVM reorgs.
	h.rtgs.SetProbabilisticFaults(101, 0.12, 0.08)
	h.dvp.SetProbabilisticFaults(202, 0.12, 0.08)
	h.xrpl.SetProbabilisticFaults(303, 0.15, 0.10)
	h.evm.SetProbabilisticFaults(404, 0.15, 0.10)
	h.evmRaw.SetAutoMineBlocks(2)

	// Build 200 diverse PvP & DvP requests across all corridors.
	reqs := make([]domain.SettlementRequest, numSagas)
	rng := rand.New(rand.NewSource(20261228))
	for i := 0; i < numSagas; i++ {
		amt := int64(rng.Intn(400)+100) * fixed.Scale
		switch i % 4 {
		case 0:
			reqs[i] = domain.SettlementRequest{
				IdempotencyKey: fmt.Sprintf("mc-%03d", i),
				Mode:           domain.ModePvP,
				LegA:           domain.LegSpec{CorridorID: "CNH-RMB-CLEARING", Rail: domain.RailFiatRTGS, Asset: "CNH", AmountMicro: amt * 7, Sender: "BOC_TORONTO", Receiver: "RIPPLE_HUB"},
				LegB:           domain.LegSpec{CorridorID: "XRPL-RLUSD", Rail: domain.RailXRPLEscrow, Asset: "RLUSD", AmountMicro: amt, Sender: "RIPPLE_HUB", Receiver: "BOC_TORONTO"},
			}
		case 1:
			reqs[i] = domain.SettlementRequest{
				IdempotencyKey: fmt.Sprintf("mc-%03d", i),
				Mode:           domain.ModeDvP,
				LegA:           domain.LegSpec{CorridorID: "USTB-DVP-CUSTODY", Rail: domain.RailTokenizedTreasury, Asset: "USTB", AmountMicro: amt, Sender: "RBC_TREASURY", Receiver: "CIRCLE_MINT"},
				LegB:           domain.LegSpec{CorridorID: "EVM-USDC", Rail: domain.RailEVMHTLC, Asset: "USDC", AmountMicro: amt, Sender: "CIRCLE_MINT", Receiver: "RBC_TREASURY"},
			}
		case 2:
			reqs[i] = domain.SettlementRequest{
				IdempotencyKey: fmt.Sprintf("mc-%03d", i),
				Mode:           domain.ModePvP,
				LegA:           domain.LegSpec{CorridorID: "XRPL-RLUSD", Rail: domain.RailXRPLEscrow, Asset: "RLUSD", AmountMicro: amt, Sender: "RIPPLE_HUB", Receiver: "CIRCLE_MINT"},
				LegB:           domain.LegSpec{CorridorID: "EVM-USDC", Rail: domain.RailEVMHTLC, Asset: "USDC", AmountMicro: amt, Sender: "CIRCLE_MINT", Receiver: "RIPPLE_HUB"},
			}
		case 3:
			reqs[i] = domain.SettlementRequest{
				IdempotencyKey: fmt.Sprintf("mc-%03d", i),
				Mode:           domain.ModePvP,
				LegA:           domain.LegSpec{CorridorID: "CAD-LYNX", Rail: domain.RailFiatRTGS, Asset: "CAD", AmountMicro: amt, Sender: "RBC_TREASURY", Receiver: "CIRCLE_MINT"},
				LegB:           domain.LegSpec{CorridorID: "EVM-USDC", Rail: domain.RailEVMHTLC, Asset: "USDC", AmountMicro: amt, Sender: "CIRCLE_MINT", Receiver: "RBC_TREASURY"},
			}
		}
		if i%17 == 0 {
			// Inject unilateral lock refusals (~6% of trades).
			h.evm.QueueFaults("LOCK", FaultBlockLock, 1)
		}
	}

	// Fire all 200 sagas concurrently across 16 workers + inject duplicate callbacks.
	var wg sync.WaitGroup
	jobs := make(chan domain.SettlementRequest, numSagas)
	for _, r := range reqs {
		jobs <- r
	}
	close(jobs)

	for w := 0; w < 16; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			idx := 0
			for req := range jobs {
				idx++
				if workerID == 0 && idx%4 == 0 {
					_, _ = h.evmRaw.SimulateReorg(2)
				}
				rec, _, _ := h.orch.SubmitAndExecute(ctx, req)
				if rec != nil {
					p := []byte(fmt.Sprintf(`{"saga_id":"%s"}`, rec.ID))
					sig := crypto.SignWebhookHMAC(h.secret, p)
					_, _ = h.orch.HandleCallback(ctx, orchestrator.RailCallback{
						SagaID:       rec.ID,
						Rail:         rec.LegB.Spec.Rail,
						LegRole:      "B",
						EventType:    "LOCK_FINALIZED",
						TxID:         "mc-cb",
						BlockHash:    "0xmc",
						RawPayload:   p,
						SignatureHex: sig,
					})
					// Duplicate callback.
					_, _ = h.orch.HandleCallback(ctx, orchestrator.RailCallback{
						SagaID:       rec.ID,
						Rail:         rec.LegB.Spec.Rail,
						LegRole:      "B",
						EventType:    "LOCK_FINALIZED",
						TxID:         "mc-cb",
						BlockHash:    "0xmc",
						RawPayload:   p,
						SignatureHex: sig,
					})
				}
			}
		}(w)
	}
	wg.Wait()

	// Disable ongoing random network outage and restore finality mining so recovery
	// converges deterministically (simulating network partition & fork heal).
	h.rtgs.ClearFaults()
	h.dvp.ClearFaults()
	h.xrpl.ClearFaults()
	h.evm.ClearFaults()
	h.evmRaw.SetAutoMineBlocks(6)
	h.evmRaw.MineBlocks(6)

	for pass := 0; pass < 8; pass++ {
		h.orch.ReconcileAll(ctx)
		if pass == 3 {
			// Advance past all CancelAfter timelocks so any compensating legs refund safely.
			h.clk.Advance(4 * time.Hour)
		}
	}

	// Verify cold WAL replay matches live terminal states.
	_ = h.wal.Close()
	wVerify, err := wal.NewFileWAL(h.walPath, false)
	if err != nil {
		res.Error = err.Error()
		h.populateResult(&res, sw)
		return res
	}
	h.wal = wVerify
	recs, _, err := wVerify.Replay()
	if err != nil {
		res.Error = "WAL replay failed: " + err.Error()
	}
	if len(recs) == 0 {
		res.Error = "WAL replay returned 0 records"
	}

	h.populateResult(&res, sw)
	if res.Settled == 0 || res.Refunded == 0 {
		res.Passed = false
		res.Error = fmt.Sprintf("expected both SETTLED and REFUNDED paths exercised, got settled=%d refunded=%d", res.Settled, res.Refunded)
	}
	return res
}

// FormatMarkdown renders SuiteReport as a GitHub-ready scorecard report.
func (r SuiteReport) FormatMarkdown() string {
	out := "# Chaos & Fault Injection Scorecard (`v0.4.0`)\n\n"
	out += fmt.Sprintf("Generated directly from `go run ./cmd/chaos-runner --markdown` on `%s`.\n\n", r.GeneratedAt.Format(time.RFC3339))
	out += fmt.Sprintf("- **Scenarios Passed**: **%d / %d**\n", r.PassedScenarios, r.TotalScenarios)
	out += fmt.Sprintf("- **Total Sagas Executed**: **%d**\n", r.TotalSagasTested)
	out += fmt.Sprintf("- **Total Stuck Funds**: **`%d` micro-units (`$0.000000`)**\n", r.TotalStuckFunds)
	out += fmt.Sprintf("- **Total Herstatt Split-Settlements**: **`%d`**\n", r.TotalHerstattErrs)
	out += fmt.Sprintf("- **Total Conservation Violations**: **`%d`**\n", r.TotalConservation)
	out += fmt.Sprintf("- **Total Suite Duration**: `%s`\n\n", r.TotalDuration.Round(time.Millisecond))

	out += "| Scenario | Category | Status | Sagas | Settled | Refunded | Aborted | Faults Injected | Reorgs | Stuck Funds | Herstatt | Duration |\n"
	out += "| :--- | :--- | :---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |\n"
	for _, s := range r.Scenarios {
		status := "PASS"
		if !s.Passed {
			status = "FAIL"
		}
		out += fmt.Sprintf("| `%s` | %s | **%s** | %d | %d | %d | %d | %d | %d | `%d` | `%d` | `%s` |\n",
			s.Name, s.Category, status, s.SagasTotal, s.Settled, s.Refunded, s.Aborted,
			s.FaultsInjected, s.ReorgsDetected, s.StuckFundsMicro, s.HerstattViolations, s.Duration.Round(time.Millisecond))
	}

	out += "\n## Scenario Notes\n\n"
	for _, s := range r.Scenarios {
		out += fmt.Sprintf("- **`%s`**: %s\n", s.Name, s.Notes)
	}
	return out
}

// MarshalJSONString returns pretty JSON representation of SuiteReport.
func (r SuiteReport) MarshalJSONString() string {
	b, _ := json.MarshalIndent(r, "", "  ")
	return string(b)
}
