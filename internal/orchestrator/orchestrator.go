// Package orchestrator implements a 64-shard, WAL-backed distributed Saga
// coordinator for cross-border PvP and DvP atomic settlement across Fiat RTGS,
// Tokenized Treasury DvP, XRPL Crypto-Condition Escrow, and EVM HTLC rails.
package orchestrator

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/fnv"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/clock"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/corridor"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/crypto"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/domain"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/idempotency"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/rails"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/saga"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/wal"
)

const shardCount = 64

var (
	// ErrSagaNotFound indicates the requested saga ID does not exist.
	ErrSagaNotFound = errors.New("orchestrator: saga not found")
	// ErrRailNotConfigured indicates no adapter is registered for a leg's rail.
	ErrRailNotConfigured = errors.New("orchestrator: rail adapter not configured")
	// ErrInvalidSignature indicates an invalid webhook HMAC-SHA256 signature.
	ErrInvalidSignature = errors.New("orchestrator: invalid webhook HMAC signature")
	// ErrInvalidSettlementRequest indicates malformed request fields.
	ErrInvalidSettlementRequest = errors.New("orchestrator: invalid settlement request")
	// ErrCounterpartyUnsigned represents unilateral counterparty refusal/timeout on Leg B.
	ErrCounterpartyUnsigned = errors.New("orchestrator: counterparty did not sign Leg B lock")
)

// Config configures an Orchestrator instance.
type Config struct {
	Clock         clock.Clock
	Corridors     *corridor.Registry
	WAL           *wal.WAL
	Policy        crypto.TimelockPolicy
	Rails         map[domain.RailType]rails.RailAdapter
	WebhookSecret []byte
	DefaultLockTO time.Duration // Default counterparty Leg B lock timeout (default 15m).
}

type sagaShard struct {
	mu    sync.RWMutex
	sagas map[string]*domain.SagaRecord
}

// RecoveryStats summarizes WAL cold-start recovery.
type RecoveryStats struct {
	WALStats        wal.ReplayStats
	HydratedSagas   int
	InFlightResumed int
	SettledAfter    int
	RefundedAfter   int
	AbortedAfter    int
}

// RailCallback models an asynchronous webhook/event notification from a rail.
type RailCallback struct {
	SagaID       string
	Rail         domain.RailType
	LegRole      string // "A" or "B"
	EventType    string // "LOCK_FINALIZED", "RELEASE_FINALIZED", "REFUND_FINALIZED", "REORG_DETECTED"
	TxID         string
	LockID       string
	BlockHash    string
	PreimageHex  string
	RawPayload   []byte
	SignatureHex string
}

// CallbackResult describes how a rail callback was processed.
type CallbackResult struct {
	Accepted  bool              `json:"accepted"`
	Duplicate bool              `json:"duplicate"`
	Ignored   bool              `json:"ignored"`
	State     domain.SagaState  `json:"state,omitempty"`
}

// MetricsSnapshot exports atomic operational counters for Prometheus scraping.
type MetricsSnapshot struct {
	Submitted           uint64
	Settled             uint64
	Refunded            uint64
	Aborted             uint64
	ForwardRecoveries   uint64
	ReorgsDetected      uint64
	DuplicateCallbacks  uint64
	RPCRetries          uint64
}

// Orchestrator coordinates atomic PvP/DvP sagas across multiple clearing rails.
type Orchestrator struct {
	clk           clock.Clock
	corridors     *corridor.Registry
	wal           *wal.WAL
	idem          *idempotency.Store
	policy        crypto.TimelockPolicy
	rails         map[domain.RailType]rails.RailAdapter
	webhookSecret []byte
	defaultLockTO time.Duration

	shards  [shardCount]*sagaShard
	idSeq   atomic.Uint64
	metrics struct {
		submitted          atomic.Uint64
		settled            atomic.Uint64
		refunded           atomic.Uint64
		aborted            atomic.Uint64
		forwardRecoveries  atomic.Uint64
		reorgsDetected     atomic.Uint64
		duplicateCallbacks atomic.Uint64
		rpcRetries         atomic.Uint64
	}
}

// New constructs a new sharded Orchestrator.
func New(cfg Config) (*Orchestrator, error) {
	if cfg.Clock == nil {
		cfg.Clock = clock.RealClock{}
	}
	if cfg.Corridors == nil {
		cfg.Corridors = corridor.DefaultRegistry()
	}
	if cfg.WAL == nil {
		cfg.WAL = wal.NewMemoryWAL()
	}
	if cfg.Policy.MinStagger == 0 {
		cfg.Policy = crypto.DefaultTimelockPolicy()
	}
	if cfg.DefaultLockTO <= 0 {
		cfg.DefaultLockTO = 15 * time.Minute
	}
	railMap := make(map[domain.RailType]rails.RailAdapter, len(cfg.Rails))
	for k, v := range cfg.Rails {
		railMap[k] = v
	}

	o := &Orchestrator{
		clk:           cfg.Clock,
		corridors:     cfg.Corridors,
		wal:           cfg.WAL,
		idem:          idempotency.NewStore(),
		policy:        cfg.Policy,
		rails:         railMap,
		webhookSecret: append([]byte(nil), cfg.WebhookSecret...),
		defaultLockTO: cfg.DefaultLockTO,
	}
	for i := range o.shards {
		o.shards[i] = &sagaShard{sagas: make(map[string]*domain.SagaRecord)}
	}
	return o, nil
}

// Metrics returns a point-in-time copy of all operational counters.
func (o *Orchestrator) Metrics() MetricsSnapshot {
	return MetricsSnapshot{
		Submitted:          o.metrics.submitted.Load(),
		Settled:            o.metrics.settled.Load(),
		Refunded:           o.metrics.refunded.Load(),
		Aborted:            o.metrics.aborted.Load(),
		ForwardRecoveries:  o.metrics.forwardRecoveries.Load(),
		ReorgsDetected:     o.metrics.reorgsDetected.Load(),
		DuplicateCallbacks: o.metrics.duplicateCallbacks.Load(),
		RPCRetries:         o.metrics.rpcRetries.Load(),
	}
}

// WALLastLSN returns the latest durably persisted WAL sequence number.
func (o *Orchestrator) WALLastLSN() uint64 {
	return o.wal.LastLSN()
}

// Corridors exposes the clearing corridor registry.
func (o *Orchestrator) Corridors() *corridor.Registry {
	return o.corridors
}

// Rails returns registered rail adapters keyed by RailType.
func (o *Orchestrator) Rails() map[domain.RailType]rails.RailAdapter {
	out := make(map[domain.RailType]rails.RailAdapter, len(o.rails))
	for k, v := range o.rails {
		out[k] = v
	}
	return out
}

// RecoverFromWAL replays the WAL, restores saga state & idempotency keys,
// advances the sequence generator past existing IDs, and reconciles all
// non-terminal sagas.
func (o *Orchestrator) RecoverFromWAL(ctx context.Context) (RecoveryStats, error) {
	records, walStats, err := o.wal.Replay()
	if err != nil {
		return RecoveryStats{WALStats: walStats}, err
	}

	rebuilt := make(map[string]*domain.SagaRecord)
	for _, r := range records {
		if err := saga.ApplyWALRecord(rebuilt, o.idem, r); err != nil {
			return RecoveryStats{WALStats: walStats}, err
		}
	}

	var maxSeq uint64
	var inFlight []string
	stats := RecoveryStats{
		WALStats:      walStats,
		HydratedSagas: len(rebuilt),
	}

	for id, rec := range rebuilt {
		sh := o.shardFor(id)
		sh.mu.Lock()
		sh.sagas[id] = rec
		sh.mu.Unlock()

		var parsed uint64
		if _, err := fmt.Sscanf(id, "sg_%d", &parsed); err == nil && parsed > maxSeq {
			maxSeq = parsed
		}

		o.metrics.submitted.Add(1)
		switch rec.State {
		case domain.StateSettled:
			o.metrics.settled.Add(1)
		case domain.StateRefunded:
			o.metrics.refunded.Add(1)
		case domain.StateAborted:
			o.metrics.aborted.Add(1)
		default:
			inFlight = append(inFlight, id)
		}
		if rec.ForwardRecovery {
			o.metrics.forwardRecoveries.Add(1)
		}
		if rec.ReorgsDetected > 0 {
			o.metrics.reorgsDetected.Add(rec.ReorgsDetected)
		}
	}
	if maxSeq > o.idSeq.Load() {
		o.idSeq.Store(maxSeq)
	}

	slices.Sort(inFlight)
	stats.InFlightResumed = len(inFlight)
	for _, id := range inFlight {
		rec, _ := o.Step(ctx, id)
		if rec == nil {
			continue
		}
		switch rec.State {
		case domain.StateSettled:
			stats.SettledAfter++
		case domain.StateRefunded:
			stats.RefundedAfter++
		case domain.StateAborted:
			stats.AbortedAfter++
		}
	}
	return stats, nil
}

// SubmitSettlement validates idempotency, corridor cut-offs, and asymmetric
// timelocks, persists the saga durably to the WAL, and returns the record.
// Call Execute or Step to drive the saga forward (or use SubmitAndExecute).
func (o *Orchestrator) SubmitSettlement(ctx context.Context, req domain.SettlementRequest) (*domain.SagaRecord, bool, error) {
	if err := o.validateRequest(req); err != nil {
		return nil, false, err
	}
	if _, ok := o.rails[req.LegA.Rail]; !ok {
		return nil, false, fmt.Errorf("%w: legA %s", ErrRailNotConfigured, req.LegA.Rail)
	}
	if _, ok := o.rails[req.LegB.Rail]; !ok {
		return nil, false, fmt.Errorf("%w: legB %s", ErrRailNotConfigured, req.LegB.Rail)
	}

	reqHash, err := idempotency.HashRequest(req)
	if err != nil {
		return nil, false, err
	}
	newID := fmt.Sprintf("sg_%06d", o.idSeq.Add(1))
	resolvedID, isReplay, err := o.idem.CheckOrReserve(req.IdempotencyKey, reqHash, newID)
	if err != nil {
		return nil, false, err
	}
	if isReplay {
		existing, gerr := o.GetSaga(resolvedID)
		if gerr != nil {
			return nil, true, gerr
		}
		return existing, true, nil
	}

	now := o.clk.Now()
	legACancel := req.LegACancelAfter
	legBCancel := req.LegBCancelAfter
	if legACancel.IsZero() && legBCancel.IsZero() {
		legACancel, legBCancel = crypto.ComputeSafeTimelocks(now, o.policy)
	}
	if err := crypto.ValidateTimelocks(now, legACancel, legBCancel, o.policy); err != nil {
		o.idem.Release(req.IdempotencyKey, newID)
		return nil, false, err
	}

	// Pre-validate clearing corridor cut-off windows BEFORE persisting locks.
	var cutoffErr error
	if _, err := o.corridors.CheckWindow(req.LegA.CorridorID, now); err != nil {
		cutoffErr = fmt.Errorf("legA corridor %s: %w", req.LegA.CorridorID, err)
	}
	if cutoffErr == nil {
		if _, err := o.corridors.CheckWindow(req.LegB.CorridorID, now); err != nil {
			cutoffErr = fmt.Errorf("legB corridor %s: %w", req.LegB.CorridorID, err)
		}
	}

	secret, err := crypto.GenerateSwapSecret()
	if err != nil {
		o.idem.Release(req.IdempotencyKey, newID)
		return nil, false, err
	}

	lockTimeout := req.LegBLockDeadline
	if lockTimeout.IsZero() {
		lockTimeout = now.Add(o.defaultLockTO)
	}
	if lockTimeout.After(legBCancel.Add(-o.policy.RevealSafetyMargin)) {
		lockTimeout = legBCancel.Add(-o.policy.RevealSafetyMargin)
	}

	uetr := corridor.GenerateUETR()
	rec := &domain.SagaRecord{
		ID:              newID,
		UETR:            uetr,
		IdempotencyKey:  req.IdempotencyKey,
		Mode:            req.Mode,
		Reference:       req.Reference,
		State:           domain.StateInitiated,
		Version:         1,
		ConditionHex:    secret.ConditionHex(),
		HashlockHex:     secret.HashlockHex(),
		FulfillmentHex:  secret.FulfillmentHex(),
		PreimageHex:     hex.EncodeToString(secret.Preimage),
		LegBLockTimeout: lockTimeout.UTC(),
		ManualLegBLock:  req.CounterpartyManualLock,
		LegA: domain.LegExecution{
			Spec:        req.LegA,
			State:       domain.LegPending,
			LockOpID:    newID + ":legA:lock",
			ReleaseOpID: newID + ":legA:rel",
			RefundOpID:  newID + ":legA:ref",
			CancelAfter: legACancel.UTC(),
			UETR:        uetr + "-A",
		},
		LegB: domain.LegExecution{
			Spec:        req.LegB,
			State:       domain.LegPending,
			LockOpID:    newID + ":legB:lock",
			ReleaseOpID: newID + ":legB:rel",
			RefundOpID:  newID + ":legB:ref",
			CancelAfter: legBCancel.UTC(),
			UETR:        uetr + "-B",
		},
		History: []domain.TransitionEvent{{
			Version:   1,
			From:      domain.StateInitiated,
			To:        domain.StateInitiated,
			Reason:    "saga created",
			Timestamp: now,
		}},
		CreatedAt: now,
		UpdatedAt: now,
	}

	// Persist saga + idempotency key durably to WAL BEFORE any external rail call.
	if _, err := o.wal.AppendAt(saga.EventIdempotencyRecorded, newID, mustMarshal(saga.IdempotencyPayload{
		Key:         req.IdempotencyKey,
		RequestHash: reqHash,
		SagaID:      newID,
	}), now); err != nil {
		o.idem.Release(req.IdempotencyKey, newID)
		return nil, false, err
	}
	if _, err := o.wal.AppendAt(saga.EventSagaCreated, newID, mustMarshal(saga.CreatedPayload{
		Record:         *rec.Clone(),
		FulfillmentHex: rec.FulfillmentHex,
		PreimageHex:    rec.PreimageHex,
	}), now); err != nil {
		o.idem.Release(req.IdempotencyKey, newID)
		return nil, false, err
	}

	sh := o.shardFor(newID)
	sh.mu.Lock()
	sh.sagas[newID] = rec
	if cutoffErr != nil {
		rec.LastError = cutoffErr.Error()
		_ = o.persistFlagsLocked(rec, now)
		_ = o.transitionLocked(rec, domain.StateAborted, cutoffErr.Error(), now)
		o.metrics.submitted.Add(1)
		o.metrics.aborted.Add(1)
		cp := rec.Clone()
		sh.mu.Unlock()
		return cp, false, cutoffErr
	}
	o.metrics.submitted.Add(1)
	cp := rec.Clone()
	sh.mu.Unlock()
	return cp, false, nil
}

// SubmitAndExecute creates a saga and drives it as far as current clock/rail
// state allows.
func (o *Orchestrator) SubmitAndExecute(ctx context.Context, req domain.SettlementRequest) (*domain.SagaRecord, bool, error) {
	rec, replay, err := o.SubmitSettlement(ctx, req)
	if err != nil || replay {
		return rec, replay, err
	}
	stepped, serr := o.Step(ctx, rec.ID)
	return stepped, false, serr
}

// GetSaga returns a deep copy of the saga record.
func (o *Orchestrator) GetSaga(sagaID string) (*domain.SagaRecord, error) {
	sh := o.shardFor(sagaID)
	sh.mu.RLock()
	defer sh.mu.RUnlock()
	rec, ok := sh.sagas[sagaID]
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrSagaNotFound, sagaID)
	}
	return rec.Clone(), nil
}

// ListSagas returns deep copies of all sagas (optionally filtered by state).
func (o *Orchestrator) ListSagas(stateFilter domain.SagaState) []*domain.SagaRecord {
	var out []*domain.SagaRecord
	for _, sh := range o.shards {
		sh.mu.RLock()
		for _, rec := range sh.sagas {
			if stateFilter == "" || rec.State == stateFilter {
				out = append(out, rec.Clone())
			}
		}
		sh.mu.RUnlock()
	}
	slices.SortFunc(out, func(a, b *domain.SagaRecord) int {
		return strings.Compare(a.ID, b.ID)
	})
	return out
}

// Step advances a single saga until it either reaches a terminal state, waits
// for external finality/timelock expiry, or hits a transient RPC error.
// Strict lock hierarchy: shard.mu -> wal.mu -> rail.mu.
func (o *Orchestrator) Step(ctx context.Context, sagaID string) (*domain.SagaRecord, error) {
	sh := o.shardFor(sagaID)
	sh.mu.Lock()
	defer sh.mu.Unlock()

	rec, ok := sh.sagas[sagaID]
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrSagaNotFound, sagaID)
	}

	const maxSteps = 24
	for i := 0; i < maxSteps; i++ {
		if domain.IsTerminal(rec.State) {
			return rec.Clone(), nil
		}
		progressed, err := o.advanceOnceLocked(ctx, rec)
		if err != nil {
			if errors.Is(err, rails.ErrRPCDisconnected) {
				o.metrics.rpcRetries.Add(1)
			}
			rec.LastError = err.Error()
			_ = o.persistFlagsLocked(rec, o.clk.Now())
			return rec.Clone(), err
		}
		if !progressed {
			return rec.Clone(), nil
		}
	}
	return rec.Clone(), nil
}

// ReconcileAll attempts one bounded Step across every non-terminal saga.
func (o *Orchestrator) ReconcileAll(ctx context.Context) int {
	var ids []string
	for _, sh := range o.shards {
		sh.mu.RLock()
		for id, rec := range sh.sagas {
			if !domain.IsTerminal(rec.State) {
				ids = append(ids, id)
			}
		}
		sh.mu.RUnlock()
	}
	slices.Sort(ids)
	for _, id := range ids {
		_, _ = o.Step(ctx, id)
	}
	return len(ids)
}

// HandleCallback authenticates (when webhookSecret is set), deduplicates, and
// drives reconciliation for an inbound rail notification.
func (o *Orchestrator) HandleCallback(ctx context.Context, cb RailCallback) (CallbackResult, error) {
	if len(o.webhookSecret) > 0 && !crypto.VerifyWebhookHMAC(o.webhookSecret, cb.RawPayload, cb.SignatureHex) {
		return CallbackResult{}, ErrInvalidSignature
	}
	dedupeKey := fmt.Sprintf("%s:%s:%s:%s:%s", cb.SagaID, cb.LegRole, cb.EventType, cb.TxID, cb.BlockHash)
	if o.idem.MarkCallbackProcessed(dedupeKey) {
		o.metrics.duplicateCallbacks.Add(1)
		rec, _ := o.GetSaga(cb.SagaID)
		var st domain.SagaState
		if rec != nil {
			st = rec.State
		}
		return CallbackResult{Accepted: false, Duplicate: true, State: st}, nil
	}
	_, _ = o.wal.AppendAt(saga.EventCallbackSeen, cb.SagaID, mustMarshal(saga.CallbackPayload{DedupeKey: dedupeKey}), o.clk.Now())

	rec, err := o.GetSaga(cb.SagaID)
	if err != nil {
		return CallbackResult{}, err
	}
	if domain.IsTerminal(rec.State) {
		return CallbackResult{Accepted: true, Ignored: true, State: rec.State}, nil
	}

	// Record externally locked Leg B if counterparty sends callback for ManualLegBLock.
	if cb.LegRole == "B" && cb.EventType == "LOCK_FINALIZED" && cb.LockID != "" {
		sh := o.shardFor(cb.SagaID)
		sh.mu.Lock()
		if r, ok := sh.sagas[cb.SagaID]; ok && r.LegB.LockID == "" {
			r.LegB.LockID = cb.LockID
			r.LegB.LockTxID = cb.TxID
			r.LegB.State = domain.LegLockSubmitted
			_ = o.persistLegLocked(r, "B", o.clk.Now())
		}
		sh.mu.Unlock()
	}

	updated, stepErr := o.Step(ctx, cb.SagaID)
	var st domain.SagaState
	if updated != nil {
		st = updated.State
	}
	return CallbackResult{Accepted: true, State: st}, stepErr
}

// VerifyInvariants checks Conservation of Value, Zero Stuck Funds (when all
// sagas are terminal), and Zero Herstatt Risk across all rails and sagas.
func (o *Orchestrator) VerifyInvariants(initialSupply map[string]int64) domain.InvariantReport {
	report := domain.InvariantReport{
		Healthy:              true,
		EscrowedByAsset:      make(map[string]int64),
		ActualSupplyByAsset:  make(map[string]int64),
		InitialSupplyByAsset: make(map[string]int64, len(initialSupply)),
	}
	for k, v := range initialSupply {
		report.InitialSupplyByAsset[k] = v
	}

	// Aggregate supply & escrow across all registered rails.
	seenAssets := make(map[string]struct{}, len(initialSupply))
	for asset := range initialSupply {
		seenAssets[asset] = struct{}{}
	}
	for _, sh := range o.shards {
		sh.mu.RLock()
		for _, rec := range sh.sagas {
			report.TotalSagas++
			seenAssets[rec.LegA.Spec.Asset] = struct{}{}
			seenAssets[rec.LegB.Spec.Asset] = struct{}{}
			switch rec.State {
			case domain.StateSettled:
				report.SettledCount++
				if rec.LegA.State != domain.LegSettled || rec.LegB.State != domain.LegSettled {
					report.HerstattViolations = append(report.HerstattViolations,
						fmt.Sprintf("%s: SETTLED saga has legA=%s legB=%s", rec.ID, rec.LegA.State, rec.LegB.State))
				}
			case domain.StateRefunded:
				report.RefundedCount++
				if (rec.LegA.State == domain.LegSettled) || (rec.LegB.State == domain.LegSettled) {
					report.HerstattViolations = append(report.HerstattViolations,
						fmt.Sprintf("%s: REFUNDED saga has settled legA=%s legB=%s", rec.ID, rec.LegA.State, rec.LegB.State))
				}
			case domain.StateAborted:
				report.AbortedCount++
				if rec.LegA.State == domain.LegSettled || rec.LegB.State == domain.LegSettled {
					report.HerstattViolations = append(report.HerstattViolations,
						fmt.Sprintf("%s: ABORTED saga has settled legA=%s legB=%s", rec.ID, rec.LegA.State, rec.LegB.State))
				}
			default:
				report.InFlightCount++
			}
		}
		sh.mu.RUnlock()
	}

	for asset := range seenAssets {
		var esc, sup int64
		for _, r := range o.rails {
			esc += r.TotalEscrowed(asset)
			sup += r.TotalSupply(asset)
		}
		report.EscrowedByAsset[asset] = esc
		report.ActualSupplyByAsset[asset] = sup
		if report.InFlightCount == 0 && esc != 0 {
			report.StuckFundsViolations = append(report.StuckFundsViolations,
				fmt.Sprintf("asset %s still has %d micro-units escrowed with 0 in-flight sagas", asset, esc))
		}
		if initVal, ok := initialSupply[asset]; ok && sup != initVal {
			report.ConservationErrors = append(report.ConservationErrors,
				fmt.Sprintf("asset %s supply mismatch: actual=%d initial=%d", asset, sup, initVal))
		}
	}

	if len(report.StuckFundsViolations) > 0 || len(report.ConservationErrors) > 0 || len(report.HerstattViolations) > 0 {
		report.Healthy = false
	}
	return report
}

func (o *Orchestrator) advanceOnceLocked(ctx context.Context, rec *domain.SagaRecord) (bool, error) {
	now := o.clk.Now()
	switch rec.State {
	case domain.StateInitiated:
		return true, o.transitionLocked(rec, domain.StateValidatingCutoff, "start clearing window validation", now)

	case domain.StateValidatingCutoff:
		if _, err := o.corridors.CheckWindow(rec.LegA.Spec.CorridorID, now); err != nil {
			rec.LastError = err.Error()
			_ = o.persistFlagsLocked(rec, now)
			o.metrics.aborted.Add(1)
			return true, o.transitionLocked(rec, domain.StateAborted, "legA cutoff check failed: "+err.Error(), now)
		}
		if _, err := o.corridors.CheckWindow(rec.LegB.Spec.CorridorID, now); err != nil {
			rec.LastError = err.Error()
			_ = o.persistFlagsLocked(rec, now)
			o.metrics.aborted.Add(1)
			return true, o.transitionLocked(rec, domain.StateAborted, "legB cutoff check failed: "+err.Error(), now)
		}
		return true, o.transitionLocked(rec, domain.StateLockingLegA, "corridor windows open", now)

	case domain.StateLockingLegA:
		return o.stepLockLegALocked(ctx, rec, now)

	case domain.StateLegALocked:
		return true, o.transitionLocked(rec, domain.StateLockingLegB, "proceed to lock legB", now)

	case domain.StateLockingLegB:
		return o.stepLockLegBLocked(ctx, rec, now)

	case domain.StateBothLegsLocked:
		return o.stepPreRevealGuardLocked(ctx, rec, now)

	case domain.StateRevealingLegB:
		return o.stepRevealLegBLocked(ctx, rec, now)

	case domain.StateLegBSettled:
		return true, o.transitionLocked(rec, domain.StateCompletingLegA, "forward-complete legA with revealed preimage", now)

	case domain.StateCompletingLegA:
		return o.stepCompleteLegALocked(ctx, rec, now)

	case domain.StateCompensatingLegA, domain.StateCompensatingBoth:
		return o.stepCompensateLocked(ctx, rec, now)

	default:
		return false, nil
	}
}

func (o *Orchestrator) stepLockLegALocked(ctx context.Context, rec *domain.SagaRecord, now time.Time) (bool, error) {
	railA := o.rails[rec.LegA.Spec.Rail]
	if rec.LegA.LockTxID == "" {
		cond, hashlock, err := decodeSecretTargets(rec)
		if err != nil {
			return false, err
		}
		rec.LegA.State = domain.LegLockSubmitted
		if err := o.persistLegLocked(rec, "A", now); err != nil {
			return false, err
		}
		rcpt, err := railA.Lock(ctx, rails.LockRequest{
			ClientOpID:  rec.LegA.LockOpID,
			SagaID:      rec.ID,
			CorridorID:  rec.LegA.Spec.CorridorID,
			UETR:        rec.LegA.UETR,
			Asset:       rec.LegA.Spec.Asset,
			AmountMicro: rec.LegA.Spec.AmountMicro,
			Sender:      rec.LegA.Spec.Sender,
			Receiver:    rec.LegA.Spec.Receiver,
			Condition:   cond,
			Hashlock:    hashlock,
			CancelAfter: rec.LegA.CancelAfter,
			CUSIP:       rec.LegA.Spec.CUSIP,
		})
		if err != nil {
			if isPermanentLockFailure(err) {
				rec.LegA.State = domain.LegPending
				rec.LegA.LastError = err.Error()
				_ = o.persistLegLocked(rec, "A", now)
				o.metrics.aborted.Add(1)
				return true, o.transitionLocked(rec, domain.StateAborted, "legA pre-lock rejected: "+err.Error(), now)
			}
			rec.LegA.LastError = err.Error()
			_ = o.persistLegLocked(rec, "A", now)
			return false, err
		}
		rec.LegA.LockID = rcpt.LockID
		rec.LegA.LockTxID = rcpt.TxID
		rec.LegA.Confirmations = rcpt.Confirmations
		if rcpt.Finalized {
			rec.LegA.State = domain.LegLockFinalized
		} else {
			rec.LegA.State = domain.LegLockConfirmed
		}
		if err := o.persistLegLocked(rec, "A", now); err != nil {
			return false, err
		}
		if rcpt.Finalized {
			return true, o.transitionLocked(rec, domain.StateLegALocked, "legA lock finalized", now)
		}
		return false, nil
	}

	st, err := railA.QueryTx(ctx, rec.LegA.LockTxID)
	if err != nil {
		return false, err
	}
	switch st.Code {
	case rails.TxOrphaned:
		o.recordReorgLocked(rec, now)
		rec.LegA.LockID = ""
		rec.LegA.LockTxID = ""
		rec.LegA.State = domain.LegOrphaned
		rec.LegA.LockOpID = fmt.Sprintf("%s:legA:lock:r%d", rec.ID, rec.ReorgsDetected)
		if err := o.persistLegLocked(rec, "A", now); err != nil {
			return false, err
		}
		if !now.Before(rec.LegBLockTimeout) {
			o.metrics.aborted.Add(1)
			return true, o.transitionLocked(rec, domain.StateAborted, "legA lock orphaned past deadline", now)
		}
		return true, nil
	case rails.TxFinalized:
		rec.LegA.Confirmations = st.Confirmations
		rec.LegA.State = domain.LegLockFinalized
		_ = o.persistLegLocked(rec, "A", now)
		return true, o.transitionLocked(rec, domain.StateLegALocked, "legA lock finalized", now)
	default:
		rec.LegA.Confirmations = st.Confirmations
		return false, nil
	}
}

func (o *Orchestrator) stepLockLegBLocked(ctx context.Context, rec *domain.SagaRecord, now time.Time) (bool, error) {
	railB := o.rails[rec.LegB.Spec.Rail]

	// If Lock was never submitted (or counterparty explicitly unsigned/manual mode).
	if rec.LegB.LockTxID == "" {
		// If we already tried submitting and hit an ambiguous RPC error (LegLockSubmitted),
		// retry idempotently BEFORE timing out so we never abandon an executed lock!
		if !now.Before(rec.LegBLockTimeout) && rec.LegB.State != domain.LegLockSubmitted {
			return true, o.transitionLocked(rec, domain.StateCompensatingLegA, "legB counterparty lock deadline exceeded", now)
		}
		if rec.ManualLegBLock && rec.LegB.State == domain.LegPending {
			// Waiting for external counterparty Lock callback until deadline.
			return false, nil
		}
		cond, hashlock, err := decodeSecretTargets(rec)
		if err != nil {
			return false, err
		}
		rec.LegB.State = domain.LegLockSubmitted
		if err := o.persistLegLocked(rec, "B", now); err != nil {
			return false, err
		}
		rcpt, err := railB.Lock(ctx, rails.LockRequest{
			ClientOpID:  rec.LegB.LockOpID,
			SagaID:      rec.ID,
			CorridorID:  rec.LegB.Spec.CorridorID,
			UETR:        rec.LegB.UETR,
			Asset:       rec.LegB.Spec.Asset,
			AmountMicro: rec.LegB.Spec.AmountMicro,
			Sender:      rec.LegB.Spec.Sender,
			Receiver:    rec.LegB.Spec.Receiver,
			Condition:   cond,
			Hashlock:    hashlock,
			CancelAfter: rec.LegB.CancelAfter,
			CUSIP:       rec.LegB.Spec.CUSIP,
		})
		if err != nil {
			if errors.Is(err, ErrCounterpartyUnsigned) || isPermanentLockFailure(err) {
				rec.LegB.State = domain.LegPending
				rec.LegB.LastError = err.Error()
				_ = o.persistLegLocked(rec, "B", now)
				return true, o.transitionLocked(rec, domain.StateCompensatingLegA, "legB lock failed: "+err.Error(), now)
			}
			rec.LegB.LastError = err.Error()
			_ = o.persistLegLocked(rec, "B", now)
			return false, err
		}
		rec.LegB.LockID = rcpt.LockID
		rec.LegB.LockTxID = rcpt.TxID
		rec.LegB.Confirmations = rcpt.Confirmations
		if rcpt.Finalized {
			rec.LegB.State = domain.LegLockFinalized
		} else {
			rec.LegB.State = domain.LegLockConfirmed
		}
		if err := o.persistLegLocked(rec, "B", now); err != nil {
			return false, err
		}
		if rcpt.Finalized {
			return true, o.transitionLocked(rec, domain.StateBothLegsLocked, "legB lock finalized", now)
		}
		return false, nil
	}

	st, err := railB.QueryTx(ctx, rec.LegB.LockTxID)
	if err != nil {
		return false, err
	}
	switch st.Code {
	case rails.TxOrphaned:
		o.recordReorgLocked(rec, now)
		rec.LegB.LockID = ""
		rec.LegB.LockTxID = ""
		rec.LegB.State = domain.LegOrphaned
		rec.LegB.LockOpID = fmt.Sprintf("%s:legB:lock:r%d", rec.ID, rec.ReorgsDetected)
		if err := o.persistLegLocked(rec, "B", now); err != nil {
			return false, err
		}
		if !now.Before(rec.LegBLockTimeout) {
			return true, o.transitionLocked(rec, domain.StateCompensatingLegA, "legB lock orphaned past deadline", now)
		}
		return true, nil
	case rails.TxFinalized:
		rec.LegB.Confirmations = st.Confirmations
		rec.LegB.State = domain.LegLockFinalized
		_ = o.persistLegLocked(rec, "B", now)
		return true, o.transitionLocked(rec, domain.StateBothLegsLocked, "legB lock finalized", now)
	default:
		rec.LegB.Confirmations = st.Confirmations
		return false, nil
	}
}

func (o *Orchestrator) stepPreRevealGuardLocked(ctx context.Context, rec *domain.SagaRecord, now time.Time) (bool, error) {
	// Re-verify finality on BOTH legs immediately before disclosing the secret preimage.
	railA := o.rails[rec.LegA.Spec.Rail]
	railB := o.rails[rec.LegB.Spec.Rail]

	stA, err := railA.QueryTx(ctx, rec.LegA.LockTxID)
	if err != nil {
		return false, err
	}
	stB, err := railB.QueryTx(ctx, rec.LegB.LockTxID)
	if err != nil {
		return false, err
	}
	if stA.Code == rails.TxOrphaned {
		o.recordReorgLocked(rec, now)
		rec.LegA.LockID = ""
		rec.LegA.LockTxID = ""
		rec.LegA.State = domain.LegOrphaned
		_ = o.persistLegLocked(rec, "A", now)
		return true, o.transitionLocked(rec, domain.StateCompensatingBoth, "legA lock orphaned before reveal", now)
	}
	if stB.Code == rails.TxOrphaned {
		o.recordReorgLocked(rec, now)
		rec.LegB.LockID = ""
		rec.LegB.LockTxID = ""
		rec.LegB.State = domain.LegOrphaned
		_ = o.persistLegLocked(rec, "B", now)
		return true, o.transitionLocked(rec, domain.StateCompensatingLegA, "legB lock orphaned before reveal", now)
	}
	if stA.Code != rails.TxFinalized || stB.Code != rails.TxFinalized {
		return false, nil
	}

	if !crypto.SafeToReveal(now, rec.LegA.CancelAfter, rec.LegB.CancelAfter, o.policy) {
		return true, o.transitionLocked(rec, domain.StateCompensatingBoth, "unsafe reveal safety margin; compensating instead", now)
	}

	// Write-ahead reveal intent BEFORE calling RailB.Release.
	rec.LegB.PreimageRevealed = true
	rec.LegB.State = domain.LegReleaseSubmitted
	if err := o.persistLegLocked(rec, "B", now); err != nil {
		return false, err
	}
	return true, o.transitionLocked(rec, domain.StateRevealingLegB, "write-ahead preimage reveal intent committed", now)
}

func (o *Orchestrator) stepRevealLegBLocked(ctx context.Context, rec *domain.SagaRecord, now time.Time) (bool, error) {
	railB := o.rails[rec.LegB.Spec.Rail]

	// First inspect on-ledger lock snapshot (catches already-revealed claims or confirmed refund).
	snap, err := railB.QueryLock(ctx, rec.LegB.LockID)
	if err != nil {
		return false, err
	}
	if snap.Status == rails.LockSettled {
		st, qerr := railB.QueryTx(ctx, snap.SettleTxID)
		if qerr != nil {
			return false, qerr
		}
		if st.Code == rails.TxFinalized {
			rec.LegB.ReleaseTxID = snap.SettleTxID
			rec.LegB.State = domain.LegSettled
			rec.LegB.PreimageRevealed = true
			if len(snap.RevealedPreimage) > 0 {
				rec.LegB.RevealedPreimage = hex.EncodeToString(snap.RevealedPreimage)
			}
			_ = o.persistLegLocked(rec, "B", now)
			return true, o.transitionLocked(rec, domain.StateLegBSettled, "legB settlement finalized", now)
		}
		if st.Code == rails.TxOrphaned {
			// Handle reorg below.
			rec.LegB.ReleaseTxID = snap.SettleTxID
		} else {
			rec.LegB.ReleaseTxID = snap.SettleTxID
			rec.LegB.Confirmations = st.Confirmations
			return false, nil
		}
	}
	if snap.Status == rails.LockRefunded && !rec.LegB.PreimageRevealed {
		rec.LegB.State = domain.LegRefunded
		_ = o.persistLegLocked(rec, "B", now)
		return true, o.transitionLocked(rec, domain.StateCompensatingLegA, "legB refunded without preimage reveal", now)
	}

	// If a release tx was submitted earlier, verify its finality (detect reorg eviction).
	if rec.LegB.ReleaseTxID != "" {
		st, qerr := railB.QueryTx(ctx, rec.LegB.ReleaseTxID)
		if qerr != nil {
			return false, qerr
		}
		switch st.Code {
		case rails.TxFinalized:
			rec.LegB.State = domain.LegSettled
			rec.LegB.Confirmations = st.Confirmations
			_ = o.persistLegLocked(rec, "B", now)
			return true, o.transitionLocked(rec, domain.StateLegBSettled, "legB settlement finalized", now)
		case rails.TxOrphaned:
			// Forward Recovery through reorg: re-submit Release with the same preimage!
			o.recordReorgLocked(rec, now)
			o.markForwardRecoveryLocked(rec, now)
			rec.LegB.ReleaseTxID = ""
			rec.LegB.ReleaseOpID = fmt.Sprintf("%s:legB:rel:r%d", rec.ID, rec.ReorgsDetected)
			if err := o.persistLegLocked(rec, "B", now); err != nil {
				return false, err
			}
		case rails.TxConfirmed, rails.TxPending:
			rec.LegB.Confirmations = st.Confirmations
			return false, nil
		}
	}

	preimage, fulfillment, err := decodeSecretMaterial(rec)
	if err != nil {
		return false, err
	}
	rcpt, err := railB.Release(ctx, rails.ReleaseRequest{
		ClientOpID:  rec.LegB.ReleaseOpID,
		SagaID:      rec.ID,
		LockID:      rec.LegB.LockID,
		UETR:        rec.LegB.UETR,
		Preimage:    preimage,
		Fulfillment: fulfillment,
	})
	if err != nil {
		// If release hit RPC disconnect, mark forward recovery so retries are traced.
		o.markForwardRecoveryLocked(rec, now)
		rec.LegB.LastError = err.Error()
		_ = o.persistLegLocked(rec, "B", now)
		return false, err
	}
	rec.LegB.ReleaseTxID = rcpt.TxID
	rec.LegB.Confirmations = rcpt.Confirmations
	rec.LegB.PreimageRevealed = true
	if rcpt.Finalized {
		rec.LegB.State = domain.LegSettled
		if err := o.persistLegLocked(rec, "B", now); err != nil {
			return false, err
		}
		return true, o.transitionLocked(rec, domain.StateLegBSettled, "legB settlement finalized", now)
	}
	if err := o.persistLegLocked(rec, "B", now); err != nil {
		return false, err
	}
	return false, nil
}

func (o *Orchestrator) stepCompleteLegALocked(ctx context.Context, rec *domain.SagaRecord, now time.Time) (bool, error) {
	railA := o.rails[rec.LegA.Spec.Rail]

	if rec.LegA.ReleaseTxID != "" {
		st, err := railA.QueryTx(ctx, rec.LegA.ReleaseTxID)
		if err != nil {
			return false, err
		}
		switch st.Code {
		case rails.TxFinalized:
			rec.LegA.State = domain.LegSettled
			rec.LegA.Confirmations = st.Confirmations
			_ = o.persistLegLocked(rec, "A", now)
			o.metrics.settled.Add(1)
			return true, o.transitionLocked(rec, domain.StateSettled, "both legs settled atomically", now)
		case rails.TxOrphaned:
			o.recordReorgLocked(rec, now)
			o.markForwardRecoveryLocked(rec, now)
			rec.LegA.ReleaseTxID = ""
			rec.LegA.ReleaseOpID = fmt.Sprintf("%s:legA:rel:r%d", rec.ID, rec.ReorgsDetected)
			_ = o.persistLegLocked(rec, "A", now)
		case rails.TxConfirmed, rails.TxPending:
			rec.LegA.Confirmations = st.Confirmations
			return false, nil
		}
	}

	preimage, fulfillment, err := decodeSecretMaterial(rec)
	if err != nil {
		return false, err
	}
	// If local secret was somehow blank (external claim recovery), fall back to revealed preimage from Leg B.
	if len(preimage) == 0 && rec.LegB.RevealedPreimage != "" {
		raw, derr := hex.DecodeString(rec.LegB.RevealedPreimage)
		if derr != nil {
			return false, derr
		}
		sec, serr := crypto.FromPreimage(raw)
		if serr != nil {
			return false, serr
		}
		preimage = sec.Preimage
		fulfillment = sec.XRPLFulfillment
	}

	rec.LegA.State = domain.LegReleaseSubmitted
	_ = o.persistLegLocked(rec, "A", now)
	rcpt, err := railA.Release(ctx, rails.ReleaseRequest{
		ClientOpID:  rec.LegA.ReleaseOpID,
		SagaID:      rec.ID,
		LockID:      rec.LegA.LockID,
		UETR:        rec.LegA.UETR,
		Preimage:    preimage,
		Fulfillment: fulfillment,
	})
	if err != nil {
		o.markForwardRecoveryLocked(rec, now)
		rec.LegA.LastError = err.Error()
		_ = o.persistLegLocked(rec, "A", now)
		return false, err
	}
	rec.LegA.ReleaseTxID = rcpt.TxID
	rec.LegA.Confirmations = rcpt.Confirmations
	rec.LegA.PreimageRevealed = true
	if rcpt.Finalized {
		rec.LegA.State = domain.LegSettled
		_ = o.persistLegLocked(rec, "A", now)
		o.metrics.settled.Add(1)
		return true, o.transitionLocked(rec, domain.StateSettled, "both legs settled atomically", now)
	}
	_ = o.persistLegLocked(rec, "A", now)
	return false, nil
}

func (o *Orchestrator) stepCompensateLocked(ctx context.Context, rec *domain.SagaRecord, now time.Time) (bool, error) {
	railA := o.rails[rec.LegA.Spec.Rail]
	railB := o.rails[rec.LegB.Spec.Rail]

	// 1. Inspect Leg B first (if ever locked) — race guard pivots to Forward Recovery if settled!
	legBDone := rec.LegB.LockID == "" || rec.LegB.State == domain.LegRefunded || rec.LegB.State == domain.LegOrphaned || rec.LegB.State == domain.LegPending
	if rec.LegB.LockID != "" && rec.LegB.State != domain.LegRefunded {
		snapB, err := railB.QueryLock(ctx, rec.LegB.LockID)
		if err != nil {
			return false, err
		}
		switch snapB.Status {
		case rails.LockSettled:
			o.markForwardRecoveryLocked(rec, now)
			rec.LegB.State = domain.LegSettled
			rec.LegB.ReleaseTxID = snapB.SettleTxID
			rec.LegB.PreimageRevealed = true
			if len(snapB.RevealedPreimage) > 0 {
				rec.LegB.RevealedPreimage = hex.EncodeToString(snapB.RevealedPreimage)
			}
			_ = o.persistLegLocked(rec, "B", now)
			return true, o.transitionLocked(rec, domain.StateLegBSettled, "race guard: legB settled during compensation, pivoting to forward recovery", now)
		case rails.LockNotFound, rails.LockRefunded:
			rec.LegB.State = domain.LegRefunded
			rec.LegB.RefundTxID = snapB.RefundTxID
			_ = o.persistLegLocked(rec, "B", now)
			legBDone = true
		case rails.LockActive:
			rcpt, rerr := railB.Refund(ctx, rails.RefundRequest{
				ClientOpID: rec.LegB.RefundOpID,
				SagaID:     rec.ID,
				LockID:     rec.LegB.LockID,
				UETR:       rec.LegB.UETR,
			})
			if rerr != nil {
				if errors.Is(rerr, rails.ErrTimelockNotExpired) {
					rec.LegB.LastError = rerr.Error()
					legBDone = false
				} else {
					return false, rerr
				}
			} else {
				rec.LegB.RefundTxID = rcpt.TxID
				if rcpt.Finalized {
					rec.LegB.State = domain.LegRefunded
					legBDone = true
				} else {
					rec.LegB.State = domain.LegRefundSubmitted
					legBDone = false
				}
				_ = o.persistLegLocked(rec, "B", now)
			}
		}
	}

	// 2. Compensate Leg A.
	legADone := rec.LegA.LockID == "" || rec.LegA.State == domain.LegRefunded || rec.LegA.State == domain.LegOrphaned || rec.LegA.State == domain.LegPending
	if rec.LegA.LockID != "" && rec.LegA.State != domain.LegRefunded {
		snapA, err := railA.QueryLock(ctx, rec.LegA.LockID)
		if err != nil {
			return false, err
		}
		switch snapA.Status {
		case rails.LockNotFound, rails.LockRefunded:
			rec.LegA.State = domain.LegRefunded
			rec.LegA.RefundTxID = snapA.RefundTxID
			_ = o.persistLegLocked(rec, "A", now)
			legADone = true
		case rails.LockSettled:
			rec.LegA.State = domain.LegSettled
			_ = o.persistLegLocked(rec, "A", now)
			return false, errors.New("orchestrator: critical anomaly — legA settled during compensation")
		case rails.LockActive:
			rcpt, rerr := railA.Refund(ctx, rails.RefundRequest{
				ClientOpID: rec.LegA.RefundOpID,
				SagaID:     rec.ID,
				LockID:     rec.LegA.LockID,
				UETR:       rec.LegA.UETR,
			})
			if rerr != nil {
				if errors.Is(rerr, rails.ErrTimelockNotExpired) {
					rec.LegA.LastError = rerr.Error()
					legADone = false
				} else {
					return false, rerr
				}
			} else {
				rec.LegA.RefundTxID = rcpt.TxID
				if rcpt.Finalized {
					rec.LegA.State = domain.LegRefunded
					legADone = true
				} else {
					rec.LegA.State = domain.LegRefundSubmitted
					legADone = false
				}
				_ = o.persistLegLocked(rec, "A", now)
			}
		}
	}

	if legADone && legBDone {
		o.metrics.refunded.Add(1)
		return true, o.transitionLocked(rec, domain.StateRefunded, "all locked legs safely refunded", now)
	}
	return false, nil
}

func (o *Orchestrator) transitionLocked(rec *domain.SagaRecord, to domain.SagaState, reason string, now time.Time) error {
	evt, err := saga.Transition(rec, to, reason, now)
	if err != nil {
		return err
	}
	_, err = o.wal.AppendAt(saga.EventSagaTransition, rec.ID, mustMarshal(evt), now)
	return err
}

func (o *Orchestrator) persistLegLocked(rec *domain.SagaRecord, role string, now time.Time) error {
	leg := rec.LegA
	if role == "B" {
		leg = rec.LegB
	}
	_, err := o.wal.AppendAt(saga.EventLegUpdated, rec.ID, mustMarshal(saga.LegUpdatePayload{Role: role, Leg: leg}), now)
	return err
}

func (o *Orchestrator) persistFlagsLocked(rec *domain.SagaRecord, now time.Time) error {
	_, err := o.wal.AppendAt(saga.EventSagaFlagsUpdated, rec.ID, mustMarshal(saga.FlagsPayload{
		ForwardRecovery: rec.ForwardRecovery,
		ReorgsDetected:  rec.ReorgsDetected,
		LastError:       rec.LastError,
	}), now)
	return err
}

func (o *Orchestrator) recordReorgLocked(rec *domain.SagaRecord, now time.Time) {
	rec.ReorgsDetected++
	o.metrics.reorgsDetected.Add(1)
	_ = o.persistFlagsLocked(rec, now)
}

func (o *Orchestrator) markForwardRecoveryLocked(rec *domain.SagaRecord, now time.Time) {
	if !rec.ForwardRecovery {
		rec.ForwardRecovery = true
		o.metrics.forwardRecoveries.Add(1)
		_ = o.persistFlagsLocked(rec, now)
	}
}

func (o *Orchestrator) shardFor(sagaID string) *sagaShard {
	h := fnv.New32a()
	_, _ = h.Write([]byte(sagaID))
	return o.shards[h.Sum32()%shardCount]
}

func (o *Orchestrator) validateRequest(req domain.SettlementRequest) error {
	if req.IdempotencyKey == "" {
		return fmt.Errorf("%w: idempotency_key is required", ErrInvalidSettlementRequest)
	}
	if req.Mode != domain.ModePvP && req.Mode != domain.ModeDvP {
		return fmt.Errorf("%w: invalid mode %q", ErrInvalidSettlementRequest, req.Mode)
	}
	for label, leg := range map[string]domain.LegSpec{"leg_a": req.LegA, "leg_b": req.LegB} {
		if leg.AmountMicro <= 0 || leg.Asset == "" || leg.Sender == "" || leg.Receiver == "" || leg.CorridorID == "" {
			return fmt.Errorf("%w: incomplete %s specification", ErrInvalidSettlementRequest, label)
		}
		if leg.Sender == leg.Receiver {
			return fmt.Errorf("%w: %s sender and receiver cannot match", ErrInvalidSettlementRequest, label)
		}
	}
	return nil
}

func isPermanentLockFailure(err error) bool {
	return errors.Is(err, rails.ErrInsufficientFunds) ||
		errors.Is(err, rails.ErrCutoffClosed) ||
		errors.Is(err, rails.ErrInvalidRequest) ||
		errors.Is(err, rails.ErrInvalidPreimage)
}

func decodeSecretMaterial(rec *domain.SagaRecord) ([]byte, []byte, error) {
	if rec.PreimageHex == "" {
		return nil, nil, nil
	}
	pre, err := hex.DecodeString(rec.PreimageHex)
	if err != nil {
		return nil, nil, err
	}
	ful, err := hex.DecodeString(rec.FulfillmentHex)
	if err != nil {
		return nil, nil, err
	}
	return pre, ful, nil
}

func decodeSecretTargets(rec *domain.SagaRecord) ([]byte, [32]byte, error) {
	var hl [32]byte
	cond, err := hex.DecodeString(rec.ConditionHex)
	if err != nil {
		return nil, hl, err
	}
	trim := strings.TrimPrefix(rec.HashlockHex, "0x")
	hb, err := hex.DecodeString(trim)
	if err != nil || len(hb) != 32 {
		return nil, hl, errors.New("orchestrator: invalid hashlock hex")
	}
	copy(hl[:], hb)
	return cond, hl, nil
}

func mustMarshal(v any) []byte {
	b, err := jsonMarshal(v)
	if err != nil {
		panic(err)
	}
	return b
}
