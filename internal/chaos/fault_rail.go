// Package chaos provides fault-injecting rail proxies and an automated
// chaos engineering test suite proving Zero Stuck Funds, Zero Herstatt Risk,
// and exact Conservation of Value under extreme distributed failures.
package chaos

import (
	"context"
	"math/rand"
	"sync"
	"sync/atomic"

	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/domain"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/orchestrator"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/rails"
)

// FaultMode specifies how an injected fault behaves relative to the inner rail.
type FaultMode int

const (
	FaultNone FaultMode = iota
	// FaultDropBeforeExec returns ErrRPCDisconnected before touching the rail.
	FaultDropBeforeExec
	// FaultDropAfterExec executes on the rail FIRST, then returns ErrRPCDisconnected
	// (simulating an ambiguous RPC write / dropped TCP ACK after commit).
	FaultDropAfterExec
	// FaultBlockLock rejects Lock with ErrCounterpartyUnsigned (unilateral refusal).
	FaultBlockLock
)

// FaultTelemetry reports injected fault counts observed on a FaultInjectingRail.
type FaultTelemetry struct {
	CallsTotal              uint64
	RPCDropsInjected        uint64
	AmbiguousWritesInjected uint64
	BlockedLocksInjected    uint64
}

type queuedFault struct {
	Op   string // "LOCK", "RELEASE", "REFUND", "QUERY_TX", "QUERY_LOCK"
	Mode FaultMode
	Left int
}

// FaultInjectingRail wraps any rails.RailAdapter to inject deterministic or
// probabilistic RPC disconnects, ambiguous writes, and unilateral refusals.
type FaultInjectingRail struct {
	inner rails.RailAdapter

	mu      sync.Mutex
	queued  []queuedFault
	rng     *rand.Rand
	dropPct float64 // probability [0,1] of dropping before exec
	ambPct  float64 // probability [0,1] of dropping after exec on write ops

	callsTotal              atomic.Uint64
	rpcDropsInjected        atomic.Uint64
	ambiguousWritesInjected atomic.Uint64
	blockedLocksInjected    atomic.Uint64
}

// NewFaultInjectingRail wraps inner with no active faults.
func NewFaultInjectingRail(inner rails.RailAdapter) *FaultInjectingRail {
	return &FaultInjectingRail{inner: inner}
}

// Inner returns the underlying rail adapter.
func (f *FaultInjectingRail) Inner() rails.RailAdapter { return f.inner }

// QueueFaults injects count consecutive faults of mode on operation op.
func (f *FaultInjectingRail) QueueFaults(op string, mode FaultMode, count int) {
	if count <= 0 {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.queued = append(f.queued, queuedFault{Op: op, Mode: mode, Left: count})
}

// ClearFaults disables all queued and probabilistic faults.
func (f *FaultInjectingRail) ClearFaults() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.queued = nil
	f.dropPct = 0
	f.ambPct = 0
}

// SetProbabilisticFaults enables seeded random RPC drop and ambiguous-write injection.
func (f *FaultInjectingRail) SetProbabilisticFaults(seed int64, dropProb, ambiguousWriteProb float64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.rng = rand.New(rand.NewSource(seed))
	f.dropPct = dropProb
	f.ambPct = ambiguousWriteProb
}

// Telemetry returns a snapshot of injected fault counters.
func (f *FaultInjectingRail) Telemetry() FaultTelemetry {
	return FaultTelemetry{
		CallsTotal:              f.callsTotal.Load(),
		RPCDropsInjected:        f.rpcDropsInjected.Load(),
		AmbiguousWritesInjected: f.ambiguousWritesInjected.Load(),
		BlockedLocksInjected:    f.blockedLocksInjected.Load(),
	}
}

func (f *FaultInjectingRail) pickFault(op string, isWrite bool) FaultMode {
	f.mu.Lock()
	defer f.mu.Unlock()
	for i := range f.queued {
		if f.queued[i].Op == op && f.queued[i].Left > 0 {
			f.queued[i].Left--
			mode := f.queued[i].Mode
			if f.queued[i].Left == 0 {
				f.queued = append(f.queued[:i], f.queued[i+1:]...)
			}
			return mode
		}
	}
	if f.rng != nil {
		roll := f.rng.Float64()
		if roll < f.dropPct {
			return FaultDropBeforeExec
		}
		if isWrite && roll < f.dropPct+f.ambPct {
			return FaultDropAfterExec
		}
	}
	return FaultNone
}

func (f *FaultInjectingRail) RailType() domain.RailType { return f.inner.RailType() }
func (f *FaultInjectingRail) Name() string              { return "fault(" + f.inner.Name() + ")" }

func (f *FaultInjectingRail) Lock(ctx context.Context, req rails.LockRequest) (rails.LockReceipt, error) {
	f.callsTotal.Add(1)
	switch f.pickFault("LOCK", true) {
	case FaultDropBeforeExec:
		f.rpcDropsInjected.Add(1)
		return rails.LockReceipt{}, rails.ErrRPCDisconnected
	case FaultBlockLock:
		f.blockedLocksInjected.Add(1)
		return rails.LockReceipt{}, orchestrator.ErrCounterpartyUnsigned
	case FaultDropAfterExec:
		_, err := f.inner.Lock(ctx, req)
		if err != nil {
			return rails.LockReceipt{}, err
		}
		f.ambiguousWritesInjected.Add(1)
		return rails.LockReceipt{}, rails.ErrRPCDisconnected
	default:
		return f.inner.Lock(ctx, req)
	}
}

func (f *FaultInjectingRail) Release(ctx context.Context, req rails.ReleaseRequest) (rails.ReleaseReceipt, error) {
	f.callsTotal.Add(1)
	switch f.pickFault("RELEASE", true) {
	case FaultDropBeforeExec:
		f.rpcDropsInjected.Add(1)
		return rails.ReleaseReceipt{}, rails.ErrRPCDisconnected
	case FaultDropAfterExec:
		_, err := f.inner.Release(ctx, req)
		if err != nil {
			return rails.ReleaseReceipt{}, err
		}
		f.ambiguousWritesInjected.Add(1)
		return rails.ReleaseReceipt{}, rails.ErrRPCDisconnected
	default:
		return f.inner.Release(ctx, req)
	}
}

func (f *FaultInjectingRail) Refund(ctx context.Context, req rails.RefundRequest) (rails.RefundReceipt, error) {
	f.callsTotal.Add(1)
	switch f.pickFault("REFUND", true) {
	case FaultDropBeforeExec:
		f.rpcDropsInjected.Add(1)
		return rails.RefundReceipt{}, rails.ErrRPCDisconnected
	case FaultDropAfterExec:
		_, err := f.inner.Refund(ctx, req)
		if err != nil {
			return rails.RefundReceipt{}, err
		}
		f.ambiguousWritesInjected.Add(1)
		return rails.RefundReceipt{}, rails.ErrRPCDisconnected
	default:
		return f.inner.Refund(ctx, req)
	}
}

func (f *FaultInjectingRail) QueryTx(ctx context.Context, txID string) (rails.TxStatus, error) {
	f.callsTotal.Add(1)
	if f.pickFault("QUERY_TX", false) == FaultDropBeforeExec {
		f.rpcDropsInjected.Add(1)
		return rails.TxStatus{}, rails.ErrRPCDisconnected
	}
	return f.inner.QueryTx(ctx, txID)
}

func (f *FaultInjectingRail) QueryLock(ctx context.Context, lockID string) (rails.LockSnapshot, error) {
	f.callsTotal.Add(1)
	if f.pickFault("QUERY_LOCK", false) == FaultDropBeforeExec {
		f.rpcDropsInjected.Add(1)
		return rails.LockSnapshot{}, rails.ErrRPCDisconnected
	}
	return f.inner.QueryLock(ctx, lockID)
}

func (f *FaultInjectingRail) Balance(account, asset string) int64 {
	return f.inner.Balance(account, asset)
}
func (f *FaultInjectingRail) TotalEscrowed(asset string) int64 {
	return f.inner.TotalEscrowed(asset)
}
func (f *FaultInjectingRail) TotalSupply(asset string) int64 {
	return f.inner.TotalSupply(asset)
}
func (f *FaultInjectingRail) Participants() []string {
	return f.inner.Participants()
}
