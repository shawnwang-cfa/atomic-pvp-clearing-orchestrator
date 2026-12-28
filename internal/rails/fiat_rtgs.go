package rails

import (
	"context"
	"fmt"
	"slices"
	"sync"

	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/clock"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/corridor"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/domain"
)

type rtgsEarmark struct {
	LockID      string
	CorridorID  string
	UETR        string
	Asset       string
	AmountMicro int64
	Sender      string
	Receiver    string
	Status      LockStatusCode
	LockTxID    string
	SettleTxID  string
	RefundTxID  string
}

// FiatRTGSRail simulates institutional real-time gross settlement clearing
// (CNH North American RMB Clearing Center, Payments Canada Lynx, US Fedwire)
// with two-phase Earmark -> Irrevocable Settlement (pacs.008/camt.054) -> Recall.
type FiatRTGSRail struct {
	mu           sync.Mutex
	name         string
	clk          clock.Clock
	corridors    *corridor.Registry
	nextSeq      uint64
	participants map[string]struct{}
	balances     map[string]int64
	earmarks     map[string]*rtgsEarmark
	txs          map[string]TxStatus
	lockOps      map[string]LockReceipt
	releaseOps   map[string]ReleaseReceipt
	refundOps    map[string]RefundReceipt
}

// NewFiatRTGSRail initializes a Fiat RTGS clearing adapter.
func NewFiatRTGSRail(name string, clk clock.Clock, reg *corridor.Registry) *FiatRTGSRail {
	if clk == nil {
		clk = clock.RealClock{}
	}
	if reg == nil {
		reg = corridor.DefaultRegistry()
	}
	return &FiatRTGSRail{
		name:         name,
		clk:          clk,
		corridors:    reg,
		nextSeq:      1,
		participants: make(map[string]struct{}),
		balances:     make(map[string]int64),
		earmarks:     make(map[string]*rtgsEarmark),
		txs:          make(map[string]TxStatus),
		lockOps:      make(map[string]LockReceipt),
		releaseOps:   make(map[string]ReleaseReceipt),
		refundOps:    make(map[string]RefundReceipt),
	}
}

// Credit deposits Nostro/Vostro liquidity for a clearing member.
func (r *FiatRTGSRail) Credit(account, asset string, amountMicro int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.participants[account] = struct{}{}
	r.balances[balanceKey(account, asset)] += amountMicro
}

func (r *FiatRTGSRail) RailType() domain.RailType { return domain.RailFiatRTGS }
func (r *FiatRTGSRail) Name() string              { return r.name }

// Lock places a clearing-center earmark after validating the corridor cut-off window.
func (r *FiatRTGSRail) Lock(_ context.Context, req LockRequest) (LockReceipt, error) {
	if req.AmountMicro <= 0 || req.Sender == "" || req.Receiver == "" || req.Asset == "" {
		return LockReceipt{}, ErrInvalidRequest
	}
	r.mu.Lock()
	defer r.mu.Unlock()

	if req.ClientOpID != "" {
		if rec, ok := r.lockOps[req.ClientOpID]; ok {
			return rec, nil
		}
	}
	if req.CorridorID != "" {
		if _, err := r.corridors.CheckWindow(req.CorridorID, r.clk.Now()); err != nil {
			return LockReceipt{}, fmt.Errorf("%w: %v", ErrCutoffClosed, err)
		}
	}
	bk := balanceKey(req.Sender, req.Asset)
	if r.balances[bk] < req.AmountMicro {
		return LockReceipt{}, fmt.Errorf("%w: %s has %d %s, need %d", ErrInsufficientFunds, req.Sender, r.balances[bk], req.Asset, req.AmountMicro)
	}
	r.balances[bk] -= req.AmountMicro
	r.participants[req.Sender] = struct{}{}
	r.participants[req.Receiver] = struct{}{}

	seq := r.nextSeq
	r.nextSeq++
	lockID := fmt.Sprintf("rtgs:%s:%06d", req.Asset, seq)
	txID := fmt.Sprintf("PACS008-EARMARK-%06d", seq)
	r.earmarks[lockID] = &rtgsEarmark{
		LockID:      lockID,
		CorridorID:  req.CorridorID,
		UETR:        req.UETR,
		Asset:       req.Asset,
		AmountMicro: req.AmountMicro,
		Sender:      req.Sender,
		Receiver:    req.Receiver,
		Status:      LockActive,
		LockTxID:    txID,
	}
	r.txs[txID] = TxStatus{TxID: txID, Code: TxFinalized, BlockNumber: seq, Confirmations: 1}
	receipt := LockReceipt{
		LockID:        lockID,
		TxID:          txID,
		BlockNumber:   seq,
		BlockHash:     "rtgs-final",
		Confirmations: 1,
		Finalized:     true,
		LedgerTime:    r.clk.Now(),
	}
	if req.ClientOpID != "" {
		r.lockOps[req.ClientOpID] = receipt
	}
	return receipt, nil
}

// Release commits irrevocable central-bank/clearing-center settlement (camt.054).
func (r *FiatRTGSRail) Release(_ context.Context, req ReleaseRequest) (ReleaseReceipt, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if req.ClientOpID != "" {
		if rec, ok := r.releaseOps[req.ClientOpID]; ok {
			return rec, nil
		}
	}
	em, ok := r.earmarks[req.LockID]
	if !ok {
		return ReleaseReceipt{}, ErrLockNotFound
	}
	if em.Status != LockActive {
		return ReleaseReceipt{}, fmt.Errorf("%w: status=%s", ErrAlreadyFinalized, em.Status)
	}
	r.balances[balanceKey(em.Receiver, em.Asset)] += em.AmountMicro
	em.Status = LockSettled

	seq := r.nextSeq
	r.nextSeq++
	txID := fmt.Sprintf("CAMT054-SETTLE-%06d", seq)
	em.SettleTxID = txID
	r.txs[txID] = TxStatus{TxID: txID, Code: TxFinalized, BlockNumber: seq, Confirmations: 1}
	receipt := ReleaseReceipt{
		LockID:        em.LockID,
		TxID:          txID,
		BlockNumber:   seq,
		BlockHash:     "rtgs-final",
		Confirmations: 1,
		Finalized:     true,
		SettlementRef: fmt.Sprintf("%s/%s", txID, em.UETR),
		LedgerTime:    r.clk.Now(),
	}
	if req.ClientOpID != "" {
		r.releaseOps[req.ClientOpID] = receipt
	}
	return receipt, nil
}

// Refund recalls an uncommitted RTGS earmark back to the sender immediately.
func (r *FiatRTGSRail) Refund(_ context.Context, req RefundRequest) (RefundReceipt, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if req.ClientOpID != "" {
		if rec, ok := r.refundOps[req.ClientOpID]; ok {
			return rec, nil
		}
	}
	em, ok := r.earmarks[req.LockID]
	if !ok {
		return RefundReceipt{}, ErrLockNotFound
	}
	if em.Status != LockActive {
		return RefundReceipt{}, fmt.Errorf("%w: status=%s", ErrAlreadyFinalized, em.Status)
	}
	r.balances[balanceKey(em.Sender, em.Asset)] += em.AmountMicro
	em.Status = LockRefunded

	seq := r.nextSeq
	r.nextSeq++
	txID := fmt.Sprintf("CAMT056-RECALL-%06d", seq)
	em.RefundTxID = txID
	r.txs[txID] = TxStatus{TxID: txID, Code: TxFinalized, BlockNumber: seq, Confirmations: 1}
	receipt := RefundReceipt{
		LockID:        em.LockID,
		TxID:          txID,
		BlockNumber:   seq,
		BlockHash:     "rtgs-final",
		Confirmations: 1,
		Finalized:     true,
		LedgerTime:    r.clk.Now(),
	}
	if req.ClientOpID != "" {
		r.refundOps[req.ClientOpID] = receipt
	}
	return receipt, nil
}

func (r *FiatRTGSRail) QueryTx(_ context.Context, txID string) (TxStatus, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if st, ok := r.txs[txID]; ok {
		return st, nil
	}
	return TxStatus{TxID: txID, Code: TxNotFound}, nil
}

func (r *FiatRTGSRail) QueryLock(_ context.Context, lockID string) (LockSnapshot, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	em, ok := r.earmarks[lockID]
	if !ok {
		return LockSnapshot{LockID: lockID, Status: LockNotFound}, nil
	}
	return LockSnapshot{
		LockID:      em.LockID,
		Status:      em.Status,
		Asset:       em.Asset,
		AmountMicro: em.AmountMicro,
		Sender:      em.Sender,
		Receiver:    em.Receiver,
		LockTxID:    em.LockTxID,
		SettleTxID:  em.SettleTxID,
		RefundTxID:  em.RefundTxID,
	}, nil
}

func (r *FiatRTGSRail) Balance(account, asset string) int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.balances[balanceKey(account, asset)]
}

func (r *FiatRTGSRail) TotalEscrowed(asset string) int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	var total int64
	for _, em := range r.earmarks {
		if em.Asset == asset && em.Status == LockActive {
			total += em.AmountMicro
		}
	}
	return total
}

func (r *FiatRTGSRail) TotalSupply(asset string) int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	var total int64
	for p := range r.participants {
		total += r.balances[balanceKey(p, asset)]
	}
	for _, em := range r.earmarks {
		if em.Asset == asset && em.Status == LockActive {
			total += em.AmountMicro
		}
	}
	return total
}

func (r *FiatRTGSRail) Participants() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]string, 0, len(r.participants))
	for p := range r.participants {
		out = append(out, p)
	}
	slices.Sort(out)
	return out
}
