package rails

import (
	"context"
	"fmt"
	"slices"
	"sync"

	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/clock"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/domain"
)

type custodyPledge struct {
	LockID      string
	Asset       string
	CUSIP       string
	AmountMicro int64
	Sender      string
	Receiver    string
	Status      LockStatusCode
	LockTxID    string
	SettleTxID  string
	RefundTxID  string
}

// TokenizedTreasuryRail simulates institutional DvP custody for tokenized
// US Treasury bills (e.g., USTB) via Pledge -> Title Transfer -> Pledge Release.
type TokenizedTreasuryRail struct {
	mu           sync.Mutex
	name         string
	clk          clock.Clock
	nextSeq      uint64
	participants map[string]struct{}
	balances     map[string]int64
	pledges      map[string]*custodyPledge
	txs          map[string]TxStatus
	lockOps      map[string]LockReceipt
	releaseOps   map[string]ReleaseReceipt
	refundOps    map[string]RefundReceipt
}

// NewTokenizedTreasuryRail initializes a DvP tokenized Treasury custody rail.
func NewTokenizedTreasuryRail(name string, clk clock.Clock) *TokenizedTreasuryRail {
	if clk == nil {
		clk = clock.RealClock{}
	}
	return &TokenizedTreasuryRail{
		name:         name,
		clk:          clk,
		nextSeq:      1,
		participants: make(map[string]struct{}),
		balances:     make(map[string]int64),
		pledges:      make(map[string]*custodyPledge),
		txs:          make(map[string]TxStatus),
		lockOps:      make(map[string]LockReceipt),
		releaseOps:   make(map[string]ReleaseReceipt),
		refundOps:    make(map[string]RefundReceipt),
	}
}

// Credit mints tokenized Treasury units into an institutional custody account.
func (r *TokenizedTreasuryRail) Credit(account, asset string, amountMicro int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.participants[account] = struct{}{}
	r.balances[balanceKey(account, asset)] += amountMicro
}

func (r *TokenizedTreasuryRail) RailType() domain.RailType { return domain.RailTokenizedTreasury }
func (r *TokenizedTreasuryRail) Name() string              { return r.name }

func (r *TokenizedTreasuryRail) Lock(_ context.Context, req LockRequest) (LockReceipt, error) {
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
	bk := balanceKey(req.Sender, req.Asset)
	if r.balances[bk] < req.AmountMicro {
		return LockReceipt{}, fmt.Errorf("%w: %s has %d %s, need %d", ErrInsufficientFunds, req.Sender, r.balances[bk], req.Asset, req.AmountMicro)
	}
	r.balances[bk] -= req.AmountMicro
	r.participants[req.Sender] = struct{}{}
	r.participants[req.Receiver] = struct{}{}

	seq := r.nextSeq
	r.nextSeq++
	cusip := req.CUSIP
	if cusip == "" {
		cusip = "912797USTB"
	}
	lockID := fmt.Sprintf("dvp:%s:%06d", cusip, seq)
	txID := fmt.Sprintf("DVP-PLEDGE-%06d", seq)
	r.pledges[lockID] = &custodyPledge{
		LockID:      lockID,
		Asset:       req.Asset,
		CUSIP:       cusip,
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
		BlockHash:     "custody-final",
		Confirmations: 1,
		Finalized:     true,
		LedgerTime:    r.clk.Now(),
	}
	if req.ClientOpID != "" {
		r.lockOps[req.ClientOpID] = receipt
	}
	return receipt, nil
}

func (r *TokenizedTreasuryRail) Release(_ context.Context, req ReleaseRequest) (ReleaseReceipt, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if req.ClientOpID != "" {
		if rec, ok := r.releaseOps[req.ClientOpID]; ok {
			return rec, nil
		}
	}
	p, ok := r.pledges[req.LockID]
	if !ok {
		return ReleaseReceipt{}, ErrLockNotFound
	}
	if p.Status != LockActive {
		return ReleaseReceipt{}, fmt.Errorf("%w: status=%s", ErrAlreadyFinalized, p.Status)
	}
	r.balances[balanceKey(p.Receiver, p.Asset)] += p.AmountMicro
	p.Status = LockSettled

	seq := r.nextSeq
	r.nextSeq++
	txID := fmt.Sprintf("DVP-TRANSFER-%06d", seq)
	p.SettleTxID = txID
	r.txs[txID] = TxStatus{TxID: txID, Code: TxFinalized, BlockNumber: seq, Confirmations: 1}
	receipt := ReleaseReceipt{
		LockID:        p.LockID,
		TxID:          txID,
		BlockNumber:   seq,
		BlockHash:     "custody-final",
		Confirmations: 1,
		Finalized:     true,
		SettlementRef: fmt.Sprintf("%s:%s", txID, p.CUSIP),
		LedgerTime:    r.clk.Now(),
	}
	if req.ClientOpID != "" {
		r.releaseOps[req.ClientOpID] = receipt
	}
	return receipt, nil
}

func (r *TokenizedTreasuryRail) Refund(_ context.Context, req RefundRequest) (RefundReceipt, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if req.ClientOpID != "" {
		if rec, ok := r.refundOps[req.ClientOpID]; ok {
			return rec, nil
		}
	}
	p, ok := r.pledges[req.LockID]
	if !ok {
		return RefundReceipt{}, ErrLockNotFound
	}
	if p.Status != LockActive {
		return RefundReceipt{}, fmt.Errorf("%w: status=%s", ErrAlreadyFinalized, p.Status)
	}
	r.balances[balanceKey(p.Sender, p.Asset)] += p.AmountMicro
	p.Status = LockRefunded

	seq := r.nextSeq
	r.nextSeq++
	txID := fmt.Sprintf("DVP-UNPLEDGE-%06d", seq)
	p.RefundTxID = txID
	r.txs[txID] = TxStatus{TxID: txID, Code: TxFinalized, BlockNumber: seq, Confirmations: 1}
	receipt := RefundReceipt{
		LockID:        p.LockID,
		TxID:          txID,
		BlockNumber:   seq,
		BlockHash:     "custody-final",
		Confirmations: 1,
		Finalized:     true,
		LedgerTime:    r.clk.Now(),
	}
	if req.ClientOpID != "" {
		r.refundOps[req.ClientOpID] = receipt
	}
	return receipt, nil
}

func (r *TokenizedTreasuryRail) QueryTx(_ context.Context, txID string) (TxStatus, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if st, ok := r.txs[txID]; ok {
		return st, nil
	}
	return TxStatus{TxID: txID, Code: TxNotFound}, nil
}

func (r *TokenizedTreasuryRail) QueryLock(_ context.Context, lockID string) (LockSnapshot, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	p, ok := r.pledges[lockID]
	if !ok {
		return LockSnapshot{LockID: lockID, Status: LockNotFound}, nil
	}
	return LockSnapshot{
		LockID:      p.LockID,
		Status:      p.Status,
		Asset:       p.Asset,
		AmountMicro: p.AmountMicro,
		Sender:      p.Sender,
		Receiver:    p.Receiver,
		LockTxID:    p.LockTxID,
		SettleTxID:  p.SettleTxID,
		RefundTxID:  p.RefundTxID,
	}, nil
}

func (r *TokenizedTreasuryRail) Balance(account, asset string) int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.balances[balanceKey(account, asset)]
}

func (r *TokenizedTreasuryRail) TotalEscrowed(asset string) int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	var total int64
	for _, p := range r.pledges {
		if p.Asset == asset && p.Status == LockActive {
			total += p.AmountMicro
		}
	}
	return total
}

func (r *TokenizedTreasuryRail) TotalSupply(asset string) int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	var total int64
	for p := range r.participants {
		total += r.balances[balanceKey(p, asset)]
	}
	for _, p := range r.pledges {
		if p.Asset == asset && p.Status == LockActive {
			total += p.AmountMicro
		}
	}
	return total
}

func (r *TokenizedTreasuryRail) Participants() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]string, 0, len(r.participants))
	for p := range r.participants {
		out = append(out, p)
	}
	slices.Sort(out)
	return out
}
