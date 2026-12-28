package rails

import (
	"context"
	"encoding/hex"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/clock"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/crypto"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/domain"
)

type xrplEscrow struct {
	LockID              string
	OfferSequence       uint64
	Asset               string
	AmountMicro         int64
	Sender              string
	Receiver            string
	Condition           []byte
	FinishAfter         time.Time
	CancelAfter         time.Time
	Status              LockStatusCode
	LockTxID            string
	SettleTxID          string
	RefundTxID          string
	RevealedFulfillment []byte
	RevealedPreimage    []byte
}

type xrplTx struct {
	TxID        string
	LedgerIndex uint64
}

// XRPLEscrowRail simulates XRPL native EscrowCreate, EscrowFinish, and
// EscrowCancel semantics with IETF PREIMAGE-SHA-256 Crypto-Conditions.
type XRPLEscrowRail struct {
	mu           sync.Mutex
	name         string
	clk          clock.Clock
	ledgerIndex  uint64
	nextSeq      uint64
	autoValidate bool
	balances     map[string]int64
	participants map[string]struct{}
	escrows      map[string]*xrplEscrow
	txs          map[string]xrplTx
	lockOps      map[string]LockReceipt
	releaseOps   map[string]ReleaseReceipt
	refundOps    map[string]RefundReceipt
}

// NewXRPLEscrowRail initializes an XRPL Escrow simulator.
func NewXRPLEscrowRail(name string, clk clock.Clock) *XRPLEscrowRail {
	if clk == nil {
		clk = clock.RealClock{}
	}
	return &XRPLEscrowRail{
		name:         name,
		clk:          clk,
		ledgerIndex:  90_000_000,
		nextSeq:      1,
		autoValidate: true,
		balances:     make(map[string]int64),
		participants: make(map[string]struct{}),
		escrows:      make(map[string]*xrplEscrow),
		txs:          make(map[string]xrplTx),
		lockOps:      make(map[string]LockReceipt),
		releaseOps:   make(map[string]ReleaseReceipt),
		refundOps:    make(map[string]RefundReceipt),
	}
}

// SetAutoValidate controls whether newly submitted txs immediately validate.
func (r *XRPLEscrowRail) SetAutoValidate(v bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.autoValidate = v
}

// AdvanceLedger closes n validated XRPL ledgers.
func (r *XRPLEscrowRail) AdvanceLedger(n uint64) uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.ledgerIndex += n
	return r.ledgerIndex
}

// Credit funds an XRPL account (genesis funding / mint).
func (r *XRPLEscrowRail) Credit(account, asset string, amountMicro int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.participants[account] = struct{}{}
	r.balances[balanceKey(account, asset)] += amountMicro
}

func (r *XRPLEscrowRail) RailType() domain.RailType { return domain.RailXRPLEscrow }
func (r *XRPLEscrowRail) Name() string              { return r.name }

// Lock simulates XRPL EscrowCreate.
func (r *XRPLEscrowRail) Lock(_ context.Context, req LockRequest) (LockReceipt, error) {
	if req.AmountMicro <= 0 || req.Sender == "" || req.Receiver == "" || req.Asset == "" {
		return LockReceipt{}, ErrInvalidRequest
	}
	if len(req.Condition) != crypto.XRPLConditionLen {
		return LockReceipt{}, fmt.Errorf("%w: invalid XRPL condition length %d", ErrInvalidPreimage, len(req.Condition))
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
	if r.autoValidate {
		r.ledgerIndex++
	}
	ledger := r.ledgerIndex
	if !r.autoValidate {
		ledger = r.ledgerIndex + 1
	}

	lockID := fmt.Sprintf("xrpl:%s:%d", req.Sender, seq)
	txID := fmt.Sprintf("XRPL-CREATE-%06d", seq)
	condCopy := append([]byte(nil), req.Condition...)

	r.escrows[lockID] = &xrplEscrow{
		LockID:        lockID,
		OfferSequence: seq,
		Asset:         req.Asset,
		AmountMicro:   req.AmountMicro,
		Sender:        req.Sender,
		Receiver:      req.Receiver,
		Condition:     condCopy,
		FinishAfter:   req.FinishAfter.UTC(),
		CancelAfter:   req.CancelAfter.UTC(),
		Status:        LockActive,
		LockTxID:      txID,
	}
	r.txs[txID] = xrplTx{TxID: txID, LedgerIndex: ledger}

	receipt := LockReceipt{
		LockID:        lockID,
		TxID:          txID,
		BlockNumber:   ledger,
		BlockHash:     fmt.Sprintf("xrpl-ledger-%d", ledger),
		Confirmations: r.confirmationsLocked(ledger),
		Finalized:     r.ledgerIndex >= ledger,
		LedgerTime:    r.clk.Now(),
	}
	if req.ClientOpID != "" {
		r.lockOps[req.ClientOpID] = receipt
	}
	return receipt, nil
}

// Release simulates XRPL EscrowFinish with PREIMAGE-SHA-256 verification.
func (r *XRPLEscrowRail) Release(_ context.Context, req ReleaseRequest) (ReleaseReceipt, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if req.ClientOpID != "" {
		if rec, ok := r.releaseOps[req.ClientOpID]; ok {
			return rec, nil
		}
	}

	e, ok := r.escrows[req.LockID]
	if !ok {
		return ReleaseReceipt{}, ErrLockNotFound
	}
	if e.Status != LockActive {
		return ReleaseReceipt{}, fmt.Errorf("%w: status=%s", ErrAlreadyFinalized, e.Status)
	}
	now := r.clk.Now()
	if !e.FinishAfter.IsZero() && now.Before(e.FinishAfter) {
		return ReleaseReceipt{}, fmt.Errorf("%w: finish_after %s", ErrTimelockNotExpired, e.FinishAfter.Format(time.RFC3339))
	}
	if !e.CancelAfter.IsZero() && !now.Before(e.CancelAfter) {
		return ReleaseReceipt{}, fmt.Errorf("%w: cancel_after %s passed at %s", ErrTimelockExpired, e.CancelAfter.Format(time.RFC3339), now.Format(time.RFC3339))
	}

	fulfillment := req.Fulfillment
	if len(fulfillment) == 0 && len(req.Preimage) == crypto.PreimageSize {
		var err error
		fulfillment, err = crypto.EncodeXRPLFulfillment(req.Preimage)
		if err != nil {
			return ReleaseReceipt{}, fmt.Errorf("%w: %v", ErrInvalidPreimage, err)
		}
	}
	preimage, err := crypto.VerifyXRPLFulfillment(e.Condition, fulfillment)
	if err != nil {
		return ReleaseReceipt{}, fmt.Errorf("%w: %v", ErrInvalidPreimage, err)
	}

	r.balances[balanceKey(e.Receiver, e.Asset)] += e.AmountMicro
	e.Status = LockSettled
	e.RevealedFulfillment = append([]byte(nil), fulfillment...)
	e.RevealedPreimage = append([]byte(nil), preimage...)

	seq := r.nextSeq
	r.nextSeq++
	if r.autoValidate {
		r.ledgerIndex++
	}
	ledger := r.ledgerIndex
	if !r.autoValidate {
		ledger = r.ledgerIndex + 1
	}
	txID := fmt.Sprintf("XRPL-FINISH-%06d", seq)
	e.SettleTxID = txID
	r.txs[txID] = xrplTx{TxID: txID, LedgerIndex: ledger}

	receipt := ReleaseReceipt{
		LockID:        e.LockID,
		TxID:          txID,
		BlockNumber:   ledger,
		BlockHash:     fmt.Sprintf("xrpl-ledger-%d", ledger),
		Confirmations: r.confirmationsLocked(ledger),
		Finalized:     r.ledgerIndex >= ledger,
		SettlementRef: txID + ":" + hex.EncodeToString(preimage[:4]),
		LedgerTime:    now,
	}
	if req.ClientOpID != "" {
		r.releaseOps[req.ClientOpID] = receipt
	}
	return receipt, nil
}

// Refund simulates XRPL EscrowCancel strictly gated by CancelAfter.
func (r *XRPLEscrowRail) Refund(_ context.Context, req RefundRequest) (RefundReceipt, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if req.ClientOpID != "" {
		if rec, ok := r.refundOps[req.ClientOpID]; ok {
			return rec, nil
		}
	}

	e, ok := r.escrows[req.LockID]
	if !ok {
		return RefundReceipt{}, ErrLockNotFound
	}
	if e.Status != LockActive {
		return RefundReceipt{}, fmt.Errorf("%w: status=%s", ErrAlreadyFinalized, e.Status)
	}
	now := r.clk.Now()
	if now.Before(e.CancelAfter) {
		return RefundReceipt{}, fmt.Errorf("%w: cancel_after %s > now %s", ErrTimelockNotExpired, e.CancelAfter.Format(time.RFC3339), now.Format(time.RFC3339))
	}

	r.balances[balanceKey(e.Sender, e.Asset)] += e.AmountMicro
	e.Status = LockRefunded

	seq := r.nextSeq
	r.nextSeq++
	if r.autoValidate {
		r.ledgerIndex++
	}
	ledger := r.ledgerIndex
	if !r.autoValidate {
		ledger = r.ledgerIndex + 1
	}
	txID := fmt.Sprintf("XRPL-CANCEL-%06d", seq)
	e.RefundTxID = txID
	r.txs[txID] = xrplTx{TxID: txID, LedgerIndex: ledger}

	receipt := RefundReceipt{
		LockID:        e.LockID,
		TxID:          txID,
		BlockNumber:   ledger,
		BlockHash:     fmt.Sprintf("xrpl-ledger-%d", ledger),
		Confirmations: r.confirmationsLocked(ledger),
		Finalized:     r.ledgerIndex >= ledger,
		LedgerTime:    now,
	}
	if req.ClientOpID != "" {
		r.refundOps[req.ClientOpID] = receipt
	}
	return receipt, nil
}

func (r *XRPLEscrowRail) QueryTx(_ context.Context, txID string) (TxStatus, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	tx, ok := r.txs[txID]
	if !ok {
		return TxStatus{TxID: txID, Code: TxNotFound}, nil
	}
	if r.ledgerIndex < tx.LedgerIndex {
		return TxStatus{TxID: txID, Code: TxPending, BlockNumber: tx.LedgerIndex}, nil
	}
	return TxStatus{
		TxID:          txID,
		Code:          TxFinalized,
		BlockNumber:   tx.LedgerIndex,
		BlockHash:     fmt.Sprintf("xrpl-ledger-%d", tx.LedgerIndex),
		Confirmations: r.ledgerIndex - tx.LedgerIndex + 1,
	}, nil
}

func (r *XRPLEscrowRail) QueryLock(_ context.Context, lockID string) (LockSnapshot, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	e, ok := r.escrows[lockID]
	if !ok {
		return LockSnapshot{LockID: lockID, Status: LockNotFound}, nil
	}
	return LockSnapshot{
		LockID:              e.LockID,
		Status:              e.Status,
		Asset:               e.Asset,
		AmountMicro:         e.AmountMicro,
		Sender:              e.Sender,
		Receiver:            e.Receiver,
		FinishAfter:         e.FinishAfter,
		CancelAfter:         e.CancelAfter,
		RevealedPreimage:    append([]byte(nil), e.RevealedPreimage...),
		RevealedFulfillment: append([]byte(nil), e.RevealedFulfillment...),
		LockTxID:            e.LockTxID,
		SettleTxID:          e.SettleTxID,
		RefundTxID:          e.RefundTxID,
	}, nil
}

func (r *XRPLEscrowRail) Balance(account, asset string) int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.balances[balanceKey(account, asset)]
}

func (r *XRPLEscrowRail) TotalEscrowed(asset string) int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	var total int64
	for _, e := range r.escrows {
		if e.Asset == asset && e.Status == LockActive {
			total += e.AmountMicro
		}
	}
	return total
}

func (r *XRPLEscrowRail) TotalSupply(asset string) int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	var total int64
	for p := range r.participants {
		total += r.balances[balanceKey(p, asset)]
	}
	for _, e := range r.escrows {
		if e.Asset == asset && e.Status == LockActive {
			total += e.AmountMicro
		}
	}
	return total
}

func (r *XRPLEscrowRail) Participants() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]string, 0, len(r.participants))
	for p := range r.participants {
		out = append(out, p)
	}
	slices.Sort(out)
	return out
}

func (r *XRPLEscrowRail) confirmationsLocked(txLedger uint64) uint64 {
	if r.ledgerIndex < txLedger {
		return 0
	}
	return r.ledgerIndex - txLedger + 1
}
