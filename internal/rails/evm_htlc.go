package rails

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/clock"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/crypto"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/domain"
)

type evmHTLC struct {
	LockID           string
	Asset            string
	AmountMicro      int64
	Sender           string
	Receiver         string
	Hashlock         [32]byte
	Timelock         time.Time
	Status           LockStatusCode
	LockTxID         string
	SettleTxID       string
	RefundTxID       string
	RevealedPreimage []byte
}

func (c *evmHTLC) clone() *evmHTLC {
	cp := *c
	if c.RevealedPreimage != nil {
		cp.RevealedPreimage = append([]byte(nil), c.RevealedPreimage...)
	}
	return &cp
}

type evmTxRecord struct {
	TxID        string
	BlockNumber uint64
	BlockHash   string
}

type evmStateSnapshot struct {
	balances   map[string]int64
	contracts  map[string]*evmHTLC
	txs        map[string]evmTxRecord
	lockOps    map[string]LockReceipt
	releaseOps map[string]ReleaseReceipt
	refundOps  map[string]RefundReceipt
	nextSeq    uint64
}

type evmBlock struct {
	Number     uint64
	Hash       string
	ParentHash string
	TxIDs      []string
	SnapAfter  evmStateSnapshot
}

// ReorgResult summarizes a simulated chain reorganization.
type ReorgResult struct {
	ReorgDepth    uint64
	ForkBaseBlock uint64
	NewTipBlock   uint64
	OrphanedTxIDs []string
}

// EVMHTLCRail simulates Solidity HashedTimelockERC20 with confirmation-depth
// finality and snapshot-backed chain-reorganization rollback.
type EVMHTLCRail struct {
	mu               sync.Mutex
	name             string
	clk              clock.Clock
	requiredConf     uint64
	autoMineBlocks   uint64
	forkCounter      uint64
	blocks           []evmBlock
	participants     map[string]struct{}
	balances         map[string]int64
	contracts        map[string]*evmHTLC
	txs              map[string]evmTxRecord
	orphanedTxs      map[string]struct{}
	lockOps          map[string]LockReceipt
	releaseOps       map[string]ReleaseReceipt
	refundOps        map[string]RefundReceipt
	nextSeq          uint64
}

// NewEVMHTLCRail initializes an EVM HTLC simulator. By default,
// requiredConf=6 and autoMineBlocks=6 so standard operations finalize
// immediately unless a test lowers autoMineBlocks to simulate pending finality
// and shallow reorgs.
func NewEVMHTLCRail(name string, clk clock.Clock, requiredConf uint64) *EVMHTLCRail {
	if clk == nil {
		clk = clock.RealClock{}
	}
	if requiredConf == 0 {
		requiredConf = 6
	}
	r := &EVMHTLCRail{
		name:           name,
		clk:            clk,
		requiredConf:   requiredConf,
		autoMineBlocks: requiredConf,
		participants:   make(map[string]struct{}),
		balances:       make(map[string]int64),
		contracts:      make(map[string]*evmHTLC),
		txs:            make(map[string]evmTxRecord),
		orphanedTxs:    make(map[string]struct{}),
		lockOps:        make(map[string]LockReceipt),
		releaseOps:     make(map[string]ReleaseReceipt),
		refundOps:      make(map[string]RefundReceipt),
		nextSeq:        1,
	}
	genesis := evmBlock{
		Number:     0,
		Hash:       makeBlockHash(0, 0, "genesis"),
		ParentHash: "0x0",
		SnapAfter:  r.snapshotLocked(),
	}
	r.blocks = append(r.blocks, genesis)
	return r
}

// SetAutoMineBlocks configures how many blocks are mined immediately after each tx.
// Set to 1 to test shallow confirmation-window reorgs prior to finality.
func (r *EVMHTLCRail) SetAutoMineBlocks(n uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if n == 0 {
		n = 1
	}
	r.autoMineBlocks = n
}

// RequiredConfirmations returns the configured finality depth.
func (r *EVMHTLCRail) RequiredConfirmations() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.requiredConf
}

// Credit mints genesis ERC-20 balance and checkpoints block 0 snapshot so a
// deep reorg never destroys genesis funding.
func (r *EVMHTLCRail) Credit(account, asset string, amountMicro int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.participants[account] = struct{}{}
	r.balances[balanceKey(account, asset)] += amountMicro
	for i := range r.blocks {
		r.blocks[i].SnapAfter.balances[balanceKey(account, asset)] += amountMicro
	}
}

func (r *EVMHTLCRail) RailType() domain.RailType { return domain.RailEVMHTLC }
func (r *EVMHTLCRail) Name() string              { return r.name }

// Lock simulates HashedTimelockERC20.newContract.
func (r *EVMHTLCRail) Lock(_ context.Context, req LockRequest) (LockReceipt, error) {
	if req.AmountMicro <= 0 || req.Sender == "" || req.Receiver == "" || req.Asset == "" {
		return LockReceipt{}, ErrInvalidRequest
	}
	var zero [32]byte
	if req.Hashlock == zero {
		return LockReceipt{}, fmt.Errorf("%w: empty EVM hashlock", ErrInvalidPreimage)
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
	idDigest := sha256.Sum256([]byte(fmt.Sprintf("%s:%d:%s", req.Sender, seq, hex.EncodeToString(req.Hashlock[:]))))
	lockID := "0x" + hex.EncodeToString(idDigest[:16])
	txID := fmt.Sprintf("0xEVM-LOCK-%06d-%d", seq, r.forkCounter)

	blk := r.appendBlockLocked(txID)
	r.contracts[lockID] = &evmHTLC{
		LockID:      lockID,
		Asset:       req.Asset,
		AmountMicro: req.AmountMicro,
		Sender:      req.Sender,
		Receiver:    req.Receiver,
		Hashlock:    req.Hashlock,
		Timelock:    req.CancelAfter.UTC(),
		Status:      LockActive,
		LockTxID:    txID,
	}
	r.txs[txID] = evmTxRecord{TxID: txID, BlockNumber: blk.Number, BlockHash: blk.Hash}

	// Capture state snapshot after applying tx.
	r.blocks[len(r.blocks)-1].SnapAfter = r.snapshotLocked()

	// Optionally mine additional confirmations immediately.
	if r.autoMineBlocks > 1 {
		for i := uint64(1); i < r.autoMineBlocks; i++ {
			r.appendBlockLocked("")
		}
	}
	conf := r.confirmationsLocked(blk.Number)
	receipt := LockReceipt{
		LockID:        lockID,
		TxID:          txID,
		BlockNumber:   blk.Number,
		BlockHash:     blk.Hash,
		Confirmations: conf,
		Finalized:     conf >= r.requiredConf,
		LedgerTime:    r.clk.Now(),
	}
	if req.ClientOpID != "" {
		r.lockOps[req.ClientOpID] = receipt
		r.blocks[len(r.blocks)-1].SnapAfter = r.snapshotLocked()
	}
	return receipt, nil
}

// Release simulates HashedTimelockERC20.withdraw(contractId, preimage).
func (r *EVMHTLCRail) Release(_ context.Context, req ReleaseRequest) (ReleaseReceipt, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if req.ClientOpID != "" {
		if rec, ok := r.releaseOps[req.ClientOpID]; ok {
			return rec, nil
		}
	}
	c, ok := r.contracts[req.LockID]
	if !ok {
		return ReleaseReceipt{}, ErrLockNotFound
	}
	if c.Status != LockActive {
		return ReleaseReceipt{}, fmt.Errorf("%w: status=%s", ErrAlreadyFinalized, c.Status)
	}
	now := r.clk.Now()
	if !c.Timelock.IsZero() && !now.Before(c.Timelock) {
		return ReleaseReceipt{}, fmt.Errorf("%w: timelock %s passed at %s", ErrTimelockExpired, c.Timelock.Format(time.RFC3339), now.Format(time.RFC3339))
	}
	if err := crypto.VerifyEVMHashlock(c.Hashlock, req.Preimage); err != nil {
		return ReleaseReceipt{}, fmt.Errorf("%w: %v", ErrInvalidPreimage, err)
	}

	r.balances[balanceKey(c.Receiver, c.Asset)] += c.AmountMicro
	c.Status = LockSettled
	c.RevealedPreimage = append([]byte(nil), req.Preimage...)

	seq := r.nextSeq
	r.nextSeq++
	txID := fmt.Sprintf("0xEVM-WITHDRAW-%06d-%d", seq, r.forkCounter)
	blk := r.appendBlockLocked(txID)
	c.SettleTxID = txID
	r.txs[txID] = evmTxRecord{TxID: txID, BlockNumber: blk.Number, BlockHash: blk.Hash}
	r.blocks[len(r.blocks)-1].SnapAfter = r.snapshotLocked()

	if r.autoMineBlocks > 1 {
		for i := uint64(1); i < r.autoMineBlocks; i++ {
			r.appendBlockLocked("")
		}
	}
	conf := r.confirmationsLocked(blk.Number)
	receipt := ReleaseReceipt{
		LockID:        c.LockID,
		TxID:          txID,
		BlockNumber:   blk.Number,
		BlockHash:     blk.Hash,
		Confirmations: conf,
		Finalized:     conf >= r.requiredConf,
		SettlementRef: txID,
		LedgerTime:    now,
	}
	if req.ClientOpID != "" {
		r.releaseOps[req.ClientOpID] = receipt
		r.blocks[len(r.blocks)-1].SnapAfter = r.snapshotLocked()
	}
	return receipt, nil
}

// Refund simulates HashedTimelockERC20.refund(contractId).
func (r *EVMHTLCRail) Refund(_ context.Context, req RefundRequest) (RefundReceipt, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if req.ClientOpID != "" {
		if rec, ok := r.refundOps[req.ClientOpID]; ok {
			return rec, nil
		}
	}
	c, ok := r.contracts[req.LockID]
	if !ok {
		return RefundReceipt{}, ErrLockNotFound
	}
	if c.Status != LockActive {
		return RefundReceipt{}, fmt.Errorf("%w: status=%s", ErrAlreadyFinalized, c.Status)
	}
	now := r.clk.Now()
	if now.Before(c.Timelock) {
		return RefundReceipt{}, fmt.Errorf("%w: timelock %s > now %s", ErrTimelockNotExpired, c.Timelock.Format(time.RFC3339), now.Format(time.RFC3339))
	}

	r.balances[balanceKey(c.Sender, c.Asset)] += c.AmountMicro
	c.Status = LockRefunded

	seq := r.nextSeq
	r.nextSeq++
	txID := fmt.Sprintf("0xEVM-REFUND-%06d-%d", seq, r.forkCounter)
	blk := r.appendBlockLocked(txID)
	c.RefundTxID = txID
	r.txs[txID] = evmTxRecord{TxID: txID, BlockNumber: blk.Number, BlockHash: blk.Hash}
	r.blocks[len(r.blocks)-1].SnapAfter = r.snapshotLocked()

	if r.autoMineBlocks > 1 {
		for i := uint64(1); i < r.autoMineBlocks; i++ {
			r.appendBlockLocked("")
		}
	}
	conf := r.confirmationsLocked(blk.Number)
	receipt := RefundReceipt{
		LockID:        c.LockID,
		TxID:          txID,
		BlockNumber:   blk.Number,
		BlockHash:     blk.Hash,
		Confirmations: conf,
		Finalized:     conf >= r.requiredConf,
		LedgerTime:    now,
	}
	if req.ClientOpID != "" {
		r.refundOps[req.ClientOpID] = receipt
		r.blocks[len(r.blocks)-1].SnapAfter = r.snapshotLocked()
	}
	return receipt, nil
}

// MineBlocks advances the canonical EVM tip by n empty blocks.
func (r *EVMHTLCRail) MineBlocks(n uint64) uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	for i := uint64(0); i < n; i++ {
		r.appendBlockLocked("")
	}
	return r.blocks[len(r.blocks)-1].Number
}

// TipBlock returns the current canonical block height.
func (r *EVMHTLCRail) TipBlock() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.blocks[len(r.blocks)-1].Number
}

// SimulateReorg reverts the top depth canonical blocks, restores exact pre-fork
// ledger state (balances, contracts, tx receipts), records all evicted tx IDs
// as TxOrphaned, and mines depth empty replacement blocks on the new fork.
func (r *EVMHTLCRail) SimulateReorg(depth uint64) (ReorgResult, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if depth == 0 {
		return ReorgResult{NewTipBlock: r.blocks[len(r.blocks)-1].Number}, nil
	}
	maxDepth := uint64(len(r.blocks) - 1)
	if depth > maxDepth {
		depth = maxDepth
	}
	if depth == 0 {
		return ReorgResult{NewTipBlock: 0}, nil
	}

	forkBaseIdx := len(r.blocks) - 1 - int(depth)
	var orphaned []string
	for i := forkBaseIdx + 1; i < len(r.blocks); i++ {
		for _, txID := range r.blocks[i].TxIDs {
			r.orphanedTxs[txID] = struct{}{}
			orphaned = append(orphaned, txID)
		}
	}

	// Roll back blocks and restore exact snapshot from forkBaseIdx.
	r.blocks = r.blocks[:forkBaseIdx+1]
	r.restoreLocked(r.blocks[forkBaseIdx].SnapAfter)
	r.forkCounter++

	// Mine replacement canonical fork blocks so height matches or exceeds prior tip.
	for i := uint64(0); i < depth; i++ {
		r.appendBlockLocked("")
	}

	return ReorgResult{
		ReorgDepth:    depth,
		ForkBaseBlock: r.blocks[forkBaseIdx].Number,
		NewTipBlock:   r.blocks[len(r.blocks)-1].Number,
		OrphanedTxIDs: orphaned,
	}, nil
}

func (r *EVMHTLCRail) QueryTx(_ context.Context, txID string) (TxStatus, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, orphan := r.orphanedTxs[txID]; orphan {
		return TxStatus{TxID: txID, Code: TxOrphaned}, nil
	}
	tx, ok := r.txs[txID]
	if !ok {
		return TxStatus{TxID: txID, Code: TxNotFound}, nil
	}
	conf := r.confirmationsLocked(tx.BlockNumber)
	code := TxConfirmed
	if conf >= r.requiredConf {
		code = TxFinalized
	}
	return TxStatus{
		TxID:          txID,
		Code:          code,
		BlockNumber:   tx.BlockNumber,
		BlockHash:     tx.BlockHash,
		Confirmations: conf,
	}, nil
}

func (r *EVMHTLCRail) QueryLock(_ context.Context, lockID string) (LockSnapshot, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	c, ok := r.contracts[lockID]
	if !ok {
		return LockSnapshot{LockID: lockID, Status: LockNotFound}, nil
	}
	return LockSnapshot{
		LockID:           c.LockID,
		Status:           c.Status,
		Asset:            c.Asset,
		AmountMicro:      c.AmountMicro,
		Sender:           c.Sender,
		Receiver:         c.Receiver,
		CancelAfter:      c.Timelock,
		RevealedPreimage: append([]byte(nil), c.RevealedPreimage...),
		LockTxID:         c.LockTxID,
		SettleTxID:       c.SettleTxID,
		RefundTxID:       c.RefundTxID,
	}, nil
}

func (r *EVMHTLCRail) Balance(account, asset string) int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.balances[balanceKey(account, asset)]
}

func (r *EVMHTLCRail) TotalEscrowed(asset string) int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	var total int64
	for _, c := range r.contracts {
		if c.Asset == asset && c.Status == LockActive {
			total += c.AmountMicro
		}
	}
	return total
}

func (r *EVMHTLCRail) TotalSupply(asset string) int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	var total int64
	for p := range r.participants {
		total += r.balances[balanceKey(p, asset)]
	}
	for _, c := range r.contracts {
		if c.Asset == asset && c.Status == LockActive {
			total += c.AmountMicro
		}
	}
	return total
}

func (r *EVMHTLCRail) Participants() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]string, 0, len(r.participants))
	for p := range r.participants {
		out = append(out, p)
	}
	slices.Sort(out)
	return out
}

func (r *EVMHTLCRail) appendBlockLocked(txID string) evmBlock {
	parent := r.blocks[len(r.blocks)-1]
	num := parent.Number + 1
	var txIDs []string
	if txID != "" {
		txIDs = []string{txID}
	}
	blk := evmBlock{
		Number:     num,
		Hash:       makeBlockHash(num, r.forkCounter, txID),
		ParentHash: parent.Hash,
		TxIDs:      txIDs,
		SnapAfter:  r.snapshotLocked(),
	}
	r.blocks = append(r.blocks, blk)
	return blk
}

func (r *EVMHTLCRail) confirmationsLocked(txBlock uint64) uint64 {
	tip := r.blocks[len(r.blocks)-1].Number
	if tip < txBlock {
		return 0
	}
	return tip - txBlock + 1
}

func (r *EVMHTLCRail) snapshotLocked() evmStateSnapshot {
	bal := make(map[string]int64, len(r.balances))
	for k, v := range r.balances {
		bal[k] = v
	}
	ct := make(map[string]*evmHTLC, len(r.contracts))
	for k, v := range r.contracts {
		ct[k] = v.clone()
	}
	txs := make(map[string]evmTxRecord, len(r.txs))
	for k, v := range r.txs {
		txs[k] = v
	}
	lo := make(map[string]LockReceipt, len(r.lockOps))
	for k, v := range r.lockOps {
		lo[k] = v
	}
	ro := make(map[string]ReleaseReceipt, len(r.releaseOps))
	for k, v := range r.releaseOps {
		ro[k] = v
	}
	rf := make(map[string]RefundReceipt, len(r.refundOps))
	for k, v := range r.refundOps {
		rf[k] = v
	}
	return evmStateSnapshot{
		balances:   bal,
		contracts:  ct,
		txs:        txs,
		lockOps:    lo,
		releaseOps: ro,
		refundOps:  rf,
		nextSeq:    r.nextSeq,
	}
}

func (r *EVMHTLCRail) restoreLocked(s evmStateSnapshot) {
	r.balances = make(map[string]int64, len(s.balances))
	for k, v := range s.balances {
		r.balances[k] = v
	}
	r.contracts = make(map[string]*evmHTLC, len(s.contracts))
	for k, v := range s.contracts {
		r.contracts[k] = v.clone()
	}
	r.txs = make(map[string]evmTxRecord, len(s.txs))
	for k, v := range s.txs {
		r.txs[k] = v
	}
	r.lockOps = make(map[string]LockReceipt, len(s.lockOps))
	for k, v := range s.lockOps {
		r.lockOps[k] = v
	}
	r.releaseOps = make(map[string]ReleaseReceipt, len(s.releaseOps))
	for k, v := range s.releaseOps {
		r.releaseOps[k] = v
	}
	r.refundOps = make(map[string]RefundReceipt, len(s.refundOps))
	for k, v := range s.refundOps {
		r.refundOps[k] = v
	}
	r.nextSeq = s.nextSeq
}

func makeBlockHash(num, fork uint64, salt string) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("blk:%d:fork:%d:%s", num, fork, salt)))
	return "0x" + hex.EncodeToString(sum[:16])
}
