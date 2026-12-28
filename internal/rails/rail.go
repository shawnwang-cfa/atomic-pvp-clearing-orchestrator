// Package rails defines the uniform settlement adapter contract and typed
// finality errors shared across Fiat RTGS, Tokenized Treasury DvP, XRPL Escrow,
// and EVM HTLC clearing rails.
package rails

import (
	"context"
	"errors"
	"time"

	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/domain"
)

// TxStatusCode classifies a rail transaction's finality posture.
type TxStatusCode string

const (
	TxNotFound  TxStatusCode = "NOT_FOUND"
	TxPending   TxStatusCode = "PENDING"
	TxConfirmed TxStatusCode = "CONFIRMED"
	TxFinalized TxStatusCode = "FINALIZED"
	TxOrphaned  TxStatusCode = "ORPHANED"
)

// LockStatusCode classifies the state of an escrow/HTLC/earmark lock.
type LockStatusCode string

const (
	LockNotFound LockStatusCode = "NOT_FOUND"
	LockActive   LockStatusCode = "ACTIVE"
	LockSettled  LockStatusCode = "SETTLED"
	LockRefunded LockStatusCode = "REFUNDED"
)

var (
	ErrInsufficientFunds  = errors.New("rails: insufficient available balance")
	ErrLockNotFound       = errors.New("rails: lock/escrow not found")
	ErrAlreadyFinalized   = errors.New("rails: lock already settled or refunded")
	ErrInvalidPreimage    = errors.New("rails: invalid preimage or crypto-condition fulfillment")
	ErrTimelockNotExpired = errors.New("rails: timelock has not expired yet")
	ErrTimelockExpired    = errors.New("rails: timelock already expired")
	ErrCutoffClosed       = errors.New("rails: clearing corridor closed or inside cut-off buffer")
	ErrRPCDisconnected    = errors.New("rails: RPC node disconnected")
	ErrTxOrphaned         = errors.New("rails: transaction orphaned by blockchain reorganization")
	ErrInvalidRequest     = errors.New("rails: invalid rail operation request")
)

// LockRequest locks/earmarks principal on a settlement rail.
type LockRequest struct {
	ClientOpID    string
	SagaID        string
	CorridorID    string
	UETR          string
	Asset         string
	AmountMicro   int64
	Sender        string
	Receiver      string
	Condition     []byte   // XRPL PREIMAGE-SHA-256 DER condition
	Hashlock      [32]byte // EVM HTLC SHA-256 hashlock
	FinishAfter   time.Time
	CancelAfter   time.Time
	CUSIP         string
}

// LockReceipt reports the result of a Lock call.
type LockReceipt struct {
	LockID        string
	TxID          string
	BlockNumber   uint64
	BlockHash     string
	Confirmations uint64
	Finalized     bool
	LedgerTime    time.Time
}

// ReleaseRequest releases/settles a locked position toward the receiver.
type ReleaseRequest struct {
	ClientOpID  string
	SagaID      string
	LockID      string
	UETR        string
	Preimage    []byte
	Fulfillment []byte
}

// ReleaseReceipt reports the result of a Release call.
type ReleaseReceipt struct {
	LockID        string
	TxID          string
	BlockNumber   uint64
	BlockHash     string
	Confirmations uint64
	Finalized     bool
	SettlementRef string // ISO 20022 camt.054 ref or chain tx hash
	LedgerTime    time.Time
}

// RefundRequest cancels/recalls a lock back to the sender.
type RefundRequest struct {
	ClientOpID string
	SagaID     string
	LockID     string
	UETR       string
}

// RefundReceipt reports the result of a Refund call.
type RefundReceipt struct {
	LockID        string
	TxID          string
	BlockNumber   uint64
	BlockHash     string
	Confirmations uint64
	Finalized     bool
	LedgerTime    time.Time
}

// TxStatus describes the live finality view of a transaction ID.
type TxStatus struct {
	TxID          string
	Code          TxStatusCode
	BlockNumber   uint64
	BlockHash     string
	Confirmations uint64
}

// LockSnapshot exposes authoritative escrow/contract state—including any
// publicly revealed preimage/fulfillment visible on-ledger.
type LockSnapshot struct {
	LockID              string
	Status              LockStatusCode
	Asset               string
	AmountMicro         int64
	Sender              string
	Receiver            string
	FinishAfter         time.Time
	CancelAfter         time.Time
	RevealedPreimage    []byte
	RevealedFulfillment []byte
	LockTxID            string
	SettleTxID          string
	RefundTxID          string
}

// RailAdapter defines the uniform interface implemented by every settlement rail.
type RailAdapter interface {
	RailType() domain.RailType
	Name() string
	Lock(ctx context.Context, req LockRequest) (LockReceipt, error)
	Release(ctx context.Context, req ReleaseRequest) (ReleaseReceipt, error)
	Refund(ctx context.Context, req RefundRequest) (RefundReceipt, error)
	QueryTx(ctx context.Context, txID string) (TxStatus, error)
	QueryLock(ctx context.Context, lockID string) (LockSnapshot, error)
	Balance(account, asset string) int64
	TotalEscrowed(asset string) int64
	TotalSupply(asset string) int64
	Participants() []string
}

func balanceKey(account, asset string) string {
	return account + "\x00" + asset
}
