// Package domain defines canonical types for cross-border PvP and DvP atomic
// clearing sagas, settlement legs, cryptographic bindings, and invariant audits.
package domain

import "time"

// SettlementMode distinguishes FX/stablecoin PvP from security-vs-cash DvP.
type SettlementMode string

const (
	ModePvP SettlementMode = "PvP"
	ModeDvP SettlementMode = "DvP"
)

// RailType identifies the clearing ledger or custody rail executing a leg.
type RailType string

const (
	RailFiatRTGS          RailType = "FIAT_RTGS"
	RailTokenizedTreasury RailType = "TOKENIZED_TREASURY"
	RailXRPLEscrow        RailType = "XRPL_ESCROW"
	RailEVMHTLC           RailType = "EVM_HTLC"
)

// SagaState enumerates the deterministic lifecycle states of an atomic saga.
type SagaState string

const (
	StateInitiated        SagaState = "INITIATED"
	StateValidatingCutoff SagaState = "VALIDATING_CUTOFF"
	StateLockingLegA      SagaState = "LOCKING_LEG_A"
	StateLegALocked       SagaState = "LEG_A_LOCKED"
	StateLockingLegB      SagaState = "LOCKING_LEG_B"
	StateBothLegsLocked   SagaState = "BOTH_LEGS_LOCKED"
	StateRevealingLegB    SagaState = "REVEALING_LEG_B"
	StateLegBSettled      SagaState = "LEG_B_SETTLED"
	StateCompletingLegA   SagaState = "COMPLETING_LEG_A"
	StateSettled          SagaState = "SETTLED"
	StateCompensatingLegA SagaState = "COMPENSATING_LEG_A"
	StateCompensatingBoth SagaState = "COMPENSATING_BOTH"
	StateRefunded         SagaState = "REFUNDED"
	StateAborted          SagaState = "ABORTED"
)

// IsTerminal reports whether s is a final absorbing state.
func IsTerminal(s SagaState) bool {
	return s == StateSettled || s == StateRefunded || s == StateAborted
}

// IsPostReveal reports whether the saga has crossed the cryptographic point of
// no return (preimage reveal intent durably committed).
func IsPostReveal(s SagaState) bool {
	return s == StateRevealingLegB || s == StateLegBSettled || s == StateCompletingLegA || s == StateSettled
}

// LegState tracks the finality state of an individual clearing leg.
type LegState string

const (
	LegPending          LegState = "PENDING"
	LegLockSubmitted    LegState = "LOCK_SUBMITTED"
	LegLockConfirmed    LegState = "LOCK_CONFIRMED"
	LegLockFinalized    LegState = "LOCK_FINALIZED"
	LegOrphaned         LegState = "ORPHANED"
	LegReleaseSubmitted LegState = "RELEASE_SUBMITTED"
	LegSettled          LegState = "SETTLED"
	LegRefundSubmitted  LegState = "REFUND_SUBMITTED"
	LegRefunded         LegState = "REFUNDED"
)

// LegSpec describes one side of an atomic PvP or DvP settlement.
type LegSpec struct {
	CorridorID  string   `json:"corridor_id"`
	Rail        RailType `json:"rail"`
	Asset       string   `json:"asset"`
	AmountMicro int64    `json:"amount_micro"`
	Sender      string   `json:"sender"`
	Receiver    string   `json:"receiver"`
	CUSIP       string   `json:"cusip,omitempty"`
}

// LegExecution holds live execution metadata and finality receipts for one leg.
type LegExecution struct {
	Spec             LegSpec   `json:"spec"`
	State            LegState  `json:"state"`
	LockOpID         string    `json:"lock_op_id,omitempty"`
	LockID           string    `json:"lock_id,omitempty"`
	LockTxID         string    `json:"lock_tx_id,omitempty"`
	ReleaseOpID      string    `json:"release_op_id,omitempty"`
	ReleaseTxID      string    `json:"release_tx_id,omitempty"`
	RefundOpID       string    `json:"refund_op_id,omitempty"`
	RefundTxID       string    `json:"refund_tx_id,omitempty"`
	FinishAfter      time.Time `json:"finish_after,omitempty"`
	CancelAfter      time.Time `json:"cancel_after,omitempty"`
	Confirmations    uint64    `json:"confirmations,omitempty"`
	PreimageRevealed bool      `json:"preimage_revealed,omitempty"`
	RevealedPreimage string    `json:"revealed_preimage,omitempty"`
	UETR             string    `json:"uetr,omitempty"`
	LastError        string    `json:"last_error,omitempty"`
}

// SettlementRequest submits a new cross-border PvP or DvP atomic settlement.
type SettlementRequest struct {
	IdempotencyKey         string         `json:"idempotency_key"`
	Mode                   SettlementMode `json:"mode"`
	Reference              string         `json:"reference,omitempty"`
	LegA                   LegSpec        `json:"leg_a"`
	LegB                   LegSpec        `json:"leg_b"`
	LegACancelAfter        time.Time      `json:"leg_a_cancel_after,omitempty"`
	LegBCancelAfter        time.Time      `json:"leg_b_cancel_after,omitempty"`
	LegBLockDeadline       time.Time      `json:"leg_b_lock_deadline,omitempty"`
	CounterpartyManualLock bool           `json:"counterparty_manual_lock,omitempty"`
}

// TransitionEvent is an immutable audit-log entry recording one FSM transition.
type TransitionEvent struct {
	Version   uint64    `json:"version"`
	From      SagaState `json:"from"`
	To        SagaState `json:"to"`
	Reason    string    `json:"reason"`
	Timestamp time.Time `json:"timestamp"`
}

// SagaRecord is the authoritative state snapshot for an atomic clearing saga.
type SagaRecord struct {
	ID              string            `json:"id"`
	UETR            string            `json:"uetr"`
	IdempotencyKey  string            `json:"idempotency_key"`
	Mode            SettlementMode    `json:"mode"`
	Reference       string            `json:"reference,omitempty"`
	State           SagaState         `json:"state"`
	Version         uint64            `json:"version"`
	ConditionHex    string            `json:"condition_hex"`
	HashlockHex     string            `json:"hashlock_hex"`
	FulfillmentHex  string            `json:"-"`
	PreimageHex     string            `json:"-"`
	LegA            LegExecution      `json:"leg_a"`
	LegB            LegExecution      `json:"leg_b"`
	LegBLockTimeout time.Time         `json:"leg_b_lock_timeout"`
	ManualLegBLock  bool              `json:"manual_leg_b_lock,omitempty"`
	ForwardRecovery bool              `json:"forward_recovery,omitempty"`
	ReorgsDetected  uint64            `json:"reorgs_detected,omitempty"`
	LastError       string            `json:"last_error,omitempty"`
	History         []TransitionEvent `json:"history"`
	CreatedAt       time.Time         `json:"created_at"`
	UpdatedAt       time.Time         `json:"updated_at"`
}

// Clone returns a deep copy safe to expose outside shard locks.
func (r *SagaRecord) Clone() *SagaRecord {
	if r == nil {
		return nil
	}
	cp := *r
	if r.History != nil {
		cp.History = make([]TransitionEvent, len(r.History))
		copy(cp.History, r.History)
	}
	return &cp
}

// InvariantReport captures system-wide clearing safety assertions.
type InvariantReport struct {
	Healthy              bool             `json:"healthy"`
	TotalSagas           int              `json:"total_sagas"`
	SettledCount         int              `json:"settled_count"`
	RefundedCount        int              `json:"refunded_count"`
	AbortedCount         int              `json:"aborted_count"`
	InFlightCount        int              `json:"in_flight_count"`
	EscrowedByAsset      map[string]int64 `json:"escrowed_by_asset"`
	ActualSupplyByAsset  map[string]int64 `json:"actual_supply_by_asset"`
	InitialSupplyByAsset map[string]int64 `json:"initial_supply_by_asset,omitempty"`
	StuckFundsViolations []string         `json:"stuck_funds_violations,omitempty"`
	ConservationErrors   []string         `json:"conservation_errors,omitempty"`
	HerstattViolations   []string         `json:"herstatt_violations,omitempty"`
}
