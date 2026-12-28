// Package saga implements the deterministic event-sourced state machine and
// WAL reducer enforcing the Post-Reveal Forward-Recovery invariant.
package saga

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/domain"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/wal"
)

// WAL event type constants.
const (
	EventSagaCreated          = "SAGA_CREATED"
	EventSagaTransition       = "SAGA_TRANSITION"
	EventLegUpdated           = "LEG_UPDATED"
	EventIdempotencyRecorded  = "IDEMPOTENCY_RECORDED"
	EventCallbackSeen         = "CALLBACK_SEEN"
	EventSagaFlagsUpdated     = "SAGA_FLAGS_UPDATED"
)

var (
	// ErrIllegalTransition indicates a disallowed FSM edge.
	ErrIllegalTransition = errors.New("saga: illegal state transition")
	// ErrForwardRecoveryViolation indicates an attempted rollback after secret reveal.
	ErrForwardRecoveryViolation = errors.New("saga: cannot compensate after preimage reveal; must forward-recover")
)

// AllowedTransitions encodes the exact legal edges of the atomic PvP/DvP FSM.
var AllowedTransitions = map[domain.SagaState][]domain.SagaState{
	domain.StateInitiated: {
		domain.StateValidatingCutoff,
		domain.StateAborted,
	},
	domain.StateValidatingCutoff: {
		domain.StateLockingLegA,
		domain.StateAborted,
	},
	domain.StateLockingLegA: {
		domain.StateLegALocked,
		domain.StateAborted,
		domain.StateCompensatingLegA,
	},
	domain.StateLegALocked: {
		domain.StateLockingLegB,
		domain.StateCompensatingLegA,
	},
	domain.StateLockingLegB: {
		domain.StateBothLegsLocked,
		domain.StateCompensatingLegA,
		domain.StateCompensatingBoth,
	},
	domain.StateBothLegsLocked: {
		domain.StateRevealingLegB,
		domain.StateCompensatingBoth,
		domain.StateCompensatingLegA,
	},
	domain.StateRevealingLegB: {
		domain.StateLegBSettled,
		domain.StateCompensatingLegA, // ONLY allowed when CanAbortAfterConfirmedLegBRefund holds!
	},
	domain.StateLegBSettled: {
		domain.StateCompletingLegA,
	},
	domain.StateCompletingLegA: {
		domain.StateSettled,
	},
	domain.StateCompensatingLegA: {
		domain.StateRefunded,
		domain.StateLegBSettled, // Race guard: if Leg B was actually settled, pivot to Forward Recovery!
	},
	domain.StateCompensatingBoth: {
		domain.StateRefunded,
		domain.StateCompensatingLegA,
		domain.StateLegBSettled, // Race guard: pivot to Forward Recovery!
	},
	domain.StateSettled:  {},
	domain.StateRefunded: {},
	domain.StateAborted:  {},
}

// CanAbortAfterConfirmedLegBRefund reports whether it is cryptographically safe
// to abort/compensate from StateRevealingLegB: strictly true ONLY when Leg B is
// definitively REFUNDED and its secret preimage was never revealed.
func CanAbortAfterConfirmedLegBRefund(rec *domain.SagaRecord) bool {
	return rec.LegB.State == domain.LegRefunded && !rec.LegB.PreimageRevealed
}

// Transition validates and applies a single FSM transition on rec.
func Transition(rec *domain.SagaRecord, to domain.SagaState, reason string, now time.Time) (domain.TransitionEvent, error) {
	if rec == nil {
		return domain.TransitionEvent{}, errors.New("saga: nil record")
	}
	from := rec.State
	if !slices.Contains(AllowedTransitions[from], to) {
		if domain.IsPostReveal(from) && (to == domain.StateCompensatingLegA || to == domain.StateCompensatingBoth || to == domain.StateRefunded || to == domain.StateAborted) {
			return domain.TransitionEvent{}, fmt.Errorf("%w: %s -> %s", ErrForwardRecoveryViolation, from, to)
		}
		return domain.TransitionEvent{}, fmt.Errorf("%w: %s -> %s", ErrIllegalTransition, from, to)
	}
	if from == domain.StateRevealingLegB && to == domain.StateCompensatingLegA && !CanAbortAfterConfirmedLegBRefund(rec) {
		return domain.TransitionEvent{}, fmt.Errorf("%w: legB state=%s revealed=%v", ErrForwardRecoveryViolation, rec.LegB.State, rec.LegB.PreimageRevealed)
	}

	ts := now.UTC()
	rec.Version++
	evt := domain.TransitionEvent{
		Version:   rec.Version,
		From:      from,
		To:        to,
		Reason:    reason,
		Timestamp: ts,
	}
	rec.State = to
	rec.UpdatedAt = ts
	rec.History = append(rec.History, evt)
	return evt, nil
}

// CreatedPayload captures the immutable genesis fields of a saga in the WAL.
// Secrets are persisted in the orchestrator's local durable WAL so crash
// recovery can forward-recover safely without re-deriving keys.
type CreatedPayload struct {
	Record         domain.SagaRecord `json:"record"`
	FulfillmentHex string            `json:"fulfillment_hex"`
	PreimageHex    string            `json:"preimage_hex"`
}

// LegUpdatePayload persists an updated LegExecution snapshot to the WAL.
type LegUpdatePayload struct {
	Role string              `json:"role"` // "A" or "B"
	Leg  domain.LegExecution `json:"leg"`
}

// IdempotencyPayload persists a request idempotency key reservation.
type IdempotencyPayload struct {
	Key         string `json:"key"`
	RequestHash string `json:"request_hash"`
	SagaID      string `json:"saga_id"`
}

// CallbackPayload persists a deduplicated callback key.
type CallbackPayload struct {
	DedupeKey string `json:"dedupe_key"`
}

// FlagsPayload persists recovery/error telemetry fields on a saga.
type FlagsPayload struct {
	ForwardRecovery bool   `json:"forward_recovery"`
	ReorgsDetected  uint64 `json:"reorgs_detected"`
	LastError       string `json:"last_error,omitempty"`
}

// HydrationSink optionally receives idempotency & callback keys during WAL replay.
type HydrationSink interface {
	RestoreRequestKey(key, requestHash, sagaID string)
	RestoreCallbackKey(dedupeKey string)
}

// ApplyWALRecord deterministically folds one WAL record into the saga state map
// and optional idempotency hydration sink.
func ApplyWALRecord(state map[string]*domain.SagaRecord, sink HydrationSink, r wal.Record) error {
	switch r.EventType {
	case EventSagaCreated:
		var p CreatedPayload
		if err := json.Unmarshal(r.Payload, &p); err != nil {
			return fmt.Errorf("saga: decode %s lsn=%d: %w", r.EventType, r.LSN, err)
		}
		cp := p.Record.Clone()
		cp.FulfillmentHex = p.FulfillmentHex
		cp.PreimageHex = p.PreimageHex
		state[cp.ID] = cp
		return nil

	case EventSagaTransition:
		var evt domain.TransitionEvent
		if err := json.Unmarshal(r.Payload, &evt); err != nil {
			return fmt.Errorf("saga: decode %s lsn=%d: %w", r.EventType, r.LSN, err)
		}
		rec, ok := state[r.SagaID]
		if !ok {
			return fmt.Errorf("saga: transition for unknown saga %s at lsn=%d", r.SagaID, r.LSN)
		}
		rec.State = evt.To
		rec.Version = evt.Version
		rec.UpdatedAt = evt.Timestamp
		rec.History = append(rec.History, evt)
		return nil

	case EventLegUpdated:
		var p LegUpdatePayload
		if err := json.Unmarshal(r.Payload, &p); err != nil {
			return fmt.Errorf("saga: decode %s lsn=%d: %w", r.EventType, r.LSN, err)
		}
		rec, ok := state[r.SagaID]
		if !ok {
			return fmt.Errorf("saga: leg update for unknown saga %s at lsn=%d", r.SagaID, r.LSN)
		}
		switch p.Role {
		case "A":
			rec.LegA = p.Leg
		case "B":
			rec.LegB = p.Leg
		default:
			return fmt.Errorf("saga: unknown leg role %q at lsn=%d", p.Role, r.LSN)
		}
		rec.UpdatedAt = r.Timestamp
		return nil

	case EventSagaFlagsUpdated:
		var p FlagsPayload
		if err := json.Unmarshal(r.Payload, &p); err != nil {
			return fmt.Errorf("saga: decode %s lsn=%d: %w", r.EventType, r.LSN, err)
		}
		rec, ok := state[r.SagaID]
		if !ok {
			return fmt.Errorf("saga: flags update for unknown saga %s at lsn=%d", r.SagaID, r.LSN)
		}
		rec.ForwardRecovery = p.ForwardRecovery
		rec.ReorgsDetected = p.ReorgsDetected
		rec.LastError = p.LastError
		return nil

	case EventIdempotencyRecorded:
		var p IdempotencyPayload
		if err := json.Unmarshal(r.Payload, &p); err != nil {
			return fmt.Errorf("saga: decode %s lsn=%d: %w", r.EventType, r.LSN, err)
		}
		if sink != nil {
			sink.RestoreRequestKey(p.Key, p.RequestHash, p.SagaID)
		}
		return nil

	case EventCallbackSeen:
		var p CallbackPayload
		if err := json.Unmarshal(r.Payload, &p); err != nil {
			return fmt.Errorf("saga: decode %s lsn=%d: %w", r.EventType, r.LSN, err)
		}
		if sink != nil {
			sink.RestoreCallbackKey(p.DedupeKey)
		}
		return nil

	default:
		return fmt.Errorf("saga: unknown WAL event type %q at lsn=%d", r.EventType, r.LSN)
	}
}
