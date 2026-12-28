package saga

import (
	"errors"
	"testing"
	"time"

	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/domain"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/idempotency"
	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/wal"
)

func TestHappyPathAndWALReplayIdentity(t *testing.T) {
	now := time.Date(2026, 12, 28, 15, 0, 0, 0, time.UTC)
	rec := &domain.SagaRecord{
		ID:             "sg_happy",
		State:          domain.StateInitiated,
		PreimageHex:    "deadbeef",
		FulfillmentHex: "a0228020",
		CreatedAt:      now,
		UpdatedAt:      now,
	}

	w := wal.NewMemoryWAL()
	_, err := w.Append(EventSagaCreated, rec.ID, CreatedPayload{
		Record:         *rec.Clone(),
		PreimageHex:    rec.PreimageHex,
		FulfillmentHex: rec.FulfillmentHex,
	})
	if err != nil {
		t.Fatal(err)
	}
	_, _ = w.Append(EventIdempotencyRecorded, rec.ID, IdempotencyPayload{Key: "ik_1", RequestHash: "h1", SagaID: rec.ID})
	_, _ = w.Append(EventCallbackSeen, rec.ID, CallbackPayload{DedupeKey: "cb_1"})

	seq := []domain.SagaState{
		domain.StateValidatingCutoff,
		domain.StateLockingLegA,
		domain.StateLegALocked,
		domain.StateLockingLegB,
		domain.StateBothLegsLocked,
		domain.StateRevealingLegB,
		domain.StateLegBSettled,
		domain.StateCompletingLegA,
		domain.StateSettled,
	}
	for i, next := range seq {
		evt, err := Transition(rec, next, "test step", now.Add(time.Duration(i+1)*time.Second))
		if err != nil {
			t.Fatalf("Transition -> %s failed: %v", next, err)
		}
		if _, err := w.Append(EventSagaTransition, rec.ID, evt); err != nil {
			t.Fatal(err)
		}
	}

	records, _, err := w.Replay()
	if err != nil {
		t.Fatal(err)
	}
	rebuilt := make(map[string]*domain.SagaRecord)
	idem := idempotency.NewStore()
	for _, r := range records {
		if err := ApplyWALRecord(rebuilt, idem, r); err != nil {
			t.Fatalf("ApplyWALRecord failed: %v", err)
		}
	}

	got := rebuilt[rec.ID]
	if got == nil || got.State != domain.StateSettled || got.Version != rec.Version || len(got.History) != len(rec.History) {
		t.Fatalf("replayed saga mismatch: %+v", got)
	}
	if got.PreimageHex != "deadbeef" || got.FulfillmentHex != "a0228020" {
		t.Fatal("replayed saga lost secret material required for forward recovery")
	}
	if !idem.MarkCallbackProcessed("cb_1") {
		t.Fatal("expected hydrated callback key cb_1 to be marked processed")
	}
}

func TestForwardRecoveryInvariant(t *testing.T) {
	now := time.Date(2026, 12, 28, 15, 0, 0, 0, time.UTC)

	// Cannot compensate from LEG_B_SETTLED or COMPLETING_LEG_A.
	for _, st := range []domain.SagaState{domain.StateLegBSettled, domain.StateCompletingLegA} {
		rec := &domain.SagaRecord{ID: "sg_fr", State: st}
		if _, err := Transition(rec, domain.StateCompensatingLegA, "illegal rollback", now); !errors.Is(err, ErrForwardRecoveryViolation) {
			t.Fatalf("expected ErrForwardRecoveryViolation from %s, got %v", st, err)
		}
		if _, err := Transition(rec, domain.StateRefunded, "illegal refund", now); !errors.Is(err, ErrForwardRecoveryViolation) {
			t.Fatalf("expected ErrForwardRecoveryViolation from %s to REFUNDED, got %v", st, err)
		}
	}

	// From REVEALING_LEG_B, compensation is rejected while preimage might be exposed.
	rec := &domain.SagaRecord{
		ID:    "sg_rev",
		State: domain.StateRevealingLegB,
		LegB:  domain.LegExecution{State: domain.LegReleaseSubmitted, PreimageRevealed: true},
	}
	if _, err := Transition(rec, domain.StateCompensatingLegA, "unsafe", now); !errors.Is(err, ErrForwardRecoveryViolation) {
		t.Fatalf("expected ErrForwardRecoveryViolation when preimage revealed, got %v", err)
	}

	// Strictly allowed ONLY when LegB is definitively REFUNDED and preimage never revealed.
	rec.LegB.State = domain.LegRefunded
	rec.LegB.PreimageRevealed = false
	if _, err := Transition(rec, domain.StateCompensatingLegA, "confirmed legB refund without reveal", now); err != nil {
		t.Fatalf("expected safe rollback after confirmed LegB refund, got %v", err)
	}
}

func TestIllegalSkipTransitionRejected(t *testing.T) {
	rec := &domain.SagaRecord{ID: "sg_skip", State: domain.StateInitiated}
	if _, err := Transition(rec, domain.StateSettled, "skip", time.Now().UTC()); !errors.Is(err, ErrIllegalTransition) {
		t.Fatalf("expected ErrIllegalTransition, got %v", err)
	}
}
