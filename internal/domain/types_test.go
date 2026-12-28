package domain

import "testing"

func TestStateHelpersAndClone(t *testing.T) {
	for _, s := range []SagaState{StateSettled, StateRefunded, StateAborted} {
		if !IsTerminal(s) {
			t.Fatalf("expected %s to be terminal", s)
		}
	}
	for _, s := range []SagaState{StateInitiated, StateLockingLegA, StateBothLegsLocked, StateRevealingLegB, StateCompensatingLegA} {
		if IsTerminal(s) {
			t.Fatalf("expected %s to be non-terminal", s)
		}
	}
	for _, s := range []SagaState{StateRevealingLegB, StateLegBSettled, StateCompletingLegA, StateSettled} {
		if !IsPostReveal(s) {
			t.Fatalf("expected %s to be post-reveal", s)
		}
	}
	if IsPostReveal(StateBothLegsLocked) {
		t.Fatal("BOTH_LEGS_LOCKED must not be classified as post-reveal")
	}

	orig := &SagaRecord{
		ID:      "sg_1",
		State:   StateInitiated,
		History: []TransitionEvent{{Version: 1, From: StateInitiated, To: StateValidatingCutoff}},
	}
	cp := orig.Clone()
	cp.History[0].Reason = "mutated"
	if orig.History[0].Reason == "mutated" {
		t.Fatal("Clone shared History backing array")
	}
}
