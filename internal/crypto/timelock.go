package crypto

import (
	"errors"
	"fmt"
	"time"
)

// ErrUnsafeTimelockWindow indicates that proposed leg cancel/refund deadlines
// violate asymmetric HTLC/Escrow safety margins and expose the clearing to
// Herstatt or preimage-race risk.
var ErrUnsafeTimelockWindow = errors.New("crypto: unsafe asymmetric timelock window")

// TimelockPolicy defines minimum separation between responder and initiator
// refund deadlines.
type TimelockPolicy struct {
	// MinStagger is the minimum time gap allowing Leg A to finish after Leg B reveals.
	MinStagger time.Duration
	// FinalityBuffer reserves confirmation/reorg time on both ledgers.
	FinalityBuffer time.Duration
	// ClockSkewBuffer accounts for cross-venue clock drift (NTP skew).
	ClockSkewBuffer time.Duration
	// MinResponderWindow is the minimum time Leg B must remain live from now.
	MinResponderWindow time.Duration
	// RevealSafetyMargin prohibits revealing a preimage immediately before expiry.
	RevealSafetyMargin time.Duration
}

// DefaultTimelockPolicy returns conservative institutional clearing parameters:
//   - Leg B must be live for at least 30m from creation.
//   - Leg A must expire at least 110m (90m + 15m + 5m) AFTER Leg B.
func DefaultTimelockPolicy() TimelockPolicy {
	return TimelockPolicy{
		MinStagger:         90 * time.Minute,
		FinalityBuffer:     15 * time.Minute,
		ClockSkewBuffer:    5 * time.Minute,
		MinResponderWindow: 30 * time.Minute,
		RevealSafetyMargin: 5 * time.Minute,
	}
}

// RequiredLeadTime returns the total minimum gap required between legACancelAfter
// and legBCancelAfter.
func (p TimelockPolicy) RequiredLeadTime() time.Duration {
	return p.MinStagger + p.FinalityBuffer + p.ClockSkewBuffer
}

// ComputeSafeTimelocks derives compliant staggered deadlines starting from now.
// Default responder window is max(MinResponderWindow, 1h); initiator window adds
// RequiredLeadTime + 10m cushion.
func ComputeSafeTimelocks(now time.Time, policy TimelockPolicy) (legACancelAfter, legBCancelAfter time.Time) {
	now = now.UTC()
	resp := policy.MinResponderWindow
	if resp < time.Hour {
		resp = time.Hour
	}
	legBCancelAfter = now.Add(resp)
	legACancelAfter = legBCancelAfter.Add(policy.RequiredLeadTime() + 10*time.Minute)
	return legACancelAfter, legBCancelAfter
}

// ValidateTimelocks enforces the Herstatt-free asymmetric timelock inequality:
//
//	legBCancelAfter >= now + MinResponderWindow
//	legACancelAfter >= legBCancelAfter + MinStagger + FinalityBuffer + ClockSkewBuffer
func ValidateTimelocks(now, legACancelAfter, legBCancelAfter time.Time, policy TimelockPolicy) error {
	now = now.UTC()
	minLegB := now.Add(policy.MinResponderWindow)
	if legBCancelAfter.Before(minLegB) {
		return fmt.Errorf("%w: legB cancel_after (%s) is earlier than minimum responder window (%s)",
			ErrUnsafeTimelockWindow, legBCancelAfter.UTC().Format(time.RFC3339), minLegB.Format(time.RFC3339))
	}
	lead := policy.RequiredLeadTime()
	minLegA := legBCancelAfter.Add(lead)
	if legACancelAfter.Before(minLegA) {
		return fmt.Errorf("%w: legA cancel_after (%s) must be at least %s after legB cancel_after (%s)",
			ErrUnsafeTimelockWindow, legACancelAfter.UTC().Format(time.RFC3339), lead, legBCancelAfter.UTC().Format(time.RFC3339))
	}
	return nil
}

// SafeToReveal returns true only if both legs retain at least RevealSafetyMargin
// before their respective refund deadlines.
func SafeToReveal(now, legACancelAfter, legBCancelAfter time.Time, policy TimelockPolicy) bool {
	margin := policy.RevealSafetyMargin
	if margin <= 0 {
		margin = time.Minute
	}
	deadline := now.UTC().Add(margin)
	return deadline.Before(legBCancelAfter.UTC()) && deadline.Before(legACancelAfter.UTC())
}
