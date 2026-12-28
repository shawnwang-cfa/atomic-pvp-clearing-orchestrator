// Package corridor enforces regional RTGS operating windows and pre-cutoff
// safety buffers (e.g., North American RMB Clearing Center, Lynx, Fedwire)
// alongside 24/7 digital-asset and tokenized-treasury DvP rails.
package corridor

import (
	"crypto/rand"
	"errors"
	"fmt"
	"time"

	"github.com/shawnwang-cfa/atomic-pvp-clearing-orchestrator/internal/domain"
)

var (
	// ErrUnknownCorridor indicates an unrecognized clearing corridor ID.
	ErrUnknownCorridor = errors.New("corridor: unknown clearing corridor")
	// ErrCorridorClosed indicates the rail is outside operating days/hours.
	ErrCorridorClosed = errors.New("corridor: clearing window closed")
	// ErrCutoffBufferBreached indicates insufficient buffer before daily RTGS cut-off.
	ErrCutoffBufferBreached = errors.New("corridor: inside pre-cutoff Herstatt safety buffer")
)

// CorridorSpec specifies operating schedule and safety buffer for a clearing corridor.
type CorridorSpec struct {
	ID                 string          `json:"id"`
	Name               string          `json:"name"`
	Currency           string          `json:"currency"`
	Rail               domain.RailType `json:"rail"`
	Timezone           string          `json:"timezone"`
	FallbackOffsetSec  int             `json:"-"`
	OpenHour           int             `json:"open_hour"`
	OpenMin            int             `json:"open_min"`
	CloseHour          int             `json:"close_hour"`
	CloseMin           int             `json:"close_min"`
	AlwaysOpen24x7     bool            `json:"always_open_24x7"`
	CutoffSafetyBuffer time.Duration   `json:"cutoff_safety_buffer"`
	FinalityTarget     time.Duration   `json:"finality_target"`
	loc                *time.Location
}

// WindowStatus reports real-time eligibility for a clearing corridor.
type WindowStatus struct {
	CorridorID      string        `json:"corridor_id"`
	Name            string        `json:"name"`
	Open            bool          `json:"open"`
	Eligible        bool          `json:"eligible"`
	AlwaysOpen24x7  bool          `json:"always_open_24x7"`
	LocalTime       string        `json:"local_time"`
	TimeUntilCutoff time.Duration `json:"time_until_cutoff_ns,omitempty"`
	NextOpenTime    time.Time     `json:"next_open_time,omitempty"`
	Reason          string        `json:"reason,omitempty"`
}

// Registry manages configured institutional clearing corridors.
type Registry struct {
	specs map[string]CorridorSpec
	order []string
}

// NewRegistry creates a Registry from explicit corridor specifications.
func NewRegistry(specs ...CorridorSpec) *Registry {
	r := &Registry{specs: make(map[string]CorridorSpec, len(specs))}
	for _, s := range specs {
		s.loc = loadLocationSafe(s.Timezone, s.FallbackOffsetSec)
		if _, exists := r.specs[s.ID]; !exists {
			r.order = append(r.order, s.ID)
		}
		r.specs[s.ID] = s
	}
	return r
}

// DefaultRegistry returns the canonical cross-border PvP/DvP clearing corridors.
func DefaultRegistry() *Registry {
	return NewRegistry(
		CorridorSpec{
			ID:                 "CNH-RMB-CLEARING",
			Name:               "North American RMB Clearing Center (OSFI/PBoC Framework)",
			Currency:           "CNH",
			Rail:               domain.RailFiatRTGS,
			Timezone:           "America/Toronto",
			FallbackOffsetSec:  -5 * 3600,
			OpenHour:           8,
			OpenMin:            0,
			CloseHour:          17,
			CloseMin:           0,
			CutoffSafetyBuffer: 30 * time.Minute,
			FinalityTarget:     5 * time.Second,
		},
		CorridorSpec{
			ID:                 "CAD-LYNX",
			Name:               "Payments Canada Lynx HVPS",
			Currency:           "CAD",
			Rail:               domain.RailFiatRTGS,
			Timezone:           "America/Toronto",
			FallbackOffsetSec:  -5 * 3600,
			OpenHour:           7,
			OpenMin:            0,
			CloseHour:          18,
			CloseMin:           0,
			CutoffSafetyBuffer: 30 * time.Minute,
			FinalityTarget:     5 * time.Second,
		},
		CorridorSpec{
			ID:                 "USD-FEDWIRE",
			Name:               "US Fedwire Funds Service",
			Currency:           "USD",
			Rail:               domain.RailFiatRTGS,
			Timezone:           "America/New_York",
			FallbackOffsetSec:  -5 * 3600,
			OpenHour:           8,
			OpenMin:            0,
			CloseHour:          18,
			CloseMin:           30,
			CutoffSafetyBuffer: 30 * time.Minute,
			FinalityTarget:     5 * time.Second,
		},
		CorridorSpec{
			ID:             "USTB-DVP-CUSTODY",
			Name:           "Tokenized US Treasury DvP Custody",
			Currency:       "USTB",
			Rail:           domain.RailTokenizedTreasury,
			Timezone:       "UTC",
			AlwaysOpen24x7: true,
			FinalityTarget: 2 * time.Second,
		},
		CorridorSpec{
			ID:             "XRPL-RLUSD",
			Name:           "XRPL Crypto-Condition Escrow (RLUSD)",
			Currency:       "RLUSD",
			Rail:           domain.RailXRPLEscrow,
			Timezone:       "UTC",
			AlwaysOpen24x7: true,
			FinalityTarget: 4 * time.Second,
		},
		CorridorSpec{
			ID:             "EVM-USDC",
			Name:           "EVM Hashed Timelock ERC-20 (USDC)",
			Currency:       "USDC",
			Rail:           domain.RailEVMHTLC,
			Timezone:       "UTC",
			AlwaysOpen24x7: true,
			FinalityTarget: 72 * time.Second,
		},
	)
}

// Get returns a copy of the CorridorSpec for corridorID.
func (r *Registry) Get(corridorID string) (CorridorSpec, error) {
	s, ok := r.specs[corridorID]
	if !ok {
		return CorridorSpec{}, fmt.Errorf("%w: %s", ErrUnknownCorridor, corridorID)
	}
	return s, nil
}

// List returns all registered corridor specs in deterministic order.
func (r *Registry) List() []CorridorSpec {
	out := make([]CorridorSpec, 0, len(r.order))
	for _, id := range r.order {
		out = append(out, r.specs[id])
	}
	return out
}

// StatusAll evaluates WindowStatus for every registered corridor at timestamp at.
func (r *Registry) StatusAll(at time.Time) []WindowStatus {
	out := make([]WindowStatus, 0, len(r.order))
	for _, id := range r.order {
		st, _ := r.CheckWindow(id, at)
		out = append(out, st)
	}
	return out
}

// CheckWindow validates whether corridorID is open and outside its daily
// pre-cutoff safety buffer at instant at.
func (r *Registry) CheckWindow(corridorID string, at time.Time) (WindowStatus, error) {
	spec, err := r.Get(corridorID)
	if err != nil {
		return WindowStatus{CorridorID: corridorID}, err
	}
	if spec.AlwaysOpen24x7 {
		return WindowStatus{
			CorridorID:     spec.ID,
			Name:           spec.Name,
			Open:           true,
			Eligible:       true,
			AlwaysOpen24x7: true,
			LocalTime:      at.UTC().Format(time.RFC3339),
		}, nil
	}

	loc := spec.loc
	if loc == nil {
		loc = loadLocationSafe(spec.Timezone, spec.FallbackOffsetSec)
	}
	local := at.In(loc)
	status := WindowStatus{
		CorridorID: spec.ID,
		Name:       spec.Name,
		LocalTime:  local.Format(time.RFC3339),
	}

	openTime := time.Date(local.Year(), local.Month(), local.Day(), spec.OpenHour, spec.OpenMin, 0, 0, loc)
	closeTime := time.Date(local.Year(), local.Month(), local.Day(), spec.CloseHour, spec.CloseMin, 0, 0, loc)

	if isWeekend(local.Weekday()) {
		status.NextOpenTime = nextWeekdayOpen(local, spec.OpenHour, spec.OpenMin, loc).UTC()
		status.Reason = "weekend closure"
		return status, fmt.Errorf("%w: %s closed on %s (next open %s)", ErrCorridorClosed, spec.ID, local.Weekday(), status.NextOpenTime.Format(time.RFC3339))
	}
	if local.Before(openTime) {
		status.NextOpenTime = openTime.UTC()
		status.Reason = "before daily opening"
		return status, fmt.Errorf("%w: %s opens at %s", ErrCorridorClosed, spec.ID, openTime.Format(time.RFC3339))
	}
	if !local.Before(closeTime) {
		status.NextOpenTime = nextWeekdayOpen(local.AddDate(0, 0, 1), spec.OpenHour, spec.OpenMin, loc).UTC()
		status.Reason = "after daily RTGS cut-off"
		return status, fmt.Errorf("%w: %s closed at %s (next open %s)", ErrCorridorClosed, spec.ID, closeTime.Format(time.RFC3339), status.NextOpenTime.Format(time.RFC3339))
	}

	remaining := closeTime.Sub(local)
	status.Open = true
	status.TimeUntilCutoff = remaining
	if remaining < spec.CutoffSafetyBuffer {
		status.NextOpenTime = nextWeekdayOpen(local.AddDate(0, 0, 1), spec.OpenHour, spec.OpenMin, loc).UTC()
		status.Reason = fmt.Sprintf("only %s left before cut-off (minimum buffer %s)", remaining.Truncate(time.Second), spec.CutoffSafetyBuffer)
		return status, fmt.Errorf("%w: %s has %s remaining before cut-off, requires >= %s",
			ErrCutoffBufferBreached, spec.ID, remaining.Truncate(time.Second), spec.CutoffSafetyBuffer)
	}

	status.Eligible = true
	return status, nil
}

// GenerateUETR generates an ISO 20022 UUIDv4 Unique End-to-End Transaction Reference.
func GenerateUETR() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = (b[6] & 0x0f) | 0x40 // version 4
	b[8] = (b[8] & 0x3f) | 0x80 // RFC 4122 variant
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x",
		b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

func isWeekend(d time.Weekday) bool {
	return d == time.Saturday || d == time.Sunday
}

func nextWeekdayOpen(from time.Time, hour, min int, loc *time.Location) time.Time {
	d := time.Date(from.Year(), from.Month(), from.Day(), hour, min, 0, 0, loc)
	for isWeekend(d.Weekday()) {
		d = d.AddDate(0, 0, 1)
	}
	return d
}

func loadLocationSafe(tz string, fallbackOffsetSec int) *time.Location {
	if tz == "" || tz == "UTC" {
		return time.UTC
	}
	if loc, err := time.LoadLocation(tz); err == nil {
		return loc
	}
	return time.FixedZone(tz, fallbackOffsetSec)
}
