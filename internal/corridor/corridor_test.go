package corridor

import (
	"errors"
	"strings"
	"testing"
	"time"
)

func TestCorridorWindowsAndCutoffBuffer(t *testing.T) {
	reg := DefaultRegistry()

	// Monday Dec 28, 2026: Toronto is EST (UTC-5).
	// 15:00 UTC = 10:00 EST -> CNH-RMB-CLEARING (08:00-17:00) open & eligible.
	openTime := time.Date(2026, 12, 28, 15, 0, 0, 0, time.UTC)
	st, err := reg.CheckWindow("CNH-RMB-CLEARING", openTime)
	if err != nil || !st.Eligible || !st.Open {
		t.Fatalf("expected CNH corridor eligible at %s, got %+v, err=%v", openTime, st, err)
	}

	// 21:45 UTC = 16:45 EST -> inside 30m cut-off buffer before 17:00 EST.
	preCutoff := time.Date(2026, 12, 28, 21, 45, 0, 0, time.UTC)
	st, err = reg.CheckWindow("CNH-RMB-CLEARING", preCutoff)
	if !errors.Is(err, ErrCutoffBufferBreached) || !st.Open || st.Eligible {
		t.Fatalf("expected ErrCutoffBufferBreached at %s, got %+v, err=%v", preCutoff, st, err)
	}

	// 22:30 UTC = 17:30 EST -> closed.
	afterClose := time.Date(2026, 12, 28, 22, 30, 0, 0, time.UTC)
	if _, err := reg.CheckWindow("CNH-RMB-CLEARING", afterClose); !errors.Is(err, ErrCorridorClosed) {
		t.Fatalf("expected ErrCorridorClosed after close, got %v", err)
	}

	// Sunday Dec 27, 2026 -> closed for fiat RTGS, open for 24/7 digital rails.
	weekend := time.Date(2026, 12, 27, 16, 0, 0, 0, time.UTC)
	if _, err := reg.CheckWindow("CAD-LYNX", weekend); !errors.Is(err, ErrCorridorClosed) {
		t.Fatalf("expected ErrCorridorClosed on weekend, got %v", err)
	}
	for _, id := range []string{"XRPL-RLUSD", "EVM-USDC", "USTB-DVP-CUSTODY"} {
		st, err := reg.CheckWindow(id, weekend)
		if err != nil || !st.Eligible || !st.AlwaysOpen24x7 {
			t.Fatalf("expected 24/7 corridor %s eligible on weekend, got %+v, err=%v", id, st, err)
		}
	}

	// Unknown corridor.
	if _, err := reg.CheckWindow("MARS-RTGS", openTime); !errors.Is(err, ErrUnknownCorridor) {
		t.Fatalf("expected ErrUnknownCorridor, got %v", err)
	}

	// UETR UUIDv4 sanity.
	uetr := GenerateUETR()
	parts := strings.Split(uetr, "-")
	if len(parts) != 5 || len(uetr) != 36 || parts[2][0] != '4' {
		t.Fatalf("malformed ISO 20022 UETR: %q", uetr)
	}
}
