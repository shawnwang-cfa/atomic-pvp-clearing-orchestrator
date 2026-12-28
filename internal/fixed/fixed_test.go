package fixed

import (
	"errors"
	"math"
	"testing"
)

func TestSafeAddSub(t *testing.T) {
	got, err := SafeAdd(10*Scale, 25*Scale)
	if err != nil || got != 35*Scale {
		t.Fatalf("SafeAdd unexpected result: %d, err=%v", got, err)
	}
	if _, err := SafeAdd(math.MaxInt64, 1); !errors.Is(err, ErrOverflow) {
		t.Fatalf("expected ErrOverflow on MaxInt64+1, got %v", err)
	}
	if _, err := SafeAdd(math.MinInt64, -1); !errors.Is(err, ErrOverflow) {
		t.Fatalf("expected ErrOverflow on MinInt64-1, got %v", err)
	}
	got, err = SafeSub(50*Scale, 15*Scale)
	if err != nil || got != 35*Scale {
		t.Fatalf("SafeSub unexpected result: %d, err=%v", got, err)
	}
	if _, err := SafeSub(math.MinInt64, 1); !errors.Is(err, ErrOverflow) {
		t.Fatalf("expected ErrOverflow on MinInt64-1, got %v", err)
	}
	if _, err := SafeSub(math.MaxInt64, -1); !errors.Is(err, ErrOverflow) {
		t.Fatalf("expected ErrOverflow on MaxInt64-(-1), got %v", err)
	}
}

func TestMulDiv128BitIntermediate(t *testing.T) {
	// Product exceeds int64 (1e15 * 1e6 = 1e21 > MaxInt64 ~9.22e18),
	// but final quotient fits comfortably.
	a := int64(1_000_000_000_000_000)
	b := int64(1_000_000)
	denom := int64(1_000_000)
	got, err := MulDiv(a, b, denom)
	if err != nil || got != a {
		t.Fatalf("expected %d, got %d, err=%v", a, got, err)
	}
	// Exact signed FX conversion: 10,000,000.00 CNH at 0.138500 USD/CNH = 1,385,000.00 USD
	got, err = MulDiv(10_000_000*Scale, 138_500, Scale)
	if err != nil || got != 1_385_000*Scale {
		t.Fatalf("expected 1385000000000, got %d, err=%v", got, err)
	}
	if _, err := MulDiv(100, 200, 0); !errors.Is(err, ErrDivByZero) {
		t.Fatalf("expected ErrDivByZero, got %v", err)
	}
	if _, err := MulDiv(math.MaxInt64, math.MaxInt64, 1); !errors.Is(err, ErrOverflow) {
		t.Fatalf("expected ErrOverflow, got %v", err)
	}
	got, err = MulBps(5_000_000*Scale, 25)
	if err != nil || got != 12_500*Scale {
		t.Fatalf("expected 12500000000, got %d, err=%v", got, err)
	}
}

func TestParseAndFormatAmount(t *testing.T) {
	cases := []struct {
		in   string
		want int64
		fmt  string
	}{
		{"0", 0, "0.000000"},
		{"1000000.25", 1_000_000_250_000, "1000000.250000"},
		{"-42.000001", -42_000_001, "-42.000001"},
		{".5", 500_000, "0.500000"},
		{"7.", 7_000_000, "7.000000"},
	}
	for _, tc := range cases {
		got, err := ParseAmount(tc.in)
		if err != nil {
			t.Fatalf("ParseAmount(%q) error: %v", tc.in, err)
		}
		if got != tc.want {
			t.Fatalf("ParseAmount(%q) = %d, want %d", tc.in, got, tc.want)
		}
		if s := FormatAmount(got); s != tc.fmt {
			t.Fatalf("FormatAmount(%d) = %q, want %q", got, s, tc.fmt)
		}
	}
	for _, bad := range []string{"", "abc", "1.1234567", "1.2.3", "-"} {
		if _, err := ParseAmount(bad); err == nil {
			t.Fatalf("expected error for ParseAmount(%q)", bad)
		}
	}
	if _, err := FromFloatChecked(math.NaN()); !errors.Is(err, ErrInvalidAmount) {
		t.Fatalf("expected ErrInvalidAmount for NaN, got %v", err)
	}
}
