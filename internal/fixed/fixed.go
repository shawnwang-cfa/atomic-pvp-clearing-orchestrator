// Package fixed provides overflow-safe 128-bit intermediate integer arithmetic
// for institutional clearing amounts scaled to micro-units (1e6 = 1.000000).
package fixed

import (
	"errors"
	"fmt"
	"math"
	"math/bits"
	"strconv"
	"strings"
)

const (
	// Scale represents 1.000000 in fixed-point micro-units.
	Scale int64 = 1_000_000
	// BpsScale represents 100.00% in integer basis points.
	BpsScale int64 = 10_000
)

var (
	// ErrOverflow indicates an arithmetic operation exceeded int64 bounds.
	ErrOverflow = errors.New("fixed: arithmetic overflow")
	// ErrDivByZero indicates division by zero.
	ErrDivByZero = errors.New("fixed: division by zero")
	// ErrInvalidAmount indicates a malformed or excessively precise decimal string.
	ErrInvalidAmount = errors.New("fixed: invalid amount")
)

// SafeAdd returns a + b with explicit signed overflow detection.
func SafeAdd(a, b int64) (int64, error) {
	if (b > 0 && a > math.MaxInt64-b) || (b < 0 && a < math.MinInt64-b) {
		return 0, ErrOverflow
	}
	return a + b, nil
}

// SafeSub returns a - b with explicit signed overflow detection.
func SafeSub(a, b int64) (int64, error) {
	if (b < 0 && a > math.MaxInt64+b) || (b > 0 && a < math.MinInt64+b) {
		return 0, ErrOverflow
	}
	return a - b, nil
}

// MulDiv computes (a * b) / denom using 128-bit unsigned intermediate precision
// via math/bits.Mul64 and math/bits.Div64, truncating toward zero.
func MulDiv(a, b, denom int64) (int64, error) {
	if denom == 0 {
		return 0, ErrDivByZero
	}
	if a == 0 || b == 0 {
		return 0, nil
	}

	neg := (a < 0) != (b < 0)
	if denom < 0 {
		neg = !neg
	}

	ua := absUint64(a)
	ub := absUint64(b)
	ud := absUint64(denom)

	hi, lo := bits.Mul64(ua, ub)
	if hi >= ud {
		// Quotient would overflow uint64.
		return 0, ErrOverflow
	}
	q, _ := bits.Div64(hi, lo, ud)

	if neg {
		if q > uint64(math.MaxInt64)+1 {
			return 0, ErrOverflow
		}
		if q == uint64(math.MaxInt64)+1 {
			return math.MinInt64, nil
		}
		return -int64(q), nil
	}
	if q > math.MaxInt64 {
		return 0, ErrOverflow
	}
	return int64(q), nil
}

// MulBps computes (amount * bps) / 10_000 safely.
func MulBps(amount, bps int64) (int64, error) {
	return MulDiv(amount, bps, BpsScale)
}

// FromFloatChecked converts a float64 major-unit value into micro-units with
// finite and overflow validation.
func FromFloatChecked(v float64) (int64, error) {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return 0, ErrInvalidAmount
	}
	scaled := math.Round(v * float64(Scale))
	if scaled > float64(math.MaxInt64) || scaled < float64(math.MinInt64) {
		return 0, ErrOverflow
	}
	return int64(scaled), nil
}

// ParseAmount parses a decimal string (e.g. "1000000.25") into exact micro-units
// without floating-point rounding drift. Up to 6 fractional digits are allowed.
func ParseAmount(s string) (int64, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, ErrInvalidAmount
	}
	neg := false
	switch s[0] {
	case '-':
		neg = true
		s = s[1:]
	case '+':
		s = s[1:]
	}
	if s == "" {
		return 0, ErrInvalidAmount
	}

	parts := strings.Split(s, ".")
	if len(parts) > 2 {
		return 0, ErrInvalidAmount
	}
	wholeStr := parts[0]
	if wholeStr == "" {
		wholeStr = "0"
	}
	for _, r := range wholeStr {
		if r < '0' || r > '9' {
			return 0, ErrInvalidAmount
		}
	}
	whole, err := strconv.ParseUint(wholeStr, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%w: %v", ErrOverflow, err)
	}

	var frac uint64
	if len(parts) == 2 {
		fracStr := parts[1]
		if len(fracStr) > 6 {
			return 0, fmt.Errorf("%w: max 6 decimal places", ErrInvalidAmount)
		}
		for _, r := range fracStr {
			if r < '0' || r > '9' {
				return 0, ErrInvalidAmount
			}
		}
		if fracStr != "" {
			padded := fracStr + strings.Repeat("0", 6-len(fracStr))
			frac, err = strconv.ParseUint(padded, 10, 64)
			if err != nil {
				return 0, ErrInvalidAmount
			}
		}
	}

	hi, lo := bits.Mul64(whole, uint64(Scale))
	if hi != 0 {
		return 0, ErrOverflow
	}
	total, carry := bits.Add64(lo, frac, 0)
	if carry != 0 {
		return 0, ErrOverflow
	}

	if neg {
		if total > uint64(math.MaxInt64)+1 {
			return 0, ErrOverflow
		}
		if total == uint64(math.MaxInt64)+1 {
			return math.MinInt64, nil
		}
		return -int64(total), nil
	}
	if total > math.MaxInt64 {
		return 0, ErrOverflow
	}
	return int64(total), nil
}

// FormatAmount formats micro-units into an exact 6-decimal string.
func FormatAmount(micro int64) string {
	neg := micro < 0
	u := absUint64(micro)
	whole := u / uint64(Scale)
	frac := u % uint64(Scale)
	if neg {
		return fmt.Sprintf("-%d.%06d", whole, frac)
	}
	return fmt.Sprintf("%d.%06d", whole, frac)
}

func absUint64(v int64) uint64 {
	if v < 0 {
		return uint64(-(v + 1)) + 1
	}
	return uint64(v)
}
