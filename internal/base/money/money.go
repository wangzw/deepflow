// Package money defines the one representation of cost every module uses:
// whole micro-dollars in an int64.
package money

import (
	"errors"
	"fmt"
	"math"
)

// MicroUSD is an amount in millionths of a US dollar.
type MicroUSD int64

const microPerUSD = 1e6

// ErrInvalid reports a value that has no MicroUSD representation.
var ErrInvalid = errors.New("money: invalid amount")

// ErrOverflow reports a sum outside the range of MicroUSD.
var ErrOverflow = errors.New("money: overflow")

// FromUSD converts dollars to micro-dollars, rounding half away from zero.
// NaN, infinities and amounts outside the MicroUSD range return an error
// wrapping ErrInvalid.
func FromUSD(usd float64) (MicroUSD, error) {
	if math.IsNaN(usd) || math.IsInf(usd, 0) {
		return 0, fmt.Errorf("%w: %v", ErrInvalid, usd)
	}
	micro := math.Round(usd * microPerUSD)
	if micro >= math.MaxInt64 || micro < math.MinInt64 {
		return 0, fmt.Errorf("%w: %v is out of range", ErrInvalid, usd)
	}
	return MicroUSD(micro), nil
}

// Add returns a+b, or an error wrapping ErrOverflow when the sum does not fit.
func Add(a, b MicroUSD) (MicroUSD, error) {
	if (b > 0 && a > math.MaxInt64-b) || (b < 0 && a < math.MinInt64-b) {
		return 0, fmt.Errorf("%w: %d + %d", ErrOverflow, a, b)
	}
	return a + b, nil
}
