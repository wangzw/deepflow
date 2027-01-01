package money

import (
	"errors"
	"math"
	"testing"
)

func TestFromUSD(t *testing.T) {
	tests := []struct {
		name string
		in   float64
		want MicroUSD
	}{
		{"zero", 0, 0},
		{"exact", 1.5, 1_500_000},
		{"one micro", 0.000001, 1},
		{"cents", 0.01, 10_000},
		{"tiny rounds to zero", 1e-9, 0},
		{"tiny negative rounds to zero", -1e-9, 0},
		{"just under half rounds down", 0.0000004, 0},
		{"just over half rounds up", 0.0000006, 1},
		{"half rounds away from zero", 0.0000025, 3},
		{"negative half rounds away from zero", -0.0000025, -3},
		{"negative exact", -2.25, -2_250_000},
		{"large", 9_000_000_000_000, 9_000_000_000_000_000_000},
		{"large negative", -9_000_000_000_000, -9_000_000_000_000_000_000},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := FromUSD(tt.in)
			if err != nil {
				t.Fatalf("FromUSD(%v) error: %v", tt.in, err)
			}
			if got != tt.want {
				t.Fatalf("FromUSD(%v) = %d, want %d", tt.in, got, tt.want)
			}
		})
	}
	t.Run("rejects unrepresentable", rejectsUnrepresentable)
}

func rejectsUnrepresentable(t *testing.T) {
	for _, in := range []float64{math.NaN(), math.Inf(1), math.Inf(-1), 1e13, -1e13, math.MaxFloat64} {
		got, err := FromUSD(in)
		if !errors.Is(err, ErrInvalid) {
			t.Fatalf("FromUSD(%v) = %d, %v; want ErrInvalid", in, got, err)
		}
	}
}

func TestAdd(t *testing.T) {
	tests := []struct {
		name string
		a, b MicroUSD
		want MicroUSD
		err  error
	}{
		{"plain", 2, 3, 5, nil},
		{"negative", 2, -5, -3, nil},
		{"max plus zero", math.MaxInt64, 0, math.MaxInt64, nil},
		{"max minus one plus one", math.MaxInt64 - 1, 1, math.MaxInt64, nil},
		{"min plus zero", math.MinInt64, 0, math.MinInt64, nil},
		{"max overflow", math.MaxInt64, 1, 0, ErrOverflow},
		{"min overflow", math.MinInt64, -1, 0, ErrOverflow},
		{"min plus max", math.MinInt64, math.MaxInt64, -1, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := Add(tt.a, tt.b)
			if !errors.Is(err, tt.err) {
				t.Fatalf("Add(%d, %d) error = %v, want %v", tt.a, tt.b, err, tt.err)
			}
			if got != tt.want {
				t.Fatalf("Add(%d, %d) = %d, want %d", tt.a, tt.b, got, tt.want)
			}
			back, err := Add(tt.b, tt.a)
			if !errors.Is(err, tt.err) || back != got {
				t.Fatalf("Add(%d, %d) = %d, %v; not order independent", tt.b, tt.a, back, err)
			}
		})
	}
}
