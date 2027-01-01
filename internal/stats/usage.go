package stats

import (
	"time"

	"github.com/wangzw/deepflow/internal/base/money"
)

// TokenCounts are token counts by kind.
type TokenCounts struct {
	Input, Output, CacheRead, CacheWrite int64
}

// Total is the sum of all four counts.
func (t TokenCounts) Total() int64 {
	return t.Input + t.Output + t.CacheRead + t.CacheWrite
}

// Usage is "一组用量" of design-stats. Runs counts finished runs; Duration is
// the sum of run durations, so parallel runs add up. Cost is an integer, so a
// sum does not depend on the order or grouping of the additions.
type Usage struct {
	Tokens   TokenCounts
	Cost     money.MicroUSD
	Runs     int64
	Duration time.Duration
}

// Add adds every field. The cost is added with money.Add and its overflow error
// is returned; the other fields are not checked.
func (u Usage) Add(o Usage) (Usage, error) {
	cost, err := money.Add(u.Cost, o.Cost)
	if err != nil {
		return Usage{}, err
	}
	return Usage{
		Tokens: TokenCounts{
			Input:      u.Tokens.Input + o.Tokens.Input,
			Output:     u.Tokens.Output + o.Tokens.Output,
			CacheRead:  u.Tokens.CacheRead + o.Tokens.CacheRead,
			CacheWrite: u.Tokens.CacheWrite + o.Tokens.CacheWrite,
		},
		Cost:     cost,
		Runs:     u.Runs + o.Runs,
		Duration: u.Duration + o.Duration,
	}, nil
}

// IsZero reports whether every field is zero.
func (u Usage) IsZero() bool { return u == Usage{} }

// Share holds fractions in [0, 1] of the scope total; 0 when the denominator is 0.
type Share struct{ Tokens, Cost float64 }

// Category is the kind of work a run belongs to (design-stats, "类别和组成部分").
type Category string

// The categories, in the order Categories returns them.
const (
	CategoryImplementation Category = "implementation"
	CategoryReview         Category = "review"
	CategoryArchitect      Category = "architect"
	CategoryCoordination   Category = "coordination"
)

// Categories returns the four categories in display order, in a fresh slice.
func Categories() []Category {
	return []Category{CategoryImplementation, CategoryReview, CategoryArchitect, CategoryCoordination}
}

// CategoryUsage is the usage of one category and its share of the total.
type CategoryUsage struct {
	Category Category
	Usage    Usage
	Share    Share
}
