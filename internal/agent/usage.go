package agent

import (
	"fmt"
	"slices"
	"strings"

	"github.com/wangzw/deepflow/internal/base/money"
)

// Tokens counts tokens by kind.
type Tokens struct {
	Input, Output, CacheRead, CacheWrite int64
}

// Add returns the field-wise sum.
func (t Tokens) Add(o Tokens) Tokens {
	return Tokens{t.Input + o.Input, t.Output + o.Output, t.CacheRead + o.CacheRead, t.CacheWrite + o.CacheWrite}
}

// Total returns the sum of all four counts.
func (t Tokens) Total() int64 { return t.Input + t.Output + t.CacheRead + t.CacheWrite }

func (t Tokens) negative() bool {
	return t.Input < 0 || t.Output < 0 || t.CacheRead < 0 || t.CacheWrite < 0
}

// ModelUsage is the token usage of one model.
type ModelUsage struct {
	Model  string
	Tokens Tokens
}

// Usage is token usage per model and cost.
type Usage struct {
	Models []ModelUsage
	Cost   money.MicroUSD
	// NoCost means Claude Code gave no cost figure.
	NoCost bool
}

func (u Usage) byModel() map[string]Tokens {
	m := make(map[string]Tokens, len(u.Models))
	for _, mu := range u.Models {
		m[mu.Model] = m[mu.Model].Add(mu.Tokens)
	}
	return m
}

func sortedModels(m map[string]Tokens) []ModelUsage {
	out := make([]ModelUsage, 0, len(m))
	for k, v := range m {
		out = append(out, ModelUsage{k, v})
	}
	slices.SortFunc(out, func(a, b ModelUsage) int { return strings.Compare(a.Model, b.Model) })
	return out
}

// Add merges o into u per model name, sorted by model. The error wraps
// money.ErrOverflow when the costs do not add up.
func (u Usage) Add(o Usage) (Usage, error) {
	cost, err := money.Add(u.Cost, o.Cost)
	if err != nil {
		return Usage{}, err
	}
	m := u.byModel()
	for k, v := range o.byModel() {
		m[k] = m[k].Add(v)
	}
	return Usage{Models: sortedModels(m), Cost: cost, NoCost: u.NoCost || o.NoCost}, nil
}

// Sub subtracts base from u per model. The error wraps ErrUsageDecreased when
// a count or the cost would go negative or a model of base is missing from u,
// and ErrInvalidRequest when base holds a negative figure.
func (u Usage) Sub(base Usage) (Usage, error) {
	if base.Cost < 0 {
		return Usage{}, invalid("usage base has a negative cost")
	}
	m := u.byModel()
	for k, b := range base.byModel() {
		if b.negative() {
			return Usage{}, invalid("usage base has a negative count for model %q", k)
		}
		cur, ok := m[k]
		if !ok {
			return Usage{}, fmt.Errorf("%w: model %q is missing", ErrUsageDecreased, k)
		}
		d := Tokens{cur.Input - b.Input, cur.Output - b.Output, cur.CacheRead - b.CacheRead, cur.CacheWrite - b.CacheWrite}
		if d.negative() {
			return Usage{}, fmt.Errorf("%w: model %q", ErrUsageDecreased, k)
		}
		m[k] = d
	}
	cost := u.Cost - base.Cost
	if cost < 0 {
		return Usage{}, fmt.Errorf("%w: cost", ErrUsageDecreased)
	}
	return Usage{Models: sortedModels(m), Cost: cost, NoCost: u.NoCost || base.NoCost}, nil
}

// Total returns the tokens summed over all models.
func (u Usage) Total() Tokens {
	var t Tokens
	for _, mu := range u.Models {
		t = t.Add(mu.Tokens)
	}
	return t
}

// UsageSource says where a run's usage came from.
type UsageSource string

// The usage sources: the run's own cumulative total, or a later backfill.
const (
	UsageSourceTotal    UsageSource = "total"
	UsageSourceBackfill UsageSource = "backfill"
)

var usageSources = []UsageSource{UsageSourceTotal, UsageSourceBackfill}

// Valid reports whether s is one of the constants.
func (s UsageSource) Valid() bool { return slices.Contains(usageSources, s) }

// ParseUsageSource accepts exactly the text of the constants.
func ParseUsageSource(s string) (UsageSource, error) {
	return parseEnum("usage source", usageSources, s)
}

// RunUsage is the usage recorded for one run.
type RunUsage struct {
	Usage
	Source      UsageSource
	PossiblyLow bool
}

// UsageBackfill is a usage figure supplied later for a run.
type UsageBackfill struct {
	Usage       Usage
	PossiblyLow bool
}
