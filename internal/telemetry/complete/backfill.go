package complete

import (
	"errors"
	"fmt"
	"math"

	"github.com/wangzw/deepflow/internal/base/money"
	"github.com/wangzw/deepflow/internal/telemetry"
)

// errOverflow is wrapped by the error of a token sum that does not fit in an
// int64.
var errOverflow = errors.New("telemetry/complete: token sum overflow")

// usageBackfill sums models, a run's stored model usage, over the executors:
// the tokens per model, in the order models first names each, and the cost of
// all. The sum is possibly low unless state is intact. A token sum that does
// not fit is an error wrapping errOverflow, a cost sum one wrapping
// money.ErrOverflow.
func usageBackfill(models []telemetry.ModelUsage, state telemetry.CompletionState) (telemetry.UsageBackfill, error) {
	u := telemetry.UsageBackfill{PossiblyLow: state != telemetry.StateIntact}
	index := map[string]int{}
	for _, m := range models {
		cost, err := money.Add(u.CostMicroUSD, m.CostMicroUSD)
		if err != nil {
			return telemetry.UsageBackfill{}, fmt.Errorf("cost: %w", err)
		}
		u.CostMicroUSD = cost
		i, ok := index[m.Model]
		if !ok {
			index[m.Model] = len(u.Models)
			u.Models = append(u.Models, telemetry.ModelTokens{Model: m.Model, Tokens: m.Tokens})
			continue
		}
		tokens, err := addTokens(u.Models[i].Tokens, m.Tokens)
		if err != nil {
			return telemetry.UsageBackfill{}, fmt.Errorf("tokens of model %q: %w", m.Model, err)
		}
		u.Models[i].Tokens = tokens
	}
	return u, nil
}

func addTokens(a, b telemetry.Tokens) (telemetry.Tokens, error) {
	input, e1 := add(a.Input, b.Input)
	output, e2 := add(a.Output, b.Output)
	cacheRead, e3 := add(a.CacheRead, b.CacheRead)
	cacheWrite, e4 := add(a.CacheWrite, b.CacheWrite)
	if err := errors.Join(e1, e2, e3, e4); err != nil {
		return telemetry.Tokens{}, err
	}
	return telemetry.Tokens{Input: input, Output: output, CacheRead: cacheRead, CacheWrite: cacheWrite}, nil
}

func add(a, b int64) (int64, error) {
	if (b > 0 && a > math.MaxInt64-b) || (b < 0 && a < math.MinInt64-b) {
		return 0, fmt.Errorf("%w: %d + %d", errOverflow, a, b)
	}
	return a + b, nil
}
