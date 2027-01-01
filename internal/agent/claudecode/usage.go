package claudecode

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/base/money"
)

// ParseModelUsage converts Claude Code's per-model usage and cost, as a result
// event's modelUsage and total_cost_usd or a transcript cost-state entry's
// modelUsage and totalCostUSD give them. Each model's inputTokens,
// outputTokens, cacheReadInputTokens and cacheCreationInputTokens become its
// agent.Tokens; a missing count is zero and other members are ignored. Models
// are sorted by name. A nil costUSD gives NoCost; a cost is converted with
// money.FromUSD. modelUsage that is not a JSON object of objects, a negative
// count, a negative cost or a cost FromUSD refuses gives an error naming every
// problem.
func ParseModelUsage(modelUsage json.RawMessage, costUSD *float64) (agent.Usage, error) {
	var m map[string]struct {
		InputTokens              int64 `json:"inputTokens"`
		OutputTokens             int64 `json:"outputTokens"`
		CacheReadInputTokens     int64 `json:"cacheReadInputTokens"`
		CacheCreationInputTokens int64 `json:"cacheCreationInputTokens"`
	}
	if err := json.Unmarshal(modelUsage, &m); err != nil {
		return agent.Usage{}, fmt.Errorf("claudecode: modelUsage: %w", err)
	}
	if m == nil {
		return agent.Usage{}, errors.New("claudecode: modelUsage is not a JSON object")
	}

	var problems []string
	u := agent.Usage{Models: make([]agent.ModelUsage, 0, len(m))}
	for _, name := range slices.Sorted(maps.Keys(m)) {
		c := m[name]
		t := agent.Tokens{
			Input:      c.InputTokens,
			Output:     c.OutputTokens,
			CacheRead:  c.CacheReadInputTokens,
			CacheWrite: c.CacheCreationInputTokens,
		}
		if t.Input < 0 || t.Output < 0 || t.CacheRead < 0 || t.CacheWrite < 0 {
			problems = append(problems, fmt.Sprintf("model %q has a negative token count", name))
		}
		u.Models = append(u.Models, agent.ModelUsage{Model: name, Tokens: t})
	}
	switch {
	case costUSD == nil:
		u.NoCost = true
	case *costUSD < 0:
		problems = append(problems, fmt.Sprintf("cost %v is negative", *costUSD))
	default:
		cost, err := money.FromUSD(*costUSD)
		if err != nil {
			problems = append(problems, fmt.Sprintf("cost: %v", err))
		}
		u.Cost = cost
	}
	if len(problems) > 0 {
		return agent.Usage{}, fmt.Errorf("claudecode: usage: %s", strings.Join(problems, "; "))
	}
	return u, nil
}
