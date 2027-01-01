package store

import (
	"fmt"

	"github.com/wangzw/deepflow/internal/base/money"
	"github.com/wangzw/deepflow/internal/telemetry"
	"github.com/wangzw/deepflow/internal/telemetry/queue"
)

// usageKey identifies a model usage row within a run.
type usageKey struct {
	Model    string
	Executor telemetry.Executor
}

// increments is what a set of events adds to a run's summary: per model and
// executor, and per tool.
type increments struct {
	models map[usageKey]telemetry.ModelUsage
	tools  map[string]telemetry.ToolUsage
}

// summarize returns what events add to the summary. An api_request adds its
// tokens, its cost and one request under its model and executor; an api_error
// one error there; a tool_result one call, one failure when its result is
// failure, and its duration under its tool. Other kinds add nothing. A cost
// that overflows is an error wrapping money.ErrOverflow.
func summarize(events []queue.Event) (increments, error) {
	inc := increments{models: map[usageKey]telemetry.ModelUsage{}, tools: map[string]telemetry.ToolUsage{}}
	for _, e := range events {
		switch e.Kind {
		case queue.KindAPIRequest, queue.KindAPIError:
			k := usageKey{Model: e.Model, Executor: e.Executor}
			m := inc.models[k]
			m.Model, m.Executor = k.Model, k.Executor
			if e.Kind == queue.KindAPIError {
				m.Errors++
				inc.models[k] = m
				continue
			}
			cost, err := money.Add(m.CostMicroUSD, e.CostMicroUSD)
			if err != nil {
				return increments{}, fmt.Errorf("telemetry/store: cost of model %q, executor %q: %w", k.Model, k.Executor, err)
			}
			m.Tokens = m.Tokens.Add(e.Tokens)
			m.CostMicroUSD = cost
			m.Requests++
			inc.models[k] = m
		case queue.KindToolResult:
			u := inc.tools[e.Tool]
			u.Tool = e.Tool
			u.Calls++
			if e.Result == telemetry.ResultFailure {
				u.Failures++
			}
			u.TotalDurationMs += e.DurationMs
			inc.tools[e.Tool] = u
		}
	}
	return inc, nil
}
