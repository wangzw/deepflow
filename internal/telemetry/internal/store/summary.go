package store

import (
	"errors"
	"fmt"
	"math"

	"github.com/wangzw/deepflow/internal/base/money"
	"github.com/wangzw/deepflow/internal/telemetry"
	"github.com/wangzw/deepflow/internal/telemetry/queue"
)

// ErrOverflow is wrapped by the error of a counter sum that does not fit in an
// int64.
var ErrOverflow = errors.New("telemetry/store: counter overflow")

// sums adds int64 counters and remembers whether any sum did not fit.
type sums struct{ overflowed bool }

// add returns a+b, or a when the sum does not fit in an int64; the overflow
// is then reported by err.
func (s *sums) add(a, b int64) int64 {
	if (b > 0 && a > math.MaxInt64-b) || (b < 0 && a < math.MinInt64-b) {
		s.overflowed = true
		return a
	}
	return a + b
}

// err returns an error wrapping ErrOverflow that names what when a sum did not
// fit, else nil.
func (s *sums) err(what string) error {
	if !s.overflowed {
		return nil
	}
	return fmt.Errorf("%w: %s", ErrOverflow, what)
}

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
// that overflows is an error wrapping money.ErrOverflow, any other sum that
// overflows one wrapping ErrOverflow.
func summarize(events []queue.Event) (increments, error) {
	inc := increments{models: map[usageKey]telemetry.ModelUsage{}, tools: map[string]telemetry.ToolUsage{}}
	for _, e := range events {
		switch e.Kind {
		case queue.KindAPIRequest, queue.KindAPIError:
			k := usageKey{Model: e.Model, Executor: e.Executor}
			m := inc.models[k]
			m.Model, m.Executor = k.Model, k.Executor
			var c sums
			if e.Kind == queue.KindAPIError {
				m.Errors = c.add(m.Errors, 1)
				if err := c.err(fmt.Sprintf("errors of model %q, executor %q", k.Model, k.Executor)); err != nil {
					return increments{}, err
				}
				inc.models[k] = m
				continue
			}
			cost, err := money.Add(m.CostMicroUSD, e.CostMicroUSD)
			if err != nil {
				return increments{}, fmt.Errorf("telemetry/store: cost of model %q, executor %q: %w", k.Model, k.Executor, err)
			}
			m.Tokens = telemetry.Tokens{
				Input:      c.add(m.Tokens.Input, e.Tokens.Input),
				Output:     c.add(m.Tokens.Output, e.Tokens.Output),
				CacheRead:  c.add(m.Tokens.CacheRead, e.Tokens.CacheRead),
				CacheWrite: c.add(m.Tokens.CacheWrite, e.Tokens.CacheWrite),
			}
			m.CostMicroUSD = cost
			m.Requests = c.add(m.Requests, 1)
			if err = c.err(fmt.Sprintf("usage of model %q, executor %q", k.Model, k.Executor)); err != nil {
				return increments{}, err
			}
			inc.models[k] = m
		case queue.KindToolResult:
			u := inc.tools[e.Tool]
			u.Tool = e.Tool
			var c sums
			u.Calls = c.add(u.Calls, 1)
			if e.Result == telemetry.ResultFailure {
				u.Failures = c.add(u.Failures, 1)
			}
			u.TotalDurationMs = c.add(u.TotalDurationMs, e.DurationMs)
			if err := c.err(fmt.Sprintf("usage of tool %q", e.Tool)); err != nil {
				return increments{}, err
			}
			inc.tools[e.Tool] = u
		}
	}
	return inc, nil
}
