package store

import (
	"errors"
	"math"
	"reflect"
	"testing"

	"github.com/wangzw/deepflow/internal/base/money"
	"github.com/wangzw/deepflow/internal/telemetry"
	"github.com/wangzw/deepflow/internal/telemetry/queue"
)

// TestSummarizeEvents checks the increments of requests, errors and tool
// results from the main session and two subagents, one error naming no model,
// and that an overflowing cost is an error.
func TestSummarizeEvents(t *testing.T) {
	const sub1, sub2 telemetry.Executor = "agent-1", "agent-2"
	cmd := &telemetry.CommandText{Text: "go test ./...", FullLength: 13}
	events := []queue.Event{
		{
			Sequence: 1, Kind: queue.KindAPIRequest, Model: "opus",
			Tokens: telemetry.Tokens{Input: 10, Output: 20, CacheRead: 30, CacheWrite: 40}, CostMicroUSD: 100, DurationMs: 900,
		},
		{
			Sequence: 2, Kind: queue.KindAPIRequest, Model: "opus",
			Tokens: telemetry.Tokens{Input: 1, Output: 2, CacheRead: 3, CacheWrite: 4}, CostMicroUSD: 5,
		},
		{Sequence: 3, Kind: queue.KindAPIRequest, Executor: sub1, Model: "opus", Tokens: telemetry.Tokens{Input: 7}, CostMicroUSD: 7},
		{Sequence: 4, Kind: queue.KindAPIRequest, Executor: sub2, Model: "haiku", Tokens: telemetry.Tokens{Output: 8}, CostMicroUSD: 8},
		{Sequence: 5, Kind: queue.KindAPIError, Model: "opus", StatusCode: 529, Attempt: 1},
		{Sequence: 6, Kind: queue.KindAPIError, Executor: sub1, StatusCode: 500, Attempt: 2},
		{
			Sequence: 7, Kind: queue.KindToolResult, Tool: "Bash", ToolUseID: "toolu_1",
			Result: telemetry.ResultSuccess, DurationMs: 30, Command: cmd,
		},
		{
			Sequence: 8, Kind: queue.KindToolResult, Executor: sub2, Tool: "Bash", ToolUseID: "toolu_2",
			Result: telemetry.ResultFailure, DurationMs: 50, Command: cmd,
		},
		{Sequence: 9, Kind: queue.KindToolResult, Executor: sub1, Tool: "Read", ToolUseID: "toolu_3", Result: telemetry.ResultUnknown, DurationMs: 5},
	}
	want := increments{
		models: map[usageKey]telemetry.ModelUsage{
			{Model: "opus"}: {
				Model: "opus", Tokens: telemetry.Tokens{Input: 11, Output: 22, CacheRead: 33, CacheWrite: 44},
				CostMicroUSD: 105, Requests: 2, Errors: 1,
			},
			{Model: "opus", Executor: sub1}: {
				Model: "opus", Executor: sub1, Tokens: telemetry.Tokens{Input: 7}, CostMicroUSD: 7, Requests: 1,
			},
			{Executor: sub1}: {Executor: sub1, Errors: 1},
			{Model: "haiku", Executor: sub2}: {
				Model: "haiku", Executor: sub2, Tokens: telemetry.Tokens{Output: 8}, CostMicroUSD: 8, Requests: 1,
			},
		},
		tools: map[string]telemetry.ToolUsage{
			"Bash": {Tool: "Bash", Calls: 2, Failures: 1, TotalDurationMs: 80},
			"Read": {Tool: "Read", Calls: 1, TotalDurationMs: 5},
		},
	}
	got, err := summarize(events)
	if err != nil {
		t.Fatalf("summarize: %v", err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("summarize:\n got %+v\nwant %+v", got, want)
	}

	_, err = summarize([]queue.Event{
		{Sequence: 1, Kind: queue.KindAPIRequest, Model: "opus", CostMicroUSD: math.MaxInt64},
		{Sequence: 2, Kind: queue.KindAPIRequest, Model: "opus", CostMicroUSD: 1},
	})
	if !errors.Is(err, money.ErrOverflow) {
		t.Errorf("summarize of an overflowing cost: %v, want money.ErrOverflow", err)
	}
}

// TestSummarizeCounterOverflow checks that token, request, error, call,
// failure and duration sums that pass math.MaxInt64 are errors wrapping
// ErrOverflow rather than wrapped negative counts.
func TestSummarizeCounterOverflow(t *testing.T) {
	big := func(tokens telemetry.Tokens) []queue.Event {
		return []queue.Event{
			{Sequence: 1, Kind: queue.KindAPIRequest, Model: "opus", Tokens: telemetry.Tokens{Input: math.MaxInt64, Output: math.MaxInt64, CacheRead: math.MaxInt64, CacheWrite: math.MaxInt64}},
			{Sequence: 2, Kind: queue.KindAPIRequest, Model: "opus", Tokens: tokens},
		}
	}
	for name, events := range map[string][]queue.Event{
		"input":       big(telemetry.Tokens{Input: 1}),
		"output":      big(telemetry.Tokens{Output: 1}),
		"cache read":  big(telemetry.Tokens{CacheRead: 1}),
		"cache write": big(telemetry.Tokens{CacheWrite: 1}),
		"duration": {
			{Sequence: 1, Kind: queue.KindToolResult, Tool: "Bash", ToolUseID: "a", DurationMs: math.MaxInt64},
			{Sequence: 2, Kind: queue.KindToolResult, Tool: "Bash", ToolUseID: "b", DurationMs: 1},
		},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := summarize(events); !errors.Is(err, ErrOverflow) {
				t.Errorf("summarize: %v, want ErrOverflow", err)
			}
		})
	}
}
