package telemetry_test

import (
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/telemetry"
)

func TestCompletionStateValues(t *testing.T) {
	cases := []struct {
		state telemetry.CompletionState
		text  string
		final bool
	}{
		{telemetry.StatePending, "pending", false},
		{telemetry.StateIntact, "intact", true},
		{telemetry.StateFilled, "filled", true},
		{telemetry.StateIncomplete, "incomplete", true},
	}
	for _, c := range cases {
		if string(c.state) != c.text {
			t.Errorf("state %q, want %q", c.state, c.text)
		}
		if !c.state.Valid() {
			t.Errorf("%s: Valid() = false", c.text)
		}
		if c.state.Final() != c.final {
			t.Errorf("%s: Final() = %v, want %v", c.text, c.state.Final(), c.final)
		}
	}
	for _, bad := range []telemetry.CompletionState{"", "done"} {
		if bad.Valid() || bad.Final() {
			t.Errorf("%q: Valid() = %v, Final() = %v, want both false", bad, bad.Valid(), bad.Final())
		}
	}

	texts := map[string]string{
		string(telemetry.ResultSuccess):    "success",
		string(telemetry.ResultFailure):    "failure",
		string(telemetry.ResultUnknown):    "unknown",
		string(telemetry.SourceTelemetry):  "telemetry",
		string(telemetry.SourceTranscript): "transcript",
	}
	for got, want := range texts {
		if got != want {
			t.Errorf("value %q, want %q", got, want)
		}
	}
}

func TestRunDetailTotalAndSplit(t *testing.T) {
	d := telemetry.RunDetail{Models: []telemetry.ModelUsage{
		{Model: "a", Executor: telemetry.MainSession, Tokens: telemetry.Tokens{Input: 1, Output: 2, CacheRead: 3, CacheWrite: 4}, CostMicroUSD: 10, Requests: 1},
		{Model: "a", Executor: "sub1", Tokens: telemetry.Tokens{Input: 10, Output: 20, CacheRead: 30, CacheWrite: 40}, CostMicroUSD: 100, Requests: 2, Errors: 1},
		{Model: "b", Executor: "sub2", Tokens: telemetry.Tokens{Input: 100}, CostMicroUSD: 1000, Requests: 3, Errors: 2},
	}}
	wantTotal := telemetry.Usage{
		Tokens:       telemetry.Tokens{Input: 111, Output: 22, CacheRead: 33, CacheWrite: 44},
		CostMicroUSD: 1110, Requests: 6, Errors: 3,
	}
	if got := d.Total(); got != wantTotal {
		t.Errorf("Total() = %+v, want %+v", got, wantTotal)
	}

	wantMain := telemetry.Usage{
		Tokens:       telemetry.Tokens{Input: 1, Output: 2, CacheRead: 3, CacheWrite: 4},
		CostMicroUSD: 10, Requests: 1,
	}
	wantSubs := telemetry.Usage{
		Tokens:       telemetry.Tokens{Input: 110, Output: 20, CacheRead: 30, CacheWrite: 40},
		CostMicroUSD: 1100, Requests: 5, Errors: 3,
	}
	gotMain, gotSubs := d.Split()
	if gotMain != wantMain {
		t.Errorf("Split() main = %+v, want %+v", gotMain, wantMain)
	}
	if gotSubs != wantSubs {
		t.Errorf("Split() subagents = %+v, want %+v", gotSubs, wantSubs)
	}

	if got := (telemetry.RunDetail{}).Total(); got != (telemetry.Usage{}) {
		t.Errorf("empty Total() = %+v, want zero", got)
	}
}

func TestTruncateCommand(t *testing.T) {
	cases := []struct {
		name  string
		text  string
		limit int
		want  string
		full  int
		trunc bool
	}{
		{"under limit", "ls", 10, "ls", 2, false},
		{"at limit", "abcd", 4, "abcd", 4, false},
		{"over limit", "abcdef", 4, "abcd", 6, true},
		{"cut inside multi-byte character", "ab你好", 4, "ab", 8, true},
		{"limit on character boundary", "ab你好", 5, "ab你", 8, true},
		{"zero limit", "abc", 0, "", 3, true},
		{"zero limit empty text", "", 0, "", 0, false},
		{"negative limit", "abc", -1, "", 3, true},
		{"repeated three-byte character", strings.Repeat("€", 10), 4, "€", 30, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := telemetry.TruncateCommand(c.text, c.limit)
			if got.Text != c.want || got.FullLength != c.full || got.Truncated() != c.trunc {
				t.Errorf("TruncateCommand(%q, %d) = %q, full %d, truncated %v; want %q, %d, %v",
					c.text, c.limit, got.Text, got.FullLength, got.Truncated(), c.want, c.full, c.trunc)
			}
		})
	}
}

func TestDropReasonUnit(t *testing.T) {
	cases := []struct {
		reason   telemetry.DropReason
		text     string
		requests bool
	}{
		{telemetry.DropOversize, "oversize", true},
		{telemetry.DropUndecodable, "undecodable", true},
		{telemetry.DropUnknownRun, "unknown_run", false},
		{telemetry.DropNoSequence, "no_sequence", false},
		{telemetry.DropQueueFull, "queue_full", false},
		{telemetry.DropWriteFailed, "write_failed", false},
	}
	for _, c := range cases {
		if string(c.reason) != c.text {
			t.Errorf("reason %q, want %q", c.reason, c.text)
		}
		if c.reason.CountsRequests() != c.requests {
			t.Errorf("%s: CountsRequests() = %v, want %v", c.text, c.reason.CountsRequests(), c.requests)
		}
	}
}
