package claudecode

import (
	"bytes"
	"encoding/json"
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/base/money"
)

func lastResult(t *testing.T, file string) resultFacts {
	t.Helper()
	var last *resultFacts
	for _, line := range sampleLines(t, file) {
		ev, err := decodeEvent(line)
		if err != nil {
			t.Fatalf("%s: %v", file, err)
		}
		if ev.Kind == eventResult {
			last = &ev.Result
		}
	}
	if last == nil {
		t.Fatalf("%s has no result event", file)
	}
	return *last
}

func usd(v float64) *float64 { return &v }

// TestParseModelUsage checks the tokens and cost of a sample result, the
// order of several models, and the refusal of malformed usage.
func TestParseModelUsage(t *testing.T) {
	r := lastResult(t, "usage-session-a-run1.jsonl")
	got, err := ParseModelUsage(r.ModelUsage, r.CostUSD)
	if err != nil {
		t.Fatal(err)
	}
	want := agent.Usage{
		Models: []agent.ModelUsage{{
			Model:  "claude-haiku-5-5",
			Tokens: agent.Tokens{Input: 4, Output: 145, CacheRead: 46482, CacheWrite: 16271},
		}},
		Cost: 3792,
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("sample usage = %+v, want %+v", got, want)
	}

	got, err = ParseModelUsage(json.RawMessage(`{"zeta":{"inputTokens":1,"costUSD":9},"alpha":{"outputTokens":2,"cacheReadInputTokens":3,"cacheCreationInputTokens":4}}`), usd(0.01))
	if err != nil {
		t.Fatal(err)
	}
	want = agent.Usage{
		Models: []agent.ModelUsage{
			{Model: "alpha", Tokens: agent.Tokens{Output: 2, CacheRead: 3, CacheWrite: 4}},
			{Model: "zeta", Tokens: agent.Tokens{Input: 1}},
		},
		Cost: 10000,
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("two models = %+v, want %+v", got, want)
	}

	got, err = ParseModelUsage(json.RawMessage(`{}`), usd(0))
	if err != nil || len(got.Models) != 0 || got.Cost != 0 || got.NoCost {
		t.Errorf("empty modelUsage = %+v, %v", got, err)
	}

	bad := []struct {
		name  string
		usage string
		cost  *float64
		want  []string
	}{
		{"not JSON", `{"m":`, usd(0), []string{"modelUsage"}},
		{"absent", ``, usd(0), []string{"modelUsage"}},
		{"null", `null`, usd(0), []string{"not a JSON object"}},
		{"array", `[]`, usd(0), []string{"modelUsage"}},
		{"model not an object", `{"m":1}`, usd(0), []string{"modelUsage"}},
		{"fractional count", `{"m":{"inputTokens":1.5}}`, usd(0), []string{"modelUsage"}},
		{"negative counts", `{"a":{"outputTokens":-1},"b":{"cacheCreationInputTokens":-2}}`, usd(0), []string{`"a"`, `"b"`}},
		{"negative cost", `{}`, usd(-0.5), []string{"negative"}},
		{"cost out of range", `{}`, usd(1e20), []string{"cost"}},
		{"every problem", `{"a":{"inputTokens":-1}}`, usd(-1), []string{`"a"`, "cost"}},
	}
	for _, c := range bad {
		t.Run(c.name, func(t *testing.T) {
			u, err := ParseModelUsage(json.RawMessage(c.usage), c.cost)
			if err == nil {
				t.Fatalf("ParseModelUsage = %+v, want an error", u)
			}
			for _, w := range c.want {
				if !strings.Contains(err.Error(), w) {
					t.Errorf("error %q does not name %q", err, w)
				}
			}
		})
	}
}

// TestParseModelUsageNoCost checks that a missing cost gives NoCost with the
// tokens still read.
func TestParseModelUsageNoCost(t *testing.T) {
	got, err := ParseModelUsage(json.RawMessage(`{"m":{"inputTokens":7}}`), nil)
	if err != nil {
		t.Fatal(err)
	}
	want := agent.Usage{Models: []agent.ModelUsage{{Model: "m", Tokens: agent.Tokens{Input: 7}}}, NoCost: true}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("usage = %+v, want %+v", got, want)
	}

	ev := mustDecode(t, `{"type":"result","modelUsage":{},"total_cost_usd":null}`)
	if ev.Result.CostUSD != nil {
		t.Errorf("null total_cost_usd decoded as %v", *ev.Result.CostUSD)
	}
	if u, err := ParseModelUsage(ev.Result.ModelUsage, ev.Result.CostUSD); err != nil || !u.NoCost {
		t.Errorf("result without a cost = %+v, %v; want NoCost", u, err)
	}
}

// TestParseModelUsageCostRounding checks that half a micro-dollar rounds away
// from zero.
func TestParseModelUsageCostRounding(t *testing.T) {
	cases := []struct {
		usd  float64
		want money.MicroUSD
	}{
		{0.0000005, 1},
		{0.0000025, 3},
		{0.0012345, 1235},
		{0.0000004, 0},
		{0.00342091, 3421},
	}
	for _, c := range cases {
		u, err := ParseModelUsage(json.RawMessage(`{}`), usd(c.usd))
		if err != nil {
			t.Fatal(err)
		}
		if u.Cost != c.want {
			t.Errorf("cost %v USD = %d micro-USD, want %d", c.usd, u.Cost, c.want)
		}
	}
}

// TestParseModelUsageTranscriptCostState checks that a transcript's cost-state
// entry gives the same usage as the last result of the matching stream.
func TestParseModelUsageTranscriptCostState(t *testing.T) {
	raw, err := os.ReadFile("../transcript/testdata/config/projects/-work-project/01a2cf5e-8425-7dbe-be1e-27f5d5a70676.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	type entry struct {
		Type         string          `json:"type"`
		ModelUsage   json.RawMessage `json:"modelUsage"`
		TotalCostUSD *float64        `json:"totalCostUSD"`
	}
	var state *entry
	for _, line := range bytes.Split(raw, []byte("\n")) {
		if len(line) == 0 {
			continue
		}
		var e entry
		if err = json.Unmarshal(line, &e); err != nil {
			t.Fatal(err)
		}
		if e.Type == "cost-state" {
			state = &e
		}
	}
	if state == nil {
		t.Fatal("the transcript has no cost-state entry")
	}
	fromTranscript, err := ParseModelUsage(state.ModelUsage, state.TotalCostUSD)
	if err != nil {
		t.Fatal(err)
	}

	r := lastResult(t, "stdin-two-messages-client-uuid.jsonl")
	fromStream, err := ParseModelUsage(r.ModelUsage, r.CostUSD)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(fromTranscript, fromStream) {
		t.Errorf("cost-state usage = %+v, stream result usage = %+v", fromTranscript, fromStream)
	}
	if len(fromStream.Models) == 0 || fromStream.Cost == 0 {
		t.Errorf("stream result usage %+v is empty", fromStream)
	}
}
