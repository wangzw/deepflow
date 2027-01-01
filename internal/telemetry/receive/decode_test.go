package receive

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	"google.golang.org/protobuf/proto"

	"github.com/wangzw/deepflow/internal/telemetry"
	"github.com/wangzw/deepflow/internal/telemetry/queue"
)

const testCommandLimit = 4096

func strAttr(k, v string) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: k, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: v}}}
}

func intAttr(k string, v int64) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: k, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: v}}}
}

func dblAttr(k string, v float64) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: k, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_DoubleValue{DoubleValue: v}}}
}

func boolAttr(k string, v bool) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: k, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_BoolValue{BoolValue: v}}}
}

func record(attrs ...*commonpb.KeyValue) *logspb.LogRecord {
	return &logspb.LogRecord{Attributes: attrs}
}

func requestOf(resource []*commonpb.KeyValue, records ...*logspb.LogRecord) []byte {
	data := &logspb.LogsData{ResourceLogs: []*logspb.ResourceLogs{{
		Resource:  &resourcepb.Resource{Attributes: resource},
		ScopeLogs: []*logspb.ScopeLogs{{LogRecords: records}},
	}}}
	b, err := proto.Marshal(data)
	if err != nil {
		panic(err)
	}
	return b
}

func decodeOne(t *testing.T, rec *logspb.LogRecord) queue.Event {
	t.Helper()
	got, err := decodeRequest(requestOf(nil, rec), testCommandLimit)
	if err != nil {
		t.Fatalf("decodeRequest: %v", err)
	}
	if len(got.events) != 1 || got.noSequence != 0 {
		t.Fatalf("decodeRequest: %d events, %d without sequence; want 1, 0", len(got.events), got.noSequence)
	}
	return got.events[0]
}

type jsonAttr struct {
	Key   string         `json:"key"`
	Value map[string]any `json:"value"`
}

type sampleRecord struct {
	Attributes []jsonAttr `json:"attributes"`
}

func (r sampleRecord) str(t *testing.T, key string) string {
	t.Helper()
	for _, a := range r.Attributes {
		if a.Key == key {
			if s, ok := a.Value["stringValue"].(string); ok {
				return s
			}
			if s, ok := a.Value["intValue"].(string); ok {
				return s
			}
		}
	}
	return ""
}

type sampleFile struct {
	ResourceLogs []struct {
		ScopeLogs []struct {
			LogRecords []sampleRecord `json:"logRecords"`
		} `json:"scopeLogs"`
	} `json:"resourceLogs"`
}

type manifest struct {
	Requests []struct {
		File string `json:"file"`
	} `json:"requests"`
}

func readJSON(t *testing.T, name string, v any) {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(b, v); err != nil {
		t.Fatalf("%s: %v", name, err)
	}
}

func TestDecodeRecordedSamples(t *testing.T) {
	var m manifest
	readJSON(t, "requests.json", &m)
	if len(m.Requests) == 0 {
		t.Fatal("no recorded requests")
	}
	sawSubagent, sawFiltered, sawBash := false, false, false
	for _, req := range m.Requests {
		t.Run(req.File, func(t *testing.T) {
			body, err := os.ReadFile(filepath.Join("testdata", req.File))
			if err != nil {
				t.Fatal(err)
			}
			var s sampleFile
			readJSON(t, strings.TrimSuffix(req.File, ".pb")+".json", &s)

			got, err := decodeRequest(body, testCommandLimit)
			if err != nil {
				t.Fatalf("decodeRequest: %v", err)
			}
			if got.noSequence != 0 {
				t.Errorf("noSequence = %d, want 0", got.noSequence)
			}
			var want []queue.Event
			for _, rl := range s.ResourceLogs {
				for _, sl := range rl.ScopeLogs {
					for _, rec := range sl.LogRecords {
						name := rec.str(t, "event.name")
						switch queue.EventKind(name) {
						case queue.KindAPIRequest, queue.KindAPIError, queue.KindToolResult:
						default:
							sawFiltered = true
							continue
						}
						seq, err := strconv.ParseInt(rec.str(t, "event.sequence"), 10, 64)
						if err != nil {
							t.Fatal(err)
						}
						at, err := time.Parse(time.RFC3339Nano, rec.str(t, "event.timestamp"))
						if err != nil {
							t.Fatal(err)
						}
						ev := queue.Event{
							Sequence: seq, Kind: queue.EventKind(name), Time: at.UTC(),
							Executor: telemetry.Executor(rec.str(t, "agent_id")),
						}
						if ev.Executor != telemetry.MainSession {
							sawSubagent = true
						}
						if name == "tool_result" && rec.str(t, "tool_name") == "Bash" {
							var p struct {
								Full string `json:"full_command"`
							}
							if err := json.Unmarshal([]byte(rec.str(t, "tool_parameters")), &p); err != nil {
								t.Fatal(err)
							}
							kept := p.Full
							if len(kept) > testCommandLimit {
								kept = kept[:testCommandLimit]
							}
							ev.Command = &telemetry.CommandText{Text: kept, FullLength: len(p.Full)}
							sawBash = true
						}
						want = append(want, ev)
					}
				}
			}
			if len(got.events) != len(want) {
				t.Fatalf("%d events, want %d", len(got.events), len(want))
			}
			for i, w := range want {
				g := got.events[i]
				if g.Sequence != w.Sequence || g.Kind != w.Kind || !g.Time.Equal(w.Time) || g.Executor != w.Executor {
					t.Errorf("event %d = {%d %s %v %q}, want {%d %s %v %q}", i,
						g.Sequence, g.Kind, g.Time, g.Executor, w.Sequence, w.Kind, w.Time, w.Executor)
				}
				if (g.Command == nil) != (w.Command == nil) {
					t.Fatalf("event %d command = %v, want %v", i, g.Command, w.Command)
				}
				if w.Command != nil && *g.Command != *w.Command {
					t.Errorf("event %d command: %d of %d bytes kept, want %d of %d", i,
						len(g.Command.Text), g.Command.FullLength, len(w.Command.Text), w.Command.FullLength)
				}
			}
		})
	}
	if !sawSubagent || !sawFiltered || !sawBash {
		t.Errorf("samples lack coverage: subagent %v, filtered %v, bash %v", sawSubagent, sawFiltered, sawBash)
	}
}

func TestSubagentExecutor(t *testing.T) {
	body, err := os.ReadFile(filepath.Join("testdata", "logs-subagent-1.pb"))
	if err != nil {
		t.Fatal(err)
	}
	got, err := decodeRequest(body, testCommandLimit)
	if err != nil {
		t.Fatal(err)
	}
	sub, main := 0, 0
	for _, e := range got.events {
		switch e.Executor {
		case "a612ae713bb170548":
			sub++
		case telemetry.MainSession:
			main++
		default:
			t.Errorf("unexpected executor %q", e.Executor)
		}
	}
	if sub == 0 || main == 0 {
		t.Errorf("subagent events %d, main events %d; want both non-zero", sub, main)
	}
}

func TestBashCommandFromToolParameters(t *testing.T) {
	bash := func(params string, extra ...*commonpb.KeyValue) *logspb.LogRecord {
		return record(append([]*commonpb.KeyValue{
			strAttr("event.name", "tool_result"), intAttr("event.sequence", 1),
			strAttr("tool_name", "Bash"), strAttr("tool_parameters", params),
		}, extra...)...)
	}

	t.Run("from tool_parameters not tool_input", func(t *testing.T) {
		ev := decodeOne(t, bash(`{"bash_command":"echo","full_command":"echo full"}`, strAttr("tool_input", "echo trunc")))
		if ev.Command == nil || ev.Command.Text != "echo full" || ev.Command.FullLength != 9 {
			t.Errorf("command = %+v", ev.Command)
		}
	})
	t.Run("cut on a character boundary", func(t *testing.T) {
		full := strings.Repeat("é", 10)
		rec := bash(`{"full_command":"` + full + `"}`)
		got, err := decodeRequest(requestOf(nil, rec), 5)
		if err != nil {
			t.Fatal(err)
		}
		c := got.events[0].Command
		if c == nil || c.Text != "éé" || c.FullLength != len(full) {
			t.Errorf("command = %+v, want text %q length %d", c, "éé", len(full))
		}
	})
	t.Run("absent or unreadable", func(t *testing.T) {
		for _, params := range []string{``, `not json`, `{"bash_command":"echo"}`, `{"full_command":null}`, `{"full_command":5}`} {
			if ev := decodeOne(t, bash(params)); ev.Command != nil {
				t.Errorf("parameters %q: command = %+v, want none", params, ev.Command)
			}
		}
	})
	t.Run("other tools have no command", func(t *testing.T) {
		rec := record(strAttr("event.name", "tool_result"), intAttr("event.sequence", 1),
			strAttr("tool_name", "Read"), strAttr("tool_parameters", `{"full_command":"echo no"}`))
		if ev := decodeOne(t, rec); ev.Command != nil {
			t.Errorf("command = %+v, want none", ev.Command)
		}
	})
}

func TestAttributeForms(t *testing.T) {
	apiRequest := func(attrs ...*commonpb.KeyValue) queue.Event {
		return decodeOne(t, record(append([]*commonpb.KeyValue{
			strAttr("event.name", "api_request"), intAttr("event.sequence", 1),
		}, attrs...)...))
	}

	ev := apiRequest(
		intAttr("input_tokens", 7), dblAttr("output_tokens", 8), strAttr("cache_read_tokens", "9"),
		strAttr("cache_creation_tokens", "x"), strAttr("duration_ms", "12"),
	)
	if ev.Tokens != (telemetry.Tokens{Input: 7, Output: 8, CacheRead: 9}) || ev.DurationMs != 12 {
		t.Errorf("forms: tokens %+v duration %d", ev.Tokens, ev.DurationMs)
	}

	ev = apiRequest(dblAttr("input_tokens", 1.5), intAttr("output_tokens", -3), strAttr("cache_read_tokens", "-1"))
	if ev.Tokens != (telemetry.Tokens{}) {
		t.Errorf("invalid or negative counts gave %+v, want zero", ev.Tokens)
	}

	if ev = apiRequest(); ev.Tokens != (telemetry.Tokens{}) || ev.DurationMs != 0 {
		t.Errorf("missing numbers gave %+v %d, want zero", ev.Tokens, ev.DurationMs)
	}

	for _, tc := range []struct {
		name string
		kv   *commonpb.KeyValue
		want telemetry.Result
	}{
		{"string true", strAttr("success", "true"), telemetry.ResultSuccess},
		{"string false", strAttr("success", "false"), telemetry.ResultFailure},
		{"bool true", boolAttr("success", true), telemetry.ResultSuccess},
		{"bool false", boolAttr("success", false), telemetry.ResultFailure},
		{"other string", strAttr("success", "yes"), telemetry.ResultUnknown},
		{"integer", intAttr("success", 1), telemetry.ResultUnknown},
		{"missing", nil, telemetry.ResultUnknown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			attrs := []*commonpb.KeyValue{strAttr("event.name", "tool_result"), intAttr("event.sequence", 1)}
			if tc.kv != nil {
				attrs = append(attrs, tc.kv)
			}
			if got := decodeOne(t, record(attrs...)).Result; got != tc.want {
				t.Errorf("result = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestAPIErrorFields(t *testing.T) {
	rec := record(
		strAttr("event.name", "api_error"), intAttr("event.sequence", 5),
		strAttr("event.timestamp", "2026-01-02T03:04:05.678Z"),
		strAttr("model", "m1"), strAttr("status_code", "529"), intAttr("attempt", 3),
		strAttr("error", "SECRET error text"), strAttr("agent_id", "sub1"),
	)
	ev := decodeOne(t, rec)
	want := queue.Event{
		Sequence: 5, Kind: queue.KindAPIError, Time: time.Date(2026, 1, 2, 3, 4, 5, 678e6, time.UTC),
		Executor: "sub1", Model: "m1", StatusCode: 529, Attempt: 3,
	}
	if ev != want {
		t.Errorf("event = %+v, want %+v", ev, want)
	}
}

func TestToolErrorClass(t *testing.T) {
	ev := decodeOne(t, record(
		strAttr("event.name", "tool_result"), intAttr("event.sequence", 2),
		strAttr("tool_name", "Edit"), strAttr("tool_use_id", "toolu_1"), strAttr("success", "false"),
		strAttr("error_type", "PermissionDenied"), strAttr("error", "SECRET error text"),
	))
	if ev.ErrorClass != "PermissionDenied" || ev.Result != telemetry.ResultFailure {
		t.Errorf("event = %+v", ev)
	}
	if strings.Contains(flatten(ev), "SECRET") {
		t.Errorf("error text kept: %+v", ev)
	}
}

func TestCostRounding(t *testing.T) {
	for _, tc := range []struct {
		name string
		kv   *commonpb.KeyValue
		want int64
	}{
		{"half rounds up", dblAttr("cost_usd", 0.0000005), 1},
		{"below half", dblAttr("cost_usd", 0.0000004), 0},
		{"sample value", dblAttr("cost_usd", 0.06450083), 64501},
		{"decimal string", strAttr("cost_usd", "0.5"), 500000},
		{"integer", intAttr("cost_usd", 2), 2000000},
		{"NaN", dblAttr("cost_usd", nan()), 0},
		{"NaN string", strAttr("cost_usd", "NaN"), 0},
		{"negative", dblAttr("cost_usd", -0.5), 0},
		{"negative integer", intAttr("cost_usd", -2), 0},
		{"negative string", strAttr("cost_usd", "-0.06450083"), 0},
		{"absent", nil, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			attrs := []*commonpb.KeyValue{strAttr("event.name", "api_request"), intAttr("event.sequence", 1)}
			if tc.kv != nil {
				attrs = append(attrs, tc.kv)
			}
			if got := int64(decodeOne(t, record(attrs...)).CostMicroUSD); got != tc.want {
				t.Errorf("cost = %d, want %d", got, tc.want)
			}
		})
	}
}

func TestEventTimeSources(t *testing.T) {
	const (
		nanoTime     uint64 = 1767225602000000000
		nanoObserved uint64 = 1767225603000000000
	)
	base := func(attrs ...*commonpb.KeyValue) *logspb.LogRecord {
		return record(append([]*commonpb.KeyValue{strAttr("event.name", "api_request"), intAttr("event.sequence", 1)}, attrs...)...)
	}
	ts := time.Date(2026, 1, 1, 0, 0, 1, 0, time.UTC)
	tn := time.Unix(0, int64(nanoTime)).UTC()
	to := time.Unix(0, int64(nanoObserved)).UTC()

	r := base(strAttr("event.timestamp", "2026-01-01T08:00:01+08:00"))
	r.TimeUnixNano, r.ObservedTimeUnixNano = nanoTime, nanoObserved
	if got := decodeOne(t, r).Time; !got.Equal(ts) || got.Location() != time.UTC {
		t.Errorf("event.timestamp: %v", got)
	}

	r = base(strAttr("event.timestamp", "garbage"))
	r.TimeUnixNano, r.ObservedTimeUnixNano = nanoTime, nanoObserved
	if got := decodeOne(t, r).Time; !got.Equal(tn) {
		t.Errorf("time_unix_nano: %v", got)
	}

	r = base()
	r.ObservedTimeUnixNano = nanoObserved
	if got := decodeOne(t, r).Time; !got.Equal(to) {
		t.Errorf("observed_time_unix_nano: %v", got)
	}
}

func TestRecordsWithoutSequence(t *testing.T) {
	req := requestOf(nil,
		record(strAttr("event.name", "api_request"), intAttr("event.sequence", 1)),
		record(strAttr("event.name", "api_request")),
		record(strAttr("event.name", "api_error"), intAttr("event.sequence", -1)),
		record(strAttr("event.name", "tool_result"), strAttr("event.sequence", "abc")),
		record(strAttr("event.name", "tool_result"), strAttr("event.sequence", "4")),
		record(strAttr("event.name", "user_prompt")),
	)
	got, err := decodeRequest(req, testCommandLimit)
	if err != nil {
		t.Fatal(err)
	}
	if got.noSequence != 3 {
		t.Errorf("noSequence = %d, want 3", got.noSequence)
	}
	if len(got.events) != 2 || got.events[0].Sequence != 1 || got.events[1].Sequence != 4 {
		t.Errorf("events = %+v, want sequences 1 and 4", got.events)
	}
}

func TestContentNeverCopied(t *testing.T) {
	const marker = "MARKER-7f3a"
	content := []string{
		"user.email", "user.id", "organization.id", "session.id", "prompt", "prompt_text",
		"response", "tool_input", "error", "body", "deepflow.run", "terminal.type", "request_id",
	}
	var extra []*commonpb.KeyValue
	for _, k := range content {
		extra = append(extra, strAttr(k, marker+k))
	}
	mk := func(name string, attrs ...*commonpb.KeyValue) *logspb.LogRecord {
		all := append([]*commonpb.KeyValue{strAttr("event.name", name), intAttr("event.sequence", 1)}, attrs...)
		return record(append(all, extra...)...)
	}
	req := requestOf(
		[]*commonpb.KeyValue{strAttr("deepflow.run", marker+"res"), strAttr("service.name", marker+"svc")},
		mk("api_request", strAttr("model", "m")),
		mk("api_error", strAttr("model", "m")),
		mk("tool_result", strAttr("tool_name", "Read"), strAttr("tool_parameters", `{"file_path":"`+marker+`path"}`)),
		mk("tool_result", strAttr("tool_name", "Bash"), strAttr("tool_parameters", `{"bash_command":"`+marker+`bc","full_command":"echo ok"}`)),
	)
	got, err := decodeRequest(req, testCommandLimit)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.events) != 4 {
		t.Fatalf("%d events, want 4", len(got.events))
	}
	for _, ev := range got.events {
		if strings.Contains(flatten(ev), "MARKER") {
			t.Errorf("content reached %+v", ev)
		}
	}
}

func TestShortFieldsBounded(t *testing.T) {
	long := strings.Repeat("a", 255) + "é" + strings.Repeat("b", 300)
	want := strings.Repeat("a", 255)
	ev := decodeOne(t, record(
		strAttr("event.name", "tool_result"), intAttr("event.sequence", 1),
		strAttr("tool_name", long), strAttr("tool_use_id", long), strAttr("error_type", long), strAttr("agent_id", long),
	))
	for name, got := range map[string]string{
		"tool": ev.Tool, "tool_use_id": ev.ToolUseID, "error class": ev.ErrorClass, "executor": string(ev.Executor),
	} {
		if got != want {
			t.Errorf("%s: %d bytes, want %d cut before the split character", name, len(got), len(want))
		}
	}
	ev = decodeOne(t, record(strAttr("event.name", "api_request"), intAttr("event.sequence", 1), strAttr("model", long)))
	if ev.Model != want {
		t.Errorf("model: %d bytes, want %d", len(ev.Model), len(want))
	}
}

func TestUndecodableBody(t *testing.T) {
	good := requestOf([]*commonpb.KeyValue{strAttr("service.name", "XYZ")})
	bad := []byte(strings.Replace(string(good), "XYZ", "X\xffZ", 1))
	if _, err := decodeRequest(bad, testCommandLimit); err == nil {
		t.Error("string with invalid UTF-8 decoded")
	}
	if _, err := decodeRequest([]byte("\x0a\xff\xff\xff\xff\x0f garbage"), testCommandLimit); err == nil {
		t.Error("garbage decoded")
	}
}
