package intake

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/wangzw/deepflow/internal/base/ids"
)

const (
	queryTestCommand = "11111111-1111-4111-8111-111111111111"
	queryTestRun     = "22222222-2222-4222-8222-222222222222"
)

// queryOutputFake stands for all three output ports and records what it is
// asked.
type queryOutputFake struct {
	calls []string
	from  int64
	limit int
	last  QueryStream
	chunk QueryOutputChunk
	page  QueryLogPage
	err   error
	req   QueryLogRequest
}

func (f *queryOutputFake) ReadCommand(_ context.Context, id ids.CommandID, s QueryStream, from int64, limit int) (QueryOutputChunk, error) {
	f.calls, f.last, f.from, f.limit = append(f.calls, "command:"+string(id)), s, from, limit
	return f.chunk, f.err
}

func (f *queryOutputFake) ReadRun(_ context.Context, id ids.RunID, s QueryStream, from int64, limit int) (QueryOutputChunk, error) {
	f.calls, f.last, f.from, f.limit = append(f.calls, "run:"+string(id)), s, from, limit
	return f.chunk, f.err
}

func (f *queryOutputFake) Read(_ context.Context, req QueryLogRequest) (QueryLogPage, error) {
	f.calls, f.req = append(f.calls, "log"), req
	return f.page, f.err
}

func queryOutputTool(t *testing.T, g toolGuard, f *queryOutputFake) tool {
	t.Helper()
	return newTool(g, queryOutputOperation(), AudienceAll, queryOutputHandler(f, f, f))
}

func queryOutputDecode(t *testing.T, rec interface {
	Bytes() []byte
}, code int,
) queryOutputOut {
	t.Helper()
	if code != http.StatusOK {
		t.Fatalf("status %d: %s", code, rec.Bytes())
	}
	var out queryOutputOut
	if err := json.Unmarshal(rec.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestQueryOutputDispatchesByTarget(t *testing.T) {
	ctx := queryTestContext(t)
	f := &queryOutputFake{chunk: QueryOutputChunk{Items: []QueryOutputItem{{Offset: 5, Data: []byte("hi")}}, Next: 7}}
	tl := queryOutputTool(t, &fakeGuard{}, f)

	rec := queryPost(ctx, tl, map[string]any{"command": queryTestCommand, "stream": "stderr", "from": 5})
	out := queryOutputDecode(t, rec.Body, rec.Code)
	if out.Text != "hi" || out.From != 5 || out.Next != 7 {
		t.Fatalf("command answer = %+v", out)
	}
	if f.last != QueryStderr || f.from != 5 || f.limit != queryMaxOutput {
		t.Fatalf("command port got stream %q from %d limit %d", f.last, f.from, f.limit)
	}

	rec = queryPost(ctx, tl, map[string]any{"run": queryTestRun})
	queryOutputDecode(t, rec.Body, rec.Code)
	if f.last != QueryStdout {
		t.Fatalf("default stream = %q", f.last)
	}

	f.page = QueryLogPage{Items: []QueryLogItem{{Position: "p1", Record: []byte(`{"a":1}`)}}, Next: "p2", AtEnd: true}
	rec = queryPost(ctx, tl, map[string]any{"log": true, "position": "p0", "module": "host", "since": "2027-01-01T00:00:00Z"})
	out = queryOutputDecode(t, rec.Body, rec.Code)
	if out.Text != "{\"a\":1}\n" || out.NextPosition != "p2" || !out.Ended {
		t.Fatalf("log answer = %+v", out)
	}
	if f.req.From != "p0" || f.req.Module != "host" || f.req.Since.IsZero() || f.req.Limit != queryMaxOutput {
		t.Fatalf("log request = %+v", f.req)
	}
	want := []string{"command:" + queryTestCommand, "run:" + queryTestRun, "log"}
	if strings.Join(f.calls, ",") != strings.Join(want, ",") {
		t.Fatalf("calls = %v, want %v", f.calls, want)
	}

	before := len(f.calls)
	for name, body := range map[string]map[string]any{
		"none":            {},
		"two":             {"command": queryTestCommand, "run": queryTestRun},
		"log with stream": {"log": true, "stream": "stdout"},
		"log with from":   {"log": true, "from": 3},
		"bad stream":      {"run": queryTestRun, "stream": "stdin"},
		"position on run": {"run": queryTestRun, "position": "x"},
		"bad id":          {"command": "nope"},
		"bad time":        {"log": true, "since": "yesterday"},
	} {
		rec := queryPost(ctx, tl, body)
		if status, typ, _ := queryProblem(t, rec); status != http.StatusUnprocessableEntity || typ != "intake.invalid-request" {
			t.Errorf("%s: status %d type %q", name, status, typ)
		}
	}
	if len(f.calls) != before {
		t.Fatalf("a refused call reached a port: %v", f.calls[before:])
	}
}

func TestQueryOutputLimitsAndGaps(t *testing.T) {
	ctx := queryTestContext(t)
	// Three-byte runes: 32768 is not a multiple of 3, so the cut falls inside one.
	big := []byte(strings.Repeat("€", 20000))
	f := &queryOutputFake{chunk: QueryOutputChunk{Items: []QueryOutputItem{
		{Gap: &QueryGap{From: 0, To: 10}},
		{Offset: 10, Data: big},
	}, Next: 10 + int64(len(big))}}
	tl := queryOutputTool(t, &fakeGuard{}, f)

	rec := queryPost(ctx, tl, map[string]any{"command": queryTestCommand})
	out := queryOutputDecode(t, rec.Body, rec.Code)
	if len(out.Text) > queryMaxOutput || !utf8.ValidString(out.Text) || strings.ContainsRune(out.Text, utf8.RuneError) {
		t.Fatalf("text has %d bytes, valid %v", len(out.Text), utf8.ValidString(out.Text))
	}
	if want := int64(10 + len(out.Text)); out.Next != want || out.Ended {
		t.Fatalf("next = %d ended %v, want %d false", out.Next, out.Ended, want)
	}
	if len(out.Gaps) != 1 || out.Gaps[0] != (queryGapOut{From: 0, To: 10}) {
		t.Fatalf("gaps = %+v", out.Gaps)
	}

	f.chunk = QueryOutputChunk{Items: []QueryOutputItem{{Offset: 0, Data: []byte("a\xffb\xc3")}}, Next: 4, Ended: true}
	rec = queryPost(ctx, tl, map[string]any{"run": queryTestRun})
	out = queryOutputDecode(t, rec.Body, rec.Code)
	if out.Text != "a\uFFFDb\uFFFD" || out.Next != 4 || !out.Ended {
		t.Fatalf("invalid bytes answer = %+v", out)
	}

	// A port that stopped in the middle of a rune: the rune is left for the next read.
	f.chunk = QueryOutputChunk{Items: []QueryOutputItem{{Offset: 0, Data: []byte("ab\xe2\x82")}}, Next: 4}
	rec = queryPost(ctx, tl, map[string]any{"run": queryTestRun})
	out = queryOutputDecode(t, rec.Body, rec.Code)
	if out.Text != "ab" || out.Next != 2 || out.Ended {
		t.Fatalf("split rune answer = %+v", out)
	}

	f.page = QueryLogPage{Items: []QueryLogItem{
		{Gap: true},
		{Position: "a", Record: bytes.Repeat([]byte("x"), 20000)},
		{Position: "b", Record: bytes.Repeat([]byte("y"), 20000)},
	}, Next: "c", AtEnd: true}
	rec = queryPost(ctx, tl, map[string]any{"log": true})
	out = queryOutputDecode(t, rec.Body, rec.Code)
	if !out.LogGap || len(out.Text) != 20001 || out.NextPosition != "b" || out.Ended {
		t.Fatalf("log answer: gap %v len %d next %q ended %v", out.LogGap, len(out.Text), out.NextPosition, out.Ended)
	}
}

func TestQueryOutputMapsPortErrors(t *testing.T) {
	ctx := queryTestContext(t)
	secret := errors.New("disk at /var/secret failed")
	cases := []struct {
		name   string
		body   map[string]any
		err    error
		status int
		typ    string
		module string
	}{
		{"no target", map[string]any{"command": queryTestCommand}, ErrQueryNoSuchTarget, 404, "intake.not-found", ""},
		{"bad offset", map[string]any{"run": queryTestRun, "from": 99}, ErrQueryBadOffset, 422, "intake.invalid-request", ""},
		{"exec", map[string]any{"command": queryTestCommand}, secret, 502, "intake.module-failed", "exec"},
		{"agent", map[string]any{"run": queryTestRun}, secret, 502, "intake.module-failed", "agent"},
		{"host", map[string]any{"log": true}, secret, 502, "intake.module-failed", "host"},
		{"host bad position", map[string]any{"log": true, "position": "zz"}, ErrQueryBadOffset, 422, "intake.invalid-request", ""},
	}
	for _, c := range cases {
		g := &fakeGuard{}
		tl := queryOutputTool(t, g, &queryOutputFake{err: c.err})
		rec := queryPost(ctx, tl, c.body)
		status, typ, detail := queryProblem(t, rec)
		if status != c.status || typ != c.typ {
			t.Errorf("%s: status %d type %q, want %d %q", c.name, status, typ, c.status, c.typ)
		}
		if c.module != "" && (!strings.Contains(detail, c.module) || strings.Contains(detail, "secret")) {
			t.Errorf("%s: detail %q", c.name, detail)
		}
		if c.module != "" {
			calls := g.finishCalls()
			if len(calls) != 1 || !errors.Is(calls[0].Err, secret) {
				t.Errorf("%s: finish calls %+v", c.name, calls)
			}
		}
	}
}
