package intake_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/vislake/speed/pkg/core"
	speedhttp "github.com/vislake/speed/pkg/http"
	"github.com/vislake/speed/pkg/http/openapigen"
	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/mcp/manifest"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/intake"
)

// tellToolEnv is the tell tool over a migrated database in tenant A, with
// doubles for the guard, the dispatcher, flow and intake's sequence; requests
// log as JSON into logs.
type tellToolEnv struct {
	h     *gorm.DB
	ctx   context.Context
	logs  bytes.Buffer
	guard intake.TellGuard
	disp  intake.TellDispatcher
	flow  intake.TellFlowDouble
	bumps tellBumps
	tool  intake.TellTool
}

func newTellToolEnv(t *testing.T) *tellToolEnv {
	t.Helper()
	e := &tellToolEnv{h: openIntakeDB(t)}
	e.ctx = tenanttest.Enter(t, log.WithLogger(context.Background(), slog.New(slog.NewJSONHandler(&e.logs, nil))), tenantA)
	tools := intake.TellTools(&e.guard, intake.TellDeps{
		DB: e.h, Dispatcher: &e.disp, Flow: &e.flow, Seq: &e.bumps,
		Now: func() time.Time { return born.Add(time.Hour) },
	})
	if len(tools) != 1 {
		t.Fatalf("tellTools built %d tools, want 1", len(tools))
	}
	e.tool = tools[0]
	return e
}

// admit makes the guard admit the assistant session sess of conv.
func (e *tellToolEnv) admit(conv ids.ConversationID, sess ids.SessionID) {
	e.guard.Admit(intake.Caller{
		Run: ids.New[ids.RunID](), Session: sess, Kind: intake.SessionKindAssistant, Conversation: conv, Tenant: tenantA,
	})
}

// post sends a tell with key, session and text to the tool.
func (e *tellToolEnv) post(key, session, text string) *httptest.ResponseRecorder {
	gin.SetMode(gin.TestMode)
	raw, err := json.Marshal(map[string]string{"key": key, "session": session, "text": text})
	if err != nil {
		panic(err)
	}
	d := e.tool.Operation.Descriptor()
	r := gin.New()
	r.Handle(d.Method, d.Path, e.tool.Handler)
	rec := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(e.ctx, d.Method, d.Path, bytes.NewReader(raw))
	req.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(rec, req)
	return rec
}

// tellToolOut is the answer of session_tell.
type tellToolOut struct {
	ID      string `json:"id"`
	Outcome string `json:"outcome"`
	Reason  string `json:"reason"`
}

// tellToolAnswer decodes a 200 answer.
func tellToolAnswer(t *testing.T, rec *httptest.ResponseRecorder) tellToolOut {
	t.Helper()
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body %s; want 200", rec.Code, rec.Body)
	}
	var out tellToolOut
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("answer %s: %v", rec.Body, err)
	}
	return out
}

// tellToolProblem returns the status and problem type of a failed call.
func tellToolProblem(t *testing.T, rec *httptest.ResponseRecorder) (int, string) {
	t.Helper()
	var p struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &p); err != nil {
		t.Fatalf("body %q is not a problem document: %v", rec.Body, err)
	}
	return rec.Code, p.Type
}

// TestTellIdempotentPerConversation checks that through the built handler a
// key returns its first result in its conversation on both paths, whatever
// the repeat names, that the same key in another conversation is another
// tell, and that the answer's id is "<conversation>:<key>".
func TestTellIdempotentPerConversation(t *testing.T) {
	e := newTellToolEnv(t)
	sessA, sessB := ids.New[ids.SessionID](), ids.New[ids.SessionID]()
	convA, convB := tellConv(t, e.ctx, e.h, sessA, nil), tellConv(t, e.ctx, e.h, sessB, nil)
	assistant, other := ids.New[ids.SessionID](), ids.New[ids.SessionID]()
	targetConv := tellConv(t, e.ctx, e.h, assistant, nil)
	e.disp.AnswerDeliver()
	e.flow.Script(ids.IdempotencyKey(string(convA)+":k-2"), intake.TellFlowResult{Outcome: intake.TellHandedToEngine, Reason: "queued"})

	e.admit(convA, sessA)
	first := map[string]tellToolOut{
		"k-1": {ID: string(convA) + ":k-1", Outcome: string(intake.TellDelivered)},
		"k-2": {ID: string(convA) + ":k-2", Outcome: string(intake.TellHandedToEngine), Reason: "queued"},
	}
	if got := tellToolAnswer(t, e.post("k-1", string(assistant), "please rebase")); got != first["k-1"] {
		t.Errorf("tell to the assistant session = %+v, want %+v", got, first["k-1"])
	}
	if got := tellToolAnswer(t, e.post("k-2", string(other), "status?")); got != first["k-2"] {
		t.Errorf("tell to the flow session = %+v, want %+v", got, first["k-2"])
	}
	repeats := []struct{ key, session string }{
		{"k-1", string(assistant)}, {"k-2", string(other)}, {"k-1", string(other)}, {"k-2", string(assistant)},
	}
	for _, r := range repeats {
		if got := tellToolAnswer(t, e.post(r.key, r.session, "said again")); got != first[r.key] {
			t.Errorf("repeat of %s to %s = %+v, want the first %+v", r.key, r.session, got, first[r.key])
		}
	}
	if len(e.disp.Accepts()) != 1 || len(e.disp.Wakes()) != 1 || len(e.flow.TellCalls()) != 1 || e.bumps.n != 2 {
		t.Errorf("after repeats: %d accepts, %d wakes, %d flow calls, %d bumps; want 1, 1, 1, 2",
			len(e.disp.Accepts()), len(e.disp.Wakes()), len(e.flow.TellCalls()), e.bumps.n)
	}
	if rows := tellRows(t, e.ctx, e.h, convA); len(rows) != 2 || rows[0].Text != "please rebase" || rows[1].Text != "status?" {
		t.Errorf("tells of the first conversation = %+v, want the two first tells", rows)
	}

	e.admit(convB, sessB)
	if got, want := tellToolAnswer(t, e.post("k-1", string(assistant), "please rebase")), string(convB)+":k-1"; got.ID != want ||
		got.Outcome != string(intake.TellDelivered) {
		t.Errorf("same key from the second conversation = %+v, want a delivered tell %s", got, want)
	}
	if got, want := tellToolAnswer(t, e.post("k-2", string(other), "status?")), string(convB)+":k-2"; got.ID != want ||
		got.Outcome != string(intake.TellDelivered) {
		t.Errorf("same flow key from the second conversation = %+v, want a delivered tell %s", got, want)
	}
	if rows := tellRows(t, e.ctx, e.h, convB); len(rows) != 2 {
		t.Errorf("tells of the second conversation = %+v, want 2", rows)
	}
	var forwarded []string
	for _, w := range tellRows(t, e.ctx, e.h, targetConv) {
		forwarded = append(forwarded, w.Key)
	}
	if want := []string{string(convA) + ":k-1", string(convB) + ":k-1"}; !slices.Equal(forwarded, want) {
		t.Errorf("forwarded keys = %v, want %v", forwarded, want)
	}
	var flowKeys []ids.IdempotencyKey
	for _, c := range e.flow.TellCalls() {
		flowKeys = append(flowKeys, c.Key)
	}
	if want := []ids.IdempotencyKey{ids.IdempotencyKey(string(convA) + ":k-2"), ids.IdempotencyKey(string(convB) + ":k-2")}; !slices.Equal(flowKeys, want) {
		t.Errorf("keys flow received = %v, want %v", flowKeys, want)
	}
}

// TestTellRejectsInvalidTargets checks that a refusing guard and an invalid
// request write nothing and reach neither path, that an unknown session is a
// 422, and that a flow failure is a 502 intake.flow-failed that keeps flow's
// error out of the answer and registers nothing until a retry succeeds.
func TestTellRejectsInvalidTargets(t *testing.T) {
	e := newTellToolEnv(t)
	sess := ids.New[ids.SessionID]()
	conv := tellConv(t, e.ctx, e.h, sess, nil)
	assistant := ids.New[ids.SessionID]()
	tellConv(t, e.ctx, e.h, assistant, nil)
	nothingWritten := func(when string, flowCalls int) {
		t.Helper()
		if n := countRows(t, e.ctx, e.h, &intake.EntryRow{}); n != 0 || len(e.disp.Accepts()) != 0 ||
			len(e.flow.TellCalls()) != flowCalls || e.bumps.n != 0 {
			t.Errorf("after %s: %d entries, %d accepts, %d flow calls, %d bumps; want 0, 0, %d, 0",
				when, n, len(e.disp.Accepts()), len(e.flow.TellCalls()), e.bumps.n, flowCalls)
		}
	}

	refusals := []struct {
		err    error
		status int
		typ    string
	}{
		{intake.ErrNoCaller, http.StatusUnauthorized, "intake.no-caller"},
		{intake.ErrNotAssistant, http.StatusForbidden, "intake.not-assistant"},
		{intake.ErrConversationDiscarded, http.StatusConflict, "intake.conversation-discarded"},
	}
	for _, r := range refusals {
		e.guard.Refuse(r.err)
		if status, typ := tellToolProblem(t, e.post("k-1", string(assistant), "hello")); status != r.status || typ != r.typ {
			t.Errorf("guard refusing with %v: %d %s, want %d %s", r.err, status, typ, r.status, r.typ)
		}
	}
	nothingWritten("the guard's refusals", 0)

	e.admit(conv, sess)
	invalid := []struct{ name, key, session, text string }{
		{"blank text", "k-1", string(assistant), " \n\t"},
		{"malformed session", "k-1", "not-a-session", "hello"},
		{"key over 218 bytes", strings.Repeat("k", 219), string(assistant), "hello"},
		{"own session", "k-1", string(sess), "hello"},
	}
	for _, c := range invalid {
		if status, typ := tellToolProblem(t, e.post(c.key, c.session, c.text)); status != http.StatusUnprocessableEntity || typ != "intake.invalid-request" {
			t.Errorf("%s: %d %s, want 422 intake.invalid-request", c.name, status, typ)
		}
	}
	nothingWritten("invalid requests", 0)

	unknown := ids.New[ids.SessionID]()
	e.flow.MarkUnknown(unknown)
	if status, typ := tellToolProblem(t, e.post("k-1", string(unknown), "hello")); status != http.StatusUnprocessableEntity || typ != "intake.invalid-request" {
		t.Errorf("unknown session: %d %s, want 422 intake.invalid-request", status, typ)
	}
	nothingWritten("an unknown session", 1)

	down := ids.New[ids.SessionID]()
	cause := errors.New("flow adapter: connection refused")
	e.flow.Fail(cause)
	rec := e.post("k-2", string(down), "hello")
	if status, typ := tellToolProblem(t, rec); status != http.StatusBadGateway || typ != "intake.flow-failed" {
		t.Errorf("flow failure: %d %s, want 502 intake.flow-failed", status, typ)
	}
	if strings.Contains(rec.Body.String(), cause.Error()) {
		t.Errorf("the 502 answer %s carries flow's error", rec.Body)
	}
	if f := e.guard.Finishes(); len(f) == 0 || !errors.Is(f[len(f)-1].Err, cause) {
		t.Errorf("finished calls = %+v, want the last to carry flow's error", f)
	}
	var logged []string
	for dec := json.NewDecoder(&e.logs); dec.More(); {
		var r struct {
			Status int    `json:"status"`
			Error  string `json:"error"`
		}
		if err := dec.Decode(&r); err != nil {
			t.Fatalf("decode log record: %v", err)
		}
		if r.Status == http.StatusBadGateway {
			logged = append(logged, r.Error)
		}
	}
	if len(logged) != 1 || !strings.Contains(logged[0], cause.Error()) {
		t.Errorf("502 log records = %q, want one carrying flow's error", logged)
	}
	nothingWritten("a flow failure", 2)

	e.flow.Fail(nil)
	got := tellToolAnswer(t, e.post("k-2", string(down), "hello"))
	if got.ID != string(conv)+":k-2" || got.Outcome != string(intake.TellDelivered) {
		t.Errorf("retry after the flow failure = %+v, want a delivered tell %s:k-2", got, conv)
	}
	if rows := tellRows(t, e.ctx, e.h, conv); len(rows) != 1 || e.bumps.n != 1 {
		t.Errorf("after the retry: tells %+v, %d bumps; want one tell and one bump", rows, e.bumps.n)
	}
}

// TestTellToolExported checks that session_tell is exported to the deepflow
// server alone as one idempotent tool with a description and three required
// body fields, open to assistant sessions only.
func TestTellToolExported(t *testing.T) {
	tools := intake.TellTools(&intake.TellGuard{}, intake.TellDeps{})
	if len(tools) != 1 {
		t.Fatalf("tellTools built %d tools, want 1", len(tools))
	}
	tl := tools[0]
	d := tl.Operation.Descriptor()
	if tl.ID != "session_tell" || tl.Audience != intake.AudienceAssistant || d.Method != http.MethodPost || d.Path != "/api/tools/intake/session/tell" {
		t.Errorf("tool = %s for audience %v at %s %s, want session_tell for assistants at POST /api/tools/intake/session/tell",
			tl.ID, tl.Audience, d.Method, d.Path)
	}

	if !slices.ContainsFunc(d.Responses, func(r speedhttp.Response) bool {
		return r.Status == http.StatusBadGateway && r.ProblemType == "intake.flow-failed"
	}) {
		t.Errorf("responses = %+v, want a 502 intake.flow-failed", d.Responses)
	}

	doc, err := openapigen.Generate("intake tools", "1.0.0", speedhttp.Operations{tl.Operation})
	if err != nil {
		t.Fatal(err)
	}
	servers, err := manifest.Build(
		[]core.Resource[speedhttp.Spec]{{
			Module: intake.ModuleName,
			Value:  speedhttp.Spec{Endpoint: "tools", Document: doc},
		}},
		manifest.Options{DeclaredEndpoints: []string{"tools"}, Servers: []string{"deepflow"}},
	)
	if err != nil {
		t.Fatal(err)
	}
	if len(servers) != 1 || servers[0].Name != "deepflow" || len(servers[0].Tools) != 1 {
		t.Fatalf("servers = %+v, want deepflow with one tool", servers)
	}
	def := servers[0].Tools[0].Definition
	if def.Name != "session_tell" || def.Description == "" {
		t.Errorf("tool %q has description %q, want session_tell with one", def.Name, def.Description)
	}
	if a := def.Annotations; a == nil || !a.IdempotentHint || a.ReadOnlyHint {
		t.Errorf("annotations = %+v, want idempotent and not read-only", a)
	}

	raw, err := json.Marshal(def.InputSchema)
	if err != nil {
		t.Fatal(err)
	}
	var schema struct {
		Required   []string `json:"required"`
		Properties struct {
			Body struct {
				Required   []string                   `json:"required"`
				Properties map[string]json.RawMessage `json:"properties"`
			} `json:"body"`
		} `json:"properties"`
	}
	if err := json.Unmarshal(raw, &schema); err != nil {
		t.Fatal(err)
	}
	body := schema.Properties.Body
	fields := slices.Sorted(maps.Keys(body.Properties))
	want := []string{"key", "session", "text"}
	if !slices.Contains(schema.Required, "body") || !slices.Equal(slices.Sorted(slices.Values(body.Required)), want) || !slices.Equal(fields, want) {
		t.Errorf("input schema %s: want a required body with exactly the required fields %v", raw, want)
	}
}
