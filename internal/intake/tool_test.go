package intake

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	speedhttp "github.com/vislake/speed/pkg/http"

	"github.com/wangzw/deepflow/internal/base/ids"
)

type toolOut struct {
	OK bool `json:"ok"`
}

type stubGuard struct {
	caller   Caller
	refuse   error
	admitted []string
	finished []error
}

func (g *stubGuard) admit(_ context.Context, toolID string, _ Audience) (Caller, error) {
	g.admitted = append(g.admitted, toolID)
	if g.refuse != nil {
		return Caller{}, g.refuse
	}
	return g.caller, nil
}

func (g *stubGuard) finish(_ context.Context, _ Caller, _ string, err error) {
	g.finished = append(g.finished, err)
}

func testOperation(id, path string, aud Audience, opts ...speedhttp.OperationOption) speedhttp.Operation[struct{}, toolOut] {
	responses := speedhttp.Failures(toolFailures(aud), speedhttp.Response{Status: http.StatusOK, Description: "Done"})
	return speedhttp.NewOperation[struct{}, toolOut](id, http.MethodGet, path, "summary", "description", nil, responses, opts...)
}

func exportTo(servers ...string) speedhttp.OperationOption {
	return speedhttp.ExportTool(speedhttp.Tool{Servers: servers})
}

func serveTool(t tool) *httptest.ResponseRecorder {
	gin.SetMode(gin.TestMode)
	d := t.Operation.Descriptor()
	r := gin.New()
	r.Handle(d.Method, d.Path, t.Handler)
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequest(d.Method, d.Path, nil))
	return rec
}

func problemType(t *testing.T, rec *httptest.ResponseRecorder) string {
	t.Helper()
	var p struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &p); err != nil {
		t.Fatalf("body %q is not a problem document: %v", rec.Body.String(), err)
	}
	return p.Type
}

func TestNewToolAdmitsBeforeHandle(t *testing.T) {
	const id = "control_demo"
	op := testOperation(id, "/api/tools/intake/control/demo", AudienceAssistant, exportTo(mcpServer))

	t.Run("a refusing guard skips handle", func(t *testing.T) {
		g := &stubGuard{refuse: ErrNotAssistant}
		called := false
		tl := newTool(g, op, AudienceAssistant, func(context.Context, Caller, struct{}) (toolOut, error) {
			called = true
			return toolOut{}, nil
		})
		rec := serveTool(tl)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("status %d, want 403; body %s", rec.Code, rec.Body)
		}
		if got := problemType(t, rec); got != "intake.not-assistant" {
			t.Fatalf("problem type %q", got)
		}
		if called {
			t.Fatal("handle was called after a refusal")
		}
		if !slices.Equal(g.admitted, []string{id}) || len(g.finished) != 0 {
			t.Fatalf("admitted %v finished %v", g.admitted, g.finished)
		}
	})

	t.Run("an admitting guard passes its caller", func(t *testing.T) {
		want := Caller{Run: "r", Kind: SessionKindAssistant, Conversation: "c"}
		g := &stubGuard{caller: want}
		var got Caller
		tl := newTool(g, op, AudienceAssistant, func(_ context.Context, c Caller, _ struct{}) (toolOut, error) {
			got = c
			return toolOut{OK: true}, nil
		})
		rec := serveTool(tl)
		if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"ok":true`) {
			t.Fatalf("status %d body %s", rec.Code, rec.Body)
		}
		if got != want {
			t.Fatalf("handle got %+v, want %+v", got, want)
		}
		if len(g.finished) != 1 || g.finished[0] != nil {
			t.Fatalf("finished %v", g.finished)
		}
	})

	t.Run("finish receives the handler error", func(t *testing.T) {
		g := &stubGuard{}
		boom := fmt.Errorf("%w: text", ErrInvalidRequest)
		tl := newTool(g, op, AudienceAssistant, func(context.Context, Caller, struct{}) (toolOut, error) {
			return toolOut{}, boom
		})
		rec := serveTool(tl)
		if rec.Code != http.StatusUnprocessableEntity {
			t.Fatalf("status %d, want 422; body %s", rec.Code, rec.Body)
		}
		if len(g.finished) != 1 || !errors.Is(g.finished[0], boom) {
			t.Fatalf("finished %v, want the handler's error", g.finished)
		}
	})
}

func TestNewToolRejectsMisdeclaredOperation(t *testing.T) {
	handle := func(context.Context, Caller, struct{}) (toolOut, error) { return toolOut{}, nil }
	cases := []struct {
		name string
		op   speedhttp.Operation[struct{}, toolOut]
	}{
		{"no export", testOperation("query_a", "/api/tools/intake/query/a", AudienceAll)},
		{"another server", testOperation("query_a", "/api/tools/intake/query/a", AudienceAll, exportTo("other"))},
		{"two servers", testOperation("query_a", "/api/tools/intake/query/a", AudienceAll, exportTo(mcpServer, "other"))},
		{"dotted id", testOperation("query.a", "/api/tools/intake/query/a", AudienceAll, exportTo(mcpServer))},
		{"unknown group", testOperation("admin_a", "/api/tools/intake/admin/a", AudienceAll, exportTo(mcpServer))},
		{"upper case", testOperation("query_A", "/api/tools/intake/query/a", AudienceAll, exportTo(mcpServer))},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Fatal("newTool did not panic")
				}
			}()
			newTool(&stubGuard{}, c.op, AudienceAll, handle)
		})
	}

	ok := testOperation("query_a", "/api/tools/intake/query/a", AudienceAll, exportTo(mcpServer))
	if got := newTool(&stubGuard{}, ok, AudienceAll, handle); got.ID != "query_a" || got.Handler == nil {
		t.Fatalf("a well-declared operation built %+v", got)
	}
}

func TestToolRegistryRejectsDuplicates(t *testing.T) {
	handle := func(context.Context, Caller, struct{}) (toolOut, error) { return toolOut{}, nil }
	mk := func(id, path string) tool {
		return newTool(&stubGuard{}, testOperation(id, path, AudienceAll, exportTo(mcpServer)), AudienceAll, handle)
	}
	var r toolRegistry
	if err := r.add(mk("query_b", "/api/tools/intake/query/b"), mk("query_a", "/api/tools/intake/query/a")); err != nil {
		t.Fatal(err)
	}
	if err := r.add(mk("query_a", "/api/tools/intake/query/other")); !errors.Is(err, errDuplicateTool) {
		t.Fatalf("same id: %v", err)
	}
	if err := r.add(mk("query_c", "/api/tools/intake/query/a")); !errors.Is(err, errDuplicateTool) {
		t.Fatalf("same method and path: %v", err)
	}
	if err := r.add(mk("query_d", "/api/tools/intake/query/d"), mk("query_d", "/api/tools/intake/query/e")); !errors.Is(err, errDuplicateTool) {
		t.Fatalf("duplicate within one call: %v", err)
	}
	var got []string
	for _, tl := range r.all() {
		got = append(got, tl.ID)
	}
	if !slices.Equal(got, []string{"query_a", "query_b"}) {
		t.Fatalf("all() = %v, want the two accepted tools sorted", got)
	}
}

func TestToolKeyScopesByConversation(t *testing.T) {
	c1, c2 := ids.New[ids.ConversationID](), ids.New[ids.ConversationID]()
	k1, err := toolKey(c1, "same")
	if err != nil {
		t.Fatal(err)
	}
	k2, err := toolKey(c2, "same")
	if err != nil {
		t.Fatal(err)
	}
	if k1 == k2 {
		t.Fatalf("two conversations gave one key %q", k1)
	}
	long, err := toolKey(c1, strings.Repeat("x", 218))
	if err != nil {
		t.Fatalf("218 bytes refused: %v", err)
	}
	if len(long) > 255 {
		t.Fatalf("result is %d bytes", len(long))
	}
	for _, k := range []ids.IdempotencyKey{k1, k2, long} {
		if _, err := ids.ParseKey(string(k)); err != nil {
			t.Fatalf("result %q fails ParseKey: %v", k, err)
		}
	}
	for name, key := range map[string]string{
		"219 bytes": strings.Repeat("x", 219),
		"empty":     "",
		"blank":     "a b",
	} {
		if _, err := toolKey(c1, key); !errors.Is(err, ErrInvalidRequest) {
			t.Fatalf("%s: got %v, want ErrInvalidRequest", name, err)
		}
	}
}

func TestToolFailureMapping(t *testing.T) {
	cases := []struct {
		err    error
		status int
		typ    string
	}{
		{ErrNoCaller, 401, "intake.no-caller"},
		{ErrNotAssistant, 403, "intake.not-assistant"},
		{ErrConversationDiscarded, 409, "intake.conversation-discarded"},
		{ErrInvalidRequest, 422, "intake.invalid-request"},
	}
	for _, c := range cases {
		for _, err := range []error{c.err, fmt.Errorf("wrapped: %w", c.err)} {
			var f speedhttp.Fault
			if !errors.As(toolFailure(err), &f) || f.Status != c.status || f.Type != c.typ {
				t.Fatalf("%v mapped to %+v, want %d %s", err, toolFailure(err), c.status, c.typ)
			}
		}
	}
	other := errors.New("other")
	if !errors.Is(toolFailure(other), other) {
		t.Fatal("another error changed")
	}
	if toolFailure(nil) != nil {
		t.Fatal("nil changed")
	}

	statuses := func(aud Audience) []int {
		var s []int
		for _, r := range toolFailures(aud) {
			s = append(s, r.Status)
		}
		slices.Sort(s)
		return s
	}
	if got := statuses(AudienceAll); !slices.Equal(got, []int{401, 422}) {
		t.Fatalf("AudienceAll declares %v", got)
	}
	if got := statuses(AudienceAssistant); !slices.Equal(got, []int{401, 403, 409, 422}) {
		t.Fatalf("AudienceAssistant declares %v", got)
	}
}
