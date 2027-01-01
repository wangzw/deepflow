package intake

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
)

// guardServe serves one request in ctx to tl.
func guardServe(ctx context.Context, tl tool) *httptest.ResponseRecorder {
	gin.SetMode(gin.TestMode)
	d := tl.Operation.Descriptor()
	r := gin.New()
	r.Handle(d.Method, d.Path, tl.Handler)
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequestWithContext(ctx, d.Method, d.Path, nil))
	return rec
}

// guardRecords decodes the JSON records written to buf.
func guardRecords(t *testing.T, buf *bytes.Buffer) []map[string]any {
	t.Helper()
	var out []map[string]any
	dec := json.NewDecoder(buf)
	for dec.More() {
		var r map[string]any
		if err := dec.Decode(&r); err != nil {
			t.Fatalf("decode record: %v", err)
		}
		out = append(out, r)
	}
	return out
}

// TestGuardBehindNewTool checks that a tool built with newTool and the real
// guard refuses an unidentified call with 401 without running the handler,
// hands an admitted call's caller to the handler, and logs each call once.
func TestGuardBehindNewTool(t *testing.T) {
	const id tenant.ID = "t_acme"
	src := &fakeCallerSource{}
	g, err := newGuard(guardConfig{DB: sqlitetest.Open(t).DB(), Callers: src})
	if err != nil {
		t.Fatal(err)
	}
	var called []Caller
	tl := newTool(g, testOperation("query_demo", "/api/tools/intake/query/demo", AudienceAll, exportTo(mcpServer)), AudienceAll,
		func(_ context.Context, c Caller, _ struct{}) (toolOut, error) {
			called = append(called, c)
			return toolOut{OK: true}, nil
		})
	request := func(t *testing.T) (context.Context, *bytes.Buffer) {
		var buf bytes.Buffer
		ctx := log.WithLogger(context.Background(), slog.New(slog.NewJSONHandler(&buf, nil)))
		return tenanttest.Enter(t, ctx, id), &buf
	}

	t.Run("refused", func(t *testing.T) {
		src.caller, src.err = Caller{}, ErrNoCaller
		ctx, buf := request(t)
		rec := guardServe(ctx, tl)
		if rec.Code != http.StatusUnauthorized || problemType(t, rec) != problemNoCaller {
			t.Fatalf("status %d body %s, want 401 %s", rec.Code, rec.Body, problemNoCaller)
		}
		if len(called) != 0 {
			t.Fatalf("handler ran for a refused call: %+v", called)
		}
		if rs := guardRecords(t, buf); len(rs) != 1 || rs[0]["msg"] != guardLogMessage || rs[0]["result"] != guardResultRefused {
			t.Fatalf("records %v, want one refused tool call", rs)
		}
	})

	t.Run("admitted", func(t *testing.T) {
		want := Caller{Run: "r", Session: "s", Kind: "engineer", Project: "p", Tenant: id}
		src.caller, src.err = want, nil
		ctx, buf := request(t)
		rec := guardServe(ctx, tl)
		if rec.Code != http.StatusOK {
			t.Fatalf("status %d body %s, want 200", rec.Code, rec.Body)
		}
		if len(called) != 1 || called[0] != want {
			t.Fatalf("handler got %+v, want %+v", called, want)
		}
		if rs := guardRecords(t, buf); len(rs) != 1 || rs[0]["msg"] != guardLogMessage || rs[0]["result"] != guardResultOK {
			t.Fatalf("records %v, want one ok tool call", rs)
		}
	})
}
