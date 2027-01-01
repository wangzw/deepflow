package intake

import (
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/querykind"
)

func queryListTool(t *testing.T, g toolGuard, kinds ...querykind.Kind) tool {
	t.Helper()
	reg, err := newQueryKindRegistry(kinds...)
	if err != nil {
		t.Fatal(err)
	}
	return newTool(g, queryListOperation(), AudienceAll, queryListHandler(queryTestDB(t), reg))
}

func TestQueryListChecksKindAndFilter(t *testing.T) {
	fake := &queryFakeKind{desc: queryFakeDescriptor("ledger", "items")}
	when := time.Date(2026, 5, 1, 9, 0, 0, 0, time.FixedZone("x", 3600))
	fake.page = querykind.Page{
		Items: []querykind.Summary{{ID: "i1", Title: "First", Status: "open", Time: when}},
		Total: 7,
		Next:  "c2",
	}
	g := &fakeGuard{}
	tl := queryListTool(t, g, fake)
	ctx := queryTestContext(t)

	for _, tc := range []struct {
		name   string
		body   map[string]any
		status int
		typ    string
		detail string
	}{
		{"unknown kind", map[string]any{"kind": "ledger.nothing"}, http.StatusNotFound, "intake.unknown-kind", "query_kinds"},
		{"unknown filter key", map[string]any{"kind": "ledger.items", "filter": map[string]any{"colour": "red"}}, http.StatusUnprocessableEntity, "intake.invalid-filter", "colour"},
		{"wrong filter type", map[string]any{"kind": "ledger.items", "filter": map[string]any{"n": "seven"}}, http.StatusUnprocessableEntity, "intake.invalid-filter", "n"},
		{"value outside the list", map[string]any{"kind": "ledger.items", "filter": map[string]any{"state": "lost"}}, http.StatusUnprocessableEntity, "intake.invalid-filter", "state"},
		{"no kind", map[string]any{}, http.StatusUnprocessableEntity, "intake.invalid-request", "kind"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			status, typ, detail := queryProblem(t, queryPost(ctx, tl, tc.body))
			if status != tc.status || typ != tc.typ || !strings.Contains(detail, tc.detail) {
				t.Fatalf("got %d %q %q, want %d %q mentioning %q", status, typ, detail, tc.status, tc.typ, tc.detail)
			}
		})
	}
	if calls := fake.listCalls(); len(calls) != 0 {
		t.Fatalf("the kind was called %d times for refused requests", len(calls))
	}

	rec := queryPost(ctx, tl, map[string]any{"kind": "ledger.items", "filter": map[string]any{"state": "open", "n": 3}, "cursor": "c1"})
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d body %s", rec.Code, rec.Body)
	}
	var got map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	want := `{"items":[{"id":"i1","title":"First","status":"open","time":"2026-05-01T08:00:00Z"}],"total":7,"next":"c2"}`
	var wantJSON map[string]any
	if err := json.Unmarshal([]byte(want), &wantJSON); err != nil {
		t.Fatal(err)
	}
	if !queryJSONEqual(got, wantJSON) {
		t.Fatalf("body %s\nwant %s", rec.Body, want)
	}
	calls := fake.listCalls()
	if len(calls) != 1 || calls[0].Req.Cursor != "c1" || calls[0].Req.Filter["state"] != "open" {
		t.Fatalf("calls %+v", calls)
	}
}

func queryJSONEqual(a, b any) bool {
	x, _ := json.Marshal(a)
	y, _ := json.Marshal(b)
	return string(x) == string(y)
}

func TestQueryListReadsInOneReadOnlyTransaction(t *testing.T) {
	normal := &queryFakeKind{desc: queryFakeDescriptor("ledger", "items")}
	own := &queryFakeKind{desc: queryFakeDescriptor("telemetry", "commands")}
	own.desc.OwnTransaction = true
	tl := queryListTool(t, &fakeGuard{}, normal, own)
	ctx := queryTestContext(t)

	for _, name := range []string{"ledger.items", "telemetry.commands"} {
		if rec := queryPost(ctx, tl, map[string]any{"kind": name}); rec.Code != http.StatusOK {
			t.Fatalf("%s: status %d body %s", name, rec.Code, rec.Body)
		}
	}
	nc := normal.listCalls()
	if len(nc) != 1 || nc[0].Tx == nil {
		t.Fatalf("normal kind calls %+v, want one with a transaction", nc)
	}
	if nc[0].Tenant != queryTestTenant {
		t.Fatalf("tenant %q, want %q", nc[0].Tenant, queryTestTenant)
	}
	if _, ok := nc[0].Tx.Statement.ConnPool.(gorm.TxCommitter); !ok {
		t.Fatal("the kind's handle is not inside a transaction")
	}
	oc := own.listCalls()
	if len(oc) != 1 || oc[0].Tx != nil {
		t.Fatalf("own-transaction kind calls %+v, want one with a nil transaction", oc)
	}
	if oc[0].Tenant != queryTestTenant {
		t.Fatalf("tenant %q, want %q", oc[0].Tenant, queryTestTenant)
	}
}

func TestQueryListLimits(t *testing.T) {
	fake := &queryFakeKind{desc: queryFakeDescriptor("ledger", "items")}
	tl := queryListTool(t, &fakeGuard{}, fake)
	ctx := queryTestContext(t)

	for _, tc := range []struct{ in, want int }{{0, 50}, {1, 1}, {100, 100}, {150, 100}} {
		if rec := queryPost(ctx, tl, map[string]any{"kind": "ledger.items", "limit": tc.in}); rec.Code != http.StatusOK {
			t.Fatalf("limit %d: status %d body %s", tc.in, rec.Code, rec.Body)
		}
		calls := fake.listCalls()
		if got := calls[len(calls)-1].Req.Limit; got != tc.want {
			t.Fatalf("limit %d reached the kind as %d, want %d", tc.in, got, tc.want)
		}
	}
	before := len(fake.listCalls())
	status, typ, _ := queryProblem(t, queryPost(ctx, tl, map[string]any{"kind": "ledger.items", "limit": -1}))
	if status != http.StatusUnprocessableEntity || typ != "intake.invalid-request" {
		t.Fatalf("limit -1: %d %q", status, typ)
	}
	if len(fake.listCalls()) != before {
		t.Fatal("the kind was called for a negative limit")
	}

	long := strings.Repeat("é", 300)
	fake.page = querykind.Page{Items: []querykind.Summary{
		{ID: "a", Title: long},
		{ID: "b", Title: strings.Repeat("x", 200)},
		{ID: "c", Title: "short"},
	}}
	rec := queryPost(ctx, tl, map[string]any{"kind": "ledger.items"})
	var out queryListOut
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("body %s: %v", rec.Body, err)
	}
	if got := []rune(out.Items[0].Title); len(got) != 200 || got[199] != '…' || string(got[:199]) != strings.Repeat("é", 199) {
		t.Fatalf("long title is %d characters: %q", len(got), out.Items[0].Title)
	}
	if out.Items[1].Title != strings.Repeat("x", 200) || out.Items[2].Title != "short" {
		t.Fatalf("titles within the limit changed: %q, %q", out.Items[1].Title, out.Items[2].Title)
	}
}

func TestQueryModuleFailureNamesModule(t *testing.T) {
	fake := &queryFakeKind{desc: queryFakeDescriptor("ledger", "items")}
	cause := errors.New("no such table: ledger_secret_items")
	fake.err = cause
	g := &fakeGuard{}
	tl := queryListTool(t, g, fake)
	ctx := queryTestContext(t)

	status, typ, detail := queryProblem(t, queryPost(ctx, tl, map[string]any{"kind": "ledger.items"}))
	if status != http.StatusBadGateway || typ != "intake.module-failed" {
		t.Fatalf("got %d %q", status, typ)
	}
	if !strings.Contains(detail, "ledger") || strings.Contains(detail, "secret") {
		t.Fatalf("detail %q must name the module and not the error", detail)
	}
	fin := g.finishCalls()
	if len(fin) != 1 || !errors.Is(fin[0].Err, cause) {
		t.Fatalf("finish calls %+v, want the original error", fin)
	}

	fake.err = errors.Join(errors.New("bad cursor"), querykind.ErrInvalidFilter)
	status, typ, _ = queryProblem(t, queryPost(ctx, tl, map[string]any{"kind": "ledger.items"}))
	if status != http.StatusUnprocessableEntity || typ != "intake.invalid-filter" {
		t.Fatalf("a kind's ErrInvalidFilter gave %d %q", status, typ)
	}
}

func TestQueryFakeKindRecordsGet(t *testing.T) {
	fake := &queryFakeKind{desc: queryFakeDescriptor("ledger", "items"), record: querykind.Record{"id": "i1"}}
	rec, err := fake.Get(queryTestContext(t), nil, "i1")
	if err != nil || rec["id"] != "i1" {
		t.Fatalf("got %v, %v", rec, err)
	}
	calls := fake.getCalls()
	if len(calls) != 1 || calls[0].ID != "i1" || calls[0].Tenant != queryTestTenant || calls[0].Tx != nil {
		t.Fatalf("calls %+v", calls)
	}
}
