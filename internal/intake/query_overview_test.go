package intake

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

type queryOverviewCall struct {
	Method  string
	Tx      *gorm.DB
	Project ids.ProjectID
	Limit   int
	Tenant  tenant.ID
}

// queryOverviewFake implements the three overview ports with programmed
// answers and records every call. A list method returns all its items, so a
// test can give more than the limit; its total is totals[method] when set.
type queryOverviewFake struct {
	mu        sync.Mutex
	calls     []queryOverviewCall
	states    []QueryStateCount
	pending   []QueryPending
	anomalies []QueryAnomaly
	waiting   []QueryWaitingUnit
	dispatch  []QueryDispatch
	totals    map[string]int
	errs      map[string]error
}

func (f *queryOverviewFake) record(ctx context.Context, method string, tx *gorm.DB, p ids.ProjectID, limit int, n int) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	id, _ := tenant.FromContext(ctx)
	f.calls = append(f.calls, queryOverviewCall{Method: method, Tx: tx, Project: p, Limit: limit, Tenant: id})
	if total, ok := f.totals[method]; ok {
		n = total
	}
	return n, f.errs[method]
}

func (f *queryOverviewFake) StateCounts(ctx context.Context, tx *gorm.DB, p ids.ProjectID) ([]QueryStateCount, error) {
	_, err := f.record(ctx, "StateCounts", tx, p, 0, 0)
	return f.states, err
}

func (f *queryOverviewFake) OpenPendings(ctx context.Context, tx *gorm.DB, p ids.ProjectID, limit int) ([]QueryPending, int, error) {
	n, err := f.record(ctx, "OpenPendings", tx, p, limit, len(f.pending))
	return f.pending, n, err
}

func (f *queryOverviewFake) Anomalies(ctx context.Context, tx *gorm.DB, p ids.ProjectID, limit int) ([]QueryAnomaly, int, error) {
	n, err := f.record(ctx, "Anomalies", tx, p, limit, len(f.anomalies))
	return f.anomalies, n, err
}

func (f *queryOverviewFake) WaitingUnits(ctx context.Context, tx *gorm.DB, p ids.ProjectID, limit int) ([]QueryWaitingUnit, int, error) {
	n, err := f.record(ctx, "WaitingUnits", tx, p, limit, len(f.waiting))
	return f.waiting, n, err
}

func (f *queryOverviewFake) Dispatch(ctx context.Context, tx *gorm.DB, p ids.ProjectID) ([]QueryDispatch, error) {
	_, err := f.record(ctx, "Dispatch", tx, p, 0, 0)
	return f.dispatch, err
}

func (f *queryOverviewFake) takeCalls() []queryOverviewCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	calls := f.calls
	f.calls = nil
	return calls
}

var queryOverviewMethods = []string{"StateCounts", "OpenPendings", "Anomalies", "WaitingUnits", "Dispatch"}

func queryOverviewTool(t *testing.T, g toolGuard, f *queryOverviewFake) tool {
	t.Helper()
	return newTool(g, queryOverviewOperation(), AudienceAll, queryOverviewHandler(queryTestDB(t), f, f, f))
}

func TestQueryOverviewAggregates(t *testing.T) {
	project := ids.New[ids.ProjectID]()
	item, unit := ids.New[ids.ItemID](), ids.New[ids.ItemID]()
	zone := time.FixedZone("x", 2*3600)
	at := time.Date(2026, 6, 1, 12, 0, 0, 0, zone)
	f := &queryOverviewFake{
		states:    []QueryStateCount{{Kind: "unit", State: "working", Count: 3}, {Kind: "task", State: "done", Count: 1}},
		pending:   []QueryPending{{ID: "p1", Title: "Pick a database", Project: project, Item: item, RaisedAt: at}},
		anomalies: []QueryAnomaly{{Key: "a1", Summary: "Train stuck", Since: at, StopsDispatch: true, Affected: []string{"u1"}}},
		waiting:   []QueryWaitingUnit{{Unit: unit, Project: project, Waits: []string{"#121 approved"}}},
		dispatch:  []QueryDispatch{{Stopped: true, Reasons: []string{"a1"}, Since: at}, {Project: project}},
	}
	tl := queryOverviewTool(t, &fakeGuard{}, f)
	ctx := queryTestContext(t)

	rec := queryPost(ctx, tl, map[string]any{"project": string(project)})
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d body %s", rec.Code, rec.Body)
	}
	want := fmt.Sprintf(`{"project":%[1]q,
		"states":[{"kind":"unit","state":"working","count":3},{"kind":"task","state":"done","count":1}],
		"pending":{"items":[{"id":"p1","title":"Pick a database","project":%[1]q,"item":%[2]q,"raised_at":"2026-06-01T10:00:00Z"}],"total":1},
		"anomalies":{"items":[{"key":"a1","summary":"Train stuck","since":"2026-06-01T10:00:00Z","stops_dispatch":true,"affected":["u1"]}],"total":1},
		"waiting":{"items":[{"unit":%[3]q,"project":%[1]q,"waits":["#121 approved"]}],"total":1},
		"dispatch":[{"project":"","stopped":true,"reasons":["a1"],"since":"2026-06-01T10:00:00Z"},{"project":%[1]q,"stopped":false,"reasons":[]}]}`,
		project, item, unit)
	var got, wantJSON map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(want), &wantJSON); err != nil {
		t.Fatal(err)
	}
	if !queryJSONEqual(got, wantJSON) {
		t.Fatalf("body %s\nwant %s", rec.Body, want)
	}

	// noBody sends what speed's MCP sends for a call without a body argument.
	noBody := func() *httptest.ResponseRecorder {
		d := tl.Operation.Descriptor()
		r := gin.New()
		r.Handle(d.Method, d.Path, tl.Handler)
		w := httptest.NewRecorder()
		req := httptest.NewRequest(d.Method, d.Path, nil).WithContext(ctx)
		req.Header.Set("Content-Type", "application/json")
		r.ServeHTTP(w, req)
		return w
	}
	for i, p := range []ids.ProjectID{project, "", ""} {
		switch i {
		case 1:
			rec = queryPost(ctx, tl, map[string]any{})
		case 2:
			rec = noBody()
		}
		if i > 0 && (rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"project":""`)) {
			t.Fatalf("every project, call %d: status %d body %s", i, rec.Code, rec.Body)
		}
		calls := f.takeCalls()
		if len(calls) != len(queryOverviewMethods) {
			t.Fatalf("project %q: calls %+v", p, calls)
		}
		for j, c := range calls {
			if c.Method != queryOverviewMethods[j] || c.Project != p {
				t.Fatalf("project %q: call %d is %s with project %q", p, j, c.Method, c.Project)
			}
		}
	}

	status, typ, _ := queryProblem(t, queryPost(ctx, tl, map[string]any{"project": "not-a-project"}))
	if status != http.StatusUnprocessableEntity || typ != "intake.invalid-request" {
		t.Fatalf("bad project: %d %q", status, typ)
	}
	if calls := f.takeCalls(); len(calls) != 0 {
		t.Fatalf("a port was called for a bad project: %+v", calls)
	}
}

func TestQueryOverviewOneTransaction(t *testing.T) {
	f := &queryOverviewFake{}
	tl := queryOverviewTool(t, &fakeGuard{}, f)
	ctx := queryTestContext(t)

	if rec := queryPost(ctx, tl, map[string]any{"project": string(ids.New[ids.ProjectID]())}); rec.Code != http.StatusOK {
		t.Fatalf("status %d body %s", rec.Code, rec.Body)
	}
	calls := f.takeCalls()
	if len(calls) != len(queryOverviewMethods) || calls[0].Tx == nil {
		t.Fatalf("calls %+v, want every port called with a transaction", calls)
	}
	if _, ok := calls[0].Tx.Statement.ConnPool.(gorm.TxCommitter); !ok {
		t.Fatal("the ports' handle is not inside a transaction")
	}
	for _, c := range calls {
		if c.Tx != calls[0].Tx {
			t.Fatalf("%s received another handle than %s", c.Method, calls[0].Method)
		}
		if c.Tenant != queryTestTenant {
			t.Fatalf("%s: tenant %q, want %q", c.Method, c.Tenant, queryTestTenant)
		}
	}
}

func TestQueryOverviewCapsListsAndNamesFailure(t *testing.T) {
	f := &queryOverviewFake{
		pending:   make([]QueryPending, 150),
		anomalies: make([]QueryAnomaly, 150),
		waiting:   make([]QueryWaitingUnit, 100),
		totals:    map[string]int{"WaitingUnits": 400},
	}
	g := &fakeGuard{}
	tl := queryOverviewTool(t, g, f)
	ctx := queryTestContext(t)

	rec := queryPost(ctx, tl, map[string]any{})
	var out queryOverviewOut
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil || rec.Code != http.StatusOK {
		t.Fatalf("status %d body %s: %v", rec.Code, rec.Body, err)
	}
	for _, l := range []struct {
		name         string
		items, total int
		wantTotal    int
	}{
		{"pending", len(out.Pending.Items), out.Pending.Total, 150},
		{"anomalies", len(out.Anomalies.Items), out.Anomalies.Total, 150},
		{"waiting", len(out.Waiting.Items), out.Waiting.Total, 400},
	} {
		if l.items != 100 || l.total != l.wantTotal {
			t.Fatalf("%s: %d items of %d, want 100 of %d", l.name, l.items, l.total, l.wantTotal)
		}
	}
	for _, c := range f.takeCalls() {
		if wantLimit := map[string]int{"OpenPendings": 100, "Anomalies": 100, "WaitingUnits": 100}[c.Method]; c.Limit != wantLimit {
			t.Fatalf("%s received limit %d, want %d", c.Method, c.Limit, wantLimit)
		}
	}

	modules := map[string]string{"StateCounts": "ledger", "OpenPendings": "ledger", "Anomalies": "reconcile", "WaitingUnits": "reconcile", "Dispatch": "flow"}
	for _, method := range queryOverviewMethods {
		t.Run(method, func(t *testing.T) {
			cause := errors.New("no such table: secret_" + method)
			f.errs = map[string]error{method: cause}
			status, typ, detail := queryProblem(t, queryPost(ctx, tl, map[string]any{}))
			if status != http.StatusBadGateway || typ != "intake.module-failed" {
				t.Fatalf("got %d %q", status, typ)
			}
			if !strings.Contains(detail, "module "+modules[method]+" ") || strings.Contains(detail, "secret") {
				t.Fatalf("detail %q must name module %s and not the error", detail, modules[method])
			}
			fin := g.finishCalls()
			if last := fin[len(fin)-1]; !errors.Is(last.Err, cause) {
				t.Fatalf("finish error %v, want the port's original error", last.Err)
			}
		})
	}
}
