package dashboard

import (
	"context"
	"errors"
	"log/slog"
	"maps"
	nethttp "net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/vislake/speed/pkg/clock/clocktest"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/http"
	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtest"
	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// At assembleNow the date in assembleZone is a day after the date in UTC.
var (
	assembleZone = time.FixedZone("UTC+8", 8*60*60)
	assembleNow  = time.Date(2027, 1, 1, 20, 0, 0, 0, time.UTC)
)

const assembleToday = Date("2027-01-02")

// assembleRig holds the doubles behind the Deps newAssembleRig returns that
// tests script or inspect.
type assembleRig struct {
	labels   *fakeLabelPorts
	conv     *fakeConversations
	pendings *fakePendings
	demands  *demandsFlowFake
	units    *unitsFlowFake
	ledger   *unitsLedgerFake
	agent    *unitsAgentFake
	train    *trainTrainFake
	usage    *usageStatsFake
}

// newAssembleRig returns Deps with a double for every port, an empty SQLite
// database, a manual clock at assembleNow and the zone assembleZone. The
// doubles hold no facts, except that stats answers with usageFacts and flow
// knows the statuses of usageStatuses.
func newAssembleRig(t *testing.T) (*assembleRig, Deps) {
	t.Helper()
	r := &assembleRig{
		labels: newFakeLabelPorts(), conv: newFakeConversations(), pendings: &fakePendings{},
		demands: &demandsFlowFake{}, units: &unitsFlowFake{}, ledger: &unitsLedgerFake{}, agent: &unitsAgentFake{},
		train: &trainTrainFake{}, usage: &usageStatsFake{fn: usageFacts},
	}
	return r, Deps{
		DB: dbtest.Open(t).DB(), Clock: clocktest.New(assembleNow), Location: assembleZone, Waiters: fakeWaiters(),
		Projects: r.labels.projects, Conversations: r.conv, Items: r.labels.items,
		PendingQuestions: r.labels.pendings, Pendings: r.pendings, Sessions: r.labels.sessions,
		Runs: r.labels.runs, Actions: r.labels.actions, TrainOwners: r.labels.train,
		DispatchStops: &fakeDispatchStops{}, Anomalies: &fakeAnomalies{},
		RecentLedger: &fakeRecentLedger{}, RecentFlow: &fakeRecentFlow{}, RecentAnomalies: &fakeRecentAnomalies{},
		DemandsFlow: r.demands, UnitsFlow: r.units, UnitsLedger: r.ledger,
		UnitsReconcile: &unitsReconcileFake{}, UnitsAgent: r.agent,
		TrainTrain: r.train, TrainFlow: &trainFlowFake{},
		UsageStats: r.usage, UsageFlow: &usageFlowFake{statuses: usageStatuses()},
	}
}

func assemble(t *testing.T, d Deps) *Assembly {
	t.Helper()
	a, err := Assemble(d)
	if err != nil {
		t.Fatalf("Assemble: %v", err)
	}
	return a
}

// serveAssembly mounts every route of a at the API root of a bare gin engine.
// Every request runs in the tenant "t_acme" with a logger writing JSON
// records to the returned buffer.
func serveAssembly(t *testing.T, a *Assembly) (*httptest.Server, *syncBuffer) {
	t.Helper()
	gin.SetMode(gin.TestMode)
	engine := gin.New()
	logs := &syncBuffer{}
	logger := slog.New(slog.NewJSONHandler(logs, nil))
	engine.Use(func(c *gin.Context) {
		ctx := log.WithLogger(c.Request.Context(), logger)
		c.Request = c.Request.WithContext(tenanttest.Enter(t, ctx, "t_acme"))
		c.Next()
	})
	for _, r := range a.Routes() {
		d := r.Operation.Descriptor()
		engine.Handle(d.Method, "/"+APIPrefix+"/"+APIVersion+d.Path, r.Handler)
	}
	srv := httptest.NewServer(engine)
	t.Cleanup(srv.Close)
	return srv, logs
}

// assembleSnapshot opens the stream of srv with the query q and returns its
// first event, which must be a snapshot. The connection closes when the test
// ends.
func assembleSnapshot(t *testing.T, srv *httptest.Server, logs *syncBuffer, q url.Values) SnapshotEvent {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	req, err := nethttp.NewRequestWithContext(ctx, nethttp.MethodGet, srv.URL+"/api/v1"+PathStream+"?"+q.Encode(), nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = resp.Body.Close() })
	if resp.StatusCode != nethttp.StatusOK {
		t.Fatalf("status %d, want 200", resp.StatusCode)
	}
	select {
	case ev, ok := <-sseEvents(resp.Body).events:
		if !ok {
			t.Fatalf("the stream ended before a snapshot; the log holds:\n%s", logs.String())
		}
		return decodeEvent[SnapshotEvent](t, ev, "snapshot")
	case <-time.After(testGuard):
		t.Fatal("no snapshot arrived")
	}
	return SnapshotEvent{}
}

// TestAssembleRefusesMissingParts checks that the zero Deps is refused with
// one error naming every member but Location, that Deps lacking one member is
// refused naming that member only, and that a DB that is a transaction is
// refused.
func TestAssembleRefusesMissingParts(t *testing.T) {
	var required []string
	typ := reflect.TypeFor[Deps]()
	for i := range typ.NumField() {
		if name := typ.Field(i).Name; name != "Location" {
			required = append(required, name)
		}
	}
	a, err := Assemble(Deps{})
	if a != nil || err == nil {
		t.Fatalf("Assemble(Deps{}) = %v, %v; want an error", a, err)
	}
	lines := map[string]bool{}
	for line := range strings.Lines(err.Error()) {
		lines[strings.TrimSuffix(line, "\n")] = true
	}
	for _, name := range required {
		if !lines["dashboard: "+name+" is required"] {
			t.Errorf("the error of the zero Deps does not name %s:\n%v", name, err)
		}
	}
	if len(lines) != len(required) {
		t.Errorf("the error of the zero Deps has %d lines, want %d:\n%v", len(lines), len(required), err)
	}

	_, full := newAssembleRig(t)
	for _, name := range required {
		d := full
		reflect.ValueOf(&d).Elem().FieldByName(name).SetZero()
		if a, err = Assemble(d); a != nil || err == nil || err.Error() != "dashboard: "+name+" is required" {
			t.Errorf("without %s: %v, %v; want an error naming it alone", name, a, err)
		}
	}

	inTx := full
	if terr := db.Transact(inTenant(t), full.DB, func(_ context.Context, tx *gorm.DB) error {
		inTx.DB = tx
		a, err = Assemble(inTx)
		return nil
	}); terr != nil {
		t.Fatalf("Transact: %v", terr)
	}
	if a != nil || !errors.Is(err, dbtx.ErrInTransaction) {
		t.Errorf("Assemble with a transaction as DB = %v, %v; want dbtx.ErrInTransaction", a, err)
	}
}

// TestAssembleServesEveryBlock checks that the stream route of an assembly
// over doubles sends a snapshot holding the ten blocks, each decoding as its
// type, with the version of the embedded page and the dates of
// Deps.Location.
func TestAssembleServesEveryBlock(t *testing.T) {
	r, d := newAssembleRig(t)
	srv, logs := serveAssembly(t, assemble(t, d))
	snap := assembleSnapshot(t, srv, logs, url.Values{})

	if snap.PageVersion != PageVersion() {
		t.Errorf("page version %q, want PageVersion() %q", snap.PageVersion, PageVersion())
	}
	want := BlockNames()
	slices.Sort(want)
	if got := slices.Sorted(maps.Keys(snap.Blocks)); !slices.Equal(got, want) {
		t.Errorf("the snapshot has the blocks %v, want %v", got, want)
	}
	for n, raw := range snap.Blocks {
		if v, ok := NewBlockValue(n); ok {
			if err := strictDecode(raw, v); err != nil {
				t.Errorf("block %s %s: %v", n, raw, err)
			}
		}
	}
	if snap.Today != assembleToday {
		t.Errorf("today %q, want %q, the date in Deps.Location", snap.Today, assembleToday)
	}
	calls := r.usage.calls()
	if len(calls) == 0 || calls[len(calls)-1].Args[2][0] != string(assembleToday) {
		t.Errorf("the usage queries %v do not end on %s, the date in Deps.Location", calls, assembleToday)
	}
}

// TestAssembleSharesLookups checks that the labeler, the work readers and the
// conversation feed of an assembly ask the one SessionLabels and the one
// ItemLookup of Deps.
func TestAssembleSharesLookups(t *testing.T) {
	r, d := newAssembleRig(t)
	t0 := assembleNow.Add(-time.Hour)
	r.labels.runs.sessions = map[ids.RunID]ids.SessionID{"r-pending": "s-pending"}
	r.pendings.facts = []PendingFact{
		{ID: "pd1", Question: "Go on?", Raiser: "r-pending", Project: routeProject, Item: "i-pending", RaisedAt: t0},
	}
	r.demands.demands = []DemandFact{{
		Label: DemandLabel{Kind: DemandRequirement, ID: "rq1", Project: routeProject}, State: DemandOpen,
		Tasks: []DemandTaskFact{{ID: "i-demands"}},
	}}
	r.units.states = []UnitState{{ID: "i-units", Project: routeProject, Status: StatusImplementing, Since: t0}}
	r.ledger.records = []UnitRecord{{ID: "i-units", Task: "i-units-task"}}
	r.agent.activity = []UnitActivity{
		{Unit: "i-units", Questions: []UnitQuestionFact{{AskedAt: t0, By: &WorkSessionRef{ID: "s-units"}}}},
	}
	r.train.views = []TrainProjectFact{{
		Project: routeProject, Branches: []TrainBranchFact{{Target: "main", LastLanded: &TrainLandingFact{Unit: "i-train", At: t0}}},
	}}
	conv := mustCreate(t, inTenant(t), r.conv, "assemble", routeProject)
	r.conv.addEntry(conv, Entry{
		Kind: EntryTell, Text: "go on", Settled: true, Tell: &Tell{Key: "k", Session: "s-conv", Outcome: TellDelivered},
	})

	srv, logs := serveAssembly(t, assemble(t, d))
	assembleSnapshot(t, srv, logs, url.Values{"project": {string(routeProject)}, "conversation": {string(conv)}})

	asked := func(calls []fakeLabelCall) map[string]bool {
		out := map[string]bool{}
		for _, c := range calls {
			for _, id := range c.Args[0] {
				out[id] = true
			}
		}
		return out
	}
	sessions := asked(r.labels.sessions.calls())
	for id, who := range map[string]string{"s-pending": "labeler", "s-units": "units reader", "s-conv": "conversation feed"} {
		if !sessions[id] {
			t.Errorf("the SessionLabels of Deps was not asked for %s of the %s; it was asked for %v", id, who, sessions)
		}
	}
	items := asked(r.labels.items.calls())
	for id, who := range map[string]string{
		"i-pending": "labeler", "i-demands": "demands reader", "i-units": "units reader", "i-train": "train reader",
		"10": "usage reader",
	} {
		if !items[id] {
			t.Errorf("the ItemLookup of Deps was not asked for %s of the %s; it was asked for %v", id, who, items)
		}
	}
}

// TestAssembleRoutes checks that Routes holds exactly the stream and the four
// conversation operations, sorted by ID, each public, with a handler and not a
// tool.
func TestAssembleRoutes(t *testing.T) {
	_, d := newAssembleRig(t)
	var got []string
	for _, r := range assemble(t, d).Routes() {
		desc := r.Operation.Descriptor()
		got = append(got, desc.ID)
		if desc.Access != http.AccessPublic || desc.Tool != nil || r.Handler == nil {
			t.Errorf("route %s: access %v, tool %v, handler %t; want public, no tool and a handler",
				desc.ID, desc.Access, desc.Tool, r.Handler != nil)
		}
	}
	want := []string{OpConversationCreate, OpConversationDiscard, OpConversationEarlier, OpConversationSay, OpDashboardStream}
	if !slices.Equal(got, want) {
		t.Errorf("routes %v, want %v", got, want)
	}
}
