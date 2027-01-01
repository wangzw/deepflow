package reads_test

import (
	"context"
	"errors"
	"maps"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/derive"
	"github.com/wangzw/deepflow/internal/ledger/internal/reads"
	. "github.com/wangzw/deepflow/internal/ledger/internal/reads/readstest"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// planRecorder is a Mem that records every Load scope and every Lookup call
// of the plan queries.
type planRecorder struct {
	*Mem
	scopes    []model.Scope
	decisions []model.DecisionQuery
	children  [][]ids.ItemID
	lookups   int
}

func (m *planRecorder) Load(ctx context.Context, tx *gorm.DB, s model.Scope) (*model.Book, error) {
	m.scopes = append(m.scopes, s)
	return m.Mem.Load(ctx, tx, s)
}

func (m *planRecorder) Items(ctx context.Context, tx *gorm.DB, q model.ItemQuery) ([]ids.ItemID, error) {
	m.lookups++
	return m.Mem.Items(ctx, tx, q)
}

func (m *planRecorder) Decisions(ctx context.Context, tx *gorm.DB, q model.DecisionQuery) ([]ids.DecisionID, error) {
	m.lookups++
	m.decisions = append(m.decisions, q)
	return m.Mem.Decisions(ctx, tx, q)
}

func (m *planRecorder) Children(ctx context.Context, tx *gorm.DB, p []ids.ItemID) (map[ids.ItemID][]ids.ItemID, error) {
	m.lookups++
	m.children = append(m.children, p)
	return m.Mem.Children(ctx, tx, p)
}

// newPlanReader returns a Reader over book, on a database without tables.
func newPlanReader(t *testing.T, book *model.Book) (*reads.Reader, *planRecorder) {
	t.Helper()
	rec := &planRecorder{Mem: NewMem(book)}
	r, err := reads.New(reads.Config{DB: sqlitetest.Open(t).DB(), Store: rec, Lookup: rec})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return r, rec
}

// TestPlansUnitAndTask checks a unit's versions and submissions, a task's
// versions alone, and the order and repetition of the results.
func TestPlansUnitAndTask(t *testing.T) {
	book := Fixture()
	r, rec := newPlanReader(t, book)
	items := []ids.ItemID{UnitReturned, TaskA, UnitLanded, UnitReturned}
	got, err := r.Plans(tenantContext(t), nil, items)
	if err != nil {
		t.Fatalf("Plans: %v", err)
	}
	for i, id := range items {
		want, err := derive.Plans(book, id)
		if err != nil {
			t.Fatalf("derive.Plans(%s): %v", id, err)
		}
		if !reflect.DeepEqual(got[i], want) {
			t.Errorf("Plans[%d] = %+v, want %+v", i, got[i], want)
		}
	}
	if len(got) != len(items) || got[1].Submissions != nil || got[0].Current != 1 {
		t.Errorf("Plans = %+v, want one result per item, no submissions for the task, version 1 current", got)
	}
	if len(rec.scopes) > 3 || rec.lookups != 1 {
		t.Errorf("Plans made %d Load rounds and %d Lookup calls, want at most 3 and 1", len(rec.scopes), rec.lookups)
	}
	if empty, err := r.Plans(tenantContext(t), nil, nil); err != nil || len(empty) != 0 || len(rec.scopes) > 3 {
		t.Errorf("Plans(nil) = %v, %v, want an empty result without reading", empty, err)
	}
}

// TestPlansOpenIssuesSeeDecisions checks that an issue rejected by a decision
// on the unit is not open, which needs the decision to be loaded.
func TestPlansOpenIssuesSeeDecisions(t *testing.T) {
	r, rec := newPlanReader(t, Fixture())
	got, err := r.Plans(tenantContext(t), nil, []ids.ItemID{UnitReturned})
	if err != nil {
		t.Fatalf("Plans: %v", err)
	}
	if issues := got[0].OpenIssues; len(issues) != 1 || issues[0].ID != IssueOpen {
		t.Errorf("open issues = %+v, want only %s", issues, IssueOpen)
	}
	if len(rec.decisions) != 1 || !slices.Equal(rec.decisions[0].Items, []ids.ItemID{UnitReturned}) {
		t.Errorf("decision lookups = %+v, want one by the unit", rec.decisions)
	}
	if !slices.Contains(rec.scopes[0].Decisions, DecisionRejects) {
		t.Errorf("Load scope = %+v, want it to name %s", rec.scopes[0], DecisionRejects)
	}
}

// TestPlansWrongKind checks that a work item is a malformed query and an
// unknown identifier is not found, whichever comes first.
func TestPlansWrongKind(t *testing.T) {
	r, _ := newPlanReader(t, Fixture())
	ctx := tenantContext(t)
	if _, err := r.Plans(ctx, nil, []ids.ItemID{UnitReturned, WorkItemStarted}); !errors.Is(err, ledger.ErrInvalidQuery) {
		t.Errorf("Plans(work item) error = %v, want ErrInvalidQuery", err)
	}
	_, err := r.Plans(ctx, nil, []ids.ItemID{WorkItemStarted, UnknownItem})
	var nf *ledger.NotFoundError
	if !errors.As(err, &nf) || nf.ID != string(UnknownItem) || nf.Kind != ledger.RecordKindItem {
		t.Errorf("Plans(work item, unknown) error = %v, want *NotFoundError for %s", err, UnknownItem)
	}
}

// TestTaskVerdicts checks the verdicts against derive over the whole ledger,
// and a task with no units.
func TestTaskVerdicts(t *testing.T) {
	book := Fixture()
	const bare ids.ItemID = "00000000-0000-7000-8000-04000000ff01"
	book.Items[bare] = ledger.ItemRecord{ID: bare, Kind: ledger.ItemTask, Project: ProjectA, Task: &ledger.TaskFields{}}
	book.Events[bare] = []ledger.EventRecord{{
		ID: "00000000-0000-7000-8000-05000000ff01", Item: bare, Seq: 1, Kind: ledger.EventCreated,
		Payload: ledger.Created{}, At: time.Date(2026, time.May, 1, 0, 0, 0, 0, time.UTC),
	}}
	r, rec := newPlanReader(t, book)
	tasks := []ids.ItemID{TaskEnded, bare, TaskA, TaskB, TaskEnded}
	got, err := r.TaskVerdicts(tenantContext(t), nil, tasks)
	if err != nil {
		t.Fatalf("TaskVerdicts: %v", err)
	}
	for i, id := range tasks {
		want, err := derive.Verdict(book, id)
		if err != nil {
			t.Fatalf("derive.Verdict(%s): %v", id, err)
		}
		if !reflect.DeepEqual(got[i], want) {
			t.Errorf("TaskVerdicts[%d] = %+v, want %+v", i, got[i], want)
		}
	}
	if !got[0].UnitsEnded || got[1].UnitsEnded || got[2].UnitsEnded {
		t.Errorf("UnitsEnded = %v %v %v, want true, false (no units), false", got[0].UnitsEnded, got[1].UnitsEnded, got[2].UnitsEnded)
	}
	if len(rec.scopes) > 3 || len(rec.children) != 1 || rec.lookups != 1 {
		t.Errorf("TaskVerdicts made %d Load rounds and %d Lookup calls, want at most 3 and 1", len(rec.scopes), rec.lookups)
	}
	if empty, err := r.TaskVerdicts(tenantContext(t), nil, nil); err != nil || len(empty) != 0 {
		t.Errorf("TaskVerdicts(nil) = %v, %v, want an empty result", empty, err)
	}
}

// TestTaskVerdictsWrongKind checks that only tasks have a verdict.
func TestTaskVerdictsWrongKind(t *testing.T) {
	r, rec := newPlanReader(t, Fixture())
	ctx := tenantContext(t)
	if _, err := r.TaskVerdicts(ctx, nil, []ids.ItemID{TaskA, UnitReturned}); !errors.Is(err, ledger.ErrInvalidQuery) {
		t.Errorf("TaskVerdicts(unit) error = %v, want ErrInvalidQuery", err)
	}
	if len(rec.children) != 0 {
		t.Errorf("a wrong kind reached the lookup of children: %v", rec.children)
	}
	var nf *ledger.NotFoundError
	if _, err := r.TaskVerdicts(ctx, nil, []ids.ItemID{UnknownItem}); !errors.As(err, &nf) || nf.ID != string(UnknownItem) {
		t.Errorf("TaskVerdicts(unknown) error = %v, want *NotFoundError", err)
	}
}

// TestStartableAt checks the startable units against derive over the whole
// ledger: a unit whose conditions do not hold is absent.
func TestStartableAt(t *testing.T) {
	book := Fixture()
	r, _ := newPlanReader(t, book)
	units := []ids.ItemID{UnitBlocked, UnitStartableB, UnitLanded, UnitStartedB, UnitReturned, UnitStartableB}
	got, err := r.StartableAt(tenantContext(t), nil, units)
	if err != nil {
		t.Fatalf("StartableAt: %v", err)
	}
	want := map[ids.ItemID]time.Time{}
	for _, id := range units {
		if at, ok, err := derive.StartableAt(book, id); err != nil {
			t.Fatalf("derive.StartableAt(%s): %v", id, err)
		} else if ok {
			want[id] = at
		}
	}
	if !maps.EqualFunc(got, want, time.Time.Equal) {
		t.Errorf("StartableAt = %v, want %v", got, want)
	}
	if _, ok := got[UnitBlocked]; ok {
		t.Errorf("StartableAt has %s, which depends on an unlanded unit and has a hold", UnitBlocked)
	}
	if _, ok := got[UnitStartableB]; !ok {
		t.Errorf("StartableAt lacks %s, whose conditions hold", UnitStartableB)
	}
	if empty, err := r.StartableAt(tenantContext(t), nil, nil); err != nil || len(empty) != 0 {
		t.Errorf("StartableAt(nil) = %v, %v, want an empty result", empty, err)
	}
}

// TestStartableAtLoadsCounterparts checks that the counterparts of a unit's
// constraints are loaded, and the unit of a work item counterpart in a round
// of its own: UnitStartableB waits for a work item and for a unit, UnitBlocked
// for a task, for a unit of another project and, removed, for a cancelled unit.
func TestStartableAtLoadsCounterparts(t *testing.T) {
	book := Fixture()
	book.Constraints = slices.DeleteFunc(book.Constraints, func(c ledger.ConstraintRecord) bool {
		return c.Key.Counterpart == UnitReturned
	})
	r, rec := newPlanReader(t, book)
	units := []ids.ItemID{UnitStartableB, UnitBlocked}
	got, err := r.StartableAt(tenantContext(t), nil, units)
	if err != nil {
		t.Fatalf("StartableAt: %v", err)
	}
	for _, id := range units {
		at, ok, err := derive.StartableAt(book, id)
		if err != nil {
			t.Fatalf("derive.StartableAt(%s): %v", id, err)
		}
		if gotAt, has := got[id]; has != ok || !gotAt.Equal(at) {
			t.Errorf("StartableAt[%s] = %v %v, want %v %v", id, gotAt, has, at, ok)
		}
	}
	rounds := make([][]ids.ItemID, len(rec.scopes))
	for i, s := range rec.scopes {
		rounds[i] = s.Items
	}
	want := [][]ids.ItemID{
		{UnitBlocked, UnitStartableB},
		{UnitLanded, UnitCancelled, UnitStartedB, TaskEnded, WorkItemCompleted},
		{UnitReturned},
	}
	for _, round := range want {
		slices.Sort(round)
	}
	for _, round := range rounds {
		slices.Sort(round)
	}
	if !reflect.DeepEqual(rounds, want) || rec.lookups != 0 {
		t.Errorf("Load rounds = %v with %d lookups, want %v with none", rounds, rec.lookups, want)
	}
}

// TestPlanQueriesRequireTenant checks that a context without a tenant fails
// before anything is read, even when the list is empty.
func TestPlanQueriesRequireTenant(t *testing.T) {
	r, rec := newPlanReader(t, Fixture())
	ctx := context.Background()
	one := []ids.ItemID{UnitReturned}
	_, plansErr := r.Plans(ctx, nil, one)
	_, verdictsErr := r.TaskVerdicts(ctx, nil, one)
	_, startableErr := r.StartableAt(ctx, nil, one)
	_, emptyErr := r.Plans(ctx, nil, nil)
	for name, err := range map[string]error{
		"Plans": plansErr, "TaskVerdicts": verdictsErr, "StartableAt": startableErr, "Plans(nil)": emptyErr,
	} {
		if !errors.Is(err, tenant.ErrNoTenantInContext) {
			t.Errorf("%s error = %v, want one wrapping ErrNoTenantInContext", name, err)
		}
	}
	if len(rec.scopes) != 0 || rec.lookups != 0 {
		t.Errorf("a query without a tenant read: %d Load rounds, %d lookups", len(rec.scopes), rec.lookups)
	}
}

// TestReaderPlansUnboardedTip checks that Plans returns the unboarded tip as
// derive gives it.
func TestReaderPlansUnboardedTip(t *testing.T) {
	book := Fixture()
	events := book.Events[UnitLanded]
	book.Events[UnitLanded] = append(events, ledger.EventRecord{
		ID: "event-unboarded-tip", Item: UnitLanded, Seq: len(events) + 1,
		Kind: ledger.EventUnboarded, Payload: ledger.Unboarded{Reason: ledger.UnboardReasonRework},
		By: events[0].By, At: events[len(events)-1].At.Add(time.Minute),
	})
	r, _ := newPlanReader(t, book)
	got, err := r.Plans(tenantContext(t), nil, []ids.ItemID{UnitLanded, UnitReturned})
	if err != nil {
		t.Fatalf("Plans: %v", err)
	}
	if got[0].UnboardedTip != "tip-1" || got[1].UnboardedTip != "" {
		t.Errorf("UnboardedTip = %q and %q, want tip-1 and empty", got[0].UnboardedTip, got[1].UnboardedTip)
	}
	want, err := derive.Plans(book, UnitLanded)
	if err != nil || !reflect.DeepEqual(got[0], want) {
		t.Errorf("Plans = %+v, want derive's %+v (%v)", got[0], want, err)
	}
}
