package endtoend

import (
	"context"
	"errors"
	"maps"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/changelog"
	"github.com/vislake/speed/pkg/clock/clocktest"
	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/catalog"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/internal/adapters"
	"github.com/wangzw/deepflow/internal/ledger/internal/ledgerdbtest"
	"github.com/wangzw/deepflow/internal/ledger/internal/pipeline"
	"github.com/wangzw/deepflow/internal/ledger/internal/store"
	"github.com/wangzw/deepflow/internal/ledger/migrations"
	"github.com/wangzw/deepflow/internal/ledger/model"
	"github.com/wangzw/deepflow/internal/ledger/ops/decisions"
	"github.com/wangzw/deepflow/internal/ledger/ops/items"
	"github.com/wangzw/deepflow/internal/ledger/ops/records"
)

const (
	tenantA tenant.ID = "tenant-a"
	tenantB tenant.ID = "tenant-b"
)

// rigStart is the clock's first reading; clockStep, by which the clock moves
// before each write, keeps a nanosecond part in every reading.
var (
	rigStart  = time.Date(2027, 1, 2, 3, 4, 5, 123456789, time.UTC)
	clockStep = time.Second + time.Nanosecond
)

var engine = ledger.By{Registrant: ledger.Registrant{Kind: ledger.RegistrantKindEngine}}

type (
	itemsWriter     = items.Writer
	recordsWriter   = records.Writer
	decisionsWriter = decisions.Writer
)

// writer is ledger.Writer composed of the three write-rule packages.
type writer struct {
	*itemsWriter
	*recordsWriter
	*decisionsWriter
}

var _ ledger.Writer = writer{}

// rig is the real ledger over a test database: the store, the write pipeline
// behind the tap, the three write-rule packages and the change log.
type rig struct {
	f       ledgerdbtest.Fixture
	store   *store.Store
	clock   *clocktest.Manual
	tap     *tap
	reg     *registry
	w       ledger.Writer
	changes *pipeline.ChangeLog
}

func newRig(t *testing.T) *rig {
	t.Helper()
	tables := core.Module{Name: "ledger-tables", Resources: []any{db.Migrations{FS: migrations.FS}}}
	f := ledgerdbtest.Open(t, []changelog.Stream{pipeline.Stream()}, catalog.Module(), tables)
	st, err := store.New(store.Config{DB: f.DB})
	if err != nil {
		t.Fatalf("store.New: %v", err)
	}
	clk := clocktest.New(rigStart)
	cfg := pipeline.Config{
		DB: f.DB, Store: st, Derivation: adapters.Derivation{}, IDs: store.IDs{}, Projects: projects{},
		Clock: clk, Log: f.Log, Keys: f.Keys, Seq: changeseq.New(),
	}
	runner, err := pipeline.New(cfg)
	if err != nil {
		t.Fatalf("pipeline.New: %v", err)
	}
	changes, err := pipeline.NewChangeLog(cfg)
	if err != nil {
		t.Fatalf("pipeline.NewChangeLog: %v", err)
	}
	reg := &registry{}
	tp := &tap{runner: runner, store: st, clock: clk, reg: reg}
	iw, err := items.New(items.Config{Runner: tp, Derivation: adapters.Rules{}, Cycles: adapters.Rules{}})
	if err != nil {
		t.Fatalf("items.New: %v", err)
	}
	rw, err := records.New(records.Config{Runner: tp, Derivation: adapters.Rules{}, Cycles: adapters.Rules{}})
	if err != nil {
		t.Fatalf("records.New: %v", err)
	}
	dw, err := decisions.New(decisions.Config{Runner: tp})
	if err != nil {
		t.Fatalf("decisions.New: %v", err)
	}
	return &rig{
		f: f, store: st, clock: clk, tap: tp, reg: reg,
		w: writer{itemsWriter: iw, recordsWriter: rw, decisionsWriter: dw}, changes: changes,
	}
}

// commit runs fn in a transaction of ctx's tenant opened with db.Transact and
// fails the test when it does not commit.
func (r *rig) commit(t *testing.T, ctx context.Context, fn func(ctx context.Context, tx *gorm.DB) error) {
	t.Helper()
	if err := db.Transact(ctx, r.f.DB, fn); err != nil {
		t.Fatalf("transaction: %v", err)
	}
}

// whole loads in tx the whole ledger: the Book of every record the registry
// holds.
func (r *rig) whole(t *testing.T, ctx context.Context, tx *gorm.DB) *model.Book {
	t.Helper()
	b, err := r.store.Load(ctx, tx, r.reg.scope())
	if err != nil {
		t.Fatalf("loading the whole ledger: %v", err)
	}
	return b
}

// changesAfter reads in tx the changes numbered above after, of project or,
// when project is empty, of every project of ctx's tenant.
func (r *rig) changesAfter(t *testing.T, ctx context.Context, tx *gorm.DB, project ids.ProjectID, after int64) []ledger.Change {
	t.Helper()
	var all []ledger.Change
	for {
		page, err := r.changes.Changes(ctx, tx, ledger.ChangeQuery{Project: project, After: after, Limit: 1000})
		if err != nil {
			t.Fatalf("reading the changes of %q after %d: %v", project, after, err)
		}
		all = append(all, page.Changes...)
		if !page.More {
			return all
		}
		after = page.Next
	}
}

// latest returns the number of the newest change of ctx's tenant that tx sees.
func (r *rig) latest(t *testing.T, ctx context.Context, tx *gorm.DB) int64 {
	t.Helper()
	n, err := r.changes.LatestChange(ctx, tx, "")
	if err != nil {
		t.Fatalf("LatestChange: %v", err)
	}
	return n
}

// tap is a model.Runner that hands every mutation unchanged to the real Runner
// and keeps, per call, the mutation's scope, the Book the store loads for that
// scope in the caller's transaction and what the Runner returned. It moves
// the clock before each call and adds the records of each successful write to
// the registry. Safe for concurrent use.
type tap struct {
	runner model.Runner
	store  model.Store
	clock  *clocktest.Manual
	reg    *registry

	mu    sync.Mutex
	calls []tapped
}

// tapped is one call through the tap. Book is nil when LoadErr is set.
type tapped struct {
	Scope   model.Scope
	Book    *model.Book
	LoadErr error
	Applied model.Applied
	Err     error
}

var _ model.Runner = (*tap)(nil)

func (p *tap) Run(ctx context.Context, tx *gorm.DB, m model.Mutation) (model.Applied, error) {
	p.clock.Advance(clockStep)
	scope := m.Scope()
	book, loadErr := p.store.Load(ctx, tx, scope)
	applied, err := p.runner.Run(ctx, tx, m)
	if err == nil {
		p.reg.add(applied.Writes)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls = append(p.calls, tapped{Scope: scope, Book: book, LoadErr: loadErr, Applied: applied, Err: err})
	return applied, err
}

// last returns the latest call through the tap.
func (p *tap) last(t *testing.T) tapped {
	t.Helper()
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.calls) == 0 {
		t.Fatal("no call went through the tap")
	}
	return p.calls[len(p.calls)-1]
}

// registry holds the identifiers of the items, holds, submissions, decisions
// and pending items that successful writes created. Safe for concurrent use.
type registry struct {
	mu          sync.Mutex
	items       map[ids.ItemID]bool
	holds       map[ids.HoldID]bool
	submissions map[ids.SubmissionID]bool
	decisions   map[ids.DecisionID]bool
	pendings    map[ids.PendingID]bool
}

func (g *registry) add(w model.Writes) {
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, rec := range w.Items {
		g.items = put(g.items, rec.ID)
	}
	for _, rec := range w.Holds {
		g.holds = put(g.holds, rec.ID)
	}
	for _, rec := range w.Submissions {
		g.submissions = put(g.submissions, rec.ID)
	}
	for _, rec := range w.Decisions {
		g.decisions = put(g.decisions, rec.ID)
	}
	for _, rec := range w.Pendings {
		g.pendings = put(g.pendings, rec.ID)
	}
}

// scope names every identifier the registry holds, each list in ascending
// order.
func (g *registry) scope() model.Scope {
	g.mu.Lock()
	defer g.mu.Unlock()
	return model.Scope{
		Items:       slices.Sorted(maps.Keys(g.items)),
		Holds:       slices.Sorted(maps.Keys(g.holds)),
		Submissions: slices.Sorted(maps.Keys(g.submissions)),
		Decisions:   slices.Sorted(maps.Keys(g.decisions)),
		Pendings:    slices.Sorted(maps.Keys(g.pendings)),
	}
}

func put[K comparable](m map[K]bool, k K) map[K]bool {
	if m == nil {
		m = map[K]bool{}
	}
	m[k] = true
	return m
}

// eventRef is an event's identifier and kind.
type eventRef struct {
	ID   ids.EventID
	Kind ledger.EventKind
}

// eventsByItem returns the identifier and kind of every event of events,
// grouped by item in the order given.
func eventsByItem(events ...[]ledger.EventRecord) map[ids.ItemID][]eventRef {
	out := map[ids.ItemID][]eventRef{}
	for _, list := range events {
		for _, e := range list {
			out[e.Item] = append(out[e.Item], eventRef{ID: e.ID, Kind: e.Kind})
		}
	}
	return out
}

// emptyBook reports whether b holds no record.
func emptyBook(b *model.Book) bool {
	return len(b.Items) == 0 && len(b.Events) == 0 && len(b.Constraints) == 0 && len(b.Holds) == 0 &&
		len(b.PlanVersions) == 0 && len(b.Submissions) == 0 && len(b.Decisions) == 0 && len(b.Pendings) == 0
}

func changeNumbers(changes []ledger.Change) []int64 {
	out := make([]int64, len(changes))
	for i, c := range changes {
		out[i] = c.Number
	}
	return out
}

// TestRigWritesAndReadsBack checks that writes through the rig are read back
// by the whole-ledger load and the change log of their own tenant only, and
// that a write refused for an unregistered project leaves no record and no
// change.
func TestRigWritesAndReadsBack(t *testing.T) {
	r := newRig(t)
	ctxA := tenanttest.Enter(t, context.Background(), tenantA)
	ctxB := tenanttest.Enter(t, context.Background(), tenantB)

	var created ledger.CreateResult
	r.commit(t, ctxA, func(ctx context.Context, tx *gorm.DB) error {
		var err error
		created, err = r.w.CreateItems(ctx, tx, ledger.CreateInput{
			Project: projectP,
			Tasks: []ledger.NewTask{{
				Ref: "task", Title: "Deliver the ledger", Origin: ledger.Origin{Requirement: "requirement-r"},
				TargetBranch: "main",
			}},
			Units: []ledger.NewUnit{{Ref: "unit", Task: ledger.ItemRef{Ref: "task"}, Title: "Write the rules"}},
			By:    engine,
		})
		return err
	})
	createCall := r.tap.last(t)
	task, unit := created.Items["task"], created.Items["unit"]

	var started ledger.EventResult
	r.commit(t, ctxA, func(ctx context.Context, tx *gorm.DB) error {
		var err error
		started, err = r.w.RecordEvent(ctx, tx, ledger.EventInput{Item: unit, Payload: ledger.Started{}, By: engine})
		return err
	})
	startCall := r.tap.last(t)

	applied := slices.Concat(createCall.Applied.Changes, startCall.Applied.Changes)
	if got := changeNumbers(applied); !slices.Equal(got, []int64{1, 2, 3}) {
		t.Fatalf("change numbers of the two writes = %v, want [1 2 3]", got)
	}
	wantEvents := eventsByItem(createCall.Applied.Writes.Events, startCall.Applied.Writes.Events)
	if got := wantEvents[unit]; len(got) != 2 || got[1] != (eventRef{ID: started.Event, Kind: ledger.EventStarted}) {
		t.Fatalf("events written on the unit = %+v, want created and then started %q", got, started.Event)
	}

	r.commit(t, ctxA, func(ctx context.Context, tx *gorm.DB) error {
		b := r.whole(t, ctx, tx)
		wantItems := []ids.ItemID{task, unit}
		slices.Sort(wantItems)
		if got := slices.Sorted(maps.Keys(b.Items)); !slices.Equal(got, wantItems) {
			t.Errorf("whole ledger items = %v, want the task %q and the unit %q", got, task, unit)
		}
		for id, kind := range map[ids.ItemID]ledger.ItemKind{task: ledger.ItemTask, unit: ledger.ItemUnit} {
			if rec := b.Items[id]; rec.Kind != kind || rec.Project != projectP {
				t.Errorf("item %q = kind %q in %q, want kind %q in %q", id, rec.Kind, rec.Project, kind, projectP)
			}
		}
		if got := b.Items[unit].Parent; got != task {
			t.Errorf("the unit's parent = %q, want the task %q", got, task)
		}
		if got := eventsByItem(slices.Collect(maps.Values(b.Events))...); !reflect.DeepEqual(got, wantEvents) {
			t.Errorf("whole ledger events = %+v, want %+v", got, wantEvents)
		}
		for _, project := range []ids.ProjectID{projectP, ""} {
			if got := r.changesAfter(t, ctx, tx, project, 0); !reflect.DeepEqual(got, applied) {
				t.Errorf("changes of %q read back = %+v, want the writes' changes %+v", project, got, applied)
			}
		}
		return nil
	})

	errRollback := errors.New("roll back")
	err := db.Transact(ctxA, r.f.DB, func(ctx context.Context, tx *gorm.DB) error {
		before, latest := r.whole(t, ctx, tx), r.latest(t, ctx, tx)
		_, err := r.w.CreateItems(ctx, tx, ledger.CreateInput{
			Project: "project-x",
			Tasks: []ledger.NewTask{{
				Ref: "task", Title: "Deliver elsewhere", Origin: ledger.Origin{Requirement: "requirement-r"},
				TargetBranch: "main",
			}},
			By: engine,
		})
		var nf *ledger.NotFoundError
		if !errors.As(err, &nf) || nf.Kind != ledger.RecordKindProject || nf.ID != "project-x" {
			t.Errorf("CreateItems in an unregistered project: error %v, want a *ledger.NotFoundError of kind project naming project-x", err)
		}
		if after := r.whole(t, ctx, tx); !reflect.DeepEqual(after, before) {
			t.Errorf("whole ledger after the refused write = %+v, want it unchanged %+v", after, before)
		}
		if got := r.latest(t, ctx, tx); got != latest {
			t.Errorf("latest change after the refused write = %d, want %d", got, latest)
		}
		return errRollback
	})
	if !errors.Is(err, errRollback) {
		t.Fatalf("the refused write's transaction ended with %v, want the rollback", err)
	}

	r.commit(t, ctxB, func(ctx context.Context, tx *gorm.DB) error {
		if b := r.whole(t, ctx, tx); !emptyBook(b) {
			t.Errorf("tenant %q sees records %+v, want none", tenantB, b)
		}
		for _, project := range []ids.ProjectID{projectP, ""} {
			if got := r.changesAfter(t, ctx, tx, project, 0); len(got) != 0 {
				t.Errorf("tenant %q reads changes of %q %+v, want none", tenantB, project, got)
			}
		}
		if got := r.latest(t, ctx, tx); got != 0 {
			t.Errorf("tenant %q latest change = %d, want 0", tenantB, got)
		}
		return nil
	})
}
