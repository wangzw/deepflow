package pipeline

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/changelog"
	"github.com/vislake/speed/pkg/clock/clocktest"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/internal/ledgerdbtest"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

const (
	runTenant tenant.ID     = "tenant-a"
	projectA  ids.ProjectID = "project-a"
	projectB  ids.ProjectID = "project-b"
)

var writeTime = time.Date(2027, 1, 2, 3, 4, 5, 6, time.FixedZone("UTC+8", 8*3600))

var engine = ledger.Registrant{Kind: ledger.RegistrantKindEngine}

// rig is a Runner on the fixture's change log with the test-file fakes.
type rig struct {
	f          ledgerdbtest.Fixture
	ctx        context.Context
	store      *fakeStore
	derivation *fakeDerivation
	projects   *fakeProjects
	ids        *counterIDs
	clock      *clocktest.Manual
	seq        changeseq.Seq
	log        *failingLog
	runner     *Runner
}

func newRig(t *testing.T) *rig {
	t.Helper()
	f := ledgerdbtest.Open(t, []changelog.Stream{Stream()})
	if err := f.DB.Exec(markerTable).Error; err != nil {
		t.Fatalf("creating the marker table: %v", err)
	}
	r := &rig{
		f: f, ctx: tenanttest.Enter(t, context.Background(), runTenant),
		store: &fakeStore{}, derivation: &fakeDerivation{}, projects: &fakeProjects{},
		ids: &counterIDs{}, clock: clocktest.New(writeTime), seq: changeseq.New(),
		log: &failingLog{Log: f.Log},
	}
	runner, err := New(r.config())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	r.runner = runner
	return r
}

func (r *rig) config() Config {
	return Config{
		DB: r.f.DB, Store: r.store, Derivation: r.derivation, IDs: r.ids, Projects: r.projects,
		Clock: r.clock, Log: r.log, Keys: r.f.Keys, Seq: r.seq,
	}
}

// commit runs fn in a transaction of the rig's tenant opened with db.Transact
// and fails the test when the transaction does not commit.
func (r *rig) commit(t *testing.T, fn func(ctx context.Context, tx *gorm.DB)) {
	t.Helper()
	err := db.Transact(r.ctx, r.f.DB, func(ctx context.Context, tx *gorm.DB) error {
		fn(ctx, tx)
		return nil
	})
	if err != nil {
		t.Fatalf("transaction: %v", err)
	}
}

func (r *rig) latest(t *testing.T, tx *gorm.DB) int64 {
	t.Helper()
	n, err := r.f.Log.Latest(tx, StreamName)
	if err != nil {
		t.Fatalf("Latest: %v", err)
	}
	return n
}

// stored returns the changes tx sees in the stream, decoded.
func (r *rig) stored(t *testing.T, tx *gorm.DB) []ledger.Change {
	t.Helper()
	page, err := r.f.Log.Read(tx, StreamName, 0, 1000)
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	var changes []ledger.Change
	for _, e := range page.Entries {
		c, err := decodeChange(e)
		if err != nil {
			t.Fatalf("decoding: %v", err)
		}
		changes = append(changes, c)
	}
	return changes
}

// nothingWritten checks that tx sees no marker row and no change.
func (r *rig) nothingWritten(t *testing.T, tx *gorm.DB) {
	t.Helper()
	if n := countMarkers(t, tx); n != 0 {
		t.Errorf("marker rows = %d, want 0", n)
	}
	if n := r.latest(t, tx); n != 0 {
		t.Errorf("latest change = %d, want 0", n)
	}
}

// itemWrites are writes that create one item of project p, labelled label.
func itemWrites(label string, p ids.ProjectID) model.Writes {
	return model.Writes{
		By:    ledger.By{Registrant: engine, Reason: label},
		Items: []ledger.ItemRecord{{ID: ids.ItemID("item-" + label), Kind: ledger.ItemUnit, Project: p, Title: label}},
	}
}

func writing(label string, p ids.ProjectID) *fakeMutation {
	return &fakeMutation{writes: itemWrites(label, p)}
}

func numbers(changes []ledger.Change) []int64 {
	out := make([]int64, len(changes))
	for i, c := range changes {
		out[i] = c.Number
	}
	return out
}

// TestNewRefusesIncompleteConfig checks that New needs every part but DB and
// Keys and names the part missing.
func TestNewRefusesIncompleteConfig(t *testing.T) {
	full := Config{
		Store: &fakeStore{}, Derivation: &fakeDerivation{}, IDs: &counterIDs{}, Projects: &fakeProjects{},
		Clock: clocktest.New(writeTime), Log: &failingLog{}, Seq: changeseq.New(),
	}
	if _, err := New(full); err != nil {
		t.Fatalf("New without DB and Keys: %v", err)
	}
	for _, tc := range []struct {
		field string
		clear func(*Config)
	}{
		{"Store", func(c *Config) { c.Store = nil }},
		{"Derivation", func(c *Config) { c.Derivation = nil }},
		{"IDs", func(c *Config) { c.IDs = nil }},
		{"Projects", func(c *Config) { c.Projects = nil }},
		{"Clock", func(c *Config) { c.Clock = nil }},
		{"Log", func(c *Config) { c.Log = nil }},
		{"Seq", func(c *Config) { c.Seq = nil }},
	} {
		t.Run(tc.field, func(t *testing.T) {
			c := full
			tc.clear(&c)
			runner, err := New(c)
			if !errors.Is(err, ErrInvalidConfig) || runner != nil {
				t.Fatalf("New = %v, %v; want an error wrapping ErrInvalidConfig", runner, err)
			}
			if !strings.Contains(err.Error(), tc.field) {
				t.Fatalf("error %q does not name %s", err, tc.field)
			}
		})
	}
}

// TestRunRefusesNonTransaction checks that a nil handle and one outside a
// transaction are refused before anything is loaded or begun.
func TestRunRefusesNonTransaction(t *testing.T) {
	r := newRig(t)
	m := writing("outside", projectA)
	for _, tc := range []struct {
		name string
		tx   *gorm.DB
	}{
		{"nil", nil},
		{"outside a transaction", r.f.DB},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := r.runner.Run(r.ctx, tc.tx, m); !errors.Is(err, dbtx.ErrNotTransaction) {
				t.Fatalf("Run = %v, want an error wrapping dbtx.ErrNotTransaction", err)
			}
		})
	}
	if n := len(r.store.loadCalls()); n != 0 {
		t.Errorf("Load called %d times, want 0", n)
	}
	if n := m.applyCalls(); n != 0 {
		t.Errorf("mutation applied %d times, want 0", n)
	}
	r.nothingWritten(t, r.f.DB)
	if s := r.seq.ChangeSeq(); s != 0 {
		t.Errorf("sequence = %d, want 0: a transaction was begun and committed", s)
	}
}

// TestRunRequiresTenant checks that a context without a tenant is refused
// before anything is loaded.
func TestRunRequiresTenant(t *testing.T) {
	r := newRig(t)
	err := db.Transact(context.Background(), r.f.DB, func(ctx context.Context, tx *gorm.DB) error {
		if _, err := r.runner.Run(ctx, tx, writing("no-tenant", projectA)); !errors.Is(err, tenant.ErrNoTenantInContext) {
			return fmt.Errorf("Run = %w, want an error wrapping tenant.ErrNoTenantInContext", err)
		}
		r.nothingWritten(t, tx)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if n := len(r.store.loadCalls()); n != 0 {
		t.Errorf("Load called %d times, want 0", n)
	}
}

// TestRunRecoverableErrorWritesNothing checks that a recoverable error of the
// mutation is returned unchanged, writes nothing and leaves the transaction
// usable for the next Run.
func TestRunRecoverableErrorWritesNothing(t *testing.T) {
	r := newRig(t)
	cycle := &ledger.CycleError{Items: []ids.ItemID{"item-1", "item-2"}}
	refused := &fakeMutation{writes: itemWrites("refused", projectA), err: cycle}
	r.commit(t, func(ctx context.Context, tx *gorm.DB) {
		_, err := r.runner.Run(ctx, tx, refused)
		if got, ok := errors.AsType[*ledger.CycleError](err); !ok || got != cycle || err.Error() != cycle.Error() {
			t.Fatalf("Run = %v, want the mutation's *CycleError unchanged", err)
		}
		if !ledger.IsRecoverable(err) {
			t.Fatalf("IsRecoverable(%v) = false", err)
		}
		r.nothingWritten(t, tx)
		if n := r.store.persistCalls(); n != 0 {
			t.Errorf("Persist called %d times, want 0", n)
		}
		if calls := r.derivation.methods(); len(calls) != 0 {
			t.Errorf("derivation called: %v", calls)
		}

		applied, err := r.runner.Run(ctx, tx, writing("accepted", projectA))
		if err != nil {
			t.Fatalf("Run after the recoverable error: %v", err)
		}
		if got := numbers(applied.Changes); !slices.Equal(got, []int64{1}) {
			t.Fatalf("numbers = %v, want [1]", got)
		}
	})
	if got := markerLabels(t, r.f.DB); !slices.Equal(got, []string{"accepted"}) {
		t.Errorf("committed markers = %v, want [accepted]", got)
	}
	if n := r.latest(t, r.f.DB); n != 1 {
		t.Errorf("latest change = %d, want 1", n)
	}
}

// TestRunWritesNothingOnFailure checks that a failure at any step, the load,
// the checks before writing, the derivation, the persist and an append
// included, writes neither rows nor changes and bumps nothing.
func TestRunWritesNothingOnFailure(t *testing.T) {
	threeChanges := func(model.Writes) []ledger.Change {
		return []ledger.Change{
			{Project: projectA, Item: "item-1", Kind: ledger.ChangeEvent, Detail: ledger.ChangeDetail{EventKind: ledger.EventCreated}},
			{Project: projectB, Item: "item-2", Kind: ledger.ChangeEvent, Detail: ledger.ChangeDetail{EventKind: ledger.EventCreated}},
			{Project: projectA, Item: "item-3", Kind: ledger.ChangeEvent, Detail: ledger.ChangeDetail{EventKind: ledger.EventCreated}},
		}
	}
	for _, tc := range []struct {
		name  string
		setup func(r *rig, m *fakeMutation)
		want  error
		// persisted is whether Persist ran before the failure.
		persisted bool
	}{
		{name: "load", setup: func(r *rig, _ *fakeMutation) { r.store.loadErr = errLoad }, want: errLoad},
		{name: "invalid registrant", setup: func(_ *rig, m *fakeMutation) { m.writes.By.Registrant = ledger.Registrant{} }},
		{name: "derivation apply", setup: func(r *rig, _ *fakeMutation) { r.derivation.applyErr = errApply }, want: errApply},
		{name: "derivation compare", setup: func(r *rig, _ *fakeMutation) { r.derivation.compareErr = errCompare }, want: errCompare},
		{name: "change without project", setup: func(r *rig, _ *fakeMutation) {
			r.derivation.compare = func(model.Writes) []ledger.Change {
				return []ledger.Change{{Item: "item-1", Kind: ledger.ChangeEvent}}
			}
		}},
		{name: "change with invalid kind", setup: func(r *rig, _ *fakeMutation) {
			r.derivation.compare = func(model.Writes) []ledger.Change {
				return []ledger.Change{{Project: projectA, Item: "item-1", Kind: "not-a-kind"}}
			}
		}},
		{name: "change with invalid event kind", setup: func(r *rig, _ *fakeMutation) {
			r.derivation.compare = func(model.Writes) []ledger.Change {
				return []ledger.Change{{Project: projectA, Item: "item-1", Kind: ledger.ChangeEvent, Detail: ledger.ChangeDetail{EventKind: "bogus"}}}
			}
		}},
		{name: "persist after its marker row", setup: func(r *rig, _ *fakeMutation) { r.store.persistErr = errPersist }, want: errPersist, persisted: true},
		{name: "second of three appends", setup: func(r *rig, _ *fakeMutation) {
			r.derivation.compare = threeChanges
			r.log.failAt = 2
		}, want: errAppend, persisted: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRig(t)
			m := writing("failing", projectA)
			tc.setup(r, m)
			r.commit(t, func(ctx context.Context, tx *gorm.DB) {
				applied, err := r.runner.Run(ctx, tx, m)
				if err == nil || (tc.want != nil && !errors.Is(err, tc.want)) {
					t.Fatalf("Run = %+v, %v; want an error wrapping %v", applied, err, tc.want)
				}
				if !reflect.DeepEqual(applied, model.Applied{}) {
					t.Errorf("Applied on error = %+v, want zero", applied)
				}
				r.nothingWritten(t, tx)
				if got := r.store.persistCalls() == 1; got != tc.persisted {
					t.Errorf("Persist ran = %v, want %v", got, tc.persisted)
				}
			})
			r.nothingWritten(t, r.f.DB)
			if s := r.seq.ChangeSeq(); s != 0 {
				t.Errorf("sequence after commit = %d, want 0", s)
			}
		})
	}
}

// TestRunDuplicateOrEmptyWritesNothing checks that writes that are a duplicate
// or hold no row come back without persisting, appending or bumping, and that
// every slice of Writes counts as rows.
func TestRunDuplicateOrEmptyWritesNothing(t *testing.T) {
	for _, tc := range []struct {
		name   string
		writes model.Writes
	}{
		{"duplicate", model.Writes{
			By:        ledger.By{Registrant: engine, Reason: "again"},
			Duplicate: ledger.RecordRef{Kind: ledger.RecordKindEvent, ID: "event-1"},
		}},
		{"no row", model.Writes{By: ledger.By{Registrant: engine, Reason: "nothing"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRig(t)
			r.derivation.changed = []ids.ItemID{"item-1"}
			r.commit(t, func(ctx context.Context, tx *gorm.DB) {
				applied, err := r.runner.Run(ctx, tx, &fakeMutation{writes: tc.writes})
				if err != nil {
					t.Fatalf("Run: %v", err)
				}
				if want := (model.Applied{Writes: tc.writes}); !reflect.DeepEqual(applied, want) {
					t.Fatalf("Applied = %+v, want %+v", applied, want)
				}
				r.nothingWritten(t, tx)
			})
			if n := r.store.persistCalls(); n != 0 {
				t.Errorf("Persist called %d times, want 0", n)
			}
			if calls := r.derivation.methods(); len(calls) != 0 {
				t.Errorf("derivation called: %v", calls)
			}
			if s := r.seq.ChangeSeq(); s != 0 {
				t.Errorf("sequence after commit = %d, want 0", s)
			}
		})
	}

	t.Run("every slice is rows", func(t *testing.T) {
		if hasRows(model.Writes{By: ledger.By{Registrant: engine}, Duplicate: ledger.RecordRef{ID: "x"}}) {
			t.Fatal("hasRows without a slice = true")
		}
		typ := reflect.TypeFor[model.Writes]()
		slicesSeen := 0
		for i := range typ.NumField() {
			field := typ.Field(i)
			if field.Type.Kind() != reflect.Slice {
				continue
			}
			slicesSeen++
			var w model.Writes
			reflect.ValueOf(&w).Elem().Field(i).Set(reflect.MakeSlice(field.Type, 1, 1))
			if !hasRows(w) {
				t.Errorf("hasRows with one %s = false", field.Name)
			}
		}
		if slicesSeen < 20 {
			t.Fatalf("Writes has %d slice fields, want at least 20", slicesSeen)
		}
	})
}

// TestRunAppendsChangesInDiffOrder checks that the changes are appended in the
// order the derivation gave, numbered consecutively and keyed by each one's
// project.
func TestRunAppendsChangesInDiffOrder(t *testing.T) {
	r := newRig(t)
	order := []ledger.Change{
		{Project: projectB, Item: "item-1", Kind: ledger.ChangeEvent, Detail: ledger.ChangeDetail{EventKind: ledger.EventCreated}},
		{Project: projectA, Item: "item-2", Kind: ledger.ChangeWaitStarted, Detail: ledger.ChangeDetail{Counterpart: "item-1"}},
		{
			Project: projectB, Item: "item-1", Kind: ledger.ChangeHoldPlaced,
			Records: []ledger.RecordRef{{Kind: ledger.RecordKindHold, ID: "hold-1"}},
			Detail:  ledger.ChangeDetail{HoldReason: "waits for an answer"},
		},
		{Project: projectA, Kind: ledger.ChangePendingRaised, Records: []ledger.RecordRef{{Kind: ledger.RecordKindPending, ID: "pending-1"}}},
	}
	r.derivation.compare = func(model.Writes) []ledger.Change { return order }
	var applied model.Applied
	r.commit(t, func(ctx context.Context, tx *gorm.DB) {
		var err error
		if applied, err = r.runner.Run(ctx, tx, writing("ordered", projectA)); err != nil {
			t.Fatalf("Run: %v", err)
		}
	})

	want := make([]ledger.Change, len(order))
	for i, c := range order {
		c.Number, c.At, c.By = int64(i+1), writeTime.UTC(), engine
		want[i] = c
	}
	if !reflect.DeepEqual(applied.Changes, want) {
		t.Fatalf("Applied.Changes = %+v\nwant %+v", applied.Changes, want)
	}
	if got := r.stored(t, r.f.DB); !reflect.DeepEqual(got, want) {
		t.Fatalf("stored changes = %+v\nwant %+v", got, want)
	}
	for _, tc := range []struct {
		project ids.ProjectID
		want    []int64
	}{{projectA, []int64{2, 4}}, {projectB, []int64{1, 3}}} {
		key, err := changeKey(runTenant, tc.project)
		if err != nil {
			t.Fatal(err)
		}
		page, err := r.f.Keys.ReadByKey(r.f.DB, StreamName, key, 0, 10)
		if err != nil {
			t.Fatalf("ReadByKey %s: %v", key, err)
		}
		var got []int64
		for _, e := range page.Entries {
			got = append(got, e.Position)
		}
		if !slices.Equal(got, tc.want) {
			t.Errorf("positions under %s = %v, want %v", key, got, tc.want)
		}
	}
}

// TestRunFillsByAndTime checks that a change the derivation left without
// registrant and time carries the writes' registrant and the clock's time in
// UTC, as the mutation's Env does, for a title-only item update.
func TestRunFillsByAndTime(t *testing.T) {
	r := newRig(t)
	run := ledger.Registrant{Kind: ledger.RegistrantKindRun, Run: "run-7"}
	old := ledger.ItemRecord{ID: "item-1", Kind: ledger.ItemUnit, Project: projectA, Title: "old title"}
	retitled := old
	retitled.Title = "new title"
	m := &fakeMutation{writes: model.Writes{
		By:          ledger.By{Registrant: run, Reason: "retitle"},
		ItemUpdates: []model.ItemUpdate{{Old: old, New: retitled}},
	}}
	derived := ledger.Change{
		Project: projectA, Item: "item-1", Kind: ledger.ChangeItemUpdated,
		Detail: ledger.ChangeDetail{
			Fields:     []string{"title"},
			ItemBefore: &ledger.ItemAttributes{Title: "old title"},
			ItemAfter:  &ledger.ItemAttributes{Title: "new title"},
		},
	}
	r.derivation.compare = func(model.Writes) []ledger.Change { return []ledger.Change{derived} }
	var applied model.Applied
	r.commit(t, func(ctx context.Context, tx *gorm.DB) {
		var err error
		if applied, err = r.runner.Run(ctx, tx, m); err != nil {
			t.Fatalf("Run: %v", err)
		}
	})

	now := writeTime.UTC()
	if len(m.envs) != 1 || !m.envs[0].Now.Equal(now) || m.envs[0].Now.Location() != time.UTC || m.envs[0].IDs != r.ids {
		t.Fatalf("mutation Env = %+v, want Now %v in UTC and the configured IDs", m.envs, now)
	}
	want := derived
	want.Number, want.At, want.By = 1, now, run
	if len(applied.Changes) != 1 || !reflect.DeepEqual(applied.Changes[0], want) {
		t.Fatalf("Applied.Changes = %+v, want [%+v]", applied.Changes, want)
	}
	if got := r.stored(t, r.f.DB); len(got) != 1 || !reflect.DeepEqual(got[0], want) {
		t.Fatalf("stored changes = %+v, want [%+v]", got, want)
	}
}

// TestRunFillsChangedItems checks that Changed is the derivation's
// ChangedItems for the loaded Book, that the derivation sees the loaded Book
// and Apply's result, and that an error of ChangedItems writes nothing.
func TestRunFillsChangedItems(t *testing.T) {
	r := newRig(t)
	loaded := &model.Book{Items: map[ids.ItemID]ledger.ItemRecord{"item-3": {ID: "item-3", Project: projectA}}}
	r.store.book = func() *model.Book { return loaded }
	r.derivation.changed = []ids.ItemID{"item-1", "item-3"}
	m := writing("changed", projectA)
	var applied model.Applied
	r.commit(t, func(ctx context.Context, tx *gorm.DB) {
		var err error
		if applied, err = r.runner.Run(ctx, tx, m); err != nil {
			t.Fatalf("Run: %v", err)
		}
	})
	if !slices.Equal(applied.Changed, r.derivation.changed) {
		t.Fatalf("Applied.Changed = %v, want %v", applied.Changed, r.derivation.changed)
	}
	if got, want := r.derivation.methods(), []string{"ChangedItems", "Apply", "Compare"}; !slices.Equal(got, want) {
		t.Fatalf("derivation calls = %v, want %v", got, want)
	}
	changed, applies, compares := r.derivation.callsTo("ChangedItems"), r.derivation.callsTo("Apply"), r.derivation.callsTo("Compare")
	if changed[0].before != loaded || !reflect.DeepEqual(changed[0].writes, m.writes) {
		t.Errorf("ChangedItems got %p and %+v, want the loaded Book %p and the writes", changed[0].before, changed[0].writes, loaded)
	}
	if applies[0].before != loaded || compares[0].before != loaded || compares[0].after != applies[0].after {
		t.Errorf("Compare got before %p after %p, want the loaded Book %p and Apply's result %p",
			compares[0].before, compares[0].after, loaded, applies[0].after)
	}

	t.Run("port error writes nothing", func(t *testing.T) {
		r := newRig(t)
		r.derivation.changedErr = errChanged
		r.commit(t, func(ctx context.Context, tx *gorm.DB) {
			if _, err := r.runner.Run(ctx, tx, writing("unknown", projectA)); !errors.Is(err, errChanged) {
				t.Fatalf("Run = %v, want an error wrapping %v", err, errChanged)
			}
			r.nothingWritten(t, tx)
		})
		if got := r.derivation.methods(); !slices.Equal(got, []string{"ChangedItems"}) {
			t.Errorf("derivation calls = %v, want [ChangedItems]", got)
		}
		if s := r.seq.ChangeSeq(); s != 0 {
			t.Errorf("sequence after commit = %d, want 0", s)
		}
	})
}

// TestRunRefusesUnorderedChangedItems checks that a ChangedItems answer out of
// ascending order or with a repeated item fails the call and writes nothing.
func TestRunRefusesUnorderedChangedItems(t *testing.T) {
	for _, tc := range []struct {
		name    string
		changed []ids.ItemID
	}{
		{"descending", []ids.ItemID{"item-1", "item-3", "item-2"}},
		{"repeated", []ids.ItemID{"item-1", "item-2", "item-2"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRig(t)
			r.derivation.changed = tc.changed
			r.commit(t, func(ctx context.Context, tx *gorm.DB) {
				applied, err := r.runner.Run(ctx, tx, writing("unordered", projectA))
				if err == nil {
					t.Fatalf("Run = %+v, nil; want an error", applied)
				}
				if !reflect.DeepEqual(applied, model.Applied{}) {
					t.Errorf("Applied on error = %+v, want zero", applied)
				}
				r.nothingWritten(t, tx)
			})
			r.nothingWritten(t, r.f.DB)
			if n := r.store.persistCalls(); n != 0 {
				t.Errorf("Persist called %d times, want 0", n)
			}
			if s := r.seq.ChangeSeq(); s != 0 {
				t.Errorf("sequence after commit = %d, want 0", s)
			}
		})
	}
}

// TestRunFillsProjects checks that the Book's Projects holds the Projects
// port's answer, read in the caller's transaction, for every project of the
// scope, and that a port error writes nothing.
func TestRunFillsProjects(t *testing.T) {
	r := newRig(t)
	r.projects.registered = map[ids.ProjectID]bool{projectA: true}
	m := writing("projects", projectA)
	m.scope = model.Scope{Projects: []ids.ProjectID{projectA, projectB, projectA}}
	var callerTx *gorm.DB
	r.commit(t, func(ctx context.Context, tx *gorm.DB) {
		callerTx = tx
		if _, err := r.runner.Run(ctx, tx, m); err != nil {
			t.Fatalf("Run: %v", err)
		}
	})
	if want := map[ids.ProjectID]bool{projectA: true, projectB: false}; len(m.books) != 1 || !reflect.DeepEqual(m.books[0].Projects, want) {
		t.Fatalf("Book.Projects the mutation saw = %+v, want %v", m.books, want)
	}
	calls := r.projects.projectCalls()
	var asked []ids.ProjectID
	for _, c := range calls {
		asked = append(asked, c.project)
		if c.tx != callerTx {
			t.Errorf("Registered(%s) got another handle than the caller's transaction", c.project)
		}
	}
	if !slices.Equal(asked, []ids.ProjectID{projectA, projectB}) {
		t.Errorf("projects asked = %v, want [%s %s]", asked, projectA, projectB)
	}

	t.Run("port error writes nothing", func(t *testing.T) {
		r := newRig(t)
		r.projects.err = errProject
		m := writing("projects", projectA)
		m.scope = model.Scope{Projects: []ids.ProjectID{projectA}}
		r.commit(t, func(ctx context.Context, tx *gorm.DB) {
			if _, err := r.runner.Run(ctx, tx, m); !errors.Is(err, errProject) {
				t.Fatalf("Run = %v, want an error wrapping %v", err, errProject)
			}
			r.nothingWritten(t, tx)
		})
		if n := m.applyCalls(); n != 0 {
			t.Errorf("mutation applied %d times, want 0", n)
		}
	})
}

// TestRunRefusesWritesWithoutChange checks that writes with rows for which the
// derivation gives no change fail and write nothing.
func TestRunRefusesWritesWithoutChange(t *testing.T) {
	r := newRig(t)
	r.derivation.compare = func(model.Writes) []ledger.Change { return nil }
	r.commit(t, func(ctx context.Context, tx *gorm.DB) {
		if _, err := r.runner.Run(ctx, tx, writing("silent", projectA)); err == nil {
			t.Fatal("Run of writes without a change succeeded")
		}
		r.nothingWritten(t, tx)
	})
	if n := r.store.persistCalls(); n != 0 {
		t.Errorf("Persist called %d times, want 0", n)
	}
	if s := r.seq.ChangeSeq(); s != 0 {
		t.Errorf("sequence after commit = %d, want 0", s)
	}
}

// TestRunBumpsAfterCommit checks that the sequence moves only after the
// caller's transaction commits and not when it rolls back.
func TestRunBumpsAfterCommit(t *testing.T) {
	r := newRig(t)
	r.commit(t, func(ctx context.Context, tx *gorm.DB) {
		if _, err := r.runner.Run(ctx, tx, writing("committed", projectA)); err != nil {
			t.Fatalf("Run: %v", err)
		}
		if s := r.seq.ChangeSeq(); s != 0 {
			t.Fatalf("sequence inside the transaction = %d, want 0", s)
		}
	})
	if s := r.seq.ChangeSeq(); s != 1 {
		t.Fatalf("sequence after commit = %d, want 1", s)
	}

	errRollback := errors.New("roll back")
	err := db.Transact(r.ctx, r.f.DB, func(ctx context.Context, tx *gorm.DB) error {
		if _, err := r.runner.Run(ctx, tx, writing("rolled-back", projectA)); err != nil {
			return err
		}
		return errRollback
	})
	if !errors.Is(err, errRollback) {
		t.Fatalf("rolled-back transaction = %v, want %v", err, errRollback)
	}
	if s := r.seq.ChangeSeq(); s != 1 {
		t.Fatalf("sequence after rollback = %d, want 1", s)
	}
	if n := r.latest(t, r.f.DB); n != 1 {
		t.Fatalf("latest change after rollback = %d, want 1", n)
	}
}

// TestRunRefusesForeignTransaction checks that a transaction not opened with
// db.Transact is refused with db.ErrNoAfterCommit and nothing is written.
func TestRunRefusesForeignTransaction(t *testing.T) {
	r := newRig(t)
	//archtest:allow-direct-tx a transaction not opened with db.Transact must be refused
	err := r.f.DB.WithContext(r.ctx).Transaction(func(tx *gorm.DB) error {
		if _, err := r.runner.Run(r.ctx, tx, writing("foreign", projectA)); !errors.Is(err, db.ErrNoAfterCommit) {
			return fmt.Errorf("Run = %w, want an error wrapping db.ErrNoAfterCommit", err)
		}
		r.nothingWritten(t, tx)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	r.nothingWritten(t, r.f.DB)
	if s := r.seq.ChangeSeq(); s != 0 {
		t.Errorf("sequence after commit = %d, want 0", s)
	}
}

// TestRunReadsInCallerTransaction checks that two Runs in one transaction each
// load in it, the second seeing the first's rows, number their changes in
// sequence, and that the changes are visible in that transaction and to no
// other transaction until it commits.
func TestRunReadsInCallerTransaction(t *testing.T) {
	r := newRig(t)
	first := writing("first", projectA)
	first.writes.Items = append(first.writes.Items, ledger.ItemRecord{ID: "item-first-b", Kind: ledger.ItemUnit, Project: projectA})
	second := writing("second", projectB)
	readOnly := func(t *testing.T) (entries int, markers int64) {
		t.Helper()
		err := db.Transact(r.ctx, r.f.DB, func(_ context.Context, ro *gorm.DB) error {
			page, err := r.f.Log.Read(ro, StreamName, 0, 10)
			if err != nil {
				return err
			}
			entries, markers = len(page.Entries), countMarkers(t, ro)
			return nil
		}, &sql.TxOptions{ReadOnly: true})
		if err != nil {
			t.Fatalf("read-only transaction: %v", err)
		}
		return entries, markers
	}

	var callerTx *gorm.DB
	r.commit(t, func(ctx context.Context, tx *gorm.DB) {
		callerTx = tx
		a1, err := r.runner.Run(ctx, tx, first)
		if err != nil {
			t.Fatalf("first Run: %v", err)
		}
		a2, err := r.runner.Run(ctx, tx, second)
		if err != nil {
			t.Fatalf("second Run: %v", err)
		}
		if got1, got2 := numbers(a1.Changes), numbers(a2.Changes); !slices.Equal(got1, []int64{1, 2}) || !slices.Equal(got2, []int64{3}) {
			t.Fatalf("numbers = %v then %v, want [1 2] then [3]", got1, got2)
		}
		if got := r.stored(t, tx); !slices.Equal(numbers(got), []int64{1, 2, 3}) {
			t.Fatalf("changes in the caller's transaction = %v, want [1 2 3]", numbers(got))
		}
		if entries, markers := readOnly(t); entries != 0 || markers != 0 {
			t.Fatalf("read-only transaction before commit sees %d changes and %d rows, want none", entries, markers)
		}
	})

	loads := r.store.loadCalls()
	if len(loads) != 2 {
		t.Fatalf("Load called %d times, want 2", len(loads))
	}
	for i, l := range loads {
		if l.tx != callerTx {
			t.Errorf("Load %d got another handle than the caller's transaction", i+1)
		}
		if l.markers != int64(i) {
			t.Errorf("Load %d saw %d rows, want %d", i+1, l.markers, i)
		}
	}
	if entries, markers := readOnly(t); entries != 3 || markers != 2 {
		t.Fatalf("read-only transaction after commit sees %d changes and %d rows, want 3 and 2", entries, markers)
	}
	if got := markerLabels(t, r.f.DB); !slices.Equal(got, []string{"first", "second"}) {
		t.Errorf("committed markers = %v, want [first second]", got)
	}
}
