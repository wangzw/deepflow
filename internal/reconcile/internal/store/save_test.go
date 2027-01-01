package store

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/clock/clocktest"
	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/reconcile"
)

func (f *fixture) save(t *testing.T, r CheckResult) {
	t.Helper()
	if err := f.store.SaveCheck(f.ctx, r); err != nil {
		t.Fatalf("SaveCheck at %v: %v", r.At, err)
	}
}

func (f *fixture) allRecords(t *testing.T, ctx context.Context) []reconcile.Record {
	t.Helper()
	page, err := f.store.Records(ctx, nil, reconcile.RecordQuery{Limit: 1000})
	if err != nil {
		t.Fatalf("Records: %v", err)
	}
	return page.Records
}

// wantRecords checks that the tenant of f.ctx has exactly the records want,
// newest appearance first.
func (f *fixture) wantRecords(t *testing.T, step string, want ...reconcile.Record) {
	t.Helper()
	if got := f.allRecords(t, f.ctx); !reflect.DeepEqual(got, want) {
		t.Errorf("%s: Records = %#v, want %#v", step, got, want)
	}
}

// mark puts a known mark on the record that appeared at pos, as a user's mark
// leaves it.
func (f *fixture) mark(t *testing.T, pos uint64, k reconcile.Known) {
	t.Helper()
	err := f.db.WithContext(f.ctx).Model(&AnomalyRecordRow{}).Where("appeared_pos = ?", pos).
		Updates(map[string]any{"known_reason": k.Reason, "known_at": k.At}).Error
	if err != nil {
		t.Fatalf("marking record %d: %v", pos, err)
	}
}

// stopsDispatch returns the stored flag of the present record of key.
func (f *fixture) stopsDispatch(t *testing.T, key reconcile.CauseKey) bool {
	t.Helper()
	var row AnomalyRecordRow
	if err := f.db.WithContext(f.ctx).Where("cause_key = ? AND cleared_pos IS NULL", string(key)).Take(&row).Error; err != nil {
		t.Fatalf("reading the present record of %s: %v", key, err)
	}
	return row.StopsDispatch
}

// contents is everything the store returns for one tenant.
type contents struct {
	Current  reconcile.CurrentAnomalies
	Units    reconcile.WaitingUnits
	Records  []reconcile.Record
	Changes  reconcile.RecordChanges
	Periods  []reconcile.Period
	Alive    time.Time
	ChangeAt uint64
}

func (f *fixture) contents(t *testing.T, ctx context.Context) contents {
	t.Helper()
	var c contents
	var err error
	if c.Current, err = f.store.Current(ctx, nil); err != nil {
		t.Fatalf("Current: %v", err)
	}
	if c.Units, err = f.store.WaitingUnits(ctx, nil); err != nil {
		t.Fatalf("WaitingUnits: %v", err)
	}
	c.Records = f.allRecords(t, ctx)
	if c.Changes, err = f.store.RecordsSince(ctx, nil, 0, 1000); err != nil {
		t.Fatalf("RecordsSince: %v", err)
	}
	if c.Periods, err = f.store.Periods(ctx, nil, time.Time{}); err != nil {
		t.Fatalf("Periods: %v", err)
	}
	if c.Alive, err = f.store.LastAlive(ctx, nil); err != nil {
		t.Fatalf("LastAlive: %v", err)
	}
	c.ChangeAt = f.store.ChangeSeq()
	return c
}

// seenRecord returns the present, unknown record of the anomaly a at pos.
func seenRecord(a reconcile.Anomaly, pos uint64, appeared, lastSeen time.Time) reconcile.Record {
	return reconcile.Record{
		Key:         a.Key,
		Source:      a.Source,
		Affected:    a.Affected,
		Since:       a.Since,
		AppearedAt:  appeared,
		LastSeenAt:  lastSeen,
		AppearedPos: reconcile.Position(pos),
	}
}

func cleared(r reconcile.Record, pos uint64, when time.Time) reconcile.Record {
	r.ClearedAt = ptr(when)
	r.ClearedPos = reconcile.Position(pos)
	return r
}

func appearedChange(r reconcile.Record) reconcile.RecordChange {
	return reconcile.RecordChange{Pos: r.AppearedPos, Kind: reconcile.RecordAppeared, Record: r}
}

func clearedChange(r reconcile.Record) reconcile.RecordChange {
	return reconcile.RecordChange{Pos: r.ClearedPos, Kind: reconcile.RecordCleared, Record: r}
}

// TestApplyCheckLifecycle checks that a record appears when a check first
// finds its anomaly, is updated in place while later checks find it, keeping
// the user's mark, clears when a check no longer finds it, and that a new
// appearance is a new record without the mark; positions go to appearances,
// then clearings, each in key order, and strictly increase.
func TestApplyCheckLifecycle(t *testing.T) {
	f := newFixture(t)
	key := mustKey(t)
	credA, credB := key(reconcile.CredentialKey("a")), key(reconcile.CredentialKey("b"))
	fa, fb := finding(credA, 2, item("a")), finding(credB, 1, item("b"))

	f.save(t, CheckResult{At: at(10), Found: []reconcile.Anomaly{fb, fa}})
	a := seenRecord(fa, 1, at(10), at(10))
	b := seenRecord(fb, 2, at(10), at(10))
	f.wantRecords(t, "check 1", b, a)

	mark := reconcile.Known{Reason: "rotation planned", At: at(12)}
	f.mark(t, 1, mark)

	fa2 := finding(credA, 2, item("a"), item("a2"))
	f.save(t, CheckResult{At: at(20), Found: []reconcile.Anomaly{fa2}})
	a = seenRecord(fa2, 1, at(10), at(20))
	a.Known = &mark
	b = cleared(b, 3, at(20))
	f.wantRecords(t, "check 2", b, a)

	f.save(t, CheckResult{At: at(30)})
	a = cleared(a, 4, at(30))
	f.wantRecords(t, "check 3", b, a)

	fa3 := finding(credA, 35, item("a"))
	f.save(t, CheckResult{At: at(40), Found: []reconcile.Anomaly{fa3}})
	again := seenRecord(fa3, 5, at(40), at(40))
	f.wantRecords(t, "check 4", again, b, a)

	changes, err := f.store.RecordsSince(f.ctx, nil, 0, 100)
	if err != nil {
		t.Fatalf("RecordsSince: %v", err)
	}
	want := reconcile.RecordChanges{
		Changes: []reconcile.RecordChange{appearedChange(a), appearedChange(b), clearedChange(b), clearedChange(a), appearedChange(again)},
		Last:    5,
	}
	if !reflect.DeepEqual(changes, want) {
		t.Errorf("RecordsSince(0) = %#v, want %#v", changes, want)
	}
	if got := f.store.ChangeSeq(); got != 4 {
		t.Errorf("ChangeSeq after four saved checks = %d, want 4", got)
	}
}

// TestSaveCheckReplacesResults checks that each saved check replaces the
// findings and waiting units of the one before, and that the stall records
// it carries are not stored as results.
func TestSaveCheckReplacesResults(t *testing.T) {
	f := newFixture(t)
	key := mustKey(t)
	x := finding(key(reconcile.CredentialKey("x")), 1, item("x"))
	y := finding(key(reconcile.ItemUnexplainedKey("y")), 2, item("y"))
	z := finding(key(reconcile.CredentialKey("z")), 3, item("z"))
	u1, u2, u3 := reconcile.WaitingUnit{Unit: item("u1")}, reconcile.WaitingUnit{Unit: item("u2")}, reconcile.WaitingUnit{Unit: item("u3")}
	silent := reconcile.StallFact{Key: key(reconcile.RunSilentKey("r1")), Object: run("r1"), Since: at(4)}

	steps := []struct {
		r     CheckResult
		found []reconcile.Anomaly
		units []reconcile.WaitingUnit
	}{
		{
			CheckResult{At: at(10), Found: []reconcile.Anomaly{y, x}, Waiting: []reconcile.WaitingUnit{u2, u1}, Stalls: []reconcile.StallFact{silent}},
			[]reconcile.Anomaly{x, y},
			[]reconcile.WaitingUnit{u1, u2},
		},
		{
			CheckResult{At: at(20), Found: []reconcile.Anomaly{z}, Waiting: []reconcile.WaitingUnit{u3}},
			[]reconcile.Anomaly{z},
			[]reconcile.WaitingUnit{u3},
		},
		{CheckResult{At: at(30)}, nil, nil},
	}
	for _, s := range steps {
		f.save(t, s.r)
		current, err := f.store.Current(f.ctx, nil)
		if err != nil {
			t.Fatalf("Current: %v", err)
		}
		if !current.CheckedAt.Equal(s.r.At) || len(current.Anomalies) != len(s.found) ||
			(len(s.found) > 0 && !reflect.DeepEqual(current.Anomalies, s.found)) {
			t.Errorf("Current after the check at %v = %#v, want %#v", s.r.At, current, s.found)
		}
		units, err := f.store.WaitingUnits(f.ctx, nil)
		if err != nil {
			t.Fatalf("WaitingUnits: %v", err)
		}
		if !units.CheckedAt.Equal(s.r.At) || len(units.Units) != len(s.units) ||
			(len(s.units) > 0 && !reflect.DeepEqual(units.Units, s.units)) {
			t.Errorf("WaitingUnits after the check at %v = %#v, want %#v", s.r.At, units, s.units)
		}
	}
}

// TestSaveCheckUpdatesEngineStallRecords checks that the engine's stall
// records of a check get records as findings do, merged with a finding of the
// same key, that they clear when a later check no longer carries them, and
// that a save does not clear a record that appeared after the check's time.
func TestSaveCheckUpdatesEngineStallRecords(t *testing.T) {
	f := newFixture(t)
	key := mustKey(t)
	silent := key(reconcile.RunSilentKey("r1"))
	deferred := key(reconcile.StallKey("deferred-input", "i1"))
	usage := finding(reconcile.CauseUsageLimit, 5, item("a"))
	stalls := []reconcile.StallFact{
		{Key: reconcile.CauseUsageLimit, Object: item("b"), Since: at(2), StopsDispatch: true},
		{Key: silent, Object: run("r1"), Since: at(3)},
	}

	f.save(t, CheckResult{At: at(10), Found: []reconcile.Anomaly{usage}, Stalls: stalls})
	silentRec := reconcile.Record{
		Key:         silent,
		Source:      reconcile.SourceStalledRun,
		Affected:    []reconcile.Affected{{Object: run("r1"), Since: at(3)}},
		Since:       at(3),
		AppearedAt:  at(10),
		LastSeenAt:  at(10),
		AppearedPos: 1,
	}
	usageRec := reconcile.Record{
		Key:         reconcile.CauseUsageLimit,
		Source:      reconcile.SourceStallRecord,
		Affected:    []reconcile.Affected{usage.Affected[0], {Object: item("b"), Since: at(2)}},
		Since:       at(2),
		AppearedAt:  at(10),
		LastSeenAt:  at(10),
		AppearedPos: 2,
	}
	f.wantRecords(t, "check 1", usageRec, silentRec)
	if !f.stopsDispatch(t, reconcile.CauseUsageLimit) {
		t.Error("check 1: the merged usage-limit record does not stop dispatch, want it to")
	}

	f.save(t, CheckResult{At: at(20), Found: []reconcile.Anomaly{usage}})
	silentRec = cleared(silentRec, 3, at(20))
	usageRec = seenRecord(usage, 2, at(10), at(20))
	f.wantRecords(t, "check 2", usageRec, silentRec)
	if f.stopsDispatch(t, reconcile.CauseUsageLimit) {
		t.Error("check 2: the usage-limit record of the finding alone stops dispatch, want it not to")
	}

	// A record that appeared at 30 stands for one that MarkKnown created after
	// the Snapshot of the check at 25 was read.
	f.save(t, CheckResult{At: at(30), Found: []reconcile.Anomaly{usage}, Stalls: []reconcile.StallFact{{Key: deferred, Object: item("i1"), Since: at(25)}}})
	deferredRec := reconcile.Record{
		Key:         deferred,
		Source:      reconcile.SourceStallRecord,
		Affected:    []reconcile.Affected{{Object: item("i1"), Since: at(25)}},
		Since:       at(25),
		AppearedAt:  at(30),
		LastSeenAt:  at(30),
		AppearedPos: 4,
	}
	f.save(t, CheckResult{At: at(25), Found: []reconcile.Anomaly{usage}})
	if got := f.allRecords(t, f.ctx)[0]; !reflect.DeepEqual(got, deferredRec) {
		t.Errorf("after a check older than the record: record = %#v, want it present and unchanged %#v", got, deferredRec)
	}
	f.save(t, CheckResult{At: at(40), Found: []reconcile.Anomaly{usage}})
	if got, want := f.allRecords(t, f.ctx)[0], cleared(deferredRec, 5, at(40)); !reflect.DeepEqual(got, want) {
		t.Errorf("after a later check without the stall: record = %#v, want %#v", got, want)
	}
}

// TestWaitCycleAffectedStoredWhole checks that the 60 items behind one
// wait-cycle key are stored and read back whole through Current and Records.
func TestWaitCycleAffectedStoredWhole(t *testing.T) {
	f := newFixture(t)
	key, list := cycle(t, 60)
	f.save(t, CheckResult{At: at(70), Found: []reconcile.Anomaly{{Key: key, Source: reconcile.SourceReconcile, Affected: list, Since: at(0)}}})

	current, err := f.store.Current(f.ctx, nil)
	if err != nil {
		t.Fatalf("Current: %v", err)
	}
	if len(current.Anomalies) != 1 || !reflect.DeepEqual(current.Anomalies[0].Affected, list) {
		t.Errorf("Current = %#v, want the one wait-cycle anomaly with its %d affected items", current.Anomalies, len(list))
	}
	records := f.allRecords(t, f.ctx)
	if len(records) != 1 || len(records[0].Affected) != 60 || !reflect.DeepEqual(records[0].Affected, list) {
		t.Errorf("Records = %#v, want the one wait-cycle record with its %d affected items", records, len(list))
	}
}

// TestSaveCheckRefusesInvalid checks that SaveCheck refuses a repeated key,
// an invalid key, a finding of another source, a zero time and periods of the
// wrong shape with ErrInvalidCheck, and a ctx without a tenant with speed's
// ErrNoTenantInContext, each changing nothing and leaving the sequence.
func TestSaveCheckRefusesInvalid(t *testing.T) {
	f := newFixture(t)
	key := mustKey(t)
	held := reconcile.Period{Kind: reconcile.PeriodHold, Scope: item("h"), Start: at(1)}
	f.save(t, CheckResult{
		At:      at(10),
		Found:   []reconcile.Anomaly{finding(key(reconcile.CredentialKey("gh")), 1, item("a"))},
		Waiting: []reconcile.WaitingUnit{{Unit: item("u1")}},
		Opened:  []reconcile.Period{held},
	})
	before := f.contents(t, f.ctx)

	next := finding(key(reconcile.ItemUnexplainedKey("b")), 2, item("b"))
	other := finding(key(reconcile.ItemUnexplainedKey("o")), 2, item("o"))
	other.Source = reconcile.SourceStallRecord
	invalid := next
	invalid.Key = "Not A Key"
	cases := map[string]CheckResult{
		"repeated key":                       {At: at(20), Found: []reconcile.Anomaly{next, finding(next.Key, 3, item("c"))}},
		"invalid key":                        {At: at(20), Found: []reconcile.Anomaly{invalid}},
		"empty key":                          {At: at(20), Found: []reconcile.Anomaly{{Source: reconcile.SourceReconcile}}},
		"other source":                       {At: at(20), Found: []reconcile.Anomaly{other}},
		"other source after a valid finding": {At: at(20), Found: []reconcile.Anomaly{next, other}},
		"zero time":                          {Found: []reconcile.Anomaly{next}},
		"period to open with an end":         {At: at(20), Opened: []reconcile.Period{{Kind: reconcile.PeriodHold, Scope: item("i"), Start: at(11), End: ptr(at(12))}}},
		"period to close with no end":        {At: at(20), Closed: []reconcile.Period{held}},
	}
	for name, r := range cases {
		if err := f.store.SaveCheck(f.ctx, r); !errors.Is(err, ErrInvalidCheck) {
			t.Errorf("%s: SaveCheck error = %v, want ErrInvalidCheck", name, err)
		}
	}
	if err := f.store.SaveCheck(context.Background(), CheckResult{At: at(20), Found: []reconcile.Anomaly{next}}); !errors.Is(err, tenant.ErrNoTenantInContext) {
		t.Errorf("SaveCheck without a tenant: error = %v, want ErrNoTenantInContext", err)
	}
	if after := f.contents(t, f.ctx); !reflect.DeepEqual(after, before) {
		t.Errorf("a refused save changed the store:\n got %#v\nwant %#v", after, before)
	}
}

// TestSavePeriodsOpenClose checks that a period opens unless one of its kind
// and scope is open, that a closed period ends the open one of its kind,
// scope and start or is stored as closed when there is none, that storing it
// again changes nothing, and that a period that closes and one of the same
// kind and scope that opens in one check both take effect.
func TestSavePeriodsOpenClose(t *testing.T) {
	f := newFixture(t)
	zone := time.FixedZone("east", 8*3600)
	proj := reconcile.Object{Project: project, Kind: reconcile.ObjectProject}
	hold := reconcile.Period{Kind: reconcile.PeriodHold, Scope: item("i1"), Start: at(1)}
	unreadable := reconcile.Period{Kind: reconcile.PeriodPlatformUnreadable, Scope: proj, Start: at(2)}
	wantOpen := func(step string, want ...reconcile.Period) {
		t.Helper()
		if got, err := f.store.OpenPeriods(f.ctx, nil); err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("%s: OpenPeriods = %#v, %v; want %#v", step, got, err, want)
		}
	}
	wantAll := func(step string, want ...reconcile.Period) {
		t.Helper()
		if got, err := f.store.Periods(f.ctx, nil, time.Time{}); err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("%s: Periods = %#v, %v; want %#v", step, got, err, want)
		}
	}

	f.save(t, CheckResult{At: at(10), Opened: []reconcile.Period{hold, unreadable}})
	wantOpen("open", hold, unreadable)

	f.save(t, CheckResult{At: at(20), Opened: []reconcile.Period{{Kind: reconcile.PeriodHold, Scope: item("i1"), Start: at(15)}}})
	wantOpen("repeat open", hold, unreadable)

	holdClosed := reconcile.Period{Kind: hold.Kind, Scope: hold.Scope, Start: hold.Start, End: ptr(at(25))}
	earlier := reconcile.Period{Kind: reconcile.PeriodPlatformUnreadable, Scope: proj, Start: at(0), End: ptr(at(1))}
	down := reconcile.Period{Kind: reconcile.PeriodServiceNotRunning, Start: at(3), End: ptr(at(4))}
	f.save(t, CheckResult{At: at(30), Closed: []reconcile.Period{
		{Kind: hold.Kind, Scope: hold.Scope, Start: hold.Start.In(zone), End: ptr(at(25).In(zone))},
		earlier,
		down,
	}})
	wantOpen("close", unreadable)
	wantAll("close", earlier, holdClosed, unreadable, down)

	holdAgain := reconcile.Period{Kind: hold.Kind, Scope: hold.Scope, Start: at(35)}
	f.save(t, CheckResult{At: at(40), Closed: []reconcile.Period{holdClosed, down}, Opened: []reconcile.Period{holdAgain}})
	wantAll("close again and reopen", earlier, holdClosed, unreadable, down, holdAgain)

	unreadableClosed := reconcile.Period{Kind: unreadable.Kind, Scope: proj, Start: unreadable.Start, End: ptr(at(45))}
	unreadableAgain := reconcile.Period{Kind: unreadable.Kind, Scope: proj, Start: at(45)}
	f.save(t, CheckResult{At: at(50), Closed: []reconcile.Period{unreadableClosed}, Opened: []reconcile.Period{unreadableAgain}})
	wantOpen("close and open in one check", holdAgain, unreadableAgain)
	wantAll("close and open in one check", earlier, holdClosed, unreadableClosed, down, holdAgain, unreadableAgain)
}

// TestRecordAliveWithGap checks that RecordAlive sets the alive instant,
// stores a gap as a closed period, keeps the check time, leaves the change
// sequence, and refuses a zero instant, an open gap and a ctx without a
// tenant, changing nothing.
func TestRecordAliveWithGap(t *testing.T) {
	f := newFixture(t)
	if err := f.store.RecordAlive(f.ctx, at(10), nil); err != nil {
		t.Fatalf("RecordAlive(10): %v", err)
	}
	if got := f.contents(t, f.ctx); !got.Alive.Equal(at(10)) || len(got.Periods) != 0 || !got.Current.CheckedAt.IsZero() || got.ChangeAt != 0 {
		t.Errorf("after the first alive instant: %#v, want alive at %v, no period, no check and no change", got, at(10))
	}

	f.save(t, CheckResult{At: at(12)})
	gap := reconcile.Period{Kind: reconcile.PeriodServiceNotRunning, Start: at(10), End: ptr(at(50))}
	zone := time.FixedZone("east", 8*3600)
	if err := f.store.RecordAlive(f.ctx, at(50).In(zone), &gap); err != nil {
		t.Fatalf("RecordAlive(50, gap): %v", err)
	}
	before := f.contents(t, f.ctx)
	if !reflect.DeepEqual(before.Alive, at(50)) || !reflect.DeepEqual(before.Periods, []reconcile.Period{gap}) ||
		!before.Current.CheckedAt.Equal(at(12)) || before.ChangeAt != 1 {
		t.Errorf("after the alive instant with a gap: %#v, want alive at %v, the gap, the check at %v and one change", before, at(50), at(12))
	}

	refusals := []struct {
		name string
		ctx  context.Context
		at   time.Time
		gap  *reconcile.Period
		want error
	}{
		{"zero instant", f.ctx, time.Time{}, nil, ErrInvalidCheck},
		{"open gap", f.ctx, at(60), &reconcile.Period{Kind: reconcile.PeriodServiceNotRunning, Start: at(50)}, ErrInvalidCheck},
		{"no tenant", context.Background(), at(60), nil, tenant.ErrNoTenantInContext},
	}
	for _, r := range refusals {
		if err := f.store.RecordAlive(r.ctx, r.at, r.gap); !errors.Is(err, r.want) {
			t.Errorf("%s: RecordAlive error = %v, want %v", r.name, err, r.want)
		}
	}
	if after := f.contents(t, f.ctx); !reflect.DeepEqual(after, before) {
		t.Errorf("a refused RecordAlive changed the store:\n got %#v\nwant %#v", after, before)
	}
	if got, err := f.store.LastAlive(f.other, nil); err != nil || !got.IsZero() {
		t.Errorf("LastAlive of the other tenant = %v, %v; want zero", got, err)
	}
}

// TestWaitChangeAfterCommit checks that a waiter that took the sequence
// before SaveCheck wakes once the save has committed and reads its
// anomalies, and that a refused or failed save leaves the sequence and the
// stored check.
func TestWaitChangeAfterCommit(t *testing.T) {
	f := newFixture(t)
	s, err := New(Config{DB: f.db, Seq: changeseq.New(), Stalls: f.stalls, Clock: clocktest.New(t0)})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	key := mustKey(t)
	cred := finding(key(reconcile.CredentialKey("gh")), 1, item("a"))

	type woken struct {
		seq     uint64
		current reconcile.CurrentAnomalies
		err     error
	}
	ctx, cancel := context.WithTimeout(f.ctx, time.Minute)
	defer cancel()
	seen := s.ChangeSeq()
	wake := make(chan woken, 1)
	go func() {
		seq, err := s.WaitChange(ctx, seen)
		if err != nil {
			wake <- woken{err: err}
			return
		}
		current, err := s.Current(f.ctx, nil)
		wake <- woken{seq: seq, current: current, err: err}
	}()

	if err := s.SaveCheck(f.ctx, CheckResult{At: at(10), Found: []reconcile.Anomaly{cred}}); err != nil {
		t.Fatalf("SaveCheck: %v", err)
	}
	w := <-wake
	want := reconcile.CurrentAnomalies{Anomalies: []reconcile.Anomaly{cred}, CheckedAt: at(10)}
	if w.err != nil || w.seq != seen+1 || !reflect.DeepEqual(w.current, want) {
		t.Errorf("the waiter woke with %d, %#v, %v; want %d, %#v", w.seq, w.current, w.err, seen+1, want)
	}

	saved := s.ChangeSeq()
	next := finding(key(reconcile.CredentialKey("other")), 2, item("b"))
	if err := s.SaveCheck(f.ctx, CheckResult{Found: []reconcile.Anomaly{next}}); !errors.Is(err, ErrInvalidCheck) {
		t.Errorf("refused SaveCheck: error = %v, want ErrInvalidCheck", err)
	}
	failing := CheckResult{At: at(20), Found: []reconcile.Anomaly{next}, Waiting: []reconcile.WaitingUnit{{Unit: item("u1")}, {Unit: item("u1")}}}
	if err := s.SaveCheck(f.ctx, failing); err == nil {
		t.Error("SaveCheck with a waiting unit listed twice succeeded, want a failure")
	}
	if got := s.ChangeSeq(); got != saved {
		t.Errorf("ChangeSeq after a refused and a failed save = %d, want %d", got, saved)
	}
	if got, err := s.Current(f.ctx, nil); err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("Current after a failed save = %#v, %v; want the saved check %#v", got, err, want)
	}
}
