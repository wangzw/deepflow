package store

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/vislake/speed/pkg/clock/clocktest"
	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/reconcile"
)

// markFixture returns a fixture whose store reads the time from the returned
// clock.
func markFixture(t *testing.T) (*fixture, *clocktest.Manual) {
	t.Helper()
	f := newFixture(t)
	clk := clocktest.New(t0)
	s, err := New(Config{DB: f.db, Seq: newCounter(), Stalls: f.stalls, Clock: clk})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	f.store = s
	return f, clk
}

// markKnown calls MarkKnown in the tenant of f.ctx and checks its outcome.
func (f *fixture) markKnown(t *testing.T, key reconcile.CauseKey, reason string, want reconcile.MarkKnownOutcome) {
	t.Helper()
	wantResult := reconcile.MarkKnownResult{Applied: want != reconcile.NoSuchAnomaly, Outcome: want}
	if got, err := f.store.MarkKnown(f.ctx, key, reason); err != nil || got != wantResult {
		t.Fatalf("MarkKnown(%s, %q) = %#v, %v; want %#v", key, reason, got, err, wantResult)
	}
}

// row returns the stored row of the record that appeared at pos.
func (f *fixture) row(t *testing.T, pos uint64) AnomalyRecordRow {
	t.Helper()
	var row AnomalyRecordRow
	if err := f.db.WithContext(f.ctx).Where("appeared_pos = ?", pos).Take(&row).Error; err != nil {
		t.Fatalf("reading record %d: %v", pos, err)
	}
	return row
}

func known(reason string, minutes int) *reconcile.Known {
	return &reconcile.Known{Reason: reason, At: at(minutes)}
}

// TestMarkKnown checks that MarkKnown marks a present record with the trimmed
// reason and the clock's time, changes no other column and gives out no
// position, and that Current then lists the anomaly as known.
func TestMarkKnown(t *testing.T) {
	f, clk := markFixture(t)
	cred := finding(mustKey(t)(reconcile.CredentialKey("gh")), 1, item("a"))
	f.save(t, CheckResult{At: at(10), Found: []reconcile.Anomaly{cred}})
	before := f.row(t, 1)

	clk.Set(at(12))
	f.markKnown(t, cred.Key, " \trotation planned\n ", reconcile.MarkedKnown)

	got := f.row(t, 1)
	if got.KnownReason == nil || *got.KnownReason != "rotation planned" || got.KnownAt == nil || !got.KnownAt.Equal(at(12)) {
		t.Errorf("stored mark = %v, %v; want %q at %v", got.KnownReason, got.KnownAt, "rotation planned", at(12))
	}
	got.KnownReason, got.KnownAt = nil, nil
	if !reflect.DeepEqual(got, before) {
		t.Errorf("MarkKnown changed other columns: %#v, want %#v", got, before)
	}
	marked := cred
	marked.Known = known("rotation planned", 12)
	if got, err := f.store.Current(f.ctx, nil); err != nil || !reflect.DeepEqual(got.Anomalies, []reconcile.Anomaly{marked}) {
		t.Errorf("Current = %#v, %v; want %#v", got.Anomalies, err, marked)
	}
	if got, err := f.store.RecordsSince(f.ctx, nil, 0, 10); err != nil || got.Last != 1 {
		t.Errorf("RecordsSince(0) = %#v, %v; want the one appearance at 1", got, err)
	}
}

// TestMarkKnownUpdatesReason checks that marking a known anomaly again
// replaces the reason and the time and reports ReasonUpdated.
func TestMarkKnownUpdatesReason(t *testing.T) {
	f, clk := markFixture(t)
	cred := finding(mustKey(t)(reconcile.CredentialKey("gh")), 1, item("a"))
	f.save(t, CheckResult{At: at(10), Found: []reconcile.Anomaly{cred}})

	clk.Set(at(12))
	f.markKnown(t, cred.Key, "first", reconcile.MarkedKnown)
	clk.Set(at(15))
	f.markKnown(t, cred.Key, "  second  ", reconcile.ReasonUpdated)
	f.wantRecords(t, "after the second mark", knownRecord(seenRecord(cred, 1, at(10), at(10)), "second", 15))
	f.markKnown(t, cred.Key, "second", reconcile.ReasonUpdated)
	f.wantRecords(t, "after the same mark again", knownRecord(seenRecord(cred, 1, at(10), at(10)), "second", 15))
}

func knownRecord(r reconcile.Record, reason string, minutes int) reconcile.Record {
	r.Known = known(reason, minutes)
	return r
}

// TestMarkKnownCreatesRecordForUncheckedStall checks that marking an engine
// stall the last check has not seen creates its known record at once from the
// stall facts with its key, and that the next check keeps the record and the
// mark.
func TestMarkKnownCreatesRecordForUncheckedStall(t *testing.T) {
	f, clk := markFixture(t)
	key := mustKey(t)
	cred := finding(key(reconcile.CredentialKey("gh")), 1, item("a"))
	deferred := key(reconcile.StallKey("deferred-input", "i1"))
	f.save(t, CheckResult{At: at(10), Found: []reconcile.Anomaly{cred}})

	facts := []reconcile.StallFact{
		{Key: key(reconcile.RunSilentKey("r1")), Object: run("r1"), Since: at(5)},
		{Key: deferred, Object: item("i1"), Since: at(11), StopsDispatch: true},
		{Key: deferred, Object: item("i2"), Since: at(9)},
	}
	f.stalls.Result = facts
	clk.Set(at(12))
	f.markKnown(t, deferred, "input arrives tomorrow", reconcile.MarkedKnown)
	if txs := f.stalls.Txs(); len(txs) != 1 || txs[0] == nil {
		t.Errorf("the stall source received %v, want MarkKnown's transaction", txs)
	}

	rec := reconcile.Record{
		Key:         deferred,
		Source:      reconcile.SourceStallRecord,
		Affected:    []reconcile.Affected{{Object: item("i1"), Since: at(11)}, {Object: item("i2"), Since: at(9)}},
		Since:       at(9),
		AppearedAt:  at(12),
		LastSeenAt:  at(12),
		AppearedPos: 2,
		Known:       known("input arrives tomorrow", 12),
	}
	first := seenRecord(cred, 1, at(10), at(10))
	f.wantRecords(t, "after the mark", rec, first)
	if !f.stopsDispatch(t, deferred) {
		t.Error("the created record does not stop dispatch, want it to as its stall fact does")
	}
	changes, err := f.store.RecordsSince(f.ctx, nil, 1, 10)
	if want := (reconcile.RecordChanges{Changes: []reconcile.RecordChange{appearedChange(rec)}, Last: 2}); err != nil || !reflect.DeepEqual(changes, want) {
		t.Errorf("RecordsSince(1) = %#v, %v; want %#v", changes, err, want)
	}

	f.save(t, CheckResult{At: at(20), Found: []reconcile.Anomaly{cred}, Stalls: facts[1:]})
	rec.LastSeenAt = at(20)
	f.wantRecords(t, "after the next check", rec, seenRecord(cred, 1, at(10), at(20)))
}

// TestMarkKnownAfterClearIsNoSuchAnomaly checks that an anomaly whose record
// has cleared, or that was never present, is NoSuchAnomaly and leaves no mark,
// and that a new appearance of the cause is not known.
func TestMarkKnownAfterClearIsNoSuchAnomaly(t *testing.T) {
	f, _ := markFixture(t)
	key := mustKey(t)
	cred := finding(key(reconcile.CredentialKey("gh")), 1, item("a"))
	f.save(t, CheckResult{At: at(10), Found: []reconcile.Anomaly{cred}})
	f.save(t, CheckResult{At: at(20)})
	gone := cleared(seenRecord(cred, 1, at(10), at(10)), 2, at(20))

	f.markKnown(t, cred.Key, "too late", reconcile.NoSuchAnomaly)
	f.markKnown(t, key(reconcile.CredentialKey("never")), "nothing here", reconcile.NoSuchAnomaly)
	f.wantRecords(t, "after marking a cleared anomaly", gone)

	f.save(t, CheckResult{At: at(30), Found: []reconcile.Anomaly{cred}})
	f.wantRecords(t, "after the cause appears again", seenRecord(cred, 3, at(30), at(30)), gone)
}

// TestSaveDoesNotOverwriteKnown checks that a mark made after a check read
// its Snapshot survives that check's save, which still updates the record,
// and that a save committed before a mark does not prevent it.
func TestSaveDoesNotOverwriteKnown(t *testing.T) {
	f, clk := markFixture(t)
	key := mustKey(t)
	credA := finding(key(reconcile.CredentialKey("a")), 1, item("a"))
	credB := finding(key(reconcile.CredentialKey("b")), 2, item("b"))
	f.save(t, CheckResult{At: at(10), Found: []reconcile.Anomaly{credA}})

	clk.Set(at(22))
	f.markKnown(t, credA.Key, "rotation planned", reconcile.MarkedKnown)
	moreA := finding(credA.Key, 1, item("a"), item("a2"))
	f.save(t, CheckResult{At: at(20), Found: []reconcile.Anomaly{moreA}})
	a := knownRecord(seenRecord(moreA, 1, at(10), at(20)), "rotation planned", 22)
	f.wantRecords(t, "after the save of the older Snapshot", a)

	f.save(t, CheckResult{At: at(30), Found: []reconcile.Anomaly{moreA, credB}})
	clk.Set(at(32))
	f.markKnown(t, credB.Key, "expected", reconcile.MarkedKnown)
	a.LastSeenAt = at(30)
	f.wantRecords(t, "after a mark following a save", knownRecord(seenRecord(credB, 2, at(30), at(30)), "expected", 32), a)
}

// TestSaveKeepsRecordMarkedAfterSnapshot checks that a save whose check time
// precedes a record MarkKnown created does not clear it although its stall
// is missing from the save, and that the following check clears it when the
// stall is gone.
func TestSaveKeepsRecordMarkedAfterSnapshot(t *testing.T) {
	f, clk := markFixture(t)
	deferred := mustKey(t)(reconcile.StallKey("deferred-input", "i1"))
	f.save(t, CheckResult{At: at(10)})

	f.stalls.Result = []reconcile.StallFact{{Key: deferred, Object: item("i1"), Since: at(19)}}
	clk.Set(at(21))
	f.markKnown(t, deferred, "input arrives tomorrow", reconcile.MarkedKnown)
	rec := reconcile.Record{
		Key:         deferred,
		Source:      reconcile.SourceStallRecord,
		Affected:    []reconcile.Affected{{Object: item("i1"), Since: at(19)}},
		Since:       at(19),
		AppearedAt:  at(21),
		LastSeenAt:  at(21),
		AppearedPos: 1,
		Known:       known("input arrives tomorrow", 21),
	}
	f.save(t, CheckResult{At: at(20)})
	f.wantRecords(t, "after the save of the Snapshot taken before the mark", rec)

	f.stalls.Result = nil
	f.save(t, CheckResult{At: at(30)})
	f.wantRecords(t, "after the following check", cleared(rec, 2, at(30)))
}

// TestMarkKnownValidation checks that MarkKnown refuses a key that does not
// parse, a blank reason and one longer than 2,000 bytes before any
// transaction, and a ctx without a tenant with speed's ErrNoTenantInContext,
// changing nothing; a reason of 2,000 bytes is accepted.
func TestMarkKnownValidation(t *testing.T) {
	f, _ := markFixture(t)
	cred := finding(mustKey(t)(reconcile.CredentialKey("gh")), 1, item("a"))
	f.save(t, CheckResult{At: at(10), Found: []reconcile.Anomaly{cred}})
	before := f.contents(t, f.ctx)

	cases := []struct {
		name   string
		ctx    context.Context
		key    reconcile.CauseKey
		reason string
		want   error
	}{
		{"invalid key", f.ctx, "Not A Key", "reason", reconcile.ErrInvalidCauseKey},
		{"empty key", f.ctx, "", "reason", reconcile.ErrInvalidCauseKey},
		{"empty reason", f.ctx, cred.Key, "", reconcile.ErrInvalidReason},
		{"blank reason", f.ctx, cred.Key, " \t\n ", reconcile.ErrInvalidReason},
		{"2,001 bytes", f.ctx, cred.Key, strings.Repeat("x", 2001), reconcile.ErrInvalidReason},
		{"1,001 two-byte runes", f.ctx, cred.Key, strings.Repeat("é", 1001), reconcile.ErrInvalidReason},
		{"no tenant", context.Background(), cred.Key, "reason", tenant.ErrNoTenantInContext},
	}
	for _, c := range cases {
		if got, err := f.store.MarkKnown(c.ctx, c.key, c.reason); !errors.Is(err, c.want) || got != (reconcile.MarkKnownResult{}) {
			t.Errorf("%s: MarkKnown = %#v, %v; want the zero result and %v", c.name, got, err, c.want)
		}
	}
	if after := f.contents(t, f.ctx); !reflect.DeepEqual(after, before) {
		t.Errorf("a refused MarkKnown changed the store:\n got %#v\nwant %#v", after, before)
	}
	f.markKnown(t, cred.Key, strings.Repeat("é", 1000), reconcile.MarkedKnown)
}

// TestMarkKnownReasonCapCountsPadding checks that the 2,000-byte cap
// measures the reason as given: letters padded with spaces to 2,001 bytes
// are refused, and padded to exactly 2,000 bytes they are accepted and
// stored trimmed.
func TestMarkKnownReasonCapCountsPadding(t *testing.T) {
	f, _ := markFixture(t)
	cred := finding(mustKey(t)(reconcile.CredentialKey("gh")), 1, item("a"))
	f.save(t, CheckResult{At: at(10), Found: []reconcile.Anomaly{cred}})
	letters := strings.Repeat("x", 1990)

	over := letters + strings.Repeat(" ", 11)
	if got, err := f.store.MarkKnown(f.ctx, cred.Key, over); !errors.Is(err, reconcile.ErrInvalidReason) || got != (reconcile.MarkKnownResult{}) {
		t.Errorf("MarkKnown with %d bytes: %#v, %v; want the zero result and ErrInvalidReason", len(over), got, err)
	}
	if got := f.row(t, 1); got.KnownReason != nil {
		t.Errorf("a refused reason was stored: %q", *got.KnownReason)
	}

	exact := letters + strings.Repeat(" ", 10)
	f.markKnown(t, cred.Key, exact, reconcile.MarkedKnown)
	if got := f.row(t, 1); got.KnownReason == nil || *got.KnownReason != letters {
		t.Errorf("stored reason = %v, want the %d letters trimmed", got.KnownReason, len(letters))
	}
}

// TestMarkKnownBumpsOnlyWhenApplied checks that the change sequence rises
// after each applied mark, and not for NoSuchAnomaly, a refused call or a
// stall source that fails, which also writes nothing.
func TestMarkKnownBumpsOnlyWhenApplied(t *testing.T) {
	f, _ := markFixture(t)
	key := mustKey(t)
	cred := finding(key(reconcile.CredentialKey("gh")), 1, item("a"))
	deferred := key(reconcile.StallKey("deferred-input", "i1"))
	f.save(t, CheckResult{At: at(10), Found: []reconcile.Anomaly{cred}})
	wantSeq := func(step string, want uint64) {
		t.Helper()
		if got := f.store.ChangeSeq(); got != want {
			t.Errorf("%s: ChangeSeq = %d, want %d", step, got, want)
		}
	}
	wantSeq("after the check", 1)

	f.markKnown(t, cred.Key, "first", reconcile.MarkedKnown)
	wantSeq("after marking", 2)
	f.markKnown(t, cred.Key, "second", reconcile.ReasonUpdated)
	wantSeq("after updating the reason", 3)
	f.markKnown(t, deferred, "absent", reconcile.NoSuchAnomaly)
	if _, err := f.store.MarkKnown(f.ctx, cred.Key, " "); !errors.Is(err, reconcile.ErrInvalidReason) {
		t.Errorf("MarkKnown with a blank reason: error = %v, want ErrInvalidReason", err)
	}
	wantSeq("after NoSuchAnomaly and a refusal", 3)

	f.stalls.Result = []reconcile.StallFact{{Key: deferred, Object: item("i1"), Since: at(11)}}
	before := f.contents(t, f.ctx)
	flowDown := errors.New("flow is down")
	f.stalls.Err = flowDown
	if _, err := f.store.MarkKnown(f.ctx, deferred, "waiting"); !errors.Is(err, flowDown) {
		t.Errorf("MarkKnown with a failing stall source: error = %v, want %v", err, flowDown)
	}
	f.stalls.Err = nil
	if after := f.contents(t, f.ctx); !reflect.DeepEqual(after, before) {
		t.Errorf("a failed MarkKnown changed the store:\n got %#v\nwant %#v", after, before)
	}
	f.markKnown(t, deferred, "waiting", reconcile.MarkedKnown)
	wantSeq("after creating a record", 4)
}

// TestStoreSatisfiesService checks that Store answers each method of
// reconcile.Service through the interface.
func TestStoreSatisfiesService(t *testing.T) {
	f, _ := markFixture(t)
	var svc reconcile.Service = f.store
	cred := finding(mustKey(t)(reconcile.CredentialKey("gh")), 1, item("a"))
	unit := reconcile.WaitingUnit{Unit: item("u1")}
	f.save(t, CheckResult{At: at(10), Found: []reconcile.Anomaly{cred}, Waiting: []reconcile.WaitingUnit{unit}})
	rec := seenRecord(cred, 1, at(10), at(10))

	if got := svc.ChangeSeq(); got != 1 {
		t.Errorf("ChangeSeq = %d, want 1", got)
	}
	if got, err := svc.WaitChange(f.ctx, 0); got != 1 || err != nil {
		t.Errorf("WaitChange(0) = %d, %v; want 1", got, err)
	}
	if got, err := svc.Current(f.ctx, nil); err != nil || !reflect.DeepEqual(got, reconcile.CurrentAnomalies{Anomalies: []reconcile.Anomaly{cred}, CheckedAt: at(10)}) {
		t.Errorf("Current = %#v, %v", got, err)
	}
	if got, err := svc.WaitingUnits(f.ctx, nil); err != nil || !reflect.DeepEqual(got, reconcile.WaitingUnits{Units: []reconcile.WaitingUnit{unit}, CheckedAt: at(10)}) {
		t.Errorf("WaitingUnits = %#v, %v", got, err)
	}
	if got, err := svc.Records(f.ctx, nil, reconcile.RecordQuery{Limit: 10}); err != nil || !reflect.DeepEqual(got, reconcile.RecordPage{Records: []reconcile.Record{rec}, Total: 1}) {
		t.Errorf("Records = %#v, %v", got, err)
	}
	if got, err := svc.RecordsSince(f.ctx, nil, 0, 10); err != nil || !reflect.DeepEqual(got, reconcile.RecordChanges{Changes: []reconcile.RecordChange{appearedChange(rec)}, Last: 1}) {
		t.Errorf("RecordsSince = %#v, %v", got, err)
	}
	if got, err := svc.MarkKnown(f.ctx, cred.Key, "known"); err != nil || got != (reconcile.MarkKnownResult{Applied: true, Outcome: reconcile.MarkedKnown}) {
		t.Errorf("MarkKnown = %#v, %v", got, err)
	}
}
