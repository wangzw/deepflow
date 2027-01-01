package store

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
)

// The read tests use two projects whose ids sort in a known order and name a
// record by its project's last letter and its number, such as "a3".
const (
	projA = ids.ProjectID("project-a")
	projB = ids.ProjectID("project-b")
)

func openStore(t *testing.T) (*Store, tenants) {
	t.Helper()
	tn := openTenants(t)
	s, err := New(Config{DB: tn.db, Seq: new(testSeq)})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return s, tn
}

func minutes(n int) time.Time { return schemaEpoch.Add(time.Duration(n) * time.Minute) }

func short[N ~int64](project ids.ProjectID, number N) string {
	return fmt.Sprintf("%s%d", project[len(project)-1:], number)
}

// checkNames compares the names of the records a read returned, in order,
// with want.
func checkNames[Rec any](t *testing.T, what string, got []Rec, err error, name func(Rec) string, want ...string) {
	t.Helper()
	if err != nil {
		t.Errorf("%s: %v", what, err)
		return
	}
	if names := convertSlice(got, name); !slices.Equal(names, want) {
		t.Errorf("%s = %v, want %v", what, names, want)
	}
}

func checkRecord[Rec any](t *testing.T, what string, got, want Rec) {
	t.Helper()
	if !equalDeep(reflect.ValueOf(got), reflect.ValueOf(want)) {
		t.Errorf("%s:\n got %+v\nwant %+v", what, got, want)
	}
}

func testEntry(project ids.ProjectID, seq int64, unit ids.ItemID, target string, state train.EntryState) EntryRecord {
	return EntryRecord{
		Project: project, Seq: seq, Unit: unit, Approval: "approval", Target: target,
		Priority: train.PriorityNormal, Range: train.CommitRange{From: "from", To: "to"},
		State: state, StateSince: schemaEpoch, SubmittedAt: schemaEpoch,
	}
}

func testSegment(project ids.ProjectID, number, entry int64, target string, state train.SegmentState) SegmentRecord {
	return SegmentRecord{
		Project: project, Number: number, Entry: entry, Target: target, Base: "base", Tip: "tip",
		Branch: fmt.Sprintf("train/%s/%d", target, number), State: state, BuildStartedAt: schemaEpoch,
	}
}

func seedEntry(t *testing.T, handle *gorm.DB, e EntryRecord) {
	t.Helper()
	insertRow(t, handle, newEntryRow(e))
	for _, d := range newDependencyRows(e) {
		insertRow(t, handle, d)
	}
}

func seedSegment(t *testing.T, handle *gorm.DB, s SegmentRecord) {
	t.Helper()
	insertRow(t, handle, newSegmentRow(s))
	for _, c := range newCheckRunRows(s) {
		insertRow(t, handle, c)
	}
}

// TestProjectReadDefaults checks that a project without a row reads as the
// defaults with Known false, that a row reads back with its params, or the
// defaults when it has none, and that Projects lists the rows in id order.
func TestProjectReadDefaults(t *testing.T) {
	s, tn := openStore(t)
	h := tn.db.WithContext(tn.first)
	got, err := s.Project(tn.first, nil, "project-unknown")
	if err != nil {
		t.Fatalf("Project of an unknown project: %v", err)
	}
	checkRecord(t, "unknown project", got, ProjectRecord{
		Project: "project-unknown", Params: train.DefaultParams(),
		Counters: Counters{NextEntrySeq: 1, NextReportNumber: 1, NextSegmentNumber: 1, NextEventSeq: 1},
	})

	params := train.DefaultParams()
	params.BasicCheckCommand, params.MaxSegments = "make check", 3
	stored := ProjectRecord{
		Project: "project-z", Known: true, Params: params, PausedSince: minutes(5),
		Sandbox:  &SandboxRecord{Cause: train.SandboxCredentialsMissing, Credentials: []string{"deploy-key"}},
		Counters: Counters{NextEntrySeq: 4, NextReportNumber: 3, NextSegmentNumber: 9, NextEventSeq: 12},
	}
	insertRow(t, h, newProjectRow(stored))
	insertRow(t, h, projectRow{ProjectID: "project-y", NextEntrySeq: 2, NextReportNumber: 1, NextSegmentNumber: 1, NextEventSeq: 5})
	withoutParams := ProjectRecord{
		Project: "project-y", Known: true, Params: train.DefaultParams(),
		Counters: Counters{NextEntrySeq: 2, NextReportNumber: 1, NextSegmentNumber: 1, NextEventSeq: 5},
	}
	for _, want := range []ProjectRecord{stored, withoutParams} {
		got, err = s.Project(tn.first, nil, want.Project)
		if err != nil {
			t.Fatalf("Project(%s): %v", want.Project, err)
		}
		checkRecord(t, string(want.Project), got, want)
	}
	all, err := s.Projects(tn.first, nil)
	checkNames(t, "Projects", all, err, func(p ProjectRecord) string { return string(p.Project) }, "project-y", "project-z")
}

// TestTargetReads checks each field of TargetFilter and the order of Targets,
// an unfinished entry counting only in its own project and tenant.
func TestTargetReads(t *testing.T) {
	s, tn := openStore(t)
	h := tn.db.WithContext(tn.first)
	release := TargetRecord{
		Project: projA, Target: "release", Tip: "tip-r", TargetExists: true, Broken: true, FailingCommit: "bad",
		LastPassingCommit: "good", TipCheckRetries: 2, WaiveRefused: true, TipReadKey: "read-tip-1",
	}
	insertRow(t, h, newTargetRow(release))
	insertRow(t, h, targetRow{ProjectID: projB, Target: "main"})
	insertRow(t, h, targetRow{ProjectID: projA, Target: "main"})
	insertRow(t, h, targetRow{ProjectID: projA, Target: "dev"})
	seedEntry(t, h, testEntry(projA, 1, "unit-a", "main", train.EntryQueued))
	ended := testEntry(projA, 2, "unit-b", "dev", train.EntryLanded)
	ended.EndedAt = minutes(10)
	seedEntry(t, h, ended)
	seedEntry(t, tn.db.WithContext(tn.second), testEntry(projA, 1, "unit-a", "dev", train.EntryQueued))

	name := func(r TargetRecord) string { return fmt.Sprintf("%s/%s", r.Project[len(r.Project)-1:], r.Target) }
	for _, c := range []struct {
		name   string
		filter TargetFilter
		want   []string
	}{
		{"no filter", TargetFilter{}, []string{"a/dev", "a/main", "a/release", "b/main"}},
		{"projects", TargetFilter{Projects: []ids.ProjectID{projB}}, []string{"b/main"}},
		{"targets", TargetFilter{Targets: []string{"main"}}, []string{"a/main", "b/main"}},
		{"empty targets", TargetFilter{Targets: []string{}}, nil},
		{"with unfinished entries", TargetFilter{WithUnfinishedEntries: true}, []string{"a/main", "a/release"}},
		{"with unfinished entries of another project", TargetFilter{Projects: []ids.ProjectID{projB}, WithUnfinishedEntries: true}, nil},
	} {
		got, err := s.Targets(tn.first, nil, c.filter)
		checkNames(t, c.name, got, err, name, c.want...)
	}
	got, err := s.Targets(tn.first, nil, TargetFilter{Targets: []string{"release"}})
	if err != nil || len(got) != 1 {
		t.Fatalf("Targets(release) = %v, %v; want one record", got, err)
	}
	checkRecord(t, "release", got[0], release)
}

// TestPeriodAndBaseCheckReads checks each field of PeriodFilter and the order
// of Periods, and that BaseCheck finds a result only by its project, base and
// command digest.
func TestPeriodAndBaseCheckReads(t *testing.T) {
	s, tn := openStore(t)
	h := tn.db.WithContext(tn.first)
	periods := []PeriodRecord{
		{Project: projA, No: 1, Target: "main", Reason: train.UnavailableFull, StartedAt: minutes(180), EndedAt: minutes(240)},
		{Project: projB, No: 1, Target: "main", Reason: train.UnavailableBroken, StartedAt: minutes(30)},
		{Project: projA, No: 3, Target: "release", Reason: train.UnavailableMissing, StartedAt: minutes(300)},
		{Project: projA, No: 2, Target: "main", Reason: train.UnavailableBroken, StartedAt: minutes(0), EndedAt: minutes(120)},
		{Project: projA, No: 4, Target: "", Reason: train.UnavailablePaused, StartedAt: minutes(60)},
	}
	for _, p := range periods {
		insertRow(t, h, newPeriodRow(p))
	}

	name := func(p PeriodRecord) string { return short(p.Project, p.No) }
	for _, c := range []struct {
		name   string
		filter PeriodFilter
		want   []string
	}{
		{"no filter", PeriodFilter{}, []string{"a2", "b1", "a4", "a1", "a3"}},
		{"projects", PeriodFilter{Projects: []ids.ProjectID{projA}}, []string{"a2", "a4", "a1", "a3"}},
		{"the whole project", PeriodFilter{Targets: []string{""}}, []string{"a4"}},
		{"targets", PeriodFilter{Targets: []string{"main"}}, []string{"a2", "b1", "a1"}},
		{"reasons", PeriodFilter{Reasons: []train.UnavailableReason{train.UnavailableBroken}}, []string{"a2", "b1"}},
		{"empty reasons", PeriodFilter{Reasons: []train.UnavailableReason{}}, nil},
		{"open", PeriodFilter{Open: true}, []string{"b1", "a4", "a3"}},
		{"since", PeriodFilter{Since: minutes(120)}, []string{"b1", "a4", "a1", "a3"}},
		{"until", PeriodFilter{Until: minutes(60)}, []string{"a2", "b1"}},
		{"since and until", PeriodFilter{Since: minutes(120), Until: minutes(240)}, []string{"b1", "a4", "a1"}},
		{"combined", PeriodFilter{Projects: []ids.ProjectID{projA}, Targets: []string{"main", ""}, Open: true}, []string{"a4"}},
	} {
		got, err := s.Periods(tn.first, nil, c.filter)
		checkNames(t, c.name, got, err, name, c.want...)
	}
	got, err := s.Periods(tn.first, nil, PeriodFilter{Projects: []ids.ProjectID{projA}, Targets: []string{"main"}, Reasons: []train.UnavailableReason{train.UnavailableFull}})
	if err != nil || len(got) != 1 {
		t.Fatalf("Periods(a, main, full) = %v, %v; want one record", got, err)
	}
	checkRecord(t, "period a1", got[0], periods[0])

	result := BaseCheckRecord{Project: projA, Base: "base-1", CommandDigest: "digest-1", FailureSummary: "lint failed", RecordedAt: minutes(7)}
	insertRow(t, h, newBaseCheckRow(result))
	insertRow(t, h, newBaseCheckRow(BaseCheckRecord{Project: projA, Base: "base-1", CommandDigest: "digest-2", Passed: true, RecordedAt: minutes(8)}))
	found, ok, err := s.BaseCheck(tn.first, nil, projA, "base-1", "digest-1")
	if err != nil || !ok {
		t.Fatalf("BaseCheck(a, base-1, digest-1) = %v, %v; want a result", ok, err)
	}
	checkRecord(t, "base check", found, result)
	for _, c := range []struct {
		project ids.ProjectID
		base    train.Commit
		digest  string
	}{{projA, "base-1", "digest-3"}, {projA, "base-2", "digest-1"}, {projB, "base-1", "digest-1"}} {
		if got, ok, err := s.BaseCheck(tn.first, nil, c.project, c.base, c.digest); ok || err != nil {
			t.Errorf("BaseCheck(%s, %s, %s) = %+v, %v, %v; want none", c.project, c.base, c.digest, got, ok, err)
		}
	}
}

// namedRead is one of the store's reads of a project; read returns how many
// records and child rows it saw.
type namedRead struct {
	name string
	read func(ctx context.Context, tx *gorm.DB) (int, error)
	// seeded is what read sees after seedOneOfEach.
	seeded int
}

func count[T any](records []T, err error) (int, error) { return len(records), err }

func allReads(s *Store, project ids.ProjectID) []namedRead {
	only := []ids.ProjectID{project}
	known := func(ok bool, err error) (int, error) {
		if ok {
			return 1, err
		}
		return 0, err
	}
	return []namedRead{
		{"Project", func(ctx context.Context, tx *gorm.DB) (int, error) {
			p, err := s.Project(ctx, tx, project)
			return known(p.Known, err)
		}, 1},
		{"Projects", func(ctx context.Context, tx *gorm.DB) (int, error) { return count(s.Projects(ctx, tx)) }, 1},
		{"Targets", func(ctx context.Context, tx *gorm.DB) (int, error) {
			return count(s.Targets(ctx, tx, TargetFilter{Projects: only}))
		}, 1},
		{"Entries", func(ctx context.Context, tx *gorm.DB) (int, error) {
			entries, err := s.Entries(ctx, tx, EntryFilter{Projects: only})
			n := len(entries)
			for _, e := range entries {
				n += len(e.Dependencies)
			}
			return n, err
		}, 2},
		{"Segments", func(ctx context.Context, tx *gorm.DB) (int, error) {
			segments, err := s.Segments(ctx, tx, SegmentFilter{Projects: only})
			n := len(segments)
			for _, seg := range segments {
				n += len(seg.Checks)
			}
			return n, err
		}, 2},
		{"Reports", func(ctx context.Context, tx *gorm.DB) (int, error) {
			return count(s.Reports(ctx, tx, ReportFilter{Projects: only}))
		}, 1},
		{"Actions", func(ctx context.Context, tx *gorm.DB) (int, error) {
			return count(s.Actions(ctx, tx, ActionFilter{Projects: only}))
		}, 1},
		{"Events", func(ctx context.Context, tx *gorm.DB) (int, error) { return count(s.Events(ctx, tx, project, 0, 10)) }, 1},
		{"Periods", func(ctx context.Context, tx *gorm.DB) (int, error) {
			return count(s.Periods(ctx, tx, PeriodFilter{Projects: only}))
		}, 1},
		{"BaseCheck", func(ctx context.Context, tx *gorm.DB) (int, error) {
			_, ok, err := s.BaseCheck(ctx, tx, project, "base", "digest")
			return known(ok, err)
		}, 1},
		{"BaseChecks", func(ctx context.Context, tx *gorm.DB) (int, error) {
			return count(s.BaseChecks(ctx, tx, project, "digest", []train.Commit{"base"}))
		}, 1},
	}
}

// TestBaseChecksRead checks that BaseChecks returns the results of the
// digest on the bases named, in base order, and no result of another digest,
// base or project; that no bases read nothing, without a statement; and
// that a missing project or digest is refused with ErrInvalid. Reading in the
// caller's transaction is checked by TestReadsUseCallerTx.
func TestBaseChecksRead(t *testing.T) {
	s, tn := openStore(t)
	h := tn.db.WithContext(tn.first)
	check := func(p ids.ProjectID, base train.Commit, digest string) BaseCheckRecord {
		return BaseCheckRecord{Project: p, Base: base, CommandDigest: digest, Passed: base != "b2", RecordedAt: minutes(1)}
	}
	want := []BaseCheckRecord{check(projA, "b1", "digest-1"), check(projA, "b2", "digest-1"), check(projA, "b4", "digest-1")}
	for _, b := range []BaseCheckRecord{
		want[2], check(projA, "b3", "digest-1"), want[0], check(projA, "b1", "digest-2"), want[1], check(projB, "b1", "digest-1"),
	} {
		insertRow(t, h, newBaseCheckRow(b))
	}
	got, err := s.BaseChecks(tn.first, nil, projA, "digest-1", []train.Commit{"b4", "b2", "b5", "b1"})
	if err != nil || len(got) != len(want) {
		t.Fatalf("BaseChecks(a, digest-1, b4 b2 b5 b1) = %+v, %v; want %d results", got, err, len(want))
	}
	for i := range want {
		checkRecord(t, fmt.Sprintf("result %d", i), got[i], want[i])
	}
	for _, bases := range [][]train.Commit{nil, {}} {
		if got, err := s.BaseChecks(t.Context(), tn.db, projA, "digest-1", bases); got != nil || err != nil {
			t.Errorf("BaseChecks of %#v bases without a tenant or a transaction = %+v, %v; want nothing", bases, got, err)
		}
	}
	for _, c := range []struct {
		project ids.ProjectID
		digest  string
	}{{"", "digest-1"}, {projA, ""}} {
		if _, err := s.BaseChecks(tn.first, nil, c.project, c.digest, []train.Commit{"b1"}); !errors.Is(err, ErrInvalid) {
			t.Errorf("BaseChecks(%q, %q): %v, want ErrInvalid", c.project, c.digest, err)
		}
	}
}

// seedOneOfEach writes one row of every train table for project, with an
// entry that has one dependency and a segment that has one check run.
func seedOneOfEach(t *testing.T, handle *gorm.DB, project ids.ProjectID) {
	t.Helper()
	event, err := newEventRow(train.Event{
		Project: project, Seq: 1, Kind: train.EventYielded, At: schemaEpoch,
		Entry: &train.EntryRef{Unit: "unit-a", Approval: "approval", Target: "main"}, Payload: train.YieldedPayload{Cause: train.YieldHold},
	})
	if err != nil {
		t.Fatalf("event row: %v", err)
	}
	entry := testEntry(project, 1, "unit-a", "main", train.EntryOnTrain)
	entry.Dependencies = []train.Dependency{{Unit: "unit-dep", Until: train.StepLanded}}
	segment := testSegment(project, 1, 1, "main", train.SegmentChecking)
	segment.Checks = []train.CheckRun{{Name: "lint", StartedAt: schemaEpoch}}

	insertRow(t, handle, newProjectRow(ProjectRecord{Project: project, Params: train.DefaultParams()}))
	insertRow(t, handle, targetRow{ProjectID: project, Target: "main"})
	seedEntry(t, handle, entry)
	seedSegment(t, handle, segment)
	insertRow(t, handle, sampleReport(project, 1, 1))
	insertRow(t, handle, newActionRow(ActionRecord{Project: project, Key: "key", Seq: 1, Kind: train.ActionFetch, CreatedAt: schemaEpoch}))
	insertRow(t, handle, event)
	insertRow(t, handle, samplePeriod(project, 1, "main", train.UnavailableFull))
	insertRow(t, handle, baseCheckRow{ProjectID: project, Base: "base", CommandDigest: "digest", RecordedAt: schemaEpoch})
}

// TestReadsUseCallerTx checks that every read runs in the caller's write or
// read-only transaction when given one, seeing the transaction's own
// uncommitted writes, opens a read-only transaction of its own when given
// none, and refuses a handle that is not a transaction.
func TestReadsUseCallerTx(t *testing.T) {
	s, tn := openStore(t)
	reads := allReads(s, projA)
	rollBack := errors.New("roll back")
	writeTx := func(ctx context.Context, tx *gorm.DB) error {
		seedOneOfEach(t, tx, projA)
		for _, r := range reads {
			if n, err := r.read(ctx, tx); n != r.seeded || err != nil {
				t.Errorf("%s in the writing transaction = %d, %v; want %d", r.name, n, err, r.seeded)
			}
		}
		inTx, err := New(Config{DB: tx, Seq: new(testSeq)})
		if err != nil {
			return err
		}
		for _, r := range allReads(inTx, projA) {
			if _, err := r.read(ctx, nil); !errors.Is(err, dbtx.ErrInTransaction) {
				t.Errorf("%s without tx on a store whose database is a transaction: error %v, want dbtx.ErrInTransaction", r.name, err)
			}
		}
		return rollBack
	}
	if err := db.Transact(tn.first, tn.db, writeTx); !errors.Is(err, rollBack) {
		t.Fatalf("Transact: %v", err)
	}
	for _, r := range reads {
		if n, err := r.read(tn.first, nil); n != 0 || err != nil {
			t.Errorf("%s after the rollback = %d, %v; want 0", r.name, n, err)
		}
	}

	seedOneOfEach(t, tn.db.WithContext(tn.first), projA)
	readTx := func(ro *gorm.DB) error {
		for _, r := range reads {
			if n, err := r.read(tn.first, ro); n != r.seeded || err != nil {
				t.Errorf("%s in a read-only transaction = %d, %v; want %d", r.name, n, err, r.seeded)
			}
		}
		return nil
	}
	if err := dbtx.ReadOnly(tn.first, tn.db, nil, readTx); err != nil {
		t.Fatalf("ReadOnly: %v", err)
	}
	for _, r := range reads {
		if n, err := r.read(tn.first, nil); n != r.seeded || err != nil {
			t.Errorf("%s in its own transaction = %d, %v; want %d", r.name, n, err, r.seeded)
		}
		if _, err := r.read(tn.first, tn.db); !errors.Is(err, dbtx.ErrNotTransaction) {
			t.Errorf("%s with a handle that is not a transaction: error %v, want dbtx.ErrNotTransaction", r.name, err)
		}
	}
}

// TestReadsRequireTenant checks that every read without a tenant in its
// context fails with tenant.ErrNoTenantInContext.
func TestReadsRequireTenant(t *testing.T) {
	s, tn := openStore(t)
	seedOneOfEach(t, tn.db.WithContext(tn.first), projA)
	for _, r := range allReads(s, projA) {
		if _, err := r.read(t.Context(), nil); !errors.Is(err, tenant.ErrNoTenantInContext) {
			t.Errorf("%s without a tenant: error %v, want tenant.ErrNoTenantInContext", r.name, err)
		}
	}
}

// TestReadsTenantScoped checks that every read sees only its tenant's rows,
// the dependencies and check runs read with entries and segments included,
// when the other tenant holds rows with the same keys.
func TestReadsTenantScoped(t *testing.T) {
	s, tn := openStore(t)
	seedOneOfEach(t, tn.db.WithContext(tn.first), projA)
	other := tn.db.WithContext(tn.second)
	entry := testEntry(projA, 1, "unit-a", "main", train.EntryOnTrain)
	entry.Dependencies = []train.Dependency{{Unit: "unit-x", Until: train.StepBoarded}, {Unit: "unit-y", Until: train.StepLanded}}
	seedEntry(t, other, entry)
	segment := testSegment(projA, 1, 1, "main", train.SegmentChecking)
	segment.Checks = []train.CheckRun{{Name: "unit", StartedAt: schemaEpoch}, {Name: "race", StartedAt: schemaEpoch}}
	seedSegment(t, other, segment)

	inOther := map[string]int{"Entries": 3, "Segments": 3}
	for _, r := range allReads(s, projA) {
		if n, err := r.read(tn.first, nil); n != r.seeded || err != nil {
			t.Errorf("%s in the first tenant = %d, %v; want %d", r.name, n, err, r.seeded)
		}
		if n, err := r.read(tn.second, nil); n != inOther[r.name] || err != nil {
			t.Errorf("%s in the second tenant = %d, %v; want %d", r.name, n, err, inOther[r.name])
		}
	}
}
