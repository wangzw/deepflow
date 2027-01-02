package store

import (
	"cmp"
	"context"
	"errors"
	"io/fs"
	"net/url"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/fstest"
	"time"

	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/catalog"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/dbtest"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/internal/store/storetest"
	"github.com/wangzw/deepflow/internal/train/migrations"
)

// testSeq is a changeseq.Seq for tests. WaitChange returns at once when the
// sequence is past seen and otherwise only when ctx ends: Bump wakes nobody.
type testSeq struct{ n atomic.Uint64 }

func (s *testSeq) ChangeSeq() uint64 { return s.n.Load() }

func (s *testSeq) WaitChange(ctx context.Context, seen uint64) (uint64, error) {
	if v := s.n.Load(); v > seen {
		return v, nil
	}
	<-ctx.Done()
	return 0, ctx.Err()
}

func (s *testSeq) Bump() { s.n.Add(1) }

var _ changeseq.Seq = (*testSeq)(nil)

// tenants is a database opened by storetest.Open and a context for each of
// two tenants, which are not registered in speed's tenant catalog.
type tenants struct {
	db     *gorm.DB
	first  context.Context
	second context.Context
}

func openTenants(t *testing.T) tenants {
	t.Helper()
	return tenants{
		db:     storetest.Open(t),
		first:  tenanttest.Enter(t, t.Context(), "tenant-one"),
		second: tenanttest.Enter(t, t.Context(), "tenant-two"),
	}
}

func insertRow[R any](t *testing.T, handle *gorm.DB, row R) {
	t.Helper()
	if err := handle.Create(&row).Error; err != nil {
		t.Fatalf("insert %T: %v", row, err)
	}
}

var schemaEpoch = time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)

type indexSpec struct {
	Name    string
	Unique  bool
	Columns []string
	Where   string
}

type foreignSpec struct {
	Table    string
	From     []string
	To       []string
	OnDelete string
}

func query(t *testing.T, handle *gorm.DB, dest any, sql string, args ...any) {
	t.Helper()
	if err := handle.Raw(sql, args...).Scan(dest).Error; err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
}

func tableIndexes(t *testing.T, handle *gorm.DB, table string) []indexSpec {
	t.Helper()
	var list []struct {
		Name    string
		Unique  bool
		Origin  string
		Partial bool
	}
	query(t, handle, &list, `SELECT name, "unique", origin, partial FROM pragma_index_list(?)`, table)
	var out []indexSpec
	for _, l := range list {
		if l.Origin == "pk" {
			continue
		}
		spec := indexSpec{Name: l.Name, Unique: l.Unique}
		query(t, handle, &spec.Columns, "SELECT name FROM pragma_index_info(?) ORDER BY seqno", l.Name)
		if l.Partial {
			var sql string
			query(t, handle, &sql, "SELECT sql FROM sqlite_master WHERE type = 'index' AND name = ?", l.Name)
			_, spec.Where, _ = strings.Cut(strings.Join(strings.Fields(sql), " "), " WHERE ")
		}
		out = append(out, spec)
	}
	slices.SortFunc(out, func(a, b indexSpec) int { return cmp.Compare(a.Name, b.Name) })
	return out
}

func tableForeignKeys(t *testing.T, handle *gorm.DB, table string) []foreignSpec {
	t.Helper()
	var list []struct {
		ID       int
		Table    string
		From     string
		To       string
		OnDelete string
	}
	query(t, handle, &list,
		`SELECT id, "table", "from", "to", on_delete FROM pragma_foreign_key_list(?) ORDER BY id, seq`, table)
	var out []foreignSpec
	for i, l := range list {
		if i == 0 || l.ID != list[i-1].ID {
			out = append(out, foreignSpec{Table: l.Table, OnDelete: l.OnDelete})
		}
		last := &out[len(out)-1]
		last.From, last.To = append(last.From, l.From), append(last.To, l.To)
	}
	return out
}

// TestMigrationSchema checks that the migrations apply on a fresh database and
// give each of train's tables its columns, its primary key, its unique,
// partial unique and plain indexes and its foreign keys, all led by
// tenant_id, that each row model maps onto exactly its table's columns and
// primary key, and that Tables lists exactly the migrated tables.
func TestMigrationSchema(t *testing.T) {
	handle := storetest.Open(t)

	var foreignKeys bool
	query(t, handle, &foreignKeys, "PRAGMA foreign_keys")
	if !foreignKeys {
		t.Fatal("foreign keys are off")
	}

	cases := []struct {
		model   any
		table   string
		columns []string
		primary []string
		indexes []indexSpec
		foreign []foreignSpec
	}{
		{&projectRow{}, "train_projects", []string{
			"tenant_id", "project_id", "params", "paused_since", "sandbox_cause", "sandbox_directory",
			"sandbox_credentials", "next_entry_seq", "next_report_number", "next_segment_number", "next_event_seq",
		}, []string{"tenant_id", "project_id"}, nil, nil},
		{&targetRow{}, "train_targets", []string{
			"tenant_id", "project_id", "target", "tip", "target_exists", "broken", "failing_commit",
			"last_passing_commit", "tip_check_retries", "waive_refused", "tip_read_key", "tip_updates", "rollback_walk",
			"check_usage", "tip_failed_checks", "landed_since_pass", "landed_while_broken", "fetched_tip",
			"fetched_against", "yield_preparation",
		}, []string{"tenant_id", "project_id", "target"}, nil, nil},
		{&entryRow{}, "train_entries", []string{
			"tenant_id", "project_id", "seq", "unit_id", "approval_id", "target", "urgent", "priority", "range_from",
			"range_to", "location", "state", "state_since", "held", "held_at", "hold_yield_pending", "blocking_since",
			"fix", "report_number", "land_as_landed_base", "build", "local_failures", "gone_reported", "submitted_at",
			"ended_at", "landed_tip_update", "restore_pending",
		}, []string{"tenant_id", "project_id", "seq"}, []indexSpec{
			{Name: "train_entries_target_state", Columns: []string{"tenant_id", "project_id", "target", "state", "seq"}},
			{Name: "train_entries_unfinished_unit", Unique: true, Columns: []string{"tenant_id", "project_id", "unit_id"}, Where: "ended_at IS NULL"},
			{Name: "train_entries_unit", Columns: []string{"tenant_id", "project_id", "unit_id", "seq"}},
		}, nil},
		{&dependencyRow{}, "train_entry_dependencies", []string{
			"tenant_id", "project_id", "entry_seq", "unit_id", "until",
		}, []string{"tenant_id", "project_id", "entry_seq", "unit_id"}, []indexSpec{
			{Name: "train_entry_dependencies_unit", Columns: []string{"tenant_id", "project_id", "unit_id"}},
		}, []foreignSpec{{
			Table: "train_entries", From: []string{"tenant_id", "project_id", "entry_seq"},
			To: []string{"tenant_id", "project_id", "seq"}, OnDelete: "CASCADE",
		}}},
		{&segmentRow{}, "train_segments", []string{
			"tenant_id", "project_id", "number", "entry_seq", "target", "position", "base", "tip", "branch",
			"branch_link", "state", "urgent", "check_request_ref", "check_request_link", "retries", "waiver_reason",
			"waiver_by", "waiver_report", "waiting_for_ahead", "landing_key", "check_key", "void_reason",
			"state_times", "build_started_at", "landing_unknown", "changed_files", "polled_at", "failed_checks",
			"retry_due",
		}, []string{"tenant_id", "project_id", "number"}, []indexSpec{
			{Name: "train_segments_entry", Columns: []string{"tenant_id", "project_id", "entry_seq"}},
			{Name: "train_segments_target_state", Columns: []string{"tenant_id", "project_id", "target", "state", "position"}},
		}, nil},
		{&checkRunRow{}, "train_check_runs", []string{
			"tenant_id", "project_id", "segment_number", "ordinal", "name", "link", "started_at", "ended_at",
		}, []string{"tenant_id", "project_id", "segment_number", "ordinal"}, nil, []foreignSpec{{
			Table: "train_segments", From: []string{"tenant_id", "project_id", "segment_number"},
			To: []string{"tenant_id", "project_id", "number"}, OnDelete: "CASCADE",
		}}},
		{&reportRow{}, "train_reports", []string{
			"tenant_id", "project_id", "number", "entry_seq", "segment_number", "kind", "reason", "evidence",
			"can_retry", "can_waive", "issued_at", "stopped_ns", "answer_kind", "answer", "answered_at",
			"stopped_since",
		}, []string{"tenant_id", "project_id", "number"}, []indexSpec{
			{Name: "train_reports_entry", Columns: []string{"tenant_id", "project_id", "entry_seq"}},
			{Name: "train_reports_unanswered_entry", Unique: true, Columns: []string{"tenant_id", "project_id", "entry_seq"}, Where: "answered_at IS NULL"},
		}, nil},
		{&actionRow{}, "train_actions", []string{
			"tenant_id", "project_id", "key", "seq", "kind", "target", "entry_seq", "segment_number", "command_id",
			"step", "payload", "result", "attempts", "next_try_at", "first_failed_at", "blocked_class",
			"blocked_directory", "blocked_credentials", "last_error", "created_at", "finished_at",
		}, []string{"tenant_id", "project_id", "key"}, []indexSpec{
			{Name: "train_actions_due", Columns: []string{"tenant_id", "project_id", "next_try_at"}, Where: "finished_at IS NULL"},
			{Name: "train_actions_entry", Columns: []string{"tenant_id", "project_id", "entry_seq"}},
			{Name: "train_actions_finished", Columns: []string{"tenant_id", "project_id", "finished_at"}},
			{Name: "train_actions_seq", Unique: true, Columns: []string{"tenant_id", "project_id", "seq"}},
		}, nil},
		{&eventRow{}, "train_events", []string{
			"tenant_id", "project_id", "seq", "kind", "at", "entry_unit", "entry_approval", "entry_target",
			"segment_id", "segment_base", "segment_tip", "payload", "entry_seq",
		}, []string{"tenant_id", "project_id", "seq"}, nil, nil},
		{&periodRow{}, "train_unavailable_periods", []string{
			"tenant_id", "project_id", "no", "target", "reason", "started_at", "ended_at",
		}, []string{"tenant_id", "project_id", "no"}, []indexSpec{
			{Name: "train_unavailable_periods_open", Unique: true, Columns: []string{"tenant_id", "project_id", "target", "reason"}, Where: "ended_at IS NULL"},
			{Name: "train_unavailable_periods_started", Columns: []string{"tenant_id", "project_id", "started_at"}},
		}, nil},
		{&baseCheckRow{}, "train_base_checks", []string{
			"tenant_id", "project_id", "base", "command_digest", "passed", "failure_summary", "recorded_at",
		}, []string{"tenant_id", "project_id", "base", "command_digest"}, nil, nil},
	}

	var tables []string
	query(t, handle, &tables, "SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE 'train%' ORDER BY name")
	var want []string
	for _, c := range cases {
		want = append(want, c.table)
	}
	slices.Sort(want)
	if !slices.Equal(tables, want) {
		t.Fatalf("train tables = %q, want %q", tables, want)
	}
	if got := slices.Sorted(slices.Values(Tables())); !slices.Equal(got, tables) {
		t.Errorf("Tables() = %q, migrated tables = %q", got, tables)
	}

	for _, c := range cases {
		t.Run(c.table, func(t *testing.T) {
			var columns []struct {
				Name string
				Pk   int
			}
			query(t, handle, &columns, "SELECT name, pk FROM pragma_table_info(?)", c.table)
			var names []string
			primary := make([]string, len(c.primary))
			for _, col := range columns {
				names = append(names, col.Name)
				if col.Pk > 0 && col.Pk <= len(primary) {
					primary[col.Pk-1] = col.Name
				} else if col.Pk > 0 {
					t.Errorf("primary key has more columns than %q", c.primary)
				}
			}
			if !slices.Equal(primary, c.primary) {
				t.Errorf("primary key = %q, want %q", primary, c.primary)
			}
			slices.Sort(names)
			if want := slices.Sorted(slices.Values(c.columns)); !slices.Equal(names, want) {
				t.Errorf("table columns = %q, want %q", names, want)
			}
			if !slices.Contains(names, "tenant_id") || !slices.Contains(names, "project_id") {
				t.Errorf("table columns %q lack tenant_id or project_id", names)
			}

			stmt := &gorm.Statement{DB: handle}
			if err := stmt.Parse(c.model); err != nil {
				t.Fatalf("parse model: %v", err)
			}
			if stmt.Schema.Table != c.table {
				t.Errorf("model table = %q, want %q", stmt.Schema.Table, c.table)
			}
			if modelColumns := slices.Sorted(slices.Values(stmt.Schema.DBNames)); !slices.Equal(modelColumns, names) {
				t.Errorf("model columns = %q, table columns = %q", modelColumns, names)
			}
			if !slices.Equal(stmt.Schema.PrimaryFieldDBNames, c.primary) {
				t.Errorf("model primary key = %q, want %q", stmt.Schema.PrimaryFieldDBNames, c.primary)
			}

			indexes := tableIndexes(t, handle, c.table)
			if !slices.EqualFunc(indexes, c.indexes, func(a, b indexSpec) bool {
				return a.Name == b.Name && a.Unique == b.Unique && slices.Equal(a.Columns, b.Columns) && a.Where == b.Where
			}) {
				t.Errorf("indexes = %+v, want %+v", indexes, c.indexes)
			}
			if primary[0] != "tenant_id" {
				t.Errorf("primary key %q is not led by tenant_id", primary)
			}
			for _, index := range indexes {
				if index.Unique && index.Columns[0] != "tenant_id" {
					t.Errorf("unique index %s %q is not led by tenant_id", index.Name, index.Columns)
				}
			}
			if got := tableForeignKeys(t, handle, c.table); !slices.EqualFunc(got, c.foreign, func(a, b foreignSpec) bool {
				return a.Table == b.Table && slices.Equal(a.From, b.From) && slices.Equal(a.To, b.To) && a.OnDelete == b.OnDelete
			}) {
				t.Errorf("foreign keys = %+v, want %+v", got, c.foreign)
			}
		})
	}
}

// TestMigration0003KeepsRows checks that migration 0003, which rebuilds
// train_targets, train_segments and train_check_runs, keeps the rows written
// before it with every earlier column, and gives the new columns their
// defaults.
func TestMigration0003KeepsRows(t *testing.T) {
	const file = "0003_core_state_fields.sql"
	earlier := fstest.MapFS{}
	for _, name := range []string{"0001_train_tables.sql", "0002_rollback_walk_and_unknown_landing.sql"} {
		body, err := fs.ReadFile(migrations.FS, "sqlite/"+name)
		if err != nil {
			t.Fatalf("read migration %s: %v", name, err)
		}
		earlier["sqlite/"+name] = &fstest.MapFile{Data: body}
	}
	handle := dbtest.OpenWith(t, sqlitetest.Options{
		Query: url.Values{"_pragma": {"foreign_keys(1)"}}, DeclarationsOnly: true, Log: t,
	}, catalog.Module(), core.Module{Name: "train-tables", Resources: []any{db.Migrations{FS: earlier}}}).DB()
	h := handle.WithContext(tenanttest.Enter(t, t.Context(), "tenant-one"))

	target := TargetRecord{
		Project: "project-a", Target: "main", Tip: "tip", TargetExists: true, Broken: true, FailingCommit: "bad",
		LastPassingCommit: "good", TipCheckRetries: 1, WaiveRefused: true, TipReadKey: "read-1", TipUpdates: 2,
		RollbackWalk: &RollbackWalk{From: "tip", Tip: "old", Start: 2, Below: 1, First: 2},
	}
	segment := SegmentRecord{
		Project: "project-a", Number: 1, Entry: 1, Target: "main", Position: 1, Base: "base", Tip: "tip", Branch: "train/main/1",
		BranchLink: "https://git/train/main/1", State: train.SegmentChecking, Urgent: true, CheckRequestRef: "check-1",
		CheckRequestLink: "https://git/check-1", Retries: 1, WaiverReason: "flaky", WaiverBy: "run-1", WaiverReport: 2,
		WaitingForAhead: true, LandingKey: "land-1", LandingUnknown: true, CheckKey: "check-key-1",
		VoidReason: train.VoidCascaded, StateTimes: StateTimes{train.SegmentChecking: schemaEpoch}, BuildStartedAt: schemaEpoch,
		Checks: []train.CheckRun{
			{Name: "test", StartedAt: schemaEpoch, EndedAt: schemaEpoch.Add(time.Minute)}, {Name: "lint", StartedAt: schemaEpoch},
		},
	}
	oldTarget, oldSegment, oldRuns := newTargetRow(target), newSegmentRow(segment), newCheckRunRows(segment)
	for _, c := range []struct {
		row  any
		omit []string
	}{
		{&oldTarget, []string{
			"check_usage", "tip_failed_checks", "landed_since_pass", "landed_while_broken", "fetched_tip", "fetched_against",
			"yield_preparation",
		}},
		{&oldSegment, []string{"changed_files", "polled_at", "failed_checks", "retry_due"}},
		{&oldRuns, nil},
	} {
		if err := h.Omit(c.omit...).Create(c.row).Error; err != nil {
			t.Fatalf("insert %T before %s: %v", c.row, file, err)
		}
	}
	body, err := fs.ReadFile(migrations.FS, "sqlite/"+file)
	if err != nil {
		t.Fatalf("read migration %s: %v", file, err)
	}
	if err := handle.Exec(string(body)).Error; err != nil {
		t.Fatalf("migration %s: %v", file, err)
	}

	var targets []targetRow
	var segments []segmentRow
	var checks []checkRunRow
	if err := errors.Join(h.Find(&targets).Error, h.Find(&segments).Error, h.Order("ordinal").Find(&checks).Error); err != nil {
		t.Fatalf("read after %s: %v", file, err)
	}
	if len(targets) != 1 || len(segments) != 1 {
		t.Fatalf("after %s: %d targets and %d segments, want one of each", file, len(targets), len(segments))
	}
	checkRecord(t, "target after "+file, targets[0].record(), target)
	got := segments[0].record()
	got.Checks = convertSlice(checks, checkRunRow.check)
	checkRecord(t, "segment after "+file, got, segment)
}

func sampleEntry(project ids.ProjectID, seq int64, unit ids.ItemID) entryRow {
	return newEntryRow(EntryRecord{
		Project: project, Seq: seq, Unit: unit, Approval: "approval", Target: "main",
		Priority: train.PriorityNormal, Range: train.CommitRange{From: "from", To: "to"},
		State: train.EntryQueued, StateSince: schemaEpoch, SubmittedAt: schemaEpoch,
	})
}

func sampleSegment(project ids.ProjectID, number, entry int64) segmentRow {
	return newSegmentRow(SegmentRecord{
		Project: project, Number: number, Entry: entry, Target: "main", Base: "base", Tip: "tip",
		Branch: "train/main/1", State: train.SegmentAwaitingCheck, BuildStartedAt: schemaEpoch,
	})
}

func sampleReport(project ids.ProjectID, number train.ReportNumber, entry int64) reportRow {
	return newReportRow(ReportRecord{
		Project: project, Number: number, Entry: entry, Kind: train.ReportNeedsAuthor,
		Reason: train.ReasonReplayConflict, IssuedAt: schemaEpoch,
	})
}

func samplePeriod(project ids.ProjectID, no int64, target string, reason train.UnavailableReason) periodRow {
	return newPeriodRow(PeriodRecord{Project: project, No: no, Target: target, Reason: reason, StartedAt: schemaEpoch})
}

// TestOpenRecordUniqueness checks that the database refuses a second
// unfinished entry of one unit, a second unanswered report of one entry and a
// second open period of one target and reason, and accepts each once the
// first is closed, and in another tenant at any time.
func TestOpenRecordUniqueness(t *testing.T) {
	tn := openTenants(t)
	first, second := tn.db.WithContext(tn.first), tn.db.WithContext(tn.second)
	project := ids.New[ids.ProjectID]()
	closedAt := schemaEpoch.Add(time.Hour)

	// row(n) is the n-th row with the same open-record key; close closes row 1.
	cases := []struct {
		name  string
		row   func(n int64) any
		close func(*gorm.DB) *gorm.DB
	}{
		{
			name: "unfinished entry of a unit",
			row:  func(n int64) any { return ptr(sampleEntry(project, n, "unit-b")) },
			close: func(h *gorm.DB) *gorm.DB {
				return h.Model(&entryRow{}).Where("project_id = ? AND seq = ?", project, 1).Update("ended_at", closedAt)
			},
		},
		{
			name: "unanswered report of an entry",
			row:  func(n int64) any { return ptr(sampleReport(project, train.ReportNumber(n), 7)) },
			close: func(h *gorm.DB) *gorm.DB {
				return h.Model(&reportRow{}).Where("project_id = ? AND number = ?", project, 1).
					Updates(map[string]any{"answer_kind": train.AnswerRetry, "answered_at": closedAt})
			},
		},
		{
			name: "open period of a target and reason",
			row:  func(n int64) any { return ptr(samplePeriod(project, n, "main", train.UnavailableBroken)) },
			close: func(h *gorm.DB) *gorm.DB {
				return h.Model(&periodRow{}).Where("project_id = ? AND no = ?", project, 1).Update("ended_at", closedAt)
			},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if err := first.Create(c.row(1)).Error; err != nil {
				t.Fatalf("first row: %v", err)
			}
			if err := second.Create(c.row(1)).Error; err != nil {
				t.Errorf("the same row in another tenant: %v", err)
			}
			if err := first.Create(c.row(2)).Error; !errors.Is(err, gorm.ErrDuplicatedKey) {
				t.Errorf("second open row: error %v, want gorm.ErrDuplicatedKey", err)
			}
			if err := c.close(first).Error; err != nil {
				t.Fatalf("close the first row: %v", err)
			}
			if err := first.Create(c.row(2)).Error; err != nil {
				t.Errorf("second row after the first closed: %v", err)
			}
			if err := first.Create(c.row(3)).Error; !errors.Is(err, gorm.ErrDuplicatedKey) {
				t.Errorf("third open row beside the second: error %v, want gorm.ErrDuplicatedKey", err)
			}
		})
	}
}

// TestChildRowForeignKeys checks that the database refuses a dependency whose
// entry and a check run whose segment does not exist in the row's own tenant,
// and that deleting an entry or a segment deletes its child rows.
func TestChildRowForeignKeys(t *testing.T) {
	tn := openTenants(t)
	first, second := tn.db.WithContext(tn.first), tn.db.WithContext(tn.second)
	project := ids.New[ids.ProjectID]()
	dependency := func(entry int64) *dependencyRow {
		return &dependencyRow{ProjectID: project, EntrySeq: entry, UnitID: "unit-dep", Until: train.StepLanded}
	}
	checkRun := func(segment int64) *checkRunRow {
		return &checkRunRow{ProjectID: project, SegmentNumber: segment, Ordinal: 1, Name: "lint", StartedAt: schemaEpoch}
	}

	insertRow(t, first, sampleEntry(project, 1, "unit-a"))
	insertRow(t, first, sampleSegment(project, 1, 1))
	for _, c := range []struct {
		name   string
		handle *gorm.DB
		row    any
	}{
		{"a dependency of an entry that does not exist", first, dependency(2)},
		{"a dependency of another tenant's entry", second, dependency(1)},
		{"a dependency of another project's entry", first, &dependencyRow{ProjectID: ids.New[ids.ProjectID](), EntrySeq: 1, UnitID: "unit-dep", Until: train.StepBoarded}},
		{"a check run of a segment that does not exist", first, checkRun(2)},
		{"a check run of another tenant's segment", second, checkRun(1)},
	} {
		if err := c.handle.Create(c.row).Error; !errors.Is(err, gorm.ErrForeignKeyViolated) {
			t.Errorf("%s: error %v, want gorm.ErrForeignKeyViolated", c.name, err)
		}
	}

	insertRow(t, first, dependency(1))
	insertRow(t, first, dependencyRow{ProjectID: project, EntrySeq: 1, UnitID: "unit-other", Until: train.StepBoarded})
	insertRow(t, first, checkRun(1))
	if err := first.Delete(&entryRow{}, "project_id = ? AND seq = ?", project, 1).Error; err != nil {
		t.Fatalf("delete the entry: %v", err)
	}
	if err := first.Delete(&segmentRow{}, "project_id = ? AND number = ?", project, 1).Error; err != nil {
		t.Fatalf("delete the segment: %v", err)
	}
	for _, model := range []any{&dependencyRow{}, &checkRunRow{}} {
		var n int64
		if err := first.Model(model).Count(&n).Error; err != nil {
			t.Fatalf("count %T: %v", model, err)
		}
		if n != 0 {
			t.Errorf("%d %T rows remain after their parent was deleted, want 0", n, model)
		}
	}
}

// TestTablesTenantScoped checks that a row of every train table written in one
// tenant is invisible in another, and that reading or writing any of them
// without a tenant in the context is refused.
func TestTablesTenantScoped(t *testing.T) {
	tn := openTenants(t)
	project := ids.New[ids.ProjectID]()
	event, err := newEventRow(train.Event{
		Project: project, Seq: 1, Kind: train.EventYielded, At: schemaEpoch,
		Payload: train.YieldedPayload{Cause: train.YieldHold},
	})
	if err != nil {
		t.Fatalf("event row: %v", err)
	}
	rows := []struct {
		row   func() any
		model any
	}{
		{func() any { return ptr(newProjectRow(ProjectRecord{Project: project, Params: train.DefaultParams()})) }, &projectRow{}},
		{func() any { return &targetRow{ProjectID: project, Target: "main"} }, &targetRow{}},
		{func() any { return ptr(sampleEntry(project, 1, "unit-a")) }, &entryRow{}},
		{func() any {
			return &dependencyRow{ProjectID: project, EntrySeq: 1, UnitID: "unit-dep", Until: train.StepLanded}
		}, &dependencyRow{}},
		{func() any { return ptr(sampleSegment(project, 1, 1)) }, &segmentRow{}},
		{func() any {
			return &checkRunRow{ProjectID: project, SegmentNumber: 1, Ordinal: 1, Name: "lint", StartedAt: schemaEpoch}
		}, &checkRunRow{}},
		{func() any { return ptr(sampleReport(project, 1, 1)) }, &reportRow{}},
		{func() any {
			return ptr(newActionRow(ActionRecord{Project: project, Key: "key", Seq: 1, Kind: train.ActionFetch, CreatedAt: schemaEpoch}))
		}, &actionRow{}},
		{func() any { return ptr(event) }, &eventRow{}},
		{func() any { return ptr(samplePeriod(project, 1, "main", train.UnavailableFull)) }, &periodRow{}},
		{func() any {
			return &baseCheckRow{ProjectID: project, Base: "base", CommandDigest: "digest", RecordedAt: schemaEpoch}
		}, &baseCheckRow{}},
	}
	if len(rows) != len(Tables()) {
		t.Fatalf("the test covers %d tables, Tables() lists %d", len(rows), len(Tables()))
	}

	count := func(ctx context.Context, model any) (int64, error) {
		var n int64
		err := tn.db.WithContext(ctx).Model(model).Count(&n).Error
		return n, err
	}
	noTenant := t.Context()
	for _, r := range rows {
		if err := tn.db.WithContext(tn.first).Create(r.row()).Error; err != nil {
			t.Fatalf("insert %T: %v", r.model, err)
		}
	}
	for _, r := range rows {
		if n, err := count(tn.first, r.model); err != nil || n != 1 {
			t.Errorf("%T in the writing tenant: %d rows, error %v; want 1", r.model, n, err)
		}
		if n, err := count(tn.second, r.model); err != nil || n != 0 {
			t.Errorf("%T in the other tenant: %d rows, error %v; want 0", r.model, n, err)
		}
		if _, err := count(noTenant, r.model); !errors.Is(err, tenant.ErrNoTenantInContext) {
			t.Errorf("%T read without a tenant: error %v, want tenant.ErrNoTenantInContext", r.model, err)
		}
		if err := tn.db.WithContext(noTenant).Create(r.row()).Error; !errors.Is(err, tenant.ErrNoTenantInContext) {
			t.Errorf("%T written without a tenant: error %v, want tenant.ErrNoTenantInContext", r.model, err)
		}
	}
}

// TestNewConfig checks that New refuses a configuration without a database or
// a sequence and that the store reads and waits on the sequence it was given.
func TestNewConfig(t *testing.T) {
	handle, seq := new(gorm.DB), new(testSeq)
	for _, c := range []struct {
		name   string
		config Config
	}{
		{"no field", Config{}},
		{"no database", Config{Seq: seq}},
		{"no sequence", Config{DB: handle}},
	} {
		if s, err := New(c.config); !errors.Is(err, ErrInvalid) || s != nil {
			t.Errorf("New with %s: store %v, error %v; want nil, ErrInvalid", c.name, s, err)
		}
	}

	s, err := New(Config{DB: handle, Seq: seq})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if s.db != handle {
		t.Error("the store does not hold the given database")
	}
	seq.Bump()
	seq.Bump()
	if got := s.ChangeSeq(); got != 2 {
		t.Errorf("ChangeSeq() = %d, want 2", got)
	}
	if got, err := s.WaitChange(t.Context(), 1); got != 2 || err != nil {
		t.Errorf("WaitChange(1) = %d, %v; want 2, nil", got, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := s.WaitChange(ctx, 2); !errors.Is(err, context.Canceled) {
		t.Errorf("WaitChange(2) with an ended context: error %v, want context.Canceled", err)
	}
}

func ptr[T any](v T) *T { return &v }
