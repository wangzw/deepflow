package store

import (
	"cmp"
	"context"
	"errors"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/internal/store/storetest"
)

// tenants is a database opened by storetest.Open and a context for each of two
// tenants.
type tenants struct {
	db            *gorm.DB
	first, second context.Context
}

func openTenants(t *testing.T) tenants {
	t.Helper()
	return tenants{
		db:     storetest.Open(t),
		first:  tenanttest.Enter(t, t.Context(), "tenant-one"),
		second: tenanttest.Enter(t, t.Context(), "tenant-two"),
	}
}

// counterSeq is a changeseq.Seq for tests that do not wait: WaitChange returns
// at once when the counter is past seen and otherwise only when ctx ends.
type counterSeq struct{ n atomic.Uint64 }

func (c *counterSeq) ChangeSeq() uint64 { return c.n.Load() }

func (c *counterSeq) WaitChange(ctx context.Context, seen uint64) (uint64, error) {
	if n := c.n.Load(); n > seen {
		return n, nil
	}
	<-ctx.Done()
	return 0, ctx.Err()
}

func (c *counterSeq) Bump() { c.n.Add(1) }

var epoch = time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)

func at(minute int) time.Time { return epoch.Add(time.Duration(minute) * time.Minute) }

func ptr[T any](v T) *T { return &v }

func query(t *testing.T, handle *gorm.DB, dest any, sql string, args ...any) {
	t.Helper()
	if err := handle.Raw(sql, args...).Scan(dest).Error; err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
}

type indexSpec struct {
	Name    string
	Unique  bool
	Columns []string
	Where   string
}

func key(columns ...string) []string { return append([]string{"tenant_id"}, columns...) }

func unique(name, where string, columns ...string) indexSpec {
	return indexSpec{Name: name, Unique: true, Columns: key(columns...), Where: where}
}

func plain(name, where string, columns ...string) indexSpec {
	return indexSpec{Name: name, Columns: key(columns...), Where: where}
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

type foreignSpec struct {
	Table    string
	From, To []string
	OnDelete string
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
	query(t, handle, &list, `SELECT id, "table", "from", "to", on_delete FROM pragma_foreign_key_list(?) ORDER BY id, seq`, table)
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
// create flow's 29 tables, each with tenant_id and project_id, its primary
// key, unique, partial unique and plain indexes and foreign key, every primary
// key and unique index led by tenant_id, and that each row model maps onto
// exactly its table's columns and primary key.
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
		primary []string
		indexes []indexSpec
		foreign []foreignSpec
	}{
		{&requirementRow{}, "flow_requirements", key("id"), []indexSpec{
			unique("flow_requirements_control", "", "control"),
			plain("flow_requirements_project", "", "project_id"),
		}, nil},
		{&grantRow{}, "flow_grants", key("project_id", "no"), []indexSpec{
			unique("flow_grants_control", "control <> ''", "control"),
			unique("flow_grants_id", "id <> ''", "id"),
		}, nil},
		{&directiveRow{}, "flow_directives", key("project_id", "no"), []indexSpec{
			unique("flow_directives_control", "control <> ''", "control"),
			unique("flow_directives_id", "id <> ''", "id"),
		}, nil},
		{&reportRow{}, "flow_reports", key("id"), []indexSpec{
			plain("flow_reports_from_project", "", "from_project_id"),
			plain("flow_reports_project", "", "project_id"),
		}, nil},
		{&policyRow{}, "flow_policies", key("project_id"), nil, nil},
		{&pauseRow{}, "flow_project_pauses", key("project_id", "no"), []indexSpec{
			unique("flow_project_pauses_open", "ended_at IS NULL", "project_id"),
		}, nil},
		{&dispatchStopRow{}, "flow_dispatch_stops", key("project_id", "no"), []indexSpec{
			unique("flow_dispatch_stops_open", "ended_at IS NULL", "project_id", "reason"),
		}, nil},
		{&positionRow{}, "flow_positions", key("project_id", "source"), nil, nil},
		{&inputRow{}, "flow_inputs", key("project_id", "seq"), []indexSpec{
			unique("flow_inputs_identity", "", "project_id", "kind", "identity"),
		}, nil},
		{&stallRow{}, "flow_stalls", key("project_id", "no"), []indexSpec{
			unique("flow_stalls_present", "cleared_at IS NULL", "project_id", "key"),
		}, nil},
		{&controlResultRow{}, "flow_control_results", key("id"), []indexSpec{
			unique("flow_control_results_position", "", "position"),
			plain("flow_control_results_updated", "", "project_id", "updated_at"),
		}, nil},
		{&controlRecordRow{}, "flow_control_records", key("position"), []indexSpec{
			plain("flow_control_records_control", "", "control_id", "position"),
		}, nil},
		{&actionRow{}, "flow_actions", key("key"), []indexSpec{
			unique("flow_actions_advancing", "advancing = 1 AND finished_at IS NULL", "project_id", "object_kind", "object_id"),
			plain("flow_actions_due", "finished_at IS NULL", "next_try_at"),
			plain("flow_actions_finished", "", "project_id", "finished_at"),
			plain("flow_actions_object", "", "object_kind", "object_id"),
			unique("flow_actions_seq", "", "seq"),
		}, nil},
		{&actionSequenceRow{}, "flow_action_sequences", key("project_id", "object_kind", "object_id"), nil, nil},
		{&runRecordRow{}, "flow_run_records", key("project_id", "object_kind", "object_id", "session_kind"), nil, nil},
		{&timerRow{}, "flow_timers", key("project_id", "key"), []indexSpec{
			plain("flow_timers_due", "", "due_at"),
			plain("flow_timers_object", "", "object_kind", "object_id"),
		}, nil},
		{&queueItemRow{}, "flow_queue_items", key("project_id", "no"), []indexSpec{
			plain("flow_queue_items_owner", "settled_at IS NULL", "owner_kind", "owner_id"),
		}, nil},
		{&deliveryRow{}, "flow_deliveries", key("project_id", "kind", "ref"), []indexSpec{
			plain("flow_deliveries_item", "", "item_id"),
			unique("flow_deliveries_reply_position", "reply_position > 0", "reply_position"),
			plain("flow_deliveries_session", "", "session_id"),
		}, nil},
		{&planBatchRow{}, "flow_plan_batches", key("project_id", "no"), nil, nil},
		{&batchMemberRow{}, "flow_plan_batch_members", key("project_id", "batch_no", "unit_id"), []indexSpec{
			plain("flow_plan_batch_members_unit", "", "unit_id"),
		}, []foreignSpec{{
			Table: "flow_plan_batches", From: key("project_id", "batch_no"), To: key("project_id", "no"), OnDelete: "CASCADE",
		}}},
		{&dispatchEntryRow{}, "flow_dispatch_queue", key("project_id", "no"), []indexSpec{
			unique("flow_dispatch_queue_running", "started_at IS NOT NULL AND settled_at IS NULL", "project_id"),
		}, nil},
		{&dispatcherRunRow{}, "flow_dispatcher_runs", key("project_id"), nil, nil},
		{&branchFaultRow{}, "flow_branch_faults", key("project_id", "target_branch"), nil, nil},
		{&trainUnitRow{}, "flow_train_units", key("unit_id"), []indexSpec{
			plain("flow_train_units_project", "", "project_id"),
		}, nil},
		{&trainReportRow{}, "flow_train_reports", key("project_id", "no"), []indexSpec{
			plain("flow_train_reports_unit", "", "unit_id"),
		}, nil},
		{&worktreeRow{}, "flow_worktrees", key("unit_id"), []indexSpec{
			plain("flow_worktrees_project", "", "project_id"),
		}, nil},
		{&unitRecordRow{}, "flow_unit_records", key("unit_id"), []indexSpec{
			plain("flow_unit_records_project", "", "project_id"),
			plain("flow_unit_records_urgent", "urgent_branch <> ''", "project_id", "urgent_branch"),
		}, nil},
		{&taskRecordRow{}, "flow_task_records", key("task_id"), []indexSpec{
			plain("flow_task_records_project", "", "project_id"),
		}, nil},
		{&holdMarkRow{}, "flow_hold_marks", key("hold_id"), []indexSpec{
			plain("flow_hold_marks_project", "", "project_id"),
			plain("flow_hold_marks_unit", "", "unit_id"),
		}, nil},
	}

	var tables []string
	query(t, handle, &tables, `SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE 'flow\_%' ESCAPE '\' ORDER BY name`)
	var want []string
	for _, c := range cases {
		want = append(want, c.table)
	}
	slices.Sort(want)
	if len(want) != 29 || !slices.Equal(tables, want) {
		t.Fatalf("flow tables = %q, want the 29 tables %q", tables, want)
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
				if col.Pk > len(primary) {
					t.Errorf("primary key has more columns than %q", c.primary)
				} else if col.Pk > 0 {
					primary[col.Pk-1] = col.Name
				}
			}
			if !slices.Equal(primary, c.primary) {
				t.Errorf("primary key = %q, want %q", primary, c.primary)
			}
			slices.Sort(names)
			for _, required := range []string{"tenant_id", "project_id"} {
				if !slices.Contains(names, required) {
					t.Errorf("table has no column %s", required)
				}
			}

			stmt := &gorm.Statement{DB: handle}
			if err := stmt.Parse(c.model); err != nil {
				t.Fatalf("parse model: %v", err)
			}
			if stmt.Schema.Table != c.table {
				t.Errorf("model table = %q, want %q", stmt.Schema.Table, c.table)
			}
			if got := slices.Sorted(slices.Values(stmt.Schema.DBNames)); !slices.Equal(got, names) {
				t.Errorf("model columns = %q, table columns = %q", got, names)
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
			for _, idx := range indexes {
				if idx.Unique && idx.Columns[0] != "tenant_id" {
					t.Errorf("unique index %s starts with %s, not tenant_id", idx.Name, idx.Columns[0])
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

// TestOpenRecordUniqueness checks that the database keeps one open pause per
// project, one open dispatch stop per reason, one unfinished advancing action
// per object, one present stall per key and one running dispatcher entry per
// project, accepts the rows those indexes leave out, and accepts the second
// row once the first is closed.
func TestOpenRecordUniqueness(t *testing.T) {
	tn := openTenants(t)
	handle := tn.db.WithContext(tn.first)
	project, other := ids.New[ids.ProjectID](), ids.New[ids.ProjectID]()
	unit := Object{Kind: "unit", ID: string(ids.New[ids.ItemID]())}
	action := func(key ids.IdempotencyKey, seq int64, object Object, advancing bool) *actionRow {
		return &actionRow{Action: Action{
			Key: key, Seq: seq, Project: project, Kind: "start-engineer", Object: object,
			Advancing: advancing, Status: "pending", RecordedAt: at(int(seq)),
		}}
	}
	entry := func(no int64, started *time.Time) *dispatchEntryRow {
		return &dispatchEntryRow{DispatchEntry: DispatchEntry{Project: project, No: no, Kind: "compare", CreatedAt: at(0), StartedAt: started}}
	}
	closeRow := func(model any, column, where string, arg any) func() error {
		return func() error { return handle.Model(model).Where(where, arg).Update(column, at(9)).Error }
	}

	cases := []struct {
		name          string
		first, second any
		accepted      []any
		close         func() error
	}{
		{
			name:     "pause",
			first:    &pauseRow{Pause: Pause{Project: project, No: 1, StartedAt: at(1)}},
			second:   &pauseRow{Pause: Pause{Project: project, No: 2, StartedAt: at(2)}},
			accepted: []any{&pauseRow{Pause: Pause{Project: other, No: 1, StartedAt: at(1)}}},
			close:    closeRow(&pauseRow{}, "ended_at", "project_id = ? AND no = 1", project),
		},
		{
			name:   "dispatch stop",
			first:  &dispatchStopRow{DispatchStop: DispatchStop{Project: project, No: 1, Reason: "rate-limit", StartedAt: at(1)}},
			second: &dispatchStopRow{DispatchStop: DispatchStop{Project: project, No: 2, Reason: "rate-limit", StartedAt: at(2)}},
			accepted: []any{
				&dispatchStopRow{DispatchStop: DispatchStop{Project: project, No: 3, Reason: "credential", StartedAt: at(3)}},
				&dispatchStopRow{DispatchStop: DispatchStop{Project: other, No: 1, Reason: "rate-limit", StartedAt: at(1)}},
			},
			close: closeRow(&dispatchStopRow{}, "ended_at", "project_id = ? AND no = 1", project),
		},
		{
			name:   "advancing action",
			first:  action("action-b", 1, unit, true),
			second: action("action-a", 2, unit, true),
			accepted: []any{
				action("action-c", 3, unit, false),
				action("action-d", 4, Object{Kind: "unit", ID: string(ids.New[ids.ItemID]())}, true),
			},
			close: closeRow(&actionRow{}, "finished_at", "key = ?", "action-b"),
		},
		{
			name:     "stall",
			first:    &stallRow{Stall: Stall{Project: project, No: 1, Key: "k", Kind: "deferred", RecordedAt: at(1)}},
			second:   &stallRow{Stall: Stall{Project: project, No: 2, Key: "k", Kind: "deferred", RecordedAt: at(2)}},
			accepted: []any{&stallRow{Stall: Stall{Project: project, No: 3, Key: "j", Kind: "deferred", RecordedAt: at(3)}}},
			close:    closeRow(&stallRow{}, "cleared_at", "project_id = ? AND no = 1", project),
		},
		{
			name:     "running dispatch entry",
			first:    entry(1, ptr(at(1))),
			second:   entry(2, ptr(at(2))),
			accepted: []any{entry(3, nil), entry(4, nil)},
			close:    closeRow(&dispatchEntryRow{}, "settled_at", "project_id = ? AND no = 1", project),
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if err := handle.Create(c.first).Error; err != nil {
				t.Fatalf("insert the first: %v", err)
			}
			if err := handle.Create(c.second).Error; !errors.Is(err, gorm.ErrDuplicatedKey) {
				t.Errorf("a second while the first is open: error %v, want gorm.ErrDuplicatedKey", err)
			}
			for i, row := range c.accepted {
				if err := handle.Create(row).Error; err != nil {
					t.Errorf("accepted row %d: %v", i, err)
				}
			}
			if err := c.close(); err != nil {
				t.Fatalf("close the first: %v", err)
			}
			if err := handle.Create(c.second).Error; err != nil {
				t.Errorf("the second after the first is closed: %v", err)
			}
		})
	}
}

// TestKeyUniqueness checks that the database refuses a repeated requirement,
// grant or directive control, grant or directive ID, input kind and identity
// in a project, control-result position, reply position or action seq within
// a tenant, accepts the same key in another tenant, and accepts the repeats
// the partial indexes leave out.
func TestKeyUniqueness(t *testing.T) {
	tn := openTenants(t)
	project, other := ids.New[ids.ProjectID](), ids.New[ids.ProjectID]()
	requirement := func(control ids.IdempotencyKey) any {
		return &requirementRow{Requirement: Requirement{ID: ids.New[ids.RequirementID](), Project: project, Control: control}}
	}
	grant := func(no int64, id string, control ids.IdempotencyKey) any {
		return &grantRow{Grant: Grant{ID: id, Project: project, No: no, Control: control}}
	}
	directive := func(no int64, id string, control ids.IdempotencyKey) any {
		return &directiveRow{Directive: Directive{ID: id, Project: project, No: no, Control: control}}
	}
	input := func(project ids.ProjectID, seq int64, kind, identity string) any {
		return &inputRow{Input: Input{Project: project, Seq: seq, Kind: kind, Identity: identity}}
	}
	result := func(id ids.IdempotencyKey, position int64) any {
		return &controlResultRow{ControlResult: ControlResult{ID: id, Project: project, Kind: "pause", Position: position}}
	}
	delivery := func(ref string, reply *Reply) any {
		return ptr(newDeliveryRow(Delivery{Project: project, Kind: "words", Ref: ref, Reply: reply}))
	}
	action := func(key ids.IdempotencyKey, seq int64) any {
		return &actionRow{Action: Action{Key: key, Seq: seq, Project: project, Kind: "notify", Object: Object{Kind: "project"}, Status: "pending"}}
	}

	cases := []struct {
		name          string
		first, second func() any
		accepted      []any
	}{
		{"requirement control", func() any { return requirement("c") }, func() any { return requirement("c") }, nil},
		{
			"grant control", func() any { return grant(1, "", "g") }, func() any { return grant(2, "", "g") },
			[]any{grant(3, "", ""), grant(4, "", "")},
		},
		{
			"grant id", func() any { return grant(5, "g", "") }, func() any { return grant(6, "g", "") },
			[]any{grant(7, "", ""), grant(8, "", "")},
		},
		{
			"directive control", func() any { return directive(1, "", "d") }, func() any { return directive(2, "", "d") },
			[]any{directive(3, "", ""), directive(4, "", "")},
		},
		{
			"directive id", func() any { return directive(5, "d", "") }, func() any { return directive(6, "d", "") },
			[]any{directive(7, "", ""), directive(8, "", "")},
		},
		{
			"input kind and identity",
			func() any { return input(project, 1, "control", "x") }, func() any { return input(project, 2, "control", "x") },
			[]any{input(project, 3, "timer", "x"), input(other, 1, "control", "x")},
		},
		{"control-result position", func() any { return result("r-2", 5) }, func() any { return result("r-1", 5) }, nil},
		{
			"reply position",
			func() any { return delivery("w-2", &Reply{Text: "ok", At: at(1), Position: 7}) },
			func() any { return delivery("w-1", &Reply{Text: "ok", At: at(2), Position: 7}) },
			[]any{delivery("w-3", nil), delivery("w-4", nil)},
		},
		{"action seq", func() any { return action("a-2", 1) }, func() any { return action("a-1", 1) }, nil},
	}
	first, second := tn.db.WithContext(tn.first), tn.db.WithContext(tn.second)
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if err := first.Create(c.first()).Error; err != nil {
				t.Fatalf("insert the first: %v", err)
			}
			if err := first.Create(c.second()).Error; !errors.Is(err, gorm.ErrDuplicatedKey) {
				t.Errorf("the same key in the tenant: error %v, want gorm.ErrDuplicatedKey", err)
			}
			if err := second.Create(c.second()).Error; err != nil {
				t.Errorf("the same key in the other tenant: %v", err)
			}
			for i, row := range c.accepted {
				if err := first.Create(row).Error; err != nil {
					t.Errorf("accepted row %d: %v", i, err)
				}
			}
		})
	}
}

// TestBatchMemberForeignKey checks that a plan batch member needs its batch in
// the same tenant and project and goes when its batch is deleted.
func TestBatchMemberForeignKey(t *testing.T) {
	tn := openTenants(t)
	first, second := tn.db.WithContext(tn.first), tn.db.WithContext(tn.second)
	project := ids.New[ids.ProjectID]()
	member := func(project ids.ProjectID, no int64) *batchMemberRow {
		return &batchMemberRow{ProjectID: project, BatchNo: no, BatchMember: BatchMember{Unit: ids.New[ids.ItemID](), Version: 1}}
	}
	if err := first.Create(&planBatchRow{PlanBatch: PlanBatch{Project: project, No: 1, CreatedAt: at(1)}}).Error; err != nil {
		t.Fatalf("insert the batch: %v", err)
	}

	for _, c := range []struct {
		name   string
		handle *gorm.DB
		row    *batchMemberRow
	}{
		{"a member of a batch that does not exist", first, member(project, 2)},
		{"a member of another project's batch", first, member(ids.New[ids.ProjectID](), 1)},
		{"a member of another tenant's batch", second, member(project, 1)},
	} {
		if err := c.handle.Create(c.row).Error; !errors.Is(err, gorm.ErrForeignKeyViolated) {
			t.Errorf("%s: error %v, want gorm.ErrForeignKeyViolated", c.name, err)
		}
	}

	for range 2 {
		if err := first.Create(member(project, 1)).Error; err != nil {
			t.Fatalf("insert a member: %v", err)
		}
	}
	if err := first.Delete(&planBatchRow{}, "project_id = ? AND no = 1", project).Error; err != nil {
		t.Fatalf("delete the batch: %v", err)
	}
	var count int64
	if err := first.Model(&batchMemberRow{}).Count(&count).Error; err != nil {
		t.Fatalf("count members: %v", err)
	}
	if count != 0 {
		t.Errorf("%d members remain after their batch was deleted, want 0", count)
	}
}

// sampleRows returns one row of each table, a plan batch before its member.
func sampleRows() []any {
	project, unit := ids.New[ids.ProjectID](), ids.New[ids.ItemID]()
	return []any{
		&requirementRow{Requirement: Requirement{ID: ids.New[ids.RequirementID](), Project: project, Control: "c"}},
		&grantRow{Grant: Grant{Project: project, No: 1}},
		&directiveRow{Directive: Directive{Project: project, No: 1}},
		&reportRow{Report: Report{ID: ids.New[ids.ReportID](), Project: project}},
		&policyRow{Policy: Policy{Project: project}},
		&pauseRow{Pause: Pause{Project: project, No: 1}},
		&dispatchStopRow{DispatchStop: DispatchStop{Project: project, No: 1, Reason: "rate-limit"}},
		&positionRow{Position: Position{Project: project, Source: "ledger"}},
		&inputRow{Input: Input{Project: project, Seq: 1, Kind: "control", Identity: "x"}},
		&stallRow{Stall: Stall{Project: project, No: 1, Key: "k", Kind: "deferred"}},
		&controlResultRow{ControlResult: ControlResult{ID: "r", Project: project, Kind: "pause", Position: 1}},
		&controlRecordRow{ControlRecord: ControlRecord{Position: 1, Control: "r", Project: project, ControlKind: "pause", Kind: "recorded"}},
		&actionRow{Action: Action{Key: "a", Seq: 1, Project: project, Kind: "notify", Object: Object{Kind: "project"}, Status: "pending"}},
		&actionSequenceRow{ProjectID: project, ObjectKind: "unit", ObjectID: string(unit), Count: 1},
		&runRecordRow{ProjectID: project, ObjectKind: "unit", ObjectID: string(unit), SessionKind: "engineer"},
		&timerRow{Timer: Timer{Project: project, Key: "t"}},
		&queueItemRow{QueueItem: QueueItem{Project: project, No: 1, Owner: Object{Kind: "unit"}, Box: "queue", Kind: "k"}},
		ptr(newDeliveryRow(Delivery{Project: project, Kind: "words", Ref: "w"})),
		&planBatchRow{PlanBatch: PlanBatch{Project: project, No: 1}},
		&batchMemberRow{ProjectID: project, BatchNo: 1, BatchMember: BatchMember{Unit: unit}},
		&dispatchEntryRow{DispatchEntry: DispatchEntry{Project: project, No: 1}},
		&dispatcherRunRow{DispatcherRun: DispatcherRun{Project: project}},
		&branchFaultRow{BranchFault: BranchFault{Project: project, TargetBranch: "main"}},
		&trainUnitRow{TrainUnit: TrainUnit{Project: project, Unit: unit}},
		&trainReportRow{TrainReport: TrainReport{Project: project, Unit: unit, No: 1}},
		&worktreeRow{Worktree: Worktree{Project: project, Unit: unit}},
		&unitRecordRow{UnitRecord: UnitRecord{Project: project, Unit: unit}},
		&taskRecordRow{TaskRecord: TaskRecord{Project: project, Task: unit}},
		&holdMarkRow{HoldMark: HoldMark{Project: project, Unit: unit, Hold: "h"}},
	}
}

// TestTablesTenantScoped checks that every table is scoped to the context's
// tenant: a row written in one tenant is invisible in the other, and a
// statement whose context carries no tenant is refused.
func TestTablesTenantScoped(t *testing.T) {
	tn := openTenants(t)
	first, second := tn.db.WithContext(tn.first), tn.db.WithContext(tn.second)
	noTenant := tn.db.WithContext(t.Context())
	count := func(handle *gorm.DB, model any) (int64, error) {
		var n int64
		err := handle.Model(model).Count(&n).Error
		return n, err
	}

	rows := sampleRows()
	if len(rows) != 29 {
		t.Fatalf("%d sample rows, want one for each of the 29 tables", len(rows))
	}
	for _, row := range rows {
		model := reflect.New(reflect.TypeOf(row).Elem()).Interface()
		name := reflect.TypeOf(row).Elem().Name()
		if err := first.Create(row).Error; err != nil {
			t.Fatalf("insert %s in the first tenant: %v", name, err)
		}
		if n, err := count(first, model); err != nil || n != 1 {
			t.Errorf("%s in the first tenant: %d rows, error %v, want 1 row", name, n, err)
		}
		if n, err := count(second, model); err != nil || n != 0 {
			t.Errorf("%s in the second tenant: %d rows, error %v, want none", name, n, err)
		}
		if _, err := count(noTenant, model); !errors.Is(err, tenant.ErrNoTenantInContext) {
			t.Errorf("%s read without a tenant: error %v, want tenant.ErrNoTenantInContext", name, err)
		}
		if err := noTenant.Create(model).Error; !errors.Is(err, tenant.ErrNoTenantInContext) {
			t.Errorf("%s insert without a tenant: error %v, want tenant.ErrNoTenantInContext", name, err)
		}
	}
}

// TestNewConfig checks that New refuses a configuration without a database or
// a sequence and that the store reads the given sequence.
func TestNewConfig(t *testing.T) {
	handle := storetest.Open(t)
	seq := &counterSeq{}
	for _, c := range []struct {
		name   string
		config Config
	}{
		{"no database and no sequence", Config{}},
		{"no sequence", Config{DB: handle}},
		{"no database", Config{Seq: seq}},
	} {
		if s, err := New(c.config); !errors.Is(err, ErrInvalid) || s != nil {
			t.Errorf("%s: store %v, error %v, want ErrInvalid", c.name, s, err)
		}
	}

	s, err := New(Config{DB: handle, Seq: seq})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	seq.Bump()
	seq.Bump()
	if got := s.ChangeSeq(); got != 2 {
		t.Errorf("ChangeSeq = %d, want 2", got)
	}
	if got, err := s.WaitChange(t.Context(), 1); got != 2 || err != nil {
		t.Errorf("WaitChange(1) = %d, %v, want 2, nil", got, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := s.WaitChange(ctx, 2); !errors.Is(err, context.Canceled) {
		t.Errorf("WaitChange(2) with an ended context: error %v, want context.Canceled", err)
	}
}
