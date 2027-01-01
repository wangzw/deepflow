package store

import (
	"cmp"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/internal/store/storetest"
)

type indexSpec struct {
	Name    string
	Unique  bool
	Columns []string
	Where   string
}

type foreignSpec struct {
	Table string
	From  []string
	To    []string
}

// query runs a read of SQLite's own catalog, which holds no tenant data.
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
		ID    int
		Table string
		From  string
		To    string
	}
	query(t, handle, &list, `SELECT id, "table", "from", "to" FROM pragma_foreign_key_list(?) ORDER BY id, seq`, table)
	var out []foreignSpec
	for i, l := range list {
		if i == 0 || l.ID != list[i-1].ID {
			out = append(out, foreignSpec{Table: l.Table})
		}
		last := &out[len(out)-1]
		last.From, last.To = append(last.From, l.From), append(last.To, l.To)
	}
	slices.SortFunc(out, func(a, b foreignSpec) int {
		return cmp.Compare(strings.Join(a.From, ","), strings.Join(b.From, ","))
	})
	return out
}

func toItems(columns ...string) foreignSpec {
	return foreignSpec{Table: "ledger_items", From: append([]string{"tenant_id"}, columns...), To: []string{"tenant_id", "id"}}
}

// stateChangingKinds is the WHERE term of the partial index on the
// state-changing events, built from the root package's rule.
func stateChangingKinds() string {
	var quoted []string
	for _, k := range ledger.EventKind("").Values() {
		if k.ChangesStatus() {
			quoted = append(quoted, "'"+string(k)+"'")
		}
	}
	return "kind IN (" + strings.Join(quoted, ", ") + ")"
}

// TestMigrationSchema checks that the migration gives the eleven tables their
// columns, keys, indexes and foreign keys, all led by tenant_id, that each row
// model matches its table, and that Tables names exactly those tables.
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
		{&itemRow{}, "ledger_items", []string{
			"tenant_id", "id", "kind", "project_id", "parent_id", "title", "created_at", "created_by",
			"origin_requirement", "origin_report", "scope", "done_criteria", "target_branch", "interfaces",
			"priority", "urgent", "theme", "fix", "introduced_unknown", "number",
		}, []string{"tenant_id", "id"}, []indexSpec{
			{Name: "ledger_items_origin_report", Columns: []string{"tenant_id", "origin_report"}, Where: "origin_report <> ''"},
			{Name: "ledger_items_origin_requirement", Columns: []string{"tenant_id", "origin_requirement"}, Where: "origin_requirement <> ''"},
			{Name: "ledger_items_parent", Columns: []string{"tenant_id", "parent_id", "id"}},
			{Name: "ledger_items_project_kind", Columns: []string{"tenant_id", "project_id", "kind", "id"}},
		}, nil},
		{&unitOriginRow{}, "ledger_unit_origins", []string{
			"tenant_id", "unit_id", "position", "introducing_unit_id",
		}, []string{"tenant_id", "unit_id", "position"}, nil, []foreignSpec{
			toItems("introducing_unit_id"), toItems("unit_id"),
		}},
		{&eventRow{}, "ledger_events", []string{
			"tenant_id", "id", "item_id", "seq", "kind", "payload", "size", "reason", "cause_kind", "cause_event",
			"cause_decision", "cause_pending", "cause_run", "cause_report", "cause_control", "by", "at",
			"deleted_at", "deleted_by", "deleted_reason",
		}, []string{"tenant_id", "id"}, []indexSpec{
			{Name: "ledger_events_item_seq", Unique: true, Columns: []string{"tenant_id", "item_id", "seq"}},
			{Name: "ledger_events_kind_at", Columns: []string{"tenant_id", "kind", "at"}, Where: "deleted_at IS NULL"},
			{
				Name: "ledger_events_state", Columns: []string{"tenant_id", "item_id", "seq"},
				Where: "deleted_at IS NULL AND " + stateChangingKinds(),
			},
		}, []foreignSpec{toItems("item_id")}},
		{&constraintRow{}, "ledger_constraints", []string{
			"tenant_id", "seq", "kind", "waiting_id", "counterpart_id", "until", "blocks", "project_id", "reason",
			"registered_at", "registered_by", "removed_at", "removed_by", "removed_reason",
		}, []string{"tenant_id", "seq"}, []indexSpec{
			{Name: "ledger_constraints_counterpart", Columns: []string{"tenant_id", "counterpart_id", "seq"}},
			{
				Name: "ledger_constraints_live", Unique: true,
				Columns: []string{"tenant_id", "kind", "waiting_id", "counterpart_id", "until", "blocks"},
				Where:   "removed_at IS NULL",
			},
			{Name: "ledger_constraints_waiting", Columns: []string{"tenant_id", "waiting_id", "seq"}},
		}, []foreignSpec{toItems("counterpart_id"), toItems("waiting_id")}},
		{&holdRow{}, "ledger_holds", []string{
			"tenant_id", "id", "item_id", "project_id", "reason", "detail", "counterpart_id", "awaiting_pending",
			"awaiting_change", "placed_at", "placed_by", "released_at", "released_by", "released_reason",
		}, []string{"tenant_id", "id"}, []indexSpec{
			{
				Name: "ledger_holds_counterpart", Columns: []string{"tenant_id", "counterpart_id", "id"},
				Where: "counterpart_id <> '' AND released_at IS NULL",
			},
			{Name: "ledger_holds_item", Columns: []string{"tenant_id", "item_id", "id"}},
			{Name: "ledger_holds_project", Columns: []string{"tenant_id", "project_id", "id"}, Where: "released_at IS NULL"},
		}, []foreignSpec{toItems("item_id")}},
		{&planVersionRow{}, "ledger_plan_versions", []string{
			"tenant_id", "item_id", "version", "copy_path", "digest", "needs_worktree", "changes_code", "credentials",
			"registered_at", "registered_by",
		}, []string{"tenant_id", "item_id", "version"}, nil, []foreignSpec{toItems("item_id")}},
		{&submissionRow{}, "ledger_submissions", []string{
			"tenant_id", "id", "unit_id", "plan_version", "commits_base", "commits_tip", "evidence", "report",
			"export", "size", "registered_at", "registered_by",
		}, []string{"tenant_id", "id"}, []indexSpec{
			{Name: "ledger_submissions_unit", Columns: []string{"tenant_id", "unit_id", "id"}},
		}, []foreignSpec{toItems("unit_id")}},
		{&decisionRow{}, "ledger_decisions", []string{
			"tenant_id", "id", "project_id", "item_id", "source", "question", "options", "choice", "rationale",
			"undo", "basis", "rejected_issues", "registered_at", "by", "registered_run",
		}, []string{"tenant_id", "id"}, []indexSpec{
			{Name: "ledger_decisions_item", Columns: []string{"tenant_id", "item_id", "registered_at", "id"}, Where: "item_id <> ''"},
			{Name: "ledger_decisions_project", Columns: []string{"tenant_id", "project_id", "registered_at", "id"}},
			{Name: "ledger_decisions_run", Columns: []string{"tenant_id", "registered_run", "registered_at"}, Where: "registered_run <> ''"},
		}, nil},
		{&pendingRow{}, "ledger_pendings", []string{
			"tenant_id", "id", "project_id", "item_id", "target_branch", "credential", "report_id", "kind", "raiser",
			"stops", "question", "background", "options", "recommendation", "answered_at", "answer_text",
			"answer_by", "withdrawn_at", "withdrawn_by", "withdrawn_reason", "raised_at", "by",
		}, []string{"tenant_id", "id"}, []indexSpec{
			{Name: "ledger_pendings_item", Columns: []string{"tenant_id", "item_id", "raised_at", "id"}, Where: "item_id <> ''"},
			{
				Name: "ledger_pendings_open", Columns: []string{"tenant_id", "raised_at", "id"},
				Where: "answered_at IS NULL AND withdrawn_at IS NULL",
			},
			{Name: "ledger_pendings_project", Columns: []string{"tenant_id", "project_id", "raised_at", "id"}},
		}, nil},
		{&pendingNoteRow{}, "ledger_pending_notes", []string{
			"tenant_id", "pending_id", "position", "at", "text",
		}, []string{"tenant_id", "pending_id", "position"}, nil, []foreignSpec{
			{Table: "ledger_pendings", From: []string{"tenant_id", "pending_id"}, To: []string{"tenant_id", "id"}},
		}},
		{&correctionRow{}, "ledger_corrections", []string{
			"tenant_id", "target_kind", "target_id", "position", "item_id", "at", "by", "reason", "event_fix",
			"decision_fix",
		}, []string{"tenant_id", "target_kind", "target_id", "position"}, []indexSpec{
			{Name: "ledger_corrections_item", Columns: []string{"tenant_id", "item_id"}, Where: "item_id <> ''"},
		}, nil},
	}

	var tables []string
	query(t, handle, &tables, "SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE 'ledger%' ORDER BY name")
	var want []string
	for _, c := range cases {
		want = append(want, c.table)
	}
	slices.Sort(want)
	if len(want) != 11 || !slices.Equal(tables, want) {
		t.Fatalf("ledger tables = %q, want the eleven %q", tables, want)
	}
	if got := slices.Sorted(slices.Values(Tables())); !slices.Equal(got, tables) {
		t.Errorf("Tables() = %q, want %q", got, tables)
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
			if !slices.Equal(primary, c.primary) || primary[0] != "tenant_id" {
				t.Errorf("primary key = %q, want %q", primary, c.primary)
			}
			slices.Sort(names)
			if want := slices.Sorted(slices.Values(c.columns)); !slices.Equal(names, want) {
				t.Errorf("table columns = %q, want %q", names, want)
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
			for _, index := range indexes {
				if index.Columns[0] != "tenant_id" {
					t.Errorf("index %s is not led by tenant_id: %q", index.Name, index.Columns)
				}
			}
			if got := tableForeignKeys(t, handle, c.table); !slices.EqualFunc(got, c.foreign, func(a, b foreignSpec) bool {
				return a.Table == b.Table && slices.Equal(a.From, b.From) && slices.Equal(a.To, b.To)
			}) {
				t.Errorf("foreign keys = %+v, want %+v", got, c.foreign)
			}
		})
	}
}

var schemaEpoch = time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)

// tenants is a database opened by storetest.Open and a handle on it in each of
// two tenants, which are not registered in speed's tenant catalog.
type tenants struct {
	db            *gorm.DB
	first, second *gorm.DB
}

func openTenants(t *testing.T) tenants {
	t.Helper()
	handle := storetest.Open(t)
	return tenants{
		db:     handle,
		first:  handle.WithContext(tenanttest.Enter(t, t.Context(), "tenant-one")),
		second: handle.WithContext(tenanttest.Enter(t, t.Context(), "tenant-two")),
	}
}

func insert(t *testing.T, handle *gorm.DB, rows ...any) {
	t.Helper()
	for _, row := range rows {
		if err := handle.Create(row).Error; err != nil {
			t.Fatalf("insert %T: %v", row, err)
		}
	}
}

// unitRow returns the row of a unit of project introduced by nothing.
func unitRow(t *testing.T, id ids.ItemID, project ids.ProjectID) *itemRow {
	t.Helper()
	row, _, err := newItemRows(ledger.ItemRecord{
		ID: id, Kind: ledger.ItemUnit, Project: project, Title: "unit", CreatedAt: schemaEpoch,
		CreatedBy: ledger.Registrant{Kind: ledger.RegistrantKindEngine}, Unit: &ledger.UnitFields{Priority: ledger.PriorityNormal},
	})
	if err != nil {
		t.Fatalf("unit row: %v", err)
	}
	return &row
}

func constraint(kind ledger.ConstraintKind, waiting, counterpart ids.ItemID, until ledger.Until, blocks ledger.Blocks) ledger.ConstraintRecord {
	return ledger.ConstraintRecord{
		Key:          ledger.ConstraintKey{Kind: kind, Waiting: waiting, Counterpart: counterpart, Until: until, Blocks: blocks},
		Reason:       "needs the other unit",
		RegisteredAt: schemaEpoch,
		RegisteredBy: ledger.Registrant{Kind: ledger.RegistrantKindEngine},
	}
}

// TestLiveConstraintUniqueness checks that the database keeps one live
// dependency per four parts and one live wait per unit and counterpart, that a
// removed dependency or cancelled wait makes room for the same one again, that
// a dependency and a wait of one unit and counterpart coexist, and that the
// same keys in another tenant are accepted.
func TestLiveConstraintUniqueness(t *testing.T) {
	tn := openTenants(t)
	project := ids.New[ids.ProjectID]()
	waiting, counterpart := ids.New[ids.ItemID](), ids.New[ids.ItemID]()
	for _, handle := range []*gorm.DB{tn.first, tn.second} {
		insert(t, handle, unitRow(t, waiting, project), unitRow(t, counterpart, project))
	}
	dependency := constraint(ledger.ConstraintDependency, waiting, counterpart, ledger.UntilApproved, ledger.BlocksStart)
	wait := constraint(ledger.ConstraintWait, waiting, counterpart, "", "")
	row := func(c ledger.ConstraintRecord, seq int64) *constraintRow {
		r := newConstraintRow(c, seq, project)
		return &r
	}
	remove := func(seq int64) {
		t.Helper()
		update := constraintRow{Removed: newRemoval(&ledger.Removal{
			At: schemaEpoch.Add(time.Hour), By: ledger.Registrant{Kind: ledger.RegistrantKindEngine}, Reason: "no longer needed",
		})}
		if err := tn.first.Model(&constraintRow{}).Where("seq = ?", seq).Updates(update).Error; err != nil {
			t.Fatalf("remove constraint %d: %v", seq, err)
		}
	}

	insert(t, tn.first, row(dependency, 10), row(wait, 20))
	otherUntil := dependency
	otherUntil.Key.Until = ledger.UntilLanded
	otherBlocks := dependency
	otherBlocks.Key.Blocks = ledger.BlocksBoard
	insert(t, tn.first, row(otherUntil, 11), row(otherBlocks, 12))
	for _, c := range []struct {
		name string
		row  *constraintRow
	}{
		{"a second live dependency of one four-part key", row(dependency, 13)},
		{"a second live wait of one unit and counterpart", row(wait, 21)},
	} {
		if err := tn.first.Create(c.row).Error; !errors.Is(err, gorm.ErrDuplicatedKey) {
			t.Errorf("%s: error %v, want gorm.ErrDuplicatedKey", c.name, err)
		}
	}

	insert(t, tn.second, row(dependency, 10), row(wait, 20))

	remove(10)
	remove(20)
	insert(t, tn.first, row(dependency, 14), row(wait, 22))
	remove(14)
	insert(t, tn.first, row(dependency, 15))

	var live int64
	if err := tn.first.Model(&constraintRow{}).Where("removed_at IS NULL").Count(&live).Error; err != nil {
		t.Fatalf("count live constraints: %v", err)
	}
	if live != 4 {
		t.Errorf("live constraints = %d, want 4", live)
	}
}

// TestChildRowKeys checks that a row that needs an item, or a note that needs
// its pending item, is refused when that record is missing in the row's own
// tenant, that optional references are accepted empty, and that the database
// keeps one event per item and sequence and one plan version per item and
// version within a tenant but not across tenants.
func TestChildRowKeys(t *testing.T) {
	tn := openTenants(t)
	project := ids.New[ids.ProjectID]()
	unit, missing := ids.New[ids.ItemID](), ids.New[ids.ItemID]()
	pending := ids.New[ids.PendingID]()
	engine := ledger.Registrant{Kind: ledger.RegistrantKindEngine}
	insert(t, tn.first, unitRow(t, unit, project))
	insert(t, tn.first, ptr(newPendingRow(ledger.PendingRecord{
		ID: pending, Subject: ledger.PendingSubject{Project: project}, Kind: ledger.PendingKindBlocker,
		Stops: ledger.PendingStopsAction, RaisedAt: schemaEpoch, By: ledger.By{Registrant: engine},
	})))

	event := func(item ids.ItemID, seq int) *eventRow {
		row, err := newEventRow(ledger.EventRecord{
			ID: ids.New[ids.EventID](), Item: item, Seq: seq, Kind: ledger.EventCreated, Payload: ledger.Created{},
			By: ledger.By{Registrant: engine}, At: schemaEpoch,
		})
		if err != nil {
			t.Fatalf("event row: %v", err)
		}
		return &row
	}
	plan := func(item ids.ItemID) *planVersionRow {
		row := newPlanVersionRow(ledger.PlanVersionRecord{
			Item: item, Version: 1, CopyPath: "plans/unit.md", Digest: "digest-1", RegisteredAt: schemaEpoch, RegisteredBy: engine,
		})
		return &row
	}
	wait := func(waiting, counterpart ids.ItemID) *constraintRow {
		row := newConstraintRow(constraint(ledger.ConstraintWait, waiting, counterpart, "", ""), 1, project)
		return &row
	}
	hold := func(item, counterpart ids.ItemID) *holdRow {
		row := newHoldRow(ledger.HoldRecord{
			ID: ids.New[ids.HoldID](), Item: item, Reason: "awaiting-answer", Counterpart: counterpart,
			PlacedAt: schemaEpoch, PlacedBy: engine,
		}, project)
		return &row
	}
	submission := func(unit ids.ItemID) *submissionRow {
		row := newSubmissionRow(ledger.SubmissionRecord{
			ID: ids.New[ids.SubmissionID](), Unit: unit, PlanVersion: 1, RegisteredAt: schemaEpoch, RegisteredBy: engine,
		})
		return &row
	}
	note := func(pending ids.PendingID) *pendingNoteRow {
		row := newPendingNoteRow(pending, 1, ledger.PendingNote{At: schemaEpoch, Text: "asked again"})
		return &row
	}

	for _, c := range []struct {
		name   string
		handle *gorm.DB
		row    any
	}{
		{"an event of a missing item", tn.first, event(missing, 1)},
		{"an event of another tenant's item", tn.second, event(unit, 1)},
		{"a constraint whose waiting item is missing", tn.first, wait(missing, unit)},
		{"a constraint whose counterpart is missing", tn.first, wait(unit, missing)},
		{"a hold of a missing item", tn.first, hold(missing, "")},
		{"a plan version of a missing item", tn.first, plan(missing)},
		{"a plan version of another tenant's item", tn.second, plan(unit)},
		{"a submission of a missing unit", tn.first, submission(missing)},
		{"a note of a missing pending item", tn.first, note(ids.New[ids.PendingID]())},
		{"a note of another tenant's pending item", tn.second, note(pending)},
		{"an origin of a missing unit", tn.first, &unitOriginRow{UnitID: missing, Position: 1, IntroducingUnitID: unit}},
		{"an origin naming a missing unit", tn.first, &unitOriginRow{UnitID: unit, Position: 1, IntroducingUnitID: missing}},
	} {
		if err := c.handle.Create(c.row).Error; !errors.Is(err, gorm.ErrForeignKeyViolated) {
			t.Errorf("%s: error %v, want gorm.ErrForeignKeyViolated", c.name, err)
		}
	}

	decision := newDecisionRow(ledger.DecisionRecord{
		ID: ids.New[ids.DecisionID](), Project: project, Source: ledger.DecisionSourceUser, RegisteredAt: schemaEpoch,
		By: ledger.By{Registrant: engine},
	})
	insert(t, tn.first, hold(unit, ""), &decision, event(unit, 1), plan(unit))
	for _, c := range []struct {
		name string
		row  any
	}{
		{"a second event of one item and sequence", event(unit, 1)},
		{"a second plan version of one item and version", plan(unit)},
	} {
		if err := tn.first.Create(c.row).Error; !errors.Is(err, gorm.ErrDuplicatedKey) {
			t.Errorf("%s: error %v, want gorm.ErrDuplicatedKey", c.name, err)
		}
	}
	insert(t, tn.second, unitRow(t, unit, project), event(unit, 1), plan(unit))
}

// tableRows returns one row of each table, each after the rows it refers to.
func tableRows(t *testing.T) []any {
	t.Helper()
	project := ids.New[ids.ProjectID]()
	unit, other := ids.New[ids.ItemID](), ids.New[ids.ItemID]()
	event, decision := ids.New[ids.EventID](), ids.New[ids.DecisionID]()
	pending := ids.New[ids.PendingID]()
	engine := ledger.Registrant{Kind: ledger.RegistrantKindEngine}
	created, err := newEventRow(ledger.EventRecord{
		ID: event, Item: unit, Seq: 1, Kind: ledger.EventCreated, Payload: ledger.Created{},
		By: ledger.By{Registrant: engine}, At: schemaEpoch,
	})
	if err != nil {
		t.Fatalf("event row: %v", err)
	}
	rows := []any{
		unitRow(t, unit, project),
		unitRow(t, other, project),
		&unitOriginRow{UnitID: unit, Position: 1, IntroducingUnitID: other},
		&created,
		ptr(newConstraintRow(constraint(ledger.ConstraintWait, unit, other, "", ""), 1, project)),
		ptr(newHoldRow(ledger.HoldRecord{
			ID: ids.New[ids.HoldID](), Item: unit, Reason: "awaiting-answer", PlacedAt: schemaEpoch, PlacedBy: engine,
		}, project)),
		ptr(newPlanVersionRow(ledger.PlanVersionRecord{
			Item: unit, Version: 1, CopyPath: "plans/unit.md", Digest: "digest-1", RegisteredAt: schemaEpoch, RegisteredBy: engine,
		})),
		ptr(newSubmissionRow(ledger.SubmissionRecord{
			ID: ids.New[ids.SubmissionID](), Unit: unit, PlanVersion: 1, RegisteredAt: schemaEpoch, RegisteredBy: engine,
		})),
		ptr(newDecisionRow(ledger.DecisionRecord{
			ID: decision, Project: project, Item: unit, Source: ledger.DecisionSourceSession, RegisteredAt: schemaEpoch,
			By: ledger.By{Registrant: engine},
		})),
		ptr(newPendingRow(ledger.PendingRecord{
			ID: pending, Subject: ledger.PendingSubject{Project: project, Item: unit}, Kind: ledger.PendingKindDecision,
			Stops: ledger.PendingStopsItem, RaisedAt: schemaEpoch, By: ledger.By{Registrant: engine},
		})),
		ptr(newPendingNoteRow(pending, 1, ledger.PendingNote{At: schemaEpoch, Text: "asked again"})),
		ptr(newCorrectionRow(targetDecision, string(decision), 1, "", ledger.CorrectionRecord{
			At: schemaEpoch, By: engine, Reason: "typo", Decision: &ledger.DecisionFix{},
		})),
	}
	return rows
}

func ptr[T any](v T) *T { return &v }

// TestTablesTenantScoped checks, for each table, that a row written in one
// tenant is invisible in another and that reads and writes from a context
// without a tenant are refused.
func TestTablesTenantScoped(t *testing.T) {
	tn := openTenants(t)
	noTenant := tn.db.WithContext(t.Context())
	rows := tableRows(t)
	insert(t, tn.first, rows...)

	var names []string
	for _, row := range rows {
		table := row.(interface{ TableName() string }).TableName()
		if slices.Contains(names, table) {
			continue
		}
		names = append(names, table)
		counts := make([]int64, 2)
		for i, handle := range []*gorm.DB{tn.first, tn.second} {
			if err := handle.Model(row).Count(&counts[i]).Error; err != nil {
				t.Fatalf("%s: count in tenant %d: %v", table, i+1, err)
			}
		}
		if counts[0] == 0 || counts[1] != 0 {
			t.Errorf("%s: the tenants see %d and %d rows, want some and none", table, counts[0], counts[1])
		}
		var n int64
		if err := noTenant.Model(row).Count(&n).Error; !errors.Is(err, tenant.ErrNoTenantInContext) {
			t.Errorf("%s: read without a tenant: error %v, want tenant.ErrNoTenantInContext", table, err)
		}
		if err := noTenant.Create(row).Error; !errors.Is(err, tenant.ErrNoTenantInContext) {
			t.Errorf("%s: insert without a tenant: error %v, want tenant.ErrNoTenantInContext", table, err)
		}
	}
	if want := Tables(); len(names) != len(want) {
		t.Errorf("checked tables %q, want all of %q", names, want)
	}
}

// TestNewConfig checks that New refuses a nil handle and accepts a handle, and
// that Tables returns a slice of its own on each call.
func TestNewConfig(t *testing.T) {
	if s, err := New(Config{}); !errors.Is(err, ErrInvalid) || s != nil {
		t.Errorf("New with a nil DB = %v, %v; want nil and ErrInvalid", s, err)
	}
	if s, err := New(Config{DB: storetest.Open(t)}); err != nil || s == nil {
		t.Errorf("New with a DB = %v, %v; want a store", s, err)
	}
	first := Tables()
	first[0] = "changed"
	if second := Tables(); second[0] == "changed" {
		t.Error("Tables returns a shared slice")
	}
}
