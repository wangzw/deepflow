package intake_test

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/catalog"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtest"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/intake"
	"github.com/wangzw/deepflow/internal/intake/migrations"
)

const (
	tenantA tenant.ID = "t_acme"
	tenantB tenant.ID = "t_globex"
)

var born = time.Date(2026, 5, 1, 9, 0, 0, 0, time.UTC)

// openIntakeDB opens a SQLite database with intake's migrations applied and
// speed's tenant isolation plugin installed; the records of statements a test
// makes fail on purpose go to the test's log.
func openIntakeDB(t *testing.T) *gorm.DB {
	t.Helper()
	return openIntakeDBWith(t, sqlitetest.Options{DeclarationsOnly: true, Log: t})
}

// openIntakeDBWith is openIntakeDB with the caller's options.
func openIntakeDBWith(t *testing.T, opts sqlitetest.Options) *gorm.DB {
	t.Helper()
	declared := core.Module{Name: intake.ModuleName, Resources: []any{db.Migrations{FS: migrations.FS}}}
	return dbtest.OpenWith(t, opts, catalog.Module(), declared).DB()
}

func inTenant(t *testing.T, id tenant.ID) context.Context {
	t.Helper()
	return tenanttest.Enter(t, context.Background(), id)
}

func commit(t *testing.T, ctx context.Context, h *gorm.DB, fn func(tx *gorm.DB) error) {
	t.Helper()
	if err := db.Transact(ctx, h, func(_ context.Context, tx *gorm.DB) error { return fn(tx) }); err != nil {
		t.Fatalf("transaction: %v", err)
	}
}

func words(conv ids.ConversationID, text, key string) intake.NewEntry {
	return intake.NewEntry{Conversation: conv, Kind: intake.EntryUser, Time: born, Text: text, Key: key, Delivery: intake.DeliveryReceived}
}

func appendIn(t *testing.T, ctx context.Context, h *gorm.DB, e intake.NewEntry) (intake.Entry, bool) {
	t.Helper()
	var (
		got     intake.Entry
		created bool
	)
	commit(t, ctx, h, func(tx *gorm.DB) error {
		var err error
		got, created, err = intake.AppendEntry(ctx, tx, e)
		return err
	})
	return got, created
}

func storedRow(t *testing.T, ctx context.Context, h *gorm.DB, conv ids.ConversationID, no intake.EntryNo) intake.EntryRow {
	t.Helper()
	var row intake.EntryRow
	if err := h.WithContext(ctx).Where("conversation_id = ? AND no = ?", string(conv), int64(no)).
		Take(&row).Error; err != nil {
		t.Fatalf("read entry %s/%d: %v", conv, no, err)
	}
	return row
}

func countRows(t *testing.T, ctx context.Context, h *gorm.DB, model any) int64 {
	t.Helper()
	var n int64
	if err := h.WithContext(ctx).Model(model).Count(&n).Error; err != nil {
		t.Fatalf("count %T: %v", model, err)
	}
	return n
}

// TestMigrationsCreateTenantKeyedTables checks that the migration creates the
// four tables keyed by tenant first, with keys unique per tenant, and that the
// isolation plugin refuses a write without a tenant.
func TestMigrationsCreateTenantKeyedTables(t *testing.T) {
	h := openIntakeDBWith(t, sqlitetest.Options{DeclarationsOnly: true, Log: t})

	keys := map[string][]string{
		"intake_conversations": {"tenant_id", "id"},
		"intake_entries":       {"tenant_id", "conversation_id", "no"},
		"intake_runs":          {"tenant_id", "key"},
		"intake_positions":     {"tenant_id", "source"},
	}
	for table, want := range keys {
		var got []string
		if err := h.Raw("SELECT name FROM pragma_table_info(?) WHERE pk > 0 ORDER BY pk", table).
			Scan(&got).Error; err != nil {
			t.Fatalf("read key of %s: %v", table, err)
		}
		if !slices.Equal(got, want) {
			t.Errorf("primary key of %s = %v, want %v", table, got, want)
		}
	}

	conv := ids.New[ids.ConversationID]()
	rows := func() []any {
		return []any{
			&intake.ConversationRow{ID: string(conv), CreateKey: "create-1", CreatedAt: born, ActiveAt: born},
			&intake.EntryRow{ConversationID: string(conv), No: 1, Seq: 1, Kind: string(intake.EntryUser), CreatedAt: born, UpdatedAt: born, Key: "say-1"},
			&intake.RunRow{Key: "run-1", ConversationID: string(conv), Entries: "[1]", PlannedAt: born},
			&intake.PositionRow{Source: "flow-replies", Position: "p-1", UpdatedAt: born},
		}
	}
	for _, id := range []tenant.ID{tenantA, tenantB} {
		commit(t, inTenant(t, id), h, func(tx *gorm.DB) error {
			for _, row := range rows() {
				if err := tx.Create(row).Error; err != nil {
					return err
				}
			}
			return nil
		})
	}
	cross := tenant.CrossTenant(context.Background())
	for _, model := range []any{&intake.ConversationRow{}, &intake.EntryRow{}, &intake.RunRow{}, &intake.PositionRow{}} {
		if n := countRows(t, cross, h, model); n != 2 {
			t.Errorf("%T rows of the two tenants = %d, want 2", model, n)
		}
	}

	ctx := inTenant(t, tenantA)
	duplicates := map[string]any{
		"create_key": &intake.ConversationRow{ID: string(ids.New[ids.ConversationID]()), CreateKey: "create-1", CreatedAt: born, ActiveAt: born},
		"seq":        &intake.EntryRow{ConversationID: string(conv), No: 2, Seq: 1, Kind: string(intake.EntryUser), CreatedAt: born, UpdatedAt: born},
		"entry key":  &intake.EntryRow{ConversationID: string(conv), No: 2, Seq: 2, Kind: string(intake.EntryUser), CreatedAt: born, UpdatedAt: born, Key: "say-1"},
	}
	for name, row := range duplicates {
		if err := h.WithContext(ctx).Create(row).Error; err == nil {
			t.Errorf("a second row with the same %s in one tenant was written", name)
		}
	}
	for no := int64(2); no <= 3; no++ {
		row := &intake.EntryRow{ConversationID: string(conv), No: no, Seq: no, Kind: string(intake.EntryUser), CreatedAt: born, UpdatedAt: born}
		if err := h.WithContext(ctx).Create(row).Error; err != nil {
			t.Errorf("entry %d without a key: %v", no, err)
		}
	}

	for _, row := range rows() {
		if err := h.WithContext(context.Background()).Create(row).Error; !errors.Is(err, tenant.ErrNoTenantInContext) {
			t.Errorf("%T written without a tenant: error %v, want %v", row, err, tenant.ErrNoTenantInContext)
		}
	}
}

// TestAppendEntryNumbersAndKeys checks how appendEntry numbers entries per
// conversation and per tenant, returns the first entry for a repeated key, and
// gives a rolled-back number again.
func TestAppendEntryNumbersAndKeys(t *testing.T) {
	h := openIntakeDB(t)
	ctxA, ctxB := inTenant(t, tenantA), inTenant(t, tenantB)
	convX, convY := ids.New[ids.ConversationID](), ids.New[ids.ConversationID]()

	order := []ids.ConversationID{convX, convX, convY, convX, convY}
	wantNo := []intake.EntryNo{1, 2, 1, 3, 2}
	for i, conv := range order {
		got, created := appendIn(t, ctxA, h, words(conv, "words", ""))
		seq := storedRow(t, ctxA, h, conv, got.No).Seq
		if !created || got.No != wantNo[i] || seq != int64(i+1) {
			t.Errorf("append %d = no %d, seq %d, created %v; want no %d, seq %d, created", i, got.No, seq, created, wantNo[i], i+1)
		}
	}
	for i := 1; i <= 2; i++ {
		got, _ := appendIn(t, ctxB, h, words(convX, "other tenant", ""))
		if seq := storedRow(t, ctxB, h, convX, got.No).Seq; got.No != intake.EntryNo(i) || seq != int64(i) {
			t.Errorf("other tenant's append %d = no %d, seq %d; want %d, %d", i, got.No, seq, i, i)
		}
	}
	next, _ := appendIn(t, ctxA, h, words(convX, "after the other tenant", ""))
	if seq := storedRow(t, ctxA, h, convX, next.No).Seq; next.No != 4 || seq != 6 {
		t.Errorf("append after the other tenant's = no %d, seq %d; want 4, 6", next.No, seq)
	}

	first, created := appendIn(t, ctxA, h, words(convY, "first", "say-1"))
	if !created {
		t.Fatal("first entry with a key not created")
	}
	rowsBefore := countRows(t, ctxA, h, &intake.EntryRow{})
	again, created := appendIn(t, ctxA, h, words(convY, "second", "say-1"))
	if created || again.No != first.No || again.Text != "first" {
		t.Errorf("repeated key = no %d %q, created %v; want no %d \"first\", not created", again.No, again.Text, created, first.No)
	}
	if n := countRows(t, ctxA, h, &intake.EntryRow{}); n != rowsBefore {
		t.Errorf("rows after a repeated key = %d, want %d", n, rowsBefore)
	}
	distinct := map[string]struct {
		ctx context.Context
		e   intake.NewEntry
	}{
		"another conversation": {ctxA, words(convX, "x", "say-1")},
		"another kind":         {ctxA, intake.NewEntry{Conversation: convY, Kind: intake.EntryControl, Time: born, Key: "say-1", Control: "pause", Outcome: string(intake.ControlPending)}},
		"another tenant":       {ctxB, words(convY, "b", "say-1")},
	}
	for name, c := range distinct {
		if got, isNew := appendIn(t, c.ctx, h, c.e); !isNew || got.Text != c.e.Text {
			t.Errorf("same key in %s = %q, created %v; want a new entry %q", name, got.Text, isNew, c.e.Text)
		}
	}

	errRollback := errors.New("roll back")
	var rolled intake.Entry
	err := db.Transact(ctxA, h, func(ctx context.Context, tx *gorm.DB) error {
		var appendErr error
		if rolled, _, appendErr = intake.AppendEntry(ctx, tx, words(convX, "rolled back", "")); appendErr != nil {
			return appendErr
		}
		return errRollback
	})
	if !errors.Is(err, errRollback) {
		t.Fatalf("append in a rolled-back transaction: error %v, want %v", err, errRollback)
	}
	var left int64
	if err = h.WithContext(ctxA).Model(&intake.EntryRow{}).Where("conversation_id = ? AND no = ?", string(convX), int64(rolled.No)).
		Count(&left).Error; err != nil || left != 0 {
		t.Errorf("rows of the rolled-back entry = %d (%v), want 0", left, err)
	}
	if committed, _ := appendIn(t, ctxA, h, words(convX, "committed", "")); committed.No != rolled.No {
		t.Errorf("number after a rollback = %d, want %d again", committed.No, rolled.No)
	}

	if _, _, err = intake.AppendEntry(context.Background(), h, words(convX, "no tenant", "")); !errors.Is(err, tenant.ErrNoTenantInContext) {
		t.Errorf("append without a tenant: error %v, want %v", err, tenant.ErrNoTenantInContext)
	}
}

// TestTellAnswerEntryReadsBack checks that an answer entry comes back from
// appendEntry, and from its stored row when its key is appended again, with
// the words answered as the question and its own text as the answer.
func TestTellAnswerEntryReadsBack(t *testing.T) {
	h := openIntakeDB(t)
	ctx := inTenant(t, tenantA)
	conv := ids.New[ids.ConversationID]()
	session, item := ids.New[ids.SessionID](), ids.New[ids.ItemID]()
	e := intake.NewEntry{
		Conversation: conv, Kind: intake.EntryAnswer, Time: born, Text: "unit 7 is next", Key: "reply-1",
		Session: session, Item: item, Words: "which unit is next?", Answers: 3, Settled: true,
	}
	want := intake.Answer{Session: session, Item: item, Answers: 3, Question: "which unit is next?"}

	first, created := appendIn(t, ctx, h, e)
	again, repeated := appendIn(t, ctx, h, e)
	if !created || repeated {
		t.Fatalf("appends created %v, %v; want the first only", created, repeated)
	}
	for _, c := range []struct {
		name string
		got  intake.Entry
	}{{"appended", first}, {"read back", again}} {
		if c.got.Kind != intake.EntryAnswer || c.got.Text != e.Text || c.got.Answer == nil || *c.got.Answer != want {
			t.Errorf("%s answer = %s %q %+v, want %q answering with %+v", c.name, c.got.Kind, c.got.Text, c.got.Answer, e.Text, want)
		}
	}
}

// TestUpdateEntryChangesOneEntry checks that updateEntry sets only the fields
// the change names and updated_at on one entry of the caller's tenant.
func TestUpdateEntryChangesOneEntry(t *testing.T) {
	h := openIntakeDB(t)
	ctxA, ctxB := inTenant(t, tenantA), inTenant(t, tenantB)
	conv, other := ids.New[ids.ConversationID](), ids.New[ids.ConversationID]()

	user, _ := appendIn(t, ctxA, h, words(conv, "hello", "say-1"))
	control, _ := appendIn(t, ctxA, h, intake.NewEntry{
		Conversation: conv, Kind: intake.EntryControl, Time: born, Key: "ctl-1",
		Control: "pause", Target: "item", Words: "pause it", Outcome: string(intake.ControlPending),
	})
	elsewhere, _ := appendIn(t, ctxA, h, words(other, "elsewhere", ""))
	twin, _ := appendIn(t, ctxB, h, words(conv, "hello", "say-1"))
	onlyB := ids.New[ids.ConversationID]()
	appendIn(t, ctxB, h, words(onlyB, "only in the other tenant", ""))

	stored := func() map[string]intake.EntryRow {
		return map[string]intake.EntryRow{
			"user":      storedRow(t, ctxA, h, conv, user.No),
			"control":   storedRow(t, ctxA, h, conv, control.No),
			"elsewhere": storedRow(t, ctxA, h, other, elsewhere.No),
			"twin":      storedRow(t, ctxB, h, conv, twin.No),
		}
	}
	update := func(no intake.EntryNo, ch intake.EntryChange) (intake.Entry, error) {
		var (
			got intake.Entry
			err error
		)
		commit(t, ctxA, h, func(tx *gorm.DB) error {
			got, err = intake.UpdateEntry(ctxA, tx, conv, no, ch)
			return nil
		})
		return got, err
	}
	expectOnly := func(before, after map[string]intake.EntryRow, changed string, want intake.EntryRow) {
		t.Helper()
		if !after[changed].UpdatedAt.After(before[changed].UpdatedAt) {
			t.Errorf("%s updated_at = %v, want after %v", changed, after[changed].UpdatedAt, before[changed].UpdatedAt)
		}
		want.UpdatedAt = after[changed].UpdatedAt
		for name, row := range after {
			w := before[name]
			if name == changed {
				w = want
			}
			if !reflect.DeepEqual(row, w) {
				t.Errorf("%s row = %+v, want %+v", name, row, w)
			}
		}
	}

	before := stored()
	delivered, run, settled := intake.DeliveryDelivered, ids.New[ids.RunID](), true
	got, err := update(user.No, intake.EntryChange{Delivery: &delivered, Run: &run, Settled: &settled})
	if err != nil {
		t.Fatalf("update user words: %v", err)
	}
	if got.No != user.No || got.User == nil || got.User.Delivery != delivered || got.User.Key != "say-1" || !got.Settled {
		t.Errorf("updated user words = %+v %+v, want delivered and settled", got, got.User)
	}
	after := stored()
	want := before["user"]
	want.Delivery, want.RunID, want.Settled = string(delivered), string(run), true
	expectOnly(before, after, "user", want)

	before = after
	applied, reason := string(intake.ControlApplied), "paused"
	got, err = update(control.No, intake.EntryChange{Outcome: &applied, Reason: &reason})
	if err != nil {
		t.Fatalf("update control: %v", err)
	}
	if got.Control == nil || got.Control.Outcome != intake.ControlApplied || got.Control.Reason != reason || got.Settled {
		t.Errorf("updated control = %+v %+v, want applied, not settled", got, got.Control)
	}
	want = before["control"]
	want.Outcome, want.Reason = applied, reason
	expectOnly(before, stored(), "control", want)

	if _, err = update(99, intake.EntryChange{Settled: &settled}); !errors.Is(err, intake.ErrEntryNotFound) {
		t.Errorf("update of an absent entry: error %v, want %v", err, intake.ErrEntryNotFound)
	}
	commit(t, ctxA, h, func(tx *gorm.DB) error {
		_, err = intake.UpdateEntry(ctxA, tx, onlyB, 1, intake.EntryChange{Settled: &settled})
		return nil
	})
	if !errors.Is(err, intake.ErrEntryNotFound) {
		t.Errorf("update of another tenant's entry: error %v, want %v", err, intake.ErrEntryNotFound)
	}
}

// TestPositionsPerSource checks that each source keeps its own position per
// tenant and that a source never written reads empty.
func TestPositionsPerSource(t *testing.T) {
	h := openIntakeDB(t)
	ctxA, ctxB := inTenant(t, tenantA), inTenant(t, tenantB)
	const replies, results = "flow-replies", "flow-control-results"

	read := func(ctx context.Context, source string) string {
		t.Helper()
		got, err := intake.ReadPosition(ctx, h, source)
		if err != nil {
			t.Fatalf("read %s: %v", source, err)
		}
		return got
	}
	write := func(ctx context.Context, source, position string, at time.Time) {
		t.Helper()
		commit(t, ctx, h, func(tx *gorm.DB) error {
			return intake.WritePosition(ctx, tx, source, position, at)
		})
	}

	if got := read(ctxA, replies); got != "" {
		t.Errorf("position before the first write = %q, want empty", got)
	}
	write(ctxA, replies, "r-1", born)
	write(ctxA, results, "c-1", born)
	moved := born.Add(time.Minute)
	write(ctxA, replies, "r-2", moved)
	if got := read(ctxA, replies); got != "r-2" {
		t.Errorf("%s = %q, want r-2", replies, got)
	}
	if got := read(ctxA, results); got != "c-1" {
		t.Errorf("%s = %q, want c-1", results, got)
	}
	var row intake.PositionRow
	if err := h.WithContext(ctxA).Where("source = ?", replies).Take(&row).Error; err != nil || !row.UpdatedAt.Equal(moved) {
		t.Errorf("%s updated_at = %v (%v), want %v", replies, row.UpdatedAt, err, moved)
	}

	if got := read(ctxB, replies); got != "" {
		t.Errorf("other tenant's %s = %q, want empty", replies, got)
	}
	write(ctxB, replies, "b-1", born)
	if a, b := read(ctxA, replies), read(ctxB, replies); a != "r-2" || b != "b-1" {
		t.Errorf("%s per tenant = %q, %q; want r-2, b-1", replies, a, b)
	}
}
