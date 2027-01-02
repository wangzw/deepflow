package dashboard

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// TestWorkReadTransactions checks that workRead refuses a context without a
// tenant before running fn, runs fn once in a read-only transaction of its own
// or in the caller's, refuses a handle that is already a transaction, and
// wraps fn's error with the block name.
func TestWorkReadTransactions(t *testing.T) {
	handle := blockReaderTable(t, sqlitetest.Options{Log: t})
	ctx := inTenant(t)

	t.Run("own", func(t *testing.T) {
		var got []*gorm.DB
		err := workRead(ctx, BlockUnits, handle, nil, func(tx *gorm.DB) error {
			got = append(got, tx)
			return tx.Exec("INSERT INTO block_reader_rows (id) VALUES (1)").Error
		})
		if len(got) != 1 || got[0] == nil {
			t.Fatalf("fn ran with %d transactions, want one non-nil", len(got))
		}
		if _, ok := got[0].Statement.ConnPool.(gorm.TxCommitter); !ok {
			t.Error("fn did not run in a transaction")
		}
		if err == nil {
			t.Error("a write in workRead's own transaction succeeded")
		}
		if n := blockReaderRows(t, handle); n != 0 {
			t.Errorf("rows after the refused write = %d, want 0", n)
		}
	})

	t.Run("caller", func(t *testing.T) {
		errRollBack := errors.New("roll back")
		err := db.Transact(ctx, handle, func(ctx context.Context, caller *gorm.DB) error {
			var got []*gorm.DB
			if err := workRead(ctx, BlockUnits, handle, caller, func(tx *gorm.DB) error {
				got = append(got, tx)
				return nil
			}); err != nil {
				t.Errorf("workRead in the caller's transaction: %v", err)
			}
			if len(got) != 1 || got[0] == nil || got[0].Statement.ConnPool != caller.Statement.ConnPool {
				t.Errorf("fn ran %d times, not once in the caller's transaction", len(got))
			}

			ran := false
			err := workRead(ctx, BlockUnits, caller, nil, func(*gorm.DB) error {
				ran = true
				return nil
			})
			if !errors.Is(err, dbtx.ErrInTransaction) || ran {
				t.Errorf("nil tx on a transaction: error %v, fn ran %v; want dbtx.ErrInTransaction and no run", err, ran)
			}
			return errRollBack
		})
		if !errors.Is(err, errRollBack) {
			t.Fatalf("Transact = %v, want the roll-back error", err)
		}
	})

	t.Run("no tenant", func(t *testing.T) {
		ran := false
		err := workRead(context.Background(), BlockUnits, handle, nil, func(*gorm.DB) error {
			ran = true
			return nil
		})
		if !errors.Is(err, tenant.ErrNoTenantInContext) || errors.Unwrap(err) != nil || ran {
			t.Errorf("no tenant: error %v, fn ran %v; want tenant.ErrNoTenantInContext itself and no run", err, ran)
		}
	})

	t.Run("port error", func(t *testing.T) {
		cause := errors.New("flow down")
		err := workRead(ctx, BlockTrain, handle, nil, func(*gorm.DB) error { return cause })
		if !errors.Is(err, cause) || !strings.Contains(err.Error(), string(BlockTrain)) || strings.Contains(err.Error(), cause.Error()) {
			t.Errorf("port error = %v, want it wrapped with the block name and not its text", err)
		}
	})
}

// TestWorkDayWindow checks the local day and the 7-day window in a zone other
// than UTC at the day boundaries.
func TestWorkDayWindow(t *testing.T) {
	zone := time.FixedZone("x", 8*3600)
	lastSecond := time.Date(2027, 1, 1, 15, 59, 59, 0, time.UTC)
	midnight := lastSecond.Add(time.Second)
	for _, c := range []struct {
		at   time.Time
		loc  *time.Location
		want Date
	}{
		{lastSecond, zone, "2027-01-01"},
		{midnight, zone, "2027-01-02"},
		{midnight, time.UTC, "2027-01-01"},
	} {
		if got := workDay(c.at, c.loc); got != c.want {
			t.Errorf("workDay(%v, %v) = %q, want %q", c.at, c.loc, got, c.want)
		}
	}

	today := workDay(midnight, zone)
	start := workWindowStart(today, zone)
	if want := time.Date(2026, 12, 27, 0, 0, 0, 0, zone); !start.Equal(want) || start.Location() != zone {
		t.Errorf("workWindowStart(%q) = %v, want %v, the zone's midnight", today, start, want)
	}
	if got := workDay(start.Add(-time.Nanosecond), zone); got != "2026-12-26" {
		t.Errorf("the instant before the window start is on %q, want 2026-12-26", got)
	}

	for day, want := range map[Date]bool{
		"2027-01-02": true,
		"2027-01-01": true,
		"2026-12-31": true,
		"2026-12-27": true,
		"2026-12-26": false,
		"2026-11-30": false,
		"2027-01-03": true,
		"27-01-02":   false,
	} {
		if got := workInWindow(day, today); got != want {
			t.Errorf("workInWindow(%q, %q) = %v, want %v", day, today, got, want)
		}
	}
	if got := workWindowStart("2027-1-2", zone); !got.IsZero() {
		t.Errorf("workWindowStart of a malformed day = %v, want the zero time", got)
	}
	if workInWindow("2027-01-02", "today") {
		t.Error("workInWindow with a malformed today = true, want false")
	}
}

// TestWorkItemIDOrder checks that item ids of digits order by number, before
// every other id, and that the order is total and independent of the input
// order.
func TestWorkItemIDOrder(t *testing.T) {
	for _, c := range []struct{ a, b ids.ItemID }{
		{"9", "10"},
		{"10", "11"},
		{"99", "100"},
		{"07", "7"},
		{"123456789012345678901234567890", "123456789012345678901234567891"},
		{"100", "a"},
		{"a10", "a9"},
	} {
		if !workItemLess(c.a, c.b) || workItemLess(c.b, c.a) {
			t.Errorf("workItemLess(%q, %q) and its reverse = %v, %v; want true, false",
				c.a, c.b, workItemLess(c.a, c.b), workItemLess(c.b, c.a))
		}
	}

	want := []ids.ItemID{"007", "7", "9", "10", "100", "a10", "a9", "b"}
	for _, x := range want {
		for _, y := range want {
			xy, yx := workItemCompare(x, y), workItemCompare(y, x)
			if xy != -yx || (xy == 0) != (x == y) {
				t.Errorf("workItemCompare(%q, %q) = %d and reversed %d: not a total order", x, y, xy, yx)
			}
			for _, z := range want {
				if xy < 0 && workItemCompare(y, z) < 0 && workItemCompare(x, z) >= 0 {
					t.Errorf("%q < %q < %q but not %q < %q", x, y, z, x, z)
				}
			}
		}
	}
	for i := range want {
		in := append(slices.Clone(want[i:]), want[:i]...)
		slices.Reverse(in)
		slices.SortStableFunc(in, workItemCompare)
		if !slices.Equal(in, want) {
			t.Errorf("sorted from rotation %d = %q, want %q", i, in, want)
		}
	}
}

// TestWorkLabelsFallback checks that one read looks up its sessions and its
// items with one call each, that an item the ledger does not know keeps the
// label built from the fact, and that waits and holds convert under the
// object rules.
func TestWorkLabelsFallback(t *testing.T) {
	ctx := inTenant(t)
	zone := time.FixedZone("x", 8*3600)
	since := time.Date(2027, 1, 2, 9, 30, 0, 0, zone)
	tx := &gorm.DB{}
	issue := &Ref{Text: "#12", URL: "https://example.com/12"}
	twelve := ItemLabel{ID: "12", Kind: ItemUnit, Project: "project-a", Issue: issue, Title: "ledger twelve"}
	fourteen := ItemLabel{ID: "14", Kind: ItemUnit, Project: "project-a", Title: "ledger fourteen"}
	owner := ItemLabel{ID: "21", Kind: ItemUnit, Project: "project-a", Title: "owner"}
	items := &fakeLabelItems{items: []ItemLabel{twelve, fourteen, owner}}
	sessions := &fakeLabelSessions{labels: map[ids.SessionID]SessionLabel{
		"s-1": {Kind: SessionEngineer, Item: &ItemLabel{ID: "14", Title: "agent fourteen"}},
		"s-2": {Kind: "auditor"},
	}}
	labeler := workLabeler{items: items, sessions: sessions}

	object := func(kind ObjectKind, id string) *WorkObjectRef {
		return &WorkObjectRef{ObjectRef: ObjectRef{Kind: kind, ID: id, Project: "project-a"}}
	}
	sessionObj := object(ObjectSession, "s-1")
	runObj := object(ObjectRun, "r-1")
	runObj.Session = &WorkSessionRef{ID: "s-2"}
	entryObj := object(ObjectTrainEntry, "e-1")
	entryObj.Item = "21"
	knownItem, unknownItem := object(ObjectItem, "12"), object(ObjectItem, "15")
	knownItem.Title, unknownItem.Title = "fact twelve", "fact fifteen"
	sandboxObj := object(ObjectSandbox, "sb-7")
	sandboxObj.Title = "sandbox sb-7"
	waits := []WorkWaitFact{
		{Kind: WaitSession, Object: sessionObj, Since: &since},
		{Kind: WaitRun, Object: runObj},
		{Kind: WaitTrainEntry, Object: entryObj},
		{Kind: WaitItem, Object: knownItem, Step: "landed"},
		{Kind: WaitItem, Object: unknownItem, Step: "landed"},
		{Kind: WaitOther, Object: sandboxObj, Detail: "sandbox start"},
		{Kind: WaitScheduledResume, Until: &since},
	}

	var need workNeed
	wantItems := []string{"12", "13", "14", "15", "21"}
	for i := range 50 {
		need.item(ids.ItemID(fmt.Sprint(100 + i)))
		wantItems = append(wantItems, fmt.Sprint(100+i))
	}
	slices.Sort(wantItems)
	need.item("12")
	need.item("13")
	need.item("12")
	need.item("")
	for _, w := range waits {
		need.wait(w)
	}
	need.session(&WorkSessionRef{ID: "s-9"})
	need.session(nil)

	labels, err := labeler.resolve(ctx, tx, &need)
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	if got := items.calls(); len(got) != 1 || got[0].Tx != tx || !slices.Equal(got[0].Args[0], wantItems) {
		t.Errorf("item lookups = %+v, want one call in tx with %q", got, wantItems)
	}
	if got := sessions.calls(); len(got) != 1 || got[0].Tx != tx || !slices.Equal(got[0].Args[0], []string{"s-1", "s-2", "s-9"}) {
		t.Errorf("session lookups = %+v, want one call in tx with s-1, s-2, s-9", got)
	}

	if got := labels.item(ItemLabel{ID: "12", Kind: ItemUnit, Title: "fact twelve"}); !reflect.DeepEqual(got, twelve) || got.Issue == issue {
		t.Errorf("known item = %+v, want the ledger's label in a copy", got)
	}
	fallback := ItemLabel{ID: "13", Kind: ItemTask, Project: "project-b", Title: "fact thirteen"}
	if got := labels.item(fallback); !reflect.DeepEqual(got, fallback) {
		t.Errorf("unknown item = %+v, want the fallback %+v", got, fallback)
	}
	engineer := &SessionLabel{ID: "s-1", Kind: SessionEngineer, Item: &fourteen}
	if got := labels.session(&WorkSessionRef{ID: "s-1"}); !reflect.DeepEqual(got, engineer) {
		t.Errorf("session s-1 = %+v, want %+v with the ledger's item", got, engineer)
	}
	other := &SessionLabel{ID: "s-2", Kind: SessionOther}
	if got := labels.session(&WorkSessionRef{ID: "s-2"}); !reflect.DeepEqual(got, other) {
		t.Errorf("session s-2 = %+v, want %+v", got, other)
	}
	if got := labels.session(&WorkSessionRef{ID: "s-9"}); got != nil {
		t.Errorf("unknown session = %+v, want nil", got)
	}
	if got := labels.session(nil); got != nil {
		t.Errorf("nil session = %+v, want nil", got)
	}

	sinceUTC := since.UTC()
	label := func(kind ObjectKind, id, title string, item *ItemLabel, s *SessionLabel) *ObjectLabel {
		return &ObjectLabel{Kind: kind, ID: id, Project: "project-a", Item: item, Session: s, Title: title}
	}
	wantWaits := []Wait{
		{Kind: WaitSession, Object: label(ObjectSession, "s-1", "", &fourteen, engineer), Since: &sinceUTC},
		{Kind: WaitRun, Object: label(ObjectRun, "r-1", "", nil, other)},
		{Kind: WaitTrainEntry, Object: label(ObjectTrainEntry, "e-1", "", &owner, nil)},
		{Kind: WaitItem, Object: label(ObjectItem, "12", "ledger twelve", &twelve, nil), Step: "landed"},
		{Kind: WaitItem, Object: label(ObjectItem, "15", "fact fifteen", nil, nil), Step: "landed"},
		{Kind: WaitOther, Object: label(ObjectSandbox, "", "", nil, nil), Detail: "sandbox start"},
		{Kind: WaitScheduledResume, Until: &sinceUTC},
	}
	for i, w := range waits {
		got := labels.wait(w)
		if !reflect.DeepEqual(got, wantWaits[i]) {
			t.Errorf("wait %d = %s, want %s", i, workTestJSON(t, got), workTestJSON(t, wantWaits[i]))
		}
		if got.Since != nil && got.Since.Location() != time.UTC {
			t.Errorf("wait %d since in %v, want UTC", i, got.Since.Location())
		}
	}

	md := &fakeMarkdown{}
	hold := workHold(md, WorkHoldFact{Kind: HoldHalted, Reason: "<b>stop</b>", Since: since, ByUser: true})
	wantHold := Hold{Kind: HoldHalted, ReasonHTML: "&lt;b&gt;stop&lt;/b&gt;", Since: sinceUTC, ByUser: true}
	if !reflect.DeepEqual(hold, wantHold) || !slices.Equal(md.inline, []string{"<b>stop</b>"}) || len(md.blocks) != 0 {
		t.Errorf("hold = %+v, rendered inline %q and block %q; want %+v rendered once inline", hold, md.inline, md.blocks, wantHold)
	}

	quietItems, quietSessions := &fakeLabelItems{}, &fakeLabelSessions{}
	quiet := workLabeler{items: quietItems, sessions: quietSessions}
	for _, n := range []*workNeed{nil, {}} {
		if _, err := quiet.resolve(ctx, tx, n); err != nil {
			t.Errorf("resolve of an empty need: %v", err)
		}
	}
	if n := len(quietItems.calls()) + len(quietSessions.calls()); n != 0 {
		t.Errorf("an empty need made %d lookups, want none", n)
	}

	cause := errors.New("ledger down")
	for name, failing := range map[string]workLabeler{
		"items":    {items: &fakeLabelItems{fakeLabelLog: fakeLabelLog{fail: cause}}, sessions: sessions},
		"sessions": {items: items, sessions: &fakeLabelSessions{fakeLabelLog: fakeLabelLog{fail: cause}}},
	} {
		if got, err := failing.resolve(ctx, tx, &need); !errors.Is(err, cause) || got != nil {
			t.Errorf("%s failing: labels %v, error %v; want no labels and the cause", name, got, err)
		}
	}
}

func workTestJSON(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return string(b)
}

// workNull records "Type.member" for every member inside v that is a null
// pointer, as present records the members that hold a value.
func workNull(v any, seen map[string]bool) {
	walk(reflect.ValueOf(v), "", func(owner reflect.Type, name, _ string, m reflect.Value) {
		if m.Kind() == reflect.Pointer && m.IsNil() {
			seen[owner.Name()+"."+name] = true
		}
	})
}

// workCheckNulls fails for every nullable member among the types root
// reaches that seen does not list as null, unless skip names it with the
// reason no port input can produce it null, and for a skipped member that
// seen lists after all.
func workCheckNulls(t *testing.T, root reflect.Type, seen map[string]bool, skip map[string]string) {
	t.Helper()
	types := reachable([]reflect.Type{root})
	nullable := map[string]bool{}
	for name, typ := range types {
		for i := range typ.NumField() {
			if memberName(typ.Field(i)) != "" && typ.Field(i).Type.Kind() == reflect.Pointer {
				nullable[name+"."+memberName(typ.Field(i))] = true
			}
		}
	}
	for key := range nullable {
		reason, skipped := skip[key]
		switch {
		case skipped && seen[key]:
			t.Errorf("%s is listed as never null (%s) but is null", key, reason)
		case !skipped && !seen[key]:
			t.Errorf("no input of the scenarios gives %s the value null", key)
		}
	}
	for key := range skip {
		if !nullable[key] {
			t.Errorf("%s is listed as never null but is not a nullable member", key)
		}
	}
}
