package store

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
)

var listEpoch = time.Date(2027, 1, 1, 10, 0, 0, 0, time.UTC)

// listFixture holds three commands of one project and one of another, with
// records at shared and distinct times, so that ties on the time are ordered
// by command and sequence.
type listFixture struct {
	ctx      context.Context
	db       *gorm.DB
	project  ids.ProjectID
	commands []Command
	fetches  []Fetch
}

func seedFetchList(t *testing.T, ctx context.Context, db *gorm.DB) listFixture {
	t.Helper()
	fx := listFixture{ctx: ctx, db: db, project: ids.New[ids.ProjectID]()}
	sb := runningSandbox(t, ctx, db, "sb", fx.project)
	service := runningSandbox(t, ctx, db, "service", "")
	for _, k := range []ids.IdempotencyKey{"c1", "c2", "c3"} {
		fx.commands = append(fx.commands, mustInsertCommand(t, ctx, db, newTestCommand(k, sb.ID, exec.CommandStarting)))
	}
	fx.commands = append(fx.commands, mustInsertCommand(t, ctx, db, newTestCommand("c4", service.ID, exec.CommandStarting)))
	missing := []exec.MissingCredential{{Name: "n", Reason: exec.MissingAbsent}}
	add := func(c int, origin exec.OriginID, at time.Duration, ok bool) {
		f := Fetch{Command: fx.commands[c].ID, Origin: origin, At: listEpoch.Add(at), Names: []string{"n"}, OK: ok}
		if !ok {
			f.Missing = missing
		}
		fx.fetches = append(fx.fetches, mustInsertFetch(t, ctx, db, f))
	}
	add(0, "o1", 0, true)
	add(0, "o2", time.Minute, false)
	add(1, "o1", time.Minute, true)
	add(2, "o1", time.Minute, true)
	add(2, "o1", time.Minute, false)
	add(3, "o2", 2*time.Minute, true)
	add(1, "o2", 90*time.Second, true)
	return fx
}

// want returns the fixture's records that satisfy keep, newest first.
func (fx listFixture) want(keep func(Fetch) bool) []Fetch {
	var out []Fetch
	for _, f := range fx.fetches {
		if keep(f) {
			out = append(out, f)
		}
	}
	slices.SortFunc(out, func(a, b Fetch) int {
		switch {
		case a.At.After(b.At):
			return -1
		case a.At.Before(b.At):
			return 1
		case a.Command != b.Command:
			return -compareStrings(string(a.Command), string(b.Command))
		}
		return b.Seq - a.Seq
	})
	return out
}

func compareStrings(a, b string) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

func keys(fs []Fetch) []FetchPosition {
	out := make([]FetchPosition, len(fs))
	for i, f := range fs {
		out[i] = FetchPosition{At: f.At.UTC(), Command: f.Command, Seq: f.Seq}
	}
	return out
}

func (fx listFixture) list(t *testing.T, f FetchFilter, after *FetchPosition, limit int) []Fetch {
	t.Helper()
	got, err := ListFetches(fx.ctx, fx.db, f, after, limit)
	if err != nil {
		t.Fatalf("ListFetches: %v", err)
	}
	return got
}

func checkKeys(t *testing.T, what string, got, want []Fetch) {
	t.Helper()
	if !slices.Equal(keys(got), keys(want)) {
		t.Errorf("%s = %v, want %v", what, keys(got), keys(want))
	}
}

// pageAll reads every page of the given size and returns the records in order.
func (fx listFixture) pageAll(t *testing.T, f FetchFilter, size int) []Fetch {
	t.Helper()
	var all []Fetch
	var after *FetchPosition
	for range 100 {
		page := fx.list(t, f, after, size)
		all = append(all, page...)
		if len(page) < size {
			return all
		}
		last := page[len(page)-1]
		after = &FetchPosition{At: last.At, Command: last.Command, Seq: last.Seq}
	}
	t.Fatal("paging does not end")
	return nil
}

func TestListFetchesOrder(t *testing.T) {
	tn := openTenants(t)
	fx := seedFetchList(t, tn.first, tn.db)
	want := fx.want(func(Fetch) bool { return true })
	checkKeys(t, "ListFetches", fx.list(t, FetchFilter{}, nil, 100), want)
	checkKeys(t, "limit 3", fx.list(t, FetchFilter{}, nil, 3), want[:3])
	if n, err := CountFetches(fx.ctx, fx.db, FetchFilter{}); err != nil || n != len(want) {
		t.Errorf("CountFetches = %d, %v; want %d", n, err, len(want))
	}
	got := fx.list(t, FetchFilter{}, nil, 1)[0]
	if got.Project != fx.project && got.Project != "" {
		t.Errorf("project = %q", got.Project)
	}
	for _, limit := range []int{0, -1} {
		if _, err := ListFetches(fx.ctx, fx.db, FetchFilter{}, nil, limit); !errors.Is(err, exec.ErrInvalidRequest) {
			t.Errorf("limit %d: error %v, want exec.ErrInvalidRequest", limit, err)
		}
	}
}

func TestListFetchesFilters(t *testing.T) {
	tn := openTenants(t)
	fx := seedFetchList(t, tn.first, tn.db)
	yes, no := true, false
	cases := []struct {
		name string
		f    FetchFilter
		keep func(Fetch) bool
	}{
		{"command", FetchFilter{Command: fx.commands[2].ID}, func(f Fetch) bool { return f.Command == fx.commands[2].ID }},
		{"project", FetchFilter{Project: fx.project}, func(f Fetch) bool { return f.Project == fx.project }},
		{"origin", FetchFilter{Origin: "o2"}, func(f Fetch) bool { return f.Origin == "o2" }},
		{"ok", FetchFilter{OK: &yes}, func(f Fetch) bool { return f.OK }},
		{"not ok", FetchFilter{OK: &no}, func(f Fetch) bool { return !f.OK }},
		{"combined", FetchFilter{Project: fx.project, Origin: "o1", OK: &yes}, func(f Fetch) bool { return f.Project == fx.project && f.Origin == "o1" && f.OK }},
		{"none", FetchFilter{Command: fx.commands[3].ID, Origin: "o1"}, func(Fetch) bool { return false }},
	}
	for _, c := range cases {
		want := fx.want(c.keep)
		checkKeys(t, c.name, fx.list(t, c.f, nil, 100), want)
		if n, err := CountFetches(fx.ctx, fx.db, c.f); err != nil || n != len(want) {
			t.Errorf("%s: CountFetches = %d, %v; want %d", c.name, n, err, len(want))
		}
	}
	if len(fx.want(func(f Fetch) bool { return f.Project == "" })) == 0 {
		t.Fatal("fixture has no service-level record")
	}
}

func TestListFetchesKeyset(t *testing.T) {
	tn := openTenants(t)
	fx := seedFetchList(t, tn.first, tn.db)
	want := fx.want(func(Fetch) bool { return true })
	for _, size := range []int{1, 2, 3, len(want), len(want) + 1} {
		checkKeys(t, "paging", fx.pageAll(t, FetchFilter{}, size), want)
	}
	yes := true
	f := FetchFilter{OK: &yes}
	checkKeys(t, "filtered paging", fx.pageAll(t, f, 2), fx.want(func(f Fetch) bool { return f.OK }))

	// A position that is not a record still splits the order strictly.
	mid := FetchPosition{At: listEpoch.Add(time.Minute), Command: "~", Seq: 1}
	got := fx.list(t, FetchFilter{}, &mid, 100)
	checkKeys(t, "after a position between records", got, fx.want(func(f Fetch) bool { return !f.At.After(mid.At) }))
}

func TestListFetchesKeysetAfterDelete(t *testing.T) {
	tn := openTenants(t)
	fx := seedFetchList(t, tn.first, tn.db)
	want := fx.want(func(Fetch) bool { return true })
	first := fx.list(t, FetchFilter{}, nil, 2)
	last := first[1]
	// Retention removes the record the cursor names and one after it.
	for _, gone := range []Fetch{want[1], want[3]} {
		res := fx.db.WithContext(fx.ctx).Where("command_id = ? AND seq = ?", gone.Command, gone.Seq).Delete(&fetchRow{})
		if res.Error != nil || res.RowsAffected != 1 {
			t.Fatalf("delete %v: %v, %d rows", gone, res.Error, res.RowsAffected)
		}
	}
	rest := fx.list(t, FetchFilter{}, &FetchPosition{At: last.At, Command: last.Command, Seq: last.Seq}, 100)
	checkKeys(t, "page after the deletions", rest, []Fetch{want[2], want[4], want[5], want[6]})
}

func TestListFetchesTimeBounds(t *testing.T) {
	tn := openTenants(t)
	fx := seedFetchList(t, tn.first, tn.db)
	from, to := listEpoch.Add(time.Minute), listEpoch.Add(2*time.Minute)
	checkKeys(t, "from inclusive", fx.list(t, FetchFilter{From: from}, nil, 100), fx.want(func(f Fetch) bool { return !f.At.Before(from) }))
	checkKeys(t, "to exclusive", fx.list(t, FetchFilter{To: to}, nil, 100), fx.want(func(f Fetch) bool { return f.At.Before(to) }))
	checkKeys(t, "window", fx.list(t, FetchFilter{From: from, To: to}, nil, 100), fx.want(func(f Fetch) bool { return !f.At.Before(from) && f.At.Before(to) }))
	n, err := CountFetches(fx.ctx, fx.db, FetchFilter{From: from, To: to})
	if err != nil || n != len(fx.want(func(f Fetch) bool { return !f.At.Before(from) && f.At.Before(to) })) {
		t.Errorf("CountFetches in the window = %d, %v", n, err)
	}
	// A bound in another zone is the same instant.
	zoned := from.In(time.FixedZone("UTC+8", 8*3600))
	checkKeys(t, "zoned from", fx.list(t, FetchFilter{From: zoned}, nil, 100), fx.want(func(f Fetch) bool { return !f.At.Before(from) }))
}

func TestListFetchesAfterCommandDeleted(t *testing.T) {
	tn := openTenants(t)
	ctx, db := tn.first, tn.db
	project := ids.New[ids.ProjectID]()
	sb := runningSandbox(t, ctx, db, "sb", project)
	gone := mustInsertCommand(t, ctx, db, newTestCommand("gone", sb.ID, exec.CommandStarting))
	mustInsertFetch(t, ctx, db, Fetch{Command: gone.ID, Origin: "o", At: listEpoch, Names: []string{"n"}, OK: true})
	if err := DeleteCommand(ctx, db, gone.ID); err != nil {
		t.Fatal(err)
	}
	got, err := ListFetches(ctx, db, FetchFilter{Project: project}, nil, 10)
	if err != nil || len(got) != 1 || got[0].Command != gone.ID || got[0].Project != project {
		t.Errorf("ListFetches = %+v, %v; want the record with project %q", got, err, project)
	}
	if n, err := CountFetches(ctx, db, FetchFilter{Command: gone.ID}); err != nil || n != 1 {
		t.Errorf("CountFetches = %d, %v; want 1", n, err)
	}
	if f, err := FetchByKey(ctx, db, gone.ID, 1); err != nil || f.Project != project {
		t.Errorf("FetchByKey = %+v, %v", f, err)
	}
}

func TestListFetchesTenants(t *testing.T) {
	tn := openTenants(t)
	fx := seedFetchList(t, tn.first, tn.db)
	if got := fx.list(t, FetchFilter{}, nil, 100); len(got) != len(fx.fetches) {
		t.Fatalf("own tenant lists %d records, want %d", len(got), len(fx.fetches))
	}
	other := listFixture{ctx: tn.second, db: tn.db}
	if got := other.list(t, FetchFilter{}, nil, 100); len(got) != 0 {
		t.Errorf("other tenant lists %+v, want none", got)
	}
	if n, err := CountFetches(tn.second, tn.db, FetchFilter{}); err != nil || n != 0 {
		t.Errorf("other tenant counts %d, %v; want 0", n, err)
	}
	f := fx.fetches[0]
	if _, err := FetchByKey(tn.second, tn.db, f.Command, f.Seq); !errors.Is(err, ErrNoFetch) {
		t.Errorf("FetchByKey in the other tenant: error %v, want ErrNoFetch", err)
	}
	if _, err := ListFetches(t.Context(), tn.db, FetchFilter{}, nil, 1); !errors.Is(err, tenant.ErrNoTenantInContext) {
		t.Errorf("ListFetches without a tenant: error %v, want tenant.ErrNoTenantInContext", err)
	}
	if _, err := CountFetches(t.Context(), tn.db, FetchFilter{}); !errors.Is(err, tenant.ErrNoTenantInContext) {
		t.Errorf("CountFetches without a tenant: error %v, want tenant.ErrNoTenantInContext", err)
	}
}

func TestFetchByKey(t *testing.T) {
	tn := openTenants(t)
	fx := seedFetchList(t, tn.first, tn.db)
	for _, want := range fx.fetches {
		got, err := FetchByKey(fx.ctx, fx.db, want.Command, want.Seq)
		if err != nil {
			t.Fatal(err)
		}
		if got.Command != want.Command || got.Seq != want.Seq || got.Origin != want.Origin || got.OK != want.OK ||
			!got.At.Equal(want.At) || !slices.Equal(got.Names, want.Names) || len(got.Missing) != len(want.Missing) {
			t.Errorf("FetchByKey = %+v, want %+v", got, want)
		}
	}
	for _, c := range []struct {
		command ids.CommandID
		seq     int
	}{{fx.commands[0].ID, 9}, {ids.New[ids.CommandID](), 1}} {
		if _, err := FetchByKey(fx.ctx, fx.db, c.command, c.seq); !errors.Is(err, ErrNoFetch) {
			t.Errorf("FetchByKey(%v, %d): error %v, want ErrNoFetch", c.command, c.seq, err)
		}
	}
}
