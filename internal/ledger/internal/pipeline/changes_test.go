package pipeline

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/changelog"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/internal/ledgerdbtest"
)

// changeReader is the part of ledger.Reader that ChangeLog answers.
type changeReader interface {
	changeseq.Waiter
	Changes(ctx context.Context, tx *gorm.DB, q ledger.ChangeQuery) (ledger.ChangePage, error)
	Change(ctx context.Context, tx *gorm.DB, number int64) (ledger.Change, error)
	RecentChanges(ctx context.Context, tx *gorm.DB, q ledger.RecentQuery) ([]ledger.Change, error)
	LatestChange(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (int64, error)
}

var _ changeReader = (*ChangeLog)(nil)

const (
	tenantA tenant.ID = "tenant-a"
	tenantB tenant.ID = "tenant-b"
	tenantC tenant.ID = "tenant-c"
)

// reads is a ChangeLog on a fixture, with a context for each tenant.
type reads struct {
	f    ledgerdbtest.Fixture
	seq  changeseq.Seq
	cl   *ChangeLog
	a, b context.Context
	c    context.Context
}

func newReads(t *testing.T) *reads {
	t.Helper()
	f := ledgerdbtest.Open(t, []changelog.Stream{Stream()})
	seq := changeseq.New()
	cl, err := NewChangeLog(Config{DB: f.DB, Log: f.Log, Keys: f.Keys, Seq: seq})
	if err != nil {
		t.Fatalf("NewChangeLog: %v", err)
	}
	bg := context.Background()
	return &reads{
		f: f, seq: seq, cl: cl,
		a: tenanttest.Enter(t, bg, tenantA), b: tenanttest.Enter(t, bg, tenantB), c: tenanttest.Enter(t, bg, tenantC),
	}
}

// spec is a change to append: its tenant, project, kind and event kind.
type spec struct {
	t     tenant.ID
	p     ids.ProjectID
	kind  ledger.ChangeKind
	event ledger.EventKind
}

func specChange(s spec) ledger.Change {
	return ledger.Change{
		Project: s.p, Item: ids.ItemID("item-" + string(s.p)), Kind: s.kind,
		At: time.Date(2027, 1, 2, 3, 4, 5, 0, time.UTC), By: engine,
		Detail: ledger.ChangeDetail{EventKind: s.event},
	}
}

// appendAll appends specs in one committed transaction and returns the
// positions.
func (r *reads) appendAll(t *testing.T, specs ...spec) []int64 {
	t.Helper()
	var positions []int64
	err := db.Transact(r.a, r.f.DB, func(_ context.Context, tx *gorm.DB) error {
		positions = r.appendIn(t, tx, specs...)
		return nil
	})
	if err != nil {
		t.Fatalf("append transaction: %v", err)
	}
	return positions
}

func (r *reads) appendIn(t *testing.T, tx *gorm.DB, specs ...spec) []int64 {
	t.Helper()
	var positions []int64
	for _, s := range specs {
		rec, err := encodeChange(s.t, specChange(s))
		if err != nil {
			t.Fatalf("encoding %+v: %v", s, err)
		}
		n, err := r.f.Log.Append(tx, StreamName, rec)
		if err != nil {
			t.Fatalf("appending %+v: %v", s, err)
		}
		positions = append(positions, n)
	}
	return positions
}

// seed appends the entries below, positions 1 to 8:
//
//	1 A/pa item-updated     2 B/pa event created   3 A/pb event created
//	4 A/pa event issue-linked  5 B/pb item-updated  6 A/pb wait-started
//	7 A/pa hold-placed      8 B/pa item-updated
func (r *reads) seed(t *testing.T) {
	t.Helper()
	got := r.appendAll(t,
		spec{tenantA, projectA, ledger.ChangeItemUpdated, ""},
		spec{tenantB, projectA, ledger.ChangeEvent, ledger.EventCreated},
		spec{tenantA, projectB, ledger.ChangeEvent, ledger.EventCreated},
		spec{tenantA, projectA, ledger.ChangeEvent, ledger.EventIssueLinked},
		spec{tenantB, projectB, ledger.ChangeItemUpdated, ""},
		spec{tenantA, projectB, ledger.ChangeWaitStarted, ""},
		spec{tenantA, projectA, ledger.ChangeHoldPlaced, ""},
		spec{tenantB, projectA, ledger.ChangeItemUpdated, ""},
	)
	if !slices.Equal(got, []int64{1, 2, 3, 4, 5, 6, 7, 8}) {
		t.Fatalf("seed positions = %v", got)
	}
}

func changeNumbers(cs []ledger.Change) []int64 {
	out := make([]int64, len(cs))
	for i, c := range cs {
		out[i] = c.Number
	}
	return out
}

func wantNumbers(t *testing.T, what string, got []ledger.Change, want ...int64) {
	t.Helper()
	if g := changeNumbers(got); !slices.Equal(g, want) {
		t.Errorf("%s = %v, want %v", what, g, want)
	}
}

func TestNewChangeLogRefusesIncompleteConfig(t *testing.T) {
	f := ledgerdbtest.Open(t, []changelog.Stream{Stream()})
	full := Config{DB: f.DB, Log: f.Log, Keys: f.Keys, Seq: changeseq.New()}
	if _, err := NewChangeLog(full); err != nil {
		t.Fatalf("NewChangeLog without Store and the rest: %v", err)
	}
	for _, tc := range []struct {
		field string
		clear func(*Config)
	}{
		{"DB", func(c *Config) { c.DB = nil }},
		{"Log", func(c *Config) { c.Log = nil }},
		{"Keys", func(c *Config) { c.Keys = nil }},
		{"Seq", func(c *Config) { c.Seq = nil }},
	} {
		t.Run(tc.field, func(t *testing.T) {
			c := full
			tc.clear(&c)
			cl, err := NewChangeLog(c)
			if !errors.Is(err, ErrInvalidConfig) || cl != nil {
				t.Fatalf("NewChangeLog = %v, %v; want an error wrapping ErrInvalidConfig", cl, err)
			}
			if !strings.Contains(err.Error(), tc.field) {
				t.Fatalf("error %q does not name %s", err, tc.field)
			}
		})
	}
}

func TestChangesByProjectAndTenant(t *testing.T) {
	r := newReads(t)
	r.seed(t)
	for _, tc := range []struct {
		name string
		ctx  context.Context
		p    ids.ProjectID
		want []int64
	}{
		{"project a of tenant a", r.a, projectA, []int64{1, 4, 7}},
		{"project b of tenant a", r.a, projectB, []int64{3, 6}},
		{"every project of tenant a", r.a, "", []int64{1, 3, 4, 6, 7}},
		{"every project of tenant b", r.b, "", []int64{2, 5, 8}},
		{"project b of tenant b", r.b, projectB, []int64{5}},
		{"tenant without changes", r.c, "", nil},
		{"unknown project", r.a, "project-none", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			page, err := r.cl.Changes(tc.ctx, nil, ledger.ChangeQuery{Project: tc.p, Limit: 100})
			if err != nil {
				t.Fatalf("Changes: %v", err)
			}
			wantNumbers(t, "numbers", page.Changes, tc.want...)
			for _, c := range page.Changes {
				if tc.p != "" && c.Project != tc.p {
					t.Errorf("change %d is of project %q", c.Number, c.Project)
				}
			}
		})
	}

	t.Run("decoded", func(t *testing.T) {
		page, err := r.cl.Changes(r.a, nil, ledger.ChangeQuery{Limit: 100})
		if err != nil {
			t.Fatalf("Changes: %v", err)
		}
		c := page.Changes[1]
		if c.Number != 3 || c.Project != projectB || c.Kind != ledger.ChangeEvent || c.Detail.EventKind != ledger.EventCreated ||
			c.By != engine || !c.At.Equal(specChange(spec{}).At) {
			t.Errorf("change = %+v", c)
		}
	})

	t.Run("limits", func(t *testing.T) {
		for _, limit := range []int{-1, 0, 1001} {
			if _, err := r.cl.Changes(r.a, nil, ledger.ChangeQuery{Limit: limit}); !errors.Is(err, ledger.ErrInvalidQuery) {
				t.Errorf("Changes limit %d = %v, want ErrInvalidQuery", limit, err)
			}
			if _, err := r.cl.RecentChanges(r.a, nil, ledger.RecentQuery{Limit: limit}); !errors.Is(err, ledger.ErrInvalidQuery) {
				t.Errorf("RecentChanges limit %d = %v, want ErrInvalidQuery", limit, err)
			}
		}
		for _, limit := range []int{1, 1000} {
			if _, err := r.cl.Changes(r.a, nil, ledger.ChangeQuery{Limit: limit}); err != nil {
				t.Errorf("Changes limit %d: %v", limit, err)
			}
		}
	})

	t.Run("after below zero", func(t *testing.T) {
		page, err := r.cl.Changes(r.a, nil, ledger.ChangeQuery{After: -7, Limit: 2})
		if err != nil {
			t.Fatalf("Changes: %v", err)
		}
		wantNumbers(t, "numbers", page.Changes, 1, 3)
	})

	t.Run("project that cannot be a key", func(t *testing.T) {
		q := ledger.ChangeQuery{Project: "a/b", Limit: 1}
		if _, err := r.cl.Changes(r.a, nil, q); !errors.Is(err, ledger.ErrInvalidQuery) {
			t.Errorf("Changes = %v, want ErrInvalidQuery", err)
		}
	})
}

func TestChangesPaging(t *testing.T) {
	r := newReads(t)
	r.seed(t)

	type page struct {
		numbers []int64
		next    int64
		more    bool
	}
	read := func(t *testing.T, ctx context.Context, p ids.ProjectID, after int64, limit int) page {
		t.Helper()
		got, err := r.cl.Changes(ctx, nil, ledger.ChangeQuery{Project: p, After: after, Limit: limit})
		if err != nil {
			t.Fatalf("Changes after %d: %v", after, err)
		}
		return page{changeNumbers(got.Changes), got.Next, got.More}
	}
	check := func(t *testing.T, what string, got, want page) {
		t.Helper()
		if !slices.Equal(got.numbers, want.numbers) || got.next != want.next || got.more != want.more {
			t.Errorf("%s = %+v, want %+v", what, got, want)
		}
	}

	t.Run("every project", func(t *testing.T) {
		check(t, "page 1", read(t, r.a, "", 0, 2), page{[]int64{1, 3}, 3, true})
		check(t, "page 2", read(t, r.a, "", 3, 2), page{[]int64{4, 6}, 6, true})
		check(t, "page 3", read(t, r.a, "", 6, 2), page{[]int64{7}, 8, false})
		check(t, "after the end", read(t, r.a, "", 8, 2), page{[]int64{}, 8, false})
	})
	t.Run("over another tenant's entries", func(t *testing.T) {
		check(t, "skips 2", read(t, r.a, "", 1, 1), page{[]int64{3}, 3, true})
		check(t, "tenant b", read(t, r.b, "", 0, 2), page{[]int64{2, 5}, 7, true})
		check(t, "tenant b last", read(t, r.b, "", 5, 2), page{[]int64{8}, 8, false})
		check(t, "only other tenants", read(t, r.c, "", 0, 5), page{[]int64{}, 8, false})
	})
	t.Run("one project", func(t *testing.T) {
		check(t, "page 1", read(t, r.a, projectA, 0, 2), page{[]int64{1, 4}, 4, true})
		check(t, "page 2", read(t, r.a, projectA, 4, 2), page{[]int64{7}, 7, false})
		check(t, "after the end", read(t, r.a, projectA, 7, 2), page{[]int64{}, 7, false})
	})
	t.Run("empty stream", func(t *testing.T) {
		e := newReads(t)
		got, err := e.cl.Changes(e.a, nil, ledger.ChangeQuery{After: 5, Limit: 3})
		if err != nil {
			t.Fatalf("Changes: %v", err)
		}
		if len(got.Changes) != 0 || got.Next != 5 || got.More {
			t.Errorf("page = %+v, want an empty page with Next 5", got)
		}
	})
	t.Run("across read windows", func(t *testing.T) {
		w := newReads(t)
		specs := make([]spec, 0, 1503)
		for range 1500 {
			specs = append(specs, spec{tenantB, projectA, ledger.ChangeItemUpdated, ""})
		}
		specs = append(specs,
			spec{tenantA, projectA, ledger.ChangeItemUpdated, ""},
			spec{tenantA, projectB, ledger.ChangeItemUpdated, ""},
			spec{tenantA, projectA, ledger.ChangeItemUpdated, ""})
		w.appendAll(t, specs...)
		got, err := w.cl.Changes(w.a, nil, ledger.ChangeQuery{Limit: 2})
		if err != nil {
			t.Fatalf("Changes: %v", err)
		}
		wantNumbers(t, "numbers", got.Changes, 1501, 1502)
		if got.Next != 1502 || !got.More {
			t.Errorf("Next, More = %d, %v; want 1502, true", got.Next, got.More)
		}
	})
}

func TestChangeByNumber(t *testing.T) {
	r := newReads(t)
	r.seed(t)

	c, err := r.cl.Change(r.a, nil, 3)
	if err != nil {
		t.Fatalf("Change(3): %v", err)
	}
	if c.Number != 3 || c.Project != projectB || c.Kind != ledger.ChangeEvent || c.Detail.EventKind != ledger.EventCreated {
		t.Errorf("Change(3) = %+v", c)
	}

	for _, n := range []int64{2, 8, 0, -4, 9, 1000} {
		_, err := r.cl.Change(r.a, nil, n)
		var nf *ledger.NotFoundError
		if !errors.As(err, &nf) || nf.Kind != ledger.RecordKindChange || nf.ID != strconv.FormatInt(n, 10) {
			t.Errorf("Change(%d) = %v, want *NotFoundError of kind change with ID %d", n, err, n)
		}
		if !errors.Is(err, ledger.ErrNotFound) {
			t.Errorf("Change(%d) does not match ErrNotFound", n)
		}
	}
	if c, err := r.cl.Change(r.b, nil, 2); err != nil || c.Number != 2 {
		t.Errorf("Change(2) of tenant b = %+v, %v", c, err)
	}

	t.Run("undecodable entry names its position", func(t *testing.T) {
		err := db.Transact(r.a, r.f.DB, func(_ context.Context, tx *gorm.DB) error {
			_, aerr := r.f.Log.Append(tx, StreamName, changelog.Record{Kind: "bogus", Key: "tenant-a/project-a", Tenant: "tenant-a"})
			return aerr
		})
		if err != nil {
			t.Fatalf("append: %v", err)
		}
		if _, err := r.cl.Change(r.a, nil, 9); err == nil || !strings.Contains(err.Error(), "change entry 9") {
			t.Errorf("Change(9) = %v, want an error naming entry 9", err)
		}
	})
}

func TestRecentChanges(t *testing.T) {
	r := newReads(t)
	r.seed(t)
	recent := func(t *testing.T, ctx context.Context, q ledger.RecentQuery) []ledger.Change {
		t.Helper()
		got, err := r.cl.RecentChanges(ctx, nil, q)
		if err != nil {
			t.Fatalf("RecentChanges(%+v): %v", q, err)
		}
		return got
	}

	wantNumbers(t, "every project", recent(t, r.a, ledger.RecentQuery{Limit: 10}), 7, 6, 4, 3, 1)
	wantNumbers(t, "limit", recent(t, r.a, ledger.RecentQuery{Limit: 3}), 7, 6, 4)
	wantNumbers(t, "project a", recent(t, r.a, ledger.RecentQuery{Project: projectA, Limit: 10}), 7, 4, 1)
	wantNumbers(t, "project a limit", recent(t, r.a, ledger.RecentQuery{Project: projectA, Limit: 2}), 7, 4)
	wantNumbers(t, "project b", recent(t, r.a, ledger.RecentQuery{Project: projectB, Limit: 10}), 6, 3)
	wantNumbers(t, "tenant b", recent(t, r.b, ledger.RecentQuery{Limit: 2}), 8, 5)
	wantNumbers(t, "other tenant of a project", recent(t, r.b, ledger.RecentQuery{Project: projectB, Limit: 5}), 5)
	wantNumbers(t, "tenant without changes", recent(t, r.c, ledger.RecentQuery{Limit: 5}))
	wantNumbers(t, "kinds", recent(t, r.a, ledger.RecentQuery{Kinds: []ledger.ChangeKind{ledger.ChangeEvent}, Limit: 10}), 4, 3)
	wantNumbers(t, "two kinds", recent(t, r.a, ledger.RecentQuery{
		Kinds: []ledger.ChangeKind{ledger.ChangeHoldPlaced, ledger.ChangeItemUpdated}, Limit: 10,
	}), 7, 1)
	wantNumbers(t, "kinds and project", recent(t, r.a, ledger.RecentQuery{
		Project: projectB, Kinds: []ledger.ChangeKind{ledger.ChangeWaitStarted}, Limit: 10,
	}), 6)
	wantNumbers(t, "kinds limit", recent(t, r.a, ledger.RecentQuery{
		Kinds: []ledger.ChangeKind{ledger.ChangeEvent, ledger.ChangeItemUpdated}, Limit: 2,
	}), 4, 3)

	t.Run("newest first across read windows", func(t *testing.T) {
		w := newReads(t)
		specs := []spec{{tenantB, projectA, ledger.ChangeItemUpdated, ""}, {tenantA, projectA, ledger.ChangeHoldPlaced, ""}}
		for range 2100 {
			specs = append(specs, spec{tenantB, projectB, ledger.ChangeItemUpdated, ""})
		}
		w.appendAll(t, specs...)
		for _, q := range []ledger.RecentQuery{
			{Limit: 1},
			{Project: projectA, Kinds: []ledger.ChangeKind{ledger.ChangeHoldPlaced}, Limit: 1},
		} {
			got, err := w.cl.RecentChanges(w.a, nil, q)
			if err != nil {
				t.Fatalf("RecentChanges(%+v): %v", q, err)
			}
			wantNumbers(t, "oldest kept entry of the tenant", got, 2)
		}
	})
}

func TestRecentChangesEventKinds(t *testing.T) {
	r := newReads(t)
	r.seed(t)
	for _, tc := range []struct {
		name string
		q    ledger.RecentQuery
		want []int64
	}{
		{"events of one kind, others pass", ledger.RecentQuery{EventKinds: []ledger.EventKind{ledger.EventIssueLinked}, Limit: 10}, []int64{7, 6, 4, 1}},
		{"other kind", ledger.RecentQuery{EventKinds: []ledger.EventKind{ledger.EventCreated}, Limit: 10}, []int64{7, 6, 3, 1}},
		{"both kinds", ledger.RecentQuery{EventKinds: []ledger.EventKind{ledger.EventCreated, ledger.EventIssueLinked}, Limit: 10}, []int64{7, 6, 4, 3, 1}},
		{"kind event only", ledger.RecentQuery{
			Kinds: []ledger.ChangeKind{ledger.ChangeEvent}, EventKinds: []ledger.EventKind{ledger.EventCreated}, Limit: 10,
		}, []int64{3}},
		{"kinds without event", ledger.RecentQuery{
			Kinds: []ledger.ChangeKind{ledger.ChangeHoldPlaced}, EventKinds: []ledger.EventKind{ledger.EventCreated}, Limit: 10,
		}, []int64{7}},
		{"project", ledger.RecentQuery{Project: projectA, EventKinds: []ledger.EventKind{ledger.EventCreated}, Limit: 10}, []int64{7, 1}},
		{"limit counts passing changes", ledger.RecentQuery{EventKinds: []ledger.EventKind{ledger.EventCreated}, Limit: 3}, []int64{7, 6, 3}},
		{"no match", ledger.RecentQuery{
			Kinds: []ledger.ChangeKind{ledger.ChangeEvent}, EventKinds: []ledger.EventKind{ledger.EventPlanFailed}, Limit: 10,
		}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := r.cl.RecentChanges(r.a, nil, tc.q)
			if err != nil {
				t.Fatalf("RecentChanges: %v", err)
			}
			wantNumbers(t, "numbers", got, tc.want...)
		})
	}
}

func TestLatestChange(t *testing.T) {
	r := newReads(t)
	latest := func(t *testing.T, ctx context.Context, p ids.ProjectID) int64 {
		t.Helper()
		n, err := r.cl.LatestChange(ctx, nil, p)
		if err != nil {
			t.Fatalf("LatestChange(%q): %v", p, err)
		}
		return n
	}
	if n := latest(t, r.a, ""); n != 0 {
		t.Errorf("empty stream: %d, want 0", n)
	}
	r.seed(t)
	for _, tc := range []struct {
		name string
		ctx  context.Context
		p    ids.ProjectID
		want int64
	}{
		{"project a", r.a, projectA, 7},
		{"project b", r.a, projectB, 6},
		{"every project, newer entries of tenant b ignored", r.a, "", 7},
		{"tenant b", r.b, "", 8},
		{"tenant b project b", r.b, projectB, 5},
		{"no changes of the tenant", r.c, "", 0},
		{"no changes of the project", r.a, "project-none", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if n := latest(t, tc.ctx, tc.p); n != tc.want {
				t.Errorf("LatestChange = %d, want %d", n, tc.want)
			}
		})
	}

	t.Run("across read windows", func(t *testing.T) {
		w := newReads(t)
		specs := []spec{{tenantA, projectA, ledger.ChangeItemUpdated, ""}}
		for range 2100 {
			specs = append(specs, spec{tenantB, projectA, ledger.ChangeItemUpdated, ""})
		}
		w.appendAll(t, specs...)
		if n, err := w.cl.LatestChange(w.a, nil, ""); err != nil || n != 1 {
			t.Errorf("LatestChange = %d, %v; want 1", n, err)
		}
	})
}

func TestChangeReadsTransactions(t *testing.T) {
	r := newReads(t)
	r.seed(t)

	t.Run("the caller's transaction sees its uncommitted appends", func(t *testing.T) {
		err := db.Transact(r.a, r.f.DB, func(ctx context.Context, tx *gorm.DB) error {
			n := r.appendIn(t, tx, spec{tenantA, projectA, ledger.ChangeHoldReleased, ""})[0]
			if n != 9 {
				t.Errorf("appended at %d, want 9", n)
			}
			page, err := r.cl.Changes(ctx, tx, ledger.ChangeQuery{Project: projectA, After: 7, Limit: 5})
			if err != nil {
				t.Fatalf("Changes: %v", err)
			}
			wantNumbers(t, "Changes in tx", page.Changes, 9)
			all, err := r.cl.Changes(ctx, tx, ledger.ChangeQuery{After: 7, Limit: 5})
			if err != nil {
				t.Fatalf("Changes: %v", err)
			}
			wantNumbers(t, "Changes of every project in tx", all.Changes, 9)
			if c, err := r.cl.Change(ctx, tx, 9); err != nil || c.Kind != ledger.ChangeHoldReleased {
				t.Errorf("Change(9) in tx = %+v, %v", c, err)
			}
			if got, err := r.cl.RecentChanges(ctx, tx, ledger.RecentQuery{Limit: 1}); err != nil || len(got) != 1 || got[0].Number != 9 {
				t.Errorf("RecentChanges in tx = %v, %v", got, err)
			}
			if n, err := r.cl.LatestChange(ctx, tx, projectA); err != nil || n != 9 {
				t.Errorf("LatestChange in tx = %d, %v", n, err)
			}

			if n, err := r.cl.LatestChange(r.a, nil, projectA); err != nil || n != 7 {
				t.Errorf("LatestChange without tx, before commit = %d, %v; want 7", n, err)
			}
			if _, err := r.cl.Change(r.a, nil, 9); !errors.Is(err, ledger.ErrNotFound) {
				t.Errorf("Change(9) without tx, before commit = %v, want not found", err)
			}
			return nil
		})
		if err != nil {
			t.Fatalf("transaction: %v", err)
		}
		if n, err := r.cl.LatestChange(r.a, nil, projectA); err != nil || n != 9 {
			t.Errorf("LatestChange after commit = %d, %v; want 9", n, err)
		}
	})

	t.Run("a handle outside a transaction is refused", func(t *testing.T) {
		h := r.f.DB
		if _, err := r.cl.Changes(r.a, h, ledger.ChangeQuery{Limit: 1}); !errors.Is(err, dbtx.ErrNotTransaction) {
			t.Errorf("Changes = %v", err)
		}
		if _, err := r.cl.Change(r.a, h, 1); !errors.Is(err, dbtx.ErrNotTransaction) {
			t.Errorf("Change = %v", err)
		}
		if _, err := r.cl.RecentChanges(r.a, h, ledger.RecentQuery{Limit: 1}); !errors.Is(err, dbtx.ErrNotTransaction) {
			t.Errorf("RecentChanges = %v", err)
		}
		if _, err := r.cl.LatestChange(r.a, h, ""); !errors.Is(err, dbtx.ErrNotTransaction) {
			t.Errorf("LatestChange = %v", err)
		}
	})

	t.Run("no tenant is refused", func(t *testing.T) {
		ctx := context.Background()
		if _, err := r.cl.Changes(ctx, nil, ledger.ChangeQuery{Limit: 1}); !errors.Is(err, tenant.ErrNoTenantInContext) {
			t.Errorf("Changes = %v", err)
		}
		if _, err := r.cl.Change(ctx, nil, 1); !errors.Is(err, tenant.ErrNoTenantInContext) {
			t.Errorf("Change = %v", err)
		}
		if _, err := r.cl.RecentChanges(ctx, nil, ledger.RecentQuery{Limit: 1}); !errors.Is(err, tenant.ErrNoTenantInContext) {
			t.Errorf("RecentChanges = %v", err)
		}
		if _, err := r.cl.LatestChange(ctx, nil, ""); !errors.Is(err, tenant.ErrNoTenantInContext) {
			t.Errorf("LatestChange = %v", err)
		}
	})
}

func TestChangeLogWaiter(t *testing.T) {
	r := newReads(t)
	if got := r.cl.ChangeSeq(); got != r.seq.ChangeSeq() {
		t.Fatalf("ChangeSeq = %d, want the shared sequence's %d", got, r.seq.ChangeSeq())
	}
	before := r.cl.ChangeSeq()

	done := make(chan uint64, 1)
	go func() {
		n, err := r.cl.WaitChange(context.Background(), before)
		if err != nil {
			t.Errorf("WaitChange: %v", err)
		}
		done <- n
	}()
	r.seq.Bump()
	select {
	case n := <-done:
		if n <= before || n != r.cl.ChangeSeq() {
			t.Errorf("WaitChange = %d, want the new sequence above %d", n, before)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("WaitChange did not return after Bump")
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := r.cl.WaitChange(ctx, r.cl.ChangeSeq()); !errors.Is(err, context.Canceled) {
		t.Errorf("WaitChange with an ended context = %v, want context.Canceled", err)
	}
}
