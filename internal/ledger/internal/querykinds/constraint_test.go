package querykinds

import (
	"cmp"
	"context"
	"errors"
	"math/rand"
	"slices"
	"strings"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/ledgertest"
)

func sampleConstraint(waiting, counterpart int, kind ledger.ConstraintKind, value ledger.ConstraintValue, at time.Duration) ledger.Constraint {
	c := ledger.Constraint{
		ConstraintRecord: ledger.ConstraintRecord{
			Key: ledger.ConstraintKey{
				Kind: kind, Waiting: testID[ids.ItemID](waiting), Counterpart: testID[ids.ItemID](counterpart),
				Until: ledger.UntilLanded, Blocks: ledger.BlocksStart,
			},
			Reason: "needs it", RegisteredAt: t0.Add(at),
			RegisteredBy: ledger.Registrant{Kind: ledger.RegistrantKindEngine},
		},
		Value: value,
	}
	if kind == ledger.ConstraintWait {
		c.Key.Counterpart, c.Key.Until, c.Key.Blocks = "", "", ""
	}
	return c
}

// constraintsOf serves the constraints like Reader.Constraints for the
// filters the kind passes on: waiting, counterparts and removed ones. It
// records every filter.
func constraintsOf(all []ledger.Constraint, asked *[]ledger.ConstraintFilter) func(context.Context, *gorm.DB, ledger.ConstraintFilter) ([]ledger.Constraint, error) {
	return func(_ context.Context, _ *gorm.DB, f ledger.ConstraintFilter) ([]ledger.Constraint, error) {
		*asked = append(*asked, f)
		var out []ledger.Constraint
		for _, c := range all {
			if len(f.Waiting) > 0 && !slices.Contains(f.Waiting, c.Key.Waiting) ||
				len(f.Counterparts) > 0 && !slices.Contains(f.Counterparts, c.Key.Counterpart) ||
				c.Removed != nil && !f.IncludeRemoved {
				continue
			}
			out = append(out, c)
		}
		return out, nil
	}
}

func summaryIDs(items []querykind.Summary) []string {
	out := make([]string, len(items))
	for i, s := range items {
		out[i] = s.ID
	}
	return out
}

func TestConstraintKindListAndGet(t *testing.T) {
	live := sampleConstraint(1, 2, ledger.ConstraintDependency, ledger.NotMet, time.Minute)
	removedAgain := sampleConstraint(1, 3, ledger.ConstraintDependency, "", time.Minute)
	removedAgain.Removed = &ledger.Removal{At: t0.Add(time.Hour), Reason: "moot"}
	readded := sampleConstraint(1, 3, ledger.ConstraintDependency, ledger.Met, 2*time.Minute)
	cancelled := sampleConstraint(2, 0, ledger.ConstraintWait, "", time.Minute)
	cancelled.Removed = &ledger.Removal{At: t0.Add(time.Hour)}
	all := []ledger.Constraint{live, removedAgain, readded, cancelled}
	var asked []ledger.ConstraintFilter
	k := constraintKind{r: &ledgertest.Fake{ConstraintsFunc: constraintsOf(all, &asked)}}
	ctx := tenantCtx(t)

	if _, err := k.List(context.Background(), nil, querykind.ListRequest{Limit: 5}); err == nil {
		t.Error("a list without a tenant succeeded")
	}
	page, err := k.List(ctx, nil, querykind.ListRequest{Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if page.Total != 4 || page.Next != "" || len(page.Items) != 4 {
		t.Fatalf("page: %+v", page)
	}
	if !asked[len(asked)-1].IncludeRemoved {
		t.Error("an absent removed filter did not ask for removed constraints")
	}
	idList := summaryIDs(page.Items)
	if idList[1] == idList[2] {
		t.Errorf("a constraint removed and added again with the same key shares an identifier: %v", idList)
	}
	wantSummaries := []querykind.Summary{
		{ID: idList[0], Title: "dependency of " + string(live.Key.Waiting) + " on " + string(live.Key.Counterpart), Status: "not-met", Time: live.RegisteredAt},
		{ID: idList[1], Title: "dependency of " + string(live.Key.Waiting) + " on " + string(removedAgain.Key.Counterpart), Status: "removed", Time: removedAgain.RegisteredAt},
		{ID: idList[2], Title: "dependency of " + string(live.Key.Waiting) + " on " + string(readded.Key.Counterpart), Status: "met", Time: readded.RegisteredAt},
		{ID: idList[3], Title: "wait of " + string(cancelled.Key.Waiting), Status: "cancelled", Time: cancelled.RegisteredAt},
	}
	if !slices.Equal(page.Items, wantSummaries) {
		t.Errorf("summaries:\n got %+v\nwant %+v", page.Items, wantSummaries)
	}

	for i, c := range all {
		rec, err := k.Get(ctx, nil, idList[i])
		if err != nil {
			t.Fatalf("Get(%s): %v", idList[i], err)
		}
		if rec["id"] != idList[i] || rec["waiting"] != string(c.Key.Waiting) || rec["reason"] != "needs it" ||
			rec["registered_at"] != timeText(c.RegisteredAt) {
			t.Errorf("record %d: %v", i, rec)
		}
		if (rec["removed"] == nil) != (c.Removed == nil) || (rec["value"] == nil) != (c.Value == "") {
			t.Errorf("record %d removal or value: %v", i, rec)
		}
	}
	rec, _ := k.Get(ctx, nil, idList[3])
	if rec["counterpart"] != nil || rec["until"] != nil || rec["blocks"] != nil {
		t.Errorf("a wait keeps empty parts as null: %v", rec)
	}

	for _, bad := range []string{
		"", "x", idList[0] + "/x", strings.ReplaceAll(idList[0], "/", "|"),
		strings.Replace(idList[0], string(live.Key.Waiting), "-", 1), strings.Replace(idList[0], string(live.Key.Waiting), "nope", 1),
		strings.Replace(idList[0], "T08:01:00Z", "T08:01:01Z", 1),
	} {
		if _, err := k.Get(ctx, nil, bad); !errors.Is(err, querykind.ErrNotFound) {
			t.Errorf("Get(%q): got %v, want ErrNotFound", bad, err)
		}
	}
}

func TestConstraintKindFilters(t *testing.T) {
	dep := sampleConstraint(1, 2, ledger.ConstraintDependency, ledger.NotMet, time.Minute)
	never := sampleConstraint(1, 3, ledger.ConstraintDependency, ledger.NeverMet, 2*time.Minute)
	wait := sampleConstraint(2, 0, ledger.ConstraintWait, ledger.Met, 3*time.Minute)
	gone := sampleConstraint(3, 1, ledger.ConstraintDependency, "", 4*time.Minute)
	gone.Removed = &ledger.Removal{At: t0.Add(time.Hour)}
	all := []ledger.Constraint{dep, never, wait, gone}
	var asked []ledger.ConstraintFilter
	k := constraintKind{r: &ledgertest.Fake{ConstraintsFunc: constraintsOf(all, &asked)}}
	ctx := tenantCtx(t)
	list := func(filter map[string]any) (querykind.Page, ledger.ConstraintFilter) {
		t.Helper()
		asked = nil
		page, err := k.List(ctx, nil, querykind.ListRequest{Limit: 10, Filter: filter})
		if err != nil {
			t.Fatal(err)
		}
		return page, asked[len(asked)-1]
	}
	w1, c2 := string(dep.Key.Waiting), string(dep.Key.Counterpart)

	page, f := list(map[string]any{"waiting": []any{w1}, "counterpart": c2, "project": "p1", "open_waiting": true})
	if page.Total != 1 || !slices.Equal(f.Waiting, []ids.ItemID{dep.Key.Waiting}) || !slices.Equal(f.Counterparts, []ids.ItemID{dep.Key.Counterpart}) ||
		f.Project != "p1" || !f.OpenWaiting {
		t.Errorf("reader filter: %+v page %+v", f, page)
	}
	if page, f = list(map[string]any{"open_waiting": false}); page.Total != 4 || f.OpenWaiting {
		t.Errorf("open_waiting false: %+v %+v", f, page)
	}
	if page, _ = list(map[string]any{"kind": "wait"}); page.Total != 1 || page.Items[0].Status != "met" {
		t.Errorf("kind: %+v", page)
	}
	if page, _ = list(map[string]any{"value": []any{"not-met", "never-met"}}); page.Total != 2 {
		t.Errorf("value: %+v", page)
	}
	if page, _ = list(map[string]any{"value": "met"}); page.Total != 1 || page.Items[0].Status != "met" {
		t.Errorf("value met: %+v", page)
	}
	if page, f = list(map[string]any{"removed": true}); page.Total != 1 || page.Items[0].Status != "removed" || !f.IncludeRemoved {
		t.Errorf("removed true: %+v %+v", f, page)
	}
	if page, f = list(map[string]any{"removed": false}); page.Total != 3 || f.IncludeRemoved {
		t.Errorf("removed false: %+v %+v", f, page)
	}

	for name, filter := range map[string]map[string]any{
		"unknown key": {"x": 1}, "unknown value": {"value": "maybe"}, "unknown kind": {"kind": "both"},
		"wrong type": {"removed": "yes"}, "open": {"open_waiting": 1},
	} {
		asked = nil
		if _, err := k.List(ctx, nil, querykind.ListRequest{Limit: 5, Filter: filter}); !errors.Is(err, querykind.ErrInvalidFilter) {
			t.Errorf("%s: got %v, want ErrInvalidFilter", name, err)
		}
		if len(asked) != 0 {
			t.Errorf("%s: the Reader was called", name)
		}
	}
	if _, err := k.List(ctx, nil, querykind.ListRequest{Limit: 5, Cursor: "junk"}); !errors.Is(err, querykind.ErrInvalidFilter) {
		t.Errorf("cursor: got %v, want ErrInvalidFilter", err)
	}
	bad := encodeCursor(constraintKindName, "a", "b", "c", "d", "e", "not a time")
	if _, err := k.List(ctx, nil, querykind.ListRequest{Limit: 5, Cursor: bad}); !errors.Is(err, querykind.ErrInvalidFilter) {
		t.Errorf("cursor time: got %v, want ErrInvalidFilter", err)
	}
	readerErr := &ledgertest.Fake{ConstraintsFunc: func(context.Context, *gorm.DB, ledger.ConstraintFilter) ([]ledger.Constraint, error) {
		return nil, ledger.ErrInvalidQuery
	}}
	if _, err := (constraintKind{r: readerErr}).List(ctx, nil, querykind.ListRequest{Limit: 5}); !errors.Is(err, querykind.ErrInvalidFilter) {
		t.Errorf("reader refusal: got %v, want ErrInvalidFilter", err)
	}
}

func TestConstraintKindPaging(t *testing.T) {
	rng := rand.New(rand.NewSource(20270101))
	ctx := tenantCtx(t)
	for round := 0; round < 60; round++ {
		var all []ledger.Constraint
		for i, n := 0, rng.Intn(40); i < n; i++ {
			kind := ledger.ConstraintDependency
			if rng.Intn(3) == 0 {
				kind = ledger.ConstraintWait
			}
			all = append(all, sampleConstraint(1+rng.Intn(3), 1+rng.Intn(3), kind, ledger.NotMet, time.Duration(rng.Intn(4))*time.Minute))
		}
		slices.SortStableFunc(all, func(a, b ledger.Constraint) int {
			return cmp.Or(slices.Compare(constraintPosition(a)[:5], constraintPosition(b)[:5]), a.RegisteredAt.Compare(b.RegisteredAt))
		})
		all = slices.CompactFunc(all, func(a, b ledger.Constraint) bool { return constraintID(a) == constraintID(b) })
		var asked []ledger.ConstraintFilter
		k := constraintKind{r: &ledgertest.Fake{ConstraintsFunc: constraintsOf(all, &asked)}}
		var got []string
		cursor := ""
		limit := 1 + rng.Intn(7)
		for pages := 0; ; pages++ {
			if pages > len(all)+1 {
				t.Fatalf("round %d: paging does not end", round)
			}
			page, err := k.List(ctx, nil, querykind.ListRequest{Cursor: cursor, Limit: limit})
			if err != nil {
				t.Fatal(err)
			}
			if page.Total != len(all) || len(page.Items) > limit {
				t.Fatalf("round %d: total %d of %d, %d items for limit %d", round, page.Total, len(all), len(page.Items), limit)
			}
			got = append(got, summaryIDs(page.Items)...)
			if cursor = page.Next; cursor == "" {
				break
			}
		}
		want := make([]string, len(all))
		for i, c := range all {
			want[i] = constraintID(c)
		}
		if !slices.Equal(got, want) {
			t.Fatalf("round %d limit %d:\n got %v\nwant %v", round, limit, got, want)
		}
	}
}

func TestConstraintIdentifierParts(t *testing.T) {
	at := time.Date(2027, 1, 1, 8, 30, 15, 123456789, time.FixedZone("x", 3600))
	wait := sampleConstraint(4, 0, ledger.ConstraintWait, ledger.NotMet, 0)
	wait.RegisteredAt = at
	dep := sampleConstraint(4, 5, ledger.ConstraintDependency, ledger.Met, 0)
	dep.RegisteredAt = at

	w := string(testID[ids.ItemID](4))
	if got, want := constraintID(wait), "wait/"+w+"/-/-/-/2027-01-01T07:30:15.123456789Z"; got != want {
		t.Errorf("wait id %q, want %q", got, want)
	}
	if got, want := constraintID(dep), "dependency/"+w+"/"+string(testID[ids.ItemID](5))+"/landed/start/2027-01-01T07:30:15.123456789Z"; got != want {
		t.Errorf("dependency id %q, want %q", got, want)
	}

	var asked []ledger.ConstraintFilter
	k := constraintKind{r: &ledgertest.Fake{ConstraintsFunc: constraintsOf([]ledger.Constraint{wait, dep}, &asked)}}
	ctx := tenantCtx(t)
	for _, c := range []ledger.Constraint{wait, dep} {
		rec, err := k.Get(ctx, nil, constraintID(c))
		if err != nil || rec["waiting"] != w || rec["registered_at"] != "2027-01-01T07:30:15.123456789Z" {
			t.Errorf("Get(%s): %v %v", constraintID(c), rec, err)
		}
	}
	last := asked[len(asked)-1]
	if !last.IncludeRemoved || !slices.Equal(last.Waiting, []ids.ItemID{testID[ids.ItemID](4)}) || len(last.Counterparts) != 1 {
		t.Errorf("Get asked %+v", last)
	}
	asked = nil
	if _, err := k.Get(ctx, nil, "wait/"+w+"/-/-/-/2027-01-01T07:30:15Z"); !errors.Is(err, querykind.ErrNotFound) {
		t.Errorf("a time without the nanoseconds: %v", err)
	}
	if _, err := k.Get(ctx, nil, "wait/-/-/-/-/2027-01-01T07:30:15.123456789Z"); !errors.Is(err, querykind.ErrNotFound) || len(asked) != 1 && len(asked) != 0 {
		t.Errorf("no waiting item: %v", err)
	}
}
