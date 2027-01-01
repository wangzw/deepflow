package querykinds

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/ledgertest"
)

func samplePlans(item ids.ItemID, versions int) ledger.ItemPlans {
	p := ledger.ItemPlans{Item: item, Current: versions}
	for v := 1; v <= versions; v++ {
		state := ledger.PlanVersionStateInvalidated
		if v == versions {
			state = ledger.PlanVersionStateCurrent
		}
		p.Versions = append(p.Versions, ledger.PlanVersion{
			PlanVersionRecord: ledger.PlanVersionRecord{
				Item: item, Version: v, CopyPath: "plans/p.md", Digest: "d", Credentials: []string{"deploy-key"},
				RegisteredAt: t0.Add(time.Duration(v) * time.Minute),
			},
			State: state,
		})
	}
	return p
}

// plansOf serves the given plans for the items asked, in the order asked,
// and records the requests.
func plansOf(all []ledger.ItemPlans, asked *[][]ids.ItemID) func(context.Context, *gorm.DB, []ids.ItemID) ([]ledger.ItemPlans, error) {
	return func(_ context.Context, _ *gorm.DB, items []ids.ItemID) ([]ledger.ItemPlans, error) {
		*asked = append(*asked, items)
		var out []ledger.ItemPlans
		for _, it := range items {
			i := slices.IndexFunc(all, func(p ledger.ItemPlans) bool { return p.Item == it })
			if i < 0 {
				return nil, &ledger.NotFoundError{Kind: ledger.RecordKindItem, ID: string(it)}
			}
			out = append(out, all[i])
		}
		return out, nil
	}
}

func TestPlanVersionKind(t *testing.T) {
	a, b := testID[ids.ItemID](1), testID[ids.ItemID](2)
	all := []ledger.ItemPlans{samplePlans(a, 3), samplePlans(b, 1)}
	var asked [][]ids.ItemID
	k := planVersionKind{r: &ledgertest.Fake{PlansFunc: plansOf(all, &asked)}}
	ctx := tenantCtx(t)

	for name, filter := range map[string]map[string]any{"absent": nil, "empty": {"item": []any{}}, "unknown key": {"item": string(a), "x": 1}} {
		if _, err := k.List(ctx, nil, querykind.ListRequest{Limit: 5, Filter: filter}); !errors.Is(err, querykind.ErrInvalidFilter) {
			t.Errorf("%s: got %v, want ErrInvalidFilter", name, err)
		}
	}
	if len(asked) != 0 {
		t.Errorf("the Reader was called for a refused filter: %v", asked)
	}

	both := map[string]any{"item": []any{string(a), string(b)}}
	page, err := k.List(ctx, nil, querykind.ListRequest{Limit: 3, Filter: both})
	if err != nil {
		t.Fatal(err)
	}
	if got, want := eventIDs(page.Items), []string{string(a) + "/1", string(a) + "/2", string(a) + "/3"}; !slices.Equal(got, want) || page.Total != 4 || page.Next == "" {
		t.Errorf("page 1: %v %+v", got, page)
	}
	if s := page.Items[2]; s.Title != "version 3" || s.Status != "current" || !s.Time.Equal(t0.Add(3*time.Minute)) {
		t.Errorf("summary: %+v", s)
	}
	page, err = k.List(ctx, nil, querykind.ListRequest{Cursor: page.Next, Limit: 3, Filter: both})
	if err != nil {
		t.Fatal(err)
	}
	if got := eventIDs(page.Items); !slices.Equal(got, []string{string(b) + "/1"}) || page.Next != "" || page.Total != 4 {
		t.Errorf("page 2: %v %+v", got, page)
	}

	page, err = k.List(ctx, nil, querykind.ListRequest{Limit: 9, Filter: map[string]any{"item": string(a), "state": []any{"invalidated"}}})
	if err != nil {
		t.Fatal(err)
	}
	if got := eventIDs(page.Items); !slices.Equal(got, []string{string(a) + "/1", string(a) + "/2"}) || page.Total != 2 {
		t.Errorf("state filter: %v %+v", got, page)
	}

	asked = nil
	rec, err := k.Get(ctx, nil, string(a)+"/3")
	if err != nil {
		t.Fatal(err)
	}
	if len(asked) != 1 || !slices.Equal(asked[0], []ids.ItemID{a}) {
		t.Errorf("Get asked %v, want one read of %s", asked, a)
	}
	if got, want := recordKeys(rec), fieldNames(k.Descriptor()); !slices.Equal(got, want) {
		t.Errorf("record keys %v, fields %v", got, want)
	}
	if rec["version"] != int64(3) || rec["state"] != "current" || rec["current"] != true || rec["item"] != string(a) {
		t.Errorf("record: %v", rec)
	}
	old, err := k.Get(ctx, nil, string(a)+"/1")
	if err != nil || old["current"] != false {
		t.Errorf("old version: %v %v", old, err)
	}
	if _, err := k.Get(ctx, nil, string(a)+"/4"); !errors.Is(err, querykind.ErrNotFound) {
		t.Errorf("Get of a missing version: %v", err)
	}
}

func TestSubmissionKind(t *testing.T) {
	a := testID[ids.ItemID](1)
	sub := func(n int) ledger.Submission {
		return ledger.Submission{SubmissionRecord: ledger.SubmissionRecord{
			ID: testID[ids.SubmissionID](n), Unit: a, PlanVersion: 1,
			Commits:      &ledger.CommitRange{Base: "b", Tip: "t"},
			RegisteredAt: t0.Add(time.Duration(n) * time.Minute),
		}}
	}
	returned, valid, deleted := sub(1), sub(2), sub(3)
	returned.Returns = []ledger.Return{{
		Event: testID[ids.EventID](5), At: t0, Kind: ledger.ReturnKindReview,
		Issues: []ledger.ReviewIssue{{ID: "i1", Text: "fix it"}},
	}}
	deleted.Deleted = true
	valid.Approvals = []ledger.Approval{{ID: testID[ids.ApprovalID](8), Submission: valid.ID, At: t0}}
	plans := ledger.ItemPlans{
		Item: a, Submissions: []ledger.Submission{returned, valid, deleted}, ValidSubmission: valid.ID,
		ValidApproval: &ledger.Approval{ID: testID[ids.ApprovalID](8), Submission: valid.ID, At: t0},
	}
	var asked [][]ids.ItemID
	k := submissionKind{r: &ledgertest.Fake{PlansFunc: plansOf([]ledger.ItemPlans{plans}, &asked)}}
	ctx := tenantCtx(t)

	page, err := k.List(ctx, nil, querykind.ListRequest{Limit: 9, Filter: map[string]any{"item": string(a)}})
	if err != nil {
		t.Fatal(err)
	}
	wantSummaries := []querykind.Summary{
		{ID: string(a) + "/" + string(returned.ID), Title: "version 1", Status: "not-valid", Time: returned.RegisteredAt},
		{ID: string(a) + "/" + string(valid.ID), Title: "version 1", Status: "valid", Time: valid.RegisteredAt},
		{ID: string(a) + "/" + string(deleted.ID), Title: "version 1", Status: "deleted", Time: deleted.RegisteredAt},
	}
	if !slices.Equal(page.Items, wantSummaries) || page.Total != 3 {
		t.Errorf("page: %+v", page)
	}

	onlyValid, err := k.List(ctx, nil, querykind.ListRequest{Limit: 9, Filter: map[string]any{"item": string(a), "valid": true}})
	if err != nil || len(onlyValid.Items) != 1 || onlyValid.Total != 1 || onlyValid.Items[0].Status != "valid" {
		t.Errorf("valid: %+v %v", onlyValid, err)
	}
	notValid, err := k.List(ctx, nil, querykind.ListRequest{Limit: 1, Filter: map[string]any{"item": string(a), "valid": false}})
	if err != nil || notValid.Total != 2 || len(notValid.Items) != 1 || notValid.Next == "" {
		t.Errorf("not valid: %+v %v", notValid, err)
	}

	rec, err := k.Get(ctx, nil, wantSummaries[1].ID)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := recordKeys(rec), fieldNames(k.Descriptor()); !slices.Equal(got, want) {
		t.Errorf("record keys %v, fields %v", got, want)
	}
	if rec["valid"] != true || rec["approved"] != true || rec["deleted"] != false || rec["id"] != string(valid.ID) {
		t.Errorf("valid record: %v", rec)
	}
	ret, err := k.Get(ctx, nil, wantSummaries[0].ID)
	if err != nil {
		t.Fatal(err)
	}
	returns, _ := ret["returns"].([]any)
	if ret["valid"] != false || ret["approved"] != false || len(returns) != 1 {
		t.Errorf("returned record: %v", ret)
	}
	if r, _ := returns[0].(map[string]any); r["kind"] != "review" || r["event"] != string(testID[ids.EventID](5)) {
		t.Errorf("return: %v", returns[0])
	}
	gone, err := k.Get(ctx, nil, wantSummaries[2].ID)
	if err != nil || gone["deleted"] != true {
		t.Errorf("deleted record: %v %v", gone, err)
	}
	if _, err = k.Get(ctx, nil, string(a)+"/"+string(testID[ids.SubmissionID](40))); !errors.Is(err, querykind.ErrNotFound) {
		t.Errorf("Get of a missing submission: %v", err)
	}

	// An approval aimed at another submission is not valid for this one.
	plans.ValidApproval = &ledger.Approval{Submission: returned.ID}
	k = submissionKind{r: &ledgertest.Fake{PlansFunc: plansOf([]ledger.ItemPlans{plans}, &asked)}}
	other, err := k.Get(ctx, nil, wantSummaries[1].ID)
	if err != nil || other["approved"] != false || other["valid"] != true {
		t.Errorf("approval for another submission: %v %v", other, err)
	}
	aimed, err := k.Get(ctx, nil, wantSummaries[0].ID)
	if err != nil || aimed["approved"] != true || aimed["valid"] != false {
		t.Errorf("approved but not valid: %v %v", aimed, err)
	}
}

func TestItemScopedGetForms(t *testing.T) {
	a := testID[ids.ItemID](1)
	var asked [][]ids.ItemID
	fake := &ledgertest.Fake{PlansFunc: plansOf([]ledger.ItemPlans{samplePlans(a, 2)}, &asked)}
	ctx := tenantCtx(t)
	sub := string(testID[ids.SubmissionID](1))
	for _, k := range []querykind.Kind{planVersionKind{r: fake}, submissionKind{r: fake}} {
		for _, id := range []string{
			"", "/", string(a), string(a) + "/", "/1", "x/1", string(a) + "/1/2", string(a) + "/01", string(a) + "/+1",
			string(a) + "/0", string(a) + "/-1", string(a) + "/" + sub + "/", string(testID[ids.ItemID](9)) + "/1",
		} {
			_, err := k.Get(ctx, nil, id)
			if !errors.Is(err, querykind.ErrNotFound) {
				t.Errorf("%s Get(%q): got %v, want ErrNotFound", k.Descriptor().Name, id, err)
			}
		}
	}
	if _, err := (planVersionKind{r: fake}).Get(context.Background(), nil, string(a)+"/1"); err == nil {
		t.Error("a call without a tenant succeeded")
	}
}
