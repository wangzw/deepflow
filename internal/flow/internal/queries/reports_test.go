package queries_test

import (
	"context"
	"encoding/json"
	"reflect"
	"testing"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
	"github.com/wangzw/deepflow/internal/flow/port"
)

func reportID(n int) ids.ReportID { return ids.ReportID(uid(400 + n)) }

// TestReports checks the list of reports: a project sees the reports it
// received and the ones it sent, with progress, known items, decisions, the
// answers as stored, tasks, waits from State and the time of the last change,
// and the list pages.
func TestReports(t *testing.T) {
	r := open(t)
	tasks := map[ids.ReportID][]port.ItemInfo{reportID(1): {{ID: taskID(1)}, {ID: taskID(2)}}}
	r.ledger.OriginTasksFunc = func(_ context.Context, _ *gorm.DB, o port.Origin) ([]port.ItemInfo, error) {
		return tasks[o.Report], nil
	}
	wait := flow.WaitRecord{Edge: flow.EdgeNone, Since: at(7), Cause: flow.CauseUserPause}
	r.state.reportWaits = map[ids.ReportID][]flow.WaitRecord{reportID(2): {wait}}
	decision := ids.DecisionID(uid(500))
	r.seed(func(ctx context.Context, tx *gorm.DB) error {
		for _, rep := range []store.Report{
			{
				ID: reportID(1), Project: projectA, FromProject: projectB, FromTask: taskID(9), Follows: reportID(9), Content: "first",
				KnownItems: json.RawMessage(`["` + uid(600) + `","` + uid(601) + `"]`), Basis: []ids.DecisionID{decision},
				Progress: string(flow.ReportAwaitingUser), Conclusion: json.RawMessage(`{"verdict":"new"}`),
				UserAnswer: json.RawMessage(`{"ok":true}`), ReceivedAt: at(1), UpdatedAt: at(4),
			},
			{ID: reportID(2), Project: projectB, FromProject: projectA, Content: "second", Progress: string(flow.ReportTriaging), ReceivedAt: at(2), UpdatedAt: at(2)},
			{ID: reportID(3), Project: projectB, FromProject: projectC, Content: "third", Progress: string(flow.ReportAccepted), ReceivedAt: at(3), UpdatedAt: at(5)},
		} {
			if err := r.store.PutReport(ctx, tx, rep); err != nil {
				return err
			}
		}
		return nil
	})
	ids3 := func(page flow.ReportPage) []ids.ReportID {
		var out []ids.ReportID
		for _, v := range page.Reports {
			out = append(out, v.ID)
			if err := v.Validate(); err != nil {
				t.Errorf("report %s does not validate: %v", v.ID, err)
			}
		}
		return out
	}

	for project, want := range map[ids.ProjectID][]ids.ReportID{
		"":       {reportID(1), reportID(2), reportID(3)},
		projectA: {reportID(1), reportID(2)},
		projectB: {reportID(1), reportID(2), reportID(3)},
		projectC: {reportID(3)},
	} {
		page, err := r.q.Reports(r.ctx, nil, flow.ReportQuery{Project: project, Limit: 10})
		if err != nil || !reflect.DeepEqual(ids3(page), want) || page.Next != "" {
			t.Errorf("Reports of %q = %v, %v; want %v", project, ids3(page), err, want)
		}
	}
	if page, err := r.q.Reports(r.ctx, nil, flow.ReportQuery{Project: "00000000-0000-0000-0000-0000000000ff", Limit: 10}); err != nil || len(page.Reports) != 0 {
		t.Errorf("Reports of an unknown project = %+v, %v; want none", page, err)
	}

	page, err := r.q.Reports(r.ctx, nil, flow.ReportQuery{Project: projectA, Limit: 10})
	if err != nil || len(page.Reports) != 2 {
		t.Fatalf("Reports of A = %+v, %v", page, err)
	}
	first, second := page.Reports[0], page.Reports[1]
	if !first.ReceivedAt.Equal(at(1)) || !first.Since.Equal(at(4)) {
		t.Errorf("first report times = %v, %v; want %v, %v", first.ReceivedAt, first.Since, at(1), at(4))
	}
	first.ReceivedAt, first.Since = at(1), at(4)
	wantFirst := flow.ReportView{
		ID: reportID(1), Project: projectA, From: projectB, FromTask: taskID(9), Follows: reportID(9), Content: "first",
		Existing: []string{uid(600), uid(601)}, Basis: []ids.DecisionID{decision},
		Conclusion: json.RawMessage(`{"verdict":"new"}`), UserAnswer: json.RawMessage(`{"ok":true}`),
		Progress: flow.ReportAwaitingUser, ReceivedAt: at(1), Since: at(4), Tasks: []ids.ItemID{taskID(1), taskID(2)},
	}
	if !reflect.DeepEqual(first, wantFirst) {
		t.Errorf("first report = %+v\nwant %+v", first, wantFirst)
	}
	if second.Progress != flow.ReportTriaging || !reflect.DeepEqual(second.Waits, []flow.WaitRecord{wait}) || len(second.Tasks) != 0 ||
		len(second.Existing) != 0 || len(second.Conclusion) != 0 {
		t.Errorf("second report = %+v; want triaging with State's wait and nothing else", second)
	}

	before := len(r.state.got())
	var got []ids.ReportID
	cursor := ""
	for pages := 0; pages < 3; pages++ {
		page, err := r.q.Reports(r.ctx, nil, flow.ReportQuery{Project: projectB, Cursor: cursor, Limit: 2})
		if err != nil {
			t.Fatalf("page %d: %v", pages, err)
		}
		got = append(got, ids3(page)...)
		if cursor = page.Next; cursor == "" {
			break
		}
	}
	if want := []ids.ReportID{reportID(1), reportID(2), reportID(3)}; !reflect.DeepEqual(got, want) || cursor != "" {
		t.Errorf("pages gave %v (next %q), want %v", got, cursor, want)
	}
	calls := r.state.got()[before:]
	if len(calls) != 2 || !reflect.DeepEqual(calls[0].reports, []ids.ReportID{reportID(1), reportID(2)}) ||
		!reflect.DeepEqual(calls[1].reports, []ids.ReportID{reportID(3)}) {
		t.Errorf("State.ReportWaits calls = %+v, want one per page with that page's reports", calls)
	}

	for name, q := range map[string]flow.ReportQuery{
		"garbage":    {Cursor: "garbage", Limit: 2},
		"limit zero": {Limit: 0},
	} {
		if _, err := r.q.Reports(r.ctx, nil, q); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
}
