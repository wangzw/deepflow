package queries_test

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
	"github.com/wangzw/deepflow/internal/flow/port"
)

func reqID(n int) ids.RequirementID { return ids.RequirementID(uid(100 + n)) }

func taskID(n int) ids.ItemID { return ids.ItemID(uid(200 + n)) }

// TestRequirements checks the list of requirements: their order, the tasks
// and the progress of each case, the selection by project and the pages.
func TestRequirements(t *testing.T) {
	r := open(t)
	tasks := map[ids.RequirementID][]port.ItemInfo{
		reqID(1): {{ID: taskID(1), Status: port.StatusLanded}, {ID: taskID(2), Status: port.StatusCancelled}},
		reqID(2): {{ID: taskID(3), Status: port.StatusStarted}, {ID: taskID(4), Status: port.StatusLanded}},
		reqID(4): {{ID: taskID(5), Status: port.StatusLanded}},
	}
	statusSince := map[ids.ItemID]time.Time{taskID(1): at(12), taskID(2): at(10), taskID(4): at(11), taskID(5): at(13)}
	r.ledger.TasksFunc = func(_ context.Context, _ *gorm.DB, list []ids.ItemID) ([]port.TaskValues, error) {
		var out []port.TaskValues
		for _, id := range list {
			out = append(out, port.TaskValues{ID: id, Status: port.StatusLanded, StatusSince: statusSince[id]})
		}
		return out, nil
	}
	r.ledger.OriginTasksFunc = func(_ context.Context, _ *gorm.DB, o port.Origin) ([]port.ItemInfo, error) {
		return tasks[o.Requirement], nil
	}
	withdrawn := at(5)
	r.seed(func(ctx context.Context, tx *gorm.DB) error {
		for i, req := range []store.Requirement{
			{ID: reqID(3), Project: projectA, SubmittedAt: at(3)},
			{ID: reqID(1), Project: projectA, SubmittedAt: at(1), DesignDoc: "design.md", TargetBranch: "main", Completion: "done when"},
			{ID: reqID(5), Project: projectB, SubmittedAt: at(6)},
			{ID: reqID(4), Project: projectA, SubmittedAt: at(4)},
			{ID: reqID(2), Project: projectA, SubmittedAt: at(2)},
		} {
			req.Words, req.Statement, req.Conversation = "words", "statement", "00000000-0000-0000-0000-0000000000d1"
			req.Control = ids.IdempotencyKey("control-" + string(rune('a'+i)))
			if _, _, err := r.store.AddRequirement(ctx, tx, req); err != nil {
				return err
			}
		}
		if _, err := r.store.WithdrawRequirement(ctx, tx, reqID(4), withdrawn, "control-w"); err != nil {
			return err
		}
		for _, id := range []string{uid(301), uid(302)} {
			g := store.Grant{ID: id, Project: projectA, Words: "w", Scope: "s", Source: "user", GrantedAt: at(1)}
			if _, _, err := r.store.AddGrant(ctx, tx, g); err != nil {
				return err
			}
		}
		return nil
	})

	page, err := r.q.Requirements(r.ctx, nil, flow.RequirementQuery{Limit: 10})
	if err != nil || page.Next != "" || len(page.Requirements) != 5 {
		t.Fatalf("Requirements = %+v, %v; want five on one page", page, err)
	}
	var order []ids.RequirementID
	for _, v := range page.Requirements {
		order = append(order, v.ID)
		if invalid := v.Validate(); invalid != nil {
			t.Errorf("requirement %s does not validate: %v", v.ID, invalid)
		}
	}
	if want := []ids.RequirementID{reqID(1), reqID(2), reqID(3), reqID(4), reqID(5)}; !reflect.DeepEqual(order, want) {
		t.Errorf("order = %v, want submission order %v", order, want)
	}
	progress := map[ids.RequirementID]flow.RequirementProgress{
		reqID(1): flow.RequirementDone, reqID(2): flow.RequirementInProgress, reqID(3): flow.RequirementInProgress,
		reqID(4): flow.RequirementWithdrawn, reqID(5): flow.RequirementInProgress,
	}
	for _, v := range page.Requirements {
		if v.Progress != progress[v.ID] {
			t.Errorf("requirement %s progress = %s, want %s", v.ID, v.Progress, progress[v.ID])
		}
		var want []ids.ItemID
		for _, task := range tasks[v.ID] {
			want = append(want, task.ID)
		}
		if !reflect.DeepEqual(v.Tasks, want) {
			t.Errorf("requirement %s tasks = %v, want %v", v.ID, v.Tasks, want)
		}
	}
	endedAt := map[ids.RequirementID]time.Time{reqID(1): at(12)}
	for _, v := range page.Requirements {
		switch want, ended := endedAt[v.ID]; {
		case ended && (v.EndedAt == nil || !v.EndedAt.Equal(want)):
			t.Errorf("requirement %s EndedAt = %v, want the latest status time %v", v.ID, v.EndedAt, want)
		case !ended && v.EndedAt != nil:
			t.Errorf("requirement %s EndedAt = %v, want nil (open task, no tasks or withdrawn)", v.ID, v.EndedAt)
		}
	}
	first := page.Requirements[0]
	first.EndedAt = nil
	wantFirst := flow.RequirementView{
		ID: reqID(1), Project: projectA, Words: "words", Statement: "statement", DesignDocument: "design.md",
		TargetBranch: "main", CompletionCriteria: "done when", Conversation: "00000000-0000-0000-0000-0000000000d1",
		Control: first.Control, Tasks: []ids.ItemID{taskID(1), taskID(2)}, Progress: flow.RequirementDone, SubmittedAt: at(1),
	}
	if !first.SubmittedAt.Equal(at(1)) || first.WithdrawnAt != nil {
		t.Errorf("first requirement times: %+v", first)
	}
	first.SubmittedAt = at(1)
	if !reflect.DeepEqual(first, wantFirst) {
		t.Errorf("first requirement = %+v, want %+v", first, wantFirst)
	}
	if w := page.Requirements[3].WithdrawnAt; w == nil || !w.Equal(withdrawn) {
		t.Errorf("withdrawn requirement WithdrawnAt = %v, want %v", w, withdrawn)
	}

	for project, want := range map[ids.ProjectID]int{projectA: 4, projectB: 1, projectC: 0} {
		ofProject, readErr := r.q.Requirements(r.ctx, nil, flow.RequirementQuery{Project: project, Limit: 10})
		if readErr != nil || len(ofProject.Requirements) != want {
			t.Errorf("Requirements of %s = %d, %v; want %d", project, len(ofProject.Requirements), readErr, want)
		}
		for _, v := range ofProject.Requirements {
			if v.Project != project {
				t.Errorf("Requirements of %s returned one of %s", project, v.Project)
			}
		}
	}

	var got []ids.RequirementID
	cursor := ""
	for pages := 0; ; pages++ {
		p, readErr := r.q.Requirements(r.ctx, nil, flow.RequirementQuery{Cursor: cursor, Limit: 2})
		if readErr != nil || pages > 3 {
			t.Fatalf("page %d: %v", pages, readErr)
		}
		for _, v := range p.Requirements {
			got = append(got, v.ID)
		}
		if cursor = p.Next; cursor == "" {
			if pages != 2 {
				t.Errorf("last page was number %d, want 2", pages)
			}
			break
		}
		if len(p.Requirements) != 2 {
			t.Errorf("page %d has %d requirements, want 2", pages, len(p.Requirements))
		}
	}
	if !reflect.DeepEqual(got, order) {
		t.Errorf("pages gave %v, want %v", got, order)
	}

	grants, err := r.q.Grants(r.ctx, nil, flow.GrantQuery{Limit: 1})
	if err != nil {
		t.Fatalf("Grants: %v", err)
	}
	for name, q := range map[string]flow.RequirementQuery{
		"garbage":      {Cursor: "garbage", Limit: 2},
		"limit zero":   {Limit: 0},
		"bad project":  {Project: "p1", Limit: 2},
		"grants' page": {Cursor: grants.Next, Limit: 2},
	} {
		if _, err := r.q.Requirements(r.ctx, nil, q); !errors.Is(err, flow.ErrInvalidRequest) {
			t.Errorf("%s: err = %v, want ErrInvalidRequest", name, err)
		}
	}
	if len(r.ledger.Calls()) == 0 {
		t.Error("the ledger was not read")
	}
}

// TestRequirementEndedAt checks EndedAt on its own: the latest status time of
// the tasks once all ended, nil while one is open and nil for a withdrawn
// requirement, and that a failing read of the tasks fails the list.
func TestRequirementEndedAt(t *testing.T) {
	r := open(t)
	r.ledger.OriginTasksFunc = func(_ context.Context, _ *gorm.DB, o port.Origin) ([]port.ItemInfo, error) {
		switch o.Requirement {
		case reqID(1):
			return []port.ItemInfo{{ID: taskID(1), Status: port.StatusLanded}, {ID: taskID(2), Status: port.StatusCancelled}}, nil
		case reqID(2):
			return []port.ItemInfo{{ID: taskID(3), Status: port.StatusLanded}, {ID: taskID(4), Status: port.StatusStarted}}, nil
		}
		return []port.ItemInfo{{ID: taskID(5), Status: port.StatusLanded}}, nil
	}
	var asked [][]ids.ItemID
	r.ledger.TasksFunc = func(_ context.Context, _ *gorm.DB, list []ids.ItemID) ([]port.TaskValues, error) {
		asked = append(asked, list)
		since := map[ids.ItemID]time.Time{taskID(1): at(9), taskID(2): at(4)}
		var out []port.TaskValues
		for _, id := range list {
			out = append(out, port.TaskValues{ID: id, Status: port.StatusLanded, StatusSince: since[id]})
		}
		return out, nil
	}
	r.seed(func(ctx context.Context, tx *gorm.DB) error {
		for i, id := range []ids.RequirementID{reqID(1), reqID(2), reqID(3)} {
			req := store.Requirement{ID: id, Project: projectA, Words: "w", Statement: "s", SubmittedAt: at(i + 1)}
			req.Control = ids.IdempotencyKey("control-" + string(rune('a'+i)))
			if _, _, err := r.store.AddRequirement(ctx, tx, req); err != nil {
				return err
			}
		}
		_, err := r.store.WithdrawRequirement(ctx, tx, reqID(3), at(5), "control-w")
		return err
	})

	page, err := r.q.Requirements(r.ctx, nil, flow.RequirementQuery{Limit: 10})
	if err != nil || len(page.Requirements) != 3 {
		t.Fatalf("Requirements = %+v, %v; want three", page, err)
	}
	ended, inProgress, withdrawn := page.Requirements[0], page.Requirements[1], page.Requirements[2]
	if ended.Progress != flow.RequirementDone || ended.EndedAt == nil || !ended.EndedAt.Equal(at(9)) {
		t.Errorf("ended requirement = %s ending %v, want done at %v", ended.Progress, ended.EndedAt, at(9))
	}
	if inProgress.EndedAt != nil || withdrawn.EndedAt != nil {
		t.Errorf("EndedAt of an open and of a withdrawn requirement = %v, %v; want nil", inProgress.EndedAt, withdrawn.EndedAt)
	}
	if want := [][]ids.ItemID{{taskID(1), taskID(2)}}; !reflect.DeepEqual(asked, want) {
		t.Errorf("Tasks asked for %v, want one read of the ended requirement's tasks %v", asked, want)
	}

	boomed := errors.New("secret-host-marker")
	r.ledger.TasksFunc = func(context.Context, *gorm.DB, []ids.ItemID) ([]port.TaskValues, error) { return nil, boomed }
	_, err = r.q.Requirements(r.ctx, nil, flow.RequirementQuery{Limit: 10})
	if !errors.Is(err, boomed) || strings.Contains(err.Error(), "secret-host-marker") {
		t.Errorf("failing Tasks read gave %v, want its class without its text", err)
	}
}

// TestRequirementEndedAtWithoutTimes checks that a requirement whose ended
// tasks carry no status time has no EndedAt rather than the zero time, which
// the view's own Validate refuses.
func TestRequirementEndedAtWithoutTimes(t *testing.T) {
	r := open(t)
	r.ledger.OriginTasksFunc = func(context.Context, *gorm.DB, port.Origin) ([]port.ItemInfo, error) {
		return []port.ItemInfo{{ID: taskID(1), Status: port.StatusLanded}}, nil
	}
	r.ledger.TasksFunc = func(_ context.Context, _ *gorm.DB, list []ids.ItemID) ([]port.TaskValues, error) {
		return []port.TaskValues{{ID: list[0], Status: port.StatusLanded}}, nil
	}
	r.seed(func(ctx context.Context, tx *gorm.DB) error {
		req := store.Requirement{ID: reqID(1), Project: projectA, Words: "w", Statement: "s", SubmittedAt: at(1), Control: "control-a"}
		_, _, err := r.store.AddRequirement(ctx, tx, req)
		return err
	})

	page, err := r.q.Requirements(r.ctx, nil, flow.RequirementQuery{Limit: 10})
	if err != nil || len(page.Requirements) != 1 {
		t.Fatalf("Requirements = %+v, %v; want one", page, err)
	}
	v := page.Requirements[0]
	if v.Progress != flow.RequirementDone || v.EndedAt != nil {
		t.Errorf("requirement = %s ending %v, want done with no end time", v.Progress, v.EndedAt)
	}
	if err := v.Validate(); err != nil {
		t.Errorf("view does not validate: %v", err)
	}
}
