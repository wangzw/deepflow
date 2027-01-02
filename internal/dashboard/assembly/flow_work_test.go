package assembly

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/dashboard"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/flowtest"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/ledgertest"
)

func flowAt(minute int) *time.Time { v := flowTime(minute); return &v }

func flowTaskItem(id ids.ItemID, project ids.ProjectID, state flow.TaskState, minute int) flow.ItemView {
	return flow.ItemView{Object: flow.ObjectRef{Kind: flow.ObjectTask, Project: project, ID: string(id)}, Kind: flow.ItemTask, TaskState: state, Since: flowTime(minute)}
}

func flowUnitItem(id, task ids.ItemID, project ids.ProjectID, state flow.UnitState, minute int) flow.ItemView {
	return flow.ItemView{Object: flow.ObjectRef{Kind: flow.ObjectUnit, Project: project, ID: string(id)}, Kind: flow.ItemUnit, Task: task, UnitState: state, Since: flowTime(minute)}
}

// flowPlans answers Plans from the submissions of each unit it knows and
// fails with the ledger's not-found error on the first unit it does not.
func flowPlans(known map[ids.ItemID][]ledger.Submission) func(context.Context, *gorm.DB, []ids.ItemID) ([]ledger.ItemPlans, error) {
	return func(_ context.Context, _ *gorm.DB, units []ids.ItemID) ([]ledger.ItemPlans, error) {
		out := make([]ledger.ItemPlans, 0, len(units))
		for _, u := range units {
			subs, ok := known[u]
			if !ok {
				return nil, &ledger.NotFoundError{Kind: ledger.RecordKindItem, ID: string(u)}
			}
			out = append(out, ledger.ItemPlans{Item: u, Submissions: subs})
		}
		return out, nil
	}
}

// flowPlansAsked returns the identifiers of each Plans call of fake, in order.
func flowPlansAsked(t *testing.T, fake *ledgertest.Fake, tx *gorm.DB) [][]ids.ItemID {
	t.Helper()
	var out [][]ids.ItemID
	for _, c := range fake.Calls() {
		if c.Method != "Plans" {
			continue
		}
		if c.Tx != tx {
			t.Errorf("Plans call %d: transaction %p, want %p", len(out)+1, c.Tx, tx)
		}
		out = append(out, c.Args[0].([]ids.ItemID))
	}
	return out
}

// TestFlowDemands checks the demands of one project and of all: requirements
// with their moments, reports that are demands in the project that received
// them, and every unit of each task.
func TestFlowDemands(t *testing.T) {
	fake := &flowtest.Fake{}
	fake.SetItems([]flow.ItemView{
		flowTaskItem("task-1", flowPr1, flow.TaskEnded, 20),
		flowUnitItem("unit-2", "task-1", flowPr1, flow.UnitEnded, 19),
		flowUnitItem("unit-1", "task-1", flowPr1, flow.UnitEnded, 2),
		flowTaskItem("task-2", flowPr1, flow.TaskAwaitingUnits, 21),
		flowUnitItem("unit-4", "task-2", flowPr1, flow.UnitInReview, 23),
		flowUnitItem("unit-3", "task-2", flowPr1, flow.UnitImplementing, 22),
		flowTaskItem("task-3", flowPr1, flow.TaskEnded, 30),
		flowUnitItem("unit-6", "task-3", flowPr1, flow.UnitEnded, 29),
		flowTaskItem("task-4", flowPr1, flow.TaskEnded, 35),
		flowTaskItem("task-5", flowPr1, flow.TaskVerifying, 24),
		flowUnitItem("unit-5", "task-5", flowPr1, flow.UnitAwaitingPlan, 24),
		flowTaskItem("task-9", flowPr2, flow.TaskEnded, 40),
		flowUnitItem("unit-9", "task-9", flowPr2, flow.UnitEnded, 40),
	})
	fake.SetRequirements([]flow.RequirementView{
		{ID: "req-1", Project: flowPr1, Statement: "Add login", Tasks: []ids.ItemID{"task-2"}, Progress: flow.RequirementInProgress},
		{ID: "req-2", Project: flowPr1, Statement: "Add search", Tasks: []ids.ItemID{"task-1"}, Progress: flow.RequirementDone, EndedAt: flowAt(20)},
		{ID: "req-3", Project: flowPr1, Statement: "Drop it", Progress: flow.RequirementWithdrawn, WithdrawnAt: flowAt(25)},
		{ID: "req-9", Project: flowPr2, Statement: "Other", Progress: flow.RequirementInProgress},
	})
	reports := []flow.ReportView{
		{ID: "rep-1", Project: flowPr1, From: flowPr2, Content: "Slow API", Tasks: []ids.ItemID{"task-5"}, Progress: flow.ReportAccepted},
		{ID: "rep-2", Project: flowPr1, From: flowPr3, Content: "Broken link", Tasks: []ids.ItemID{"task-3", "task-4"}, Progress: flow.ReportCompleted},
		{ID: "rep-3", Project: flowPr1, From: flowPr2, Content: "Known", Progress: flow.ReportCompleted},
		{ID: "rep-5", Project: flowPr2, From: flowPr1, Content: "Crash", Tasks: []ids.ItemID{"task-9"}, Progress: flow.ReportCompleted},
	}
	for i, p := range []flow.ReportProgress{flow.ReportTriaging, flow.ReportAwaitingUser, flow.ReportExistingItem, flow.ReportDeclined, flow.ReportWithdrawn} {
		reports = append(reports, flow.ReportView{ID: ids.ReportID(fmt.Sprintf("rep-x%d", i)), Project: flowPr1, From: flowPr2, Content: "Not a demand", Progress: p})
	}
	fake.SetReports(reports)

	label := func(kind dashboard.DemandKind, id string, project ids.ProjectID, title string) dashboard.DemandLabel {
		return dashboard.DemandLabel{Kind: kind, ID: id, Project: project, Title: title}
	}
	ended := func(id ids.ItemID, minute int) dashboard.DemandUnitFact {
		return dashboard.DemandUnitFact{ID: id, Status: dashboard.StatusEnded, EndedAt: flowAt(minute)}
	}
	req1 := dashboard.DemandFact{Label: label(dashboard.DemandRequirement, "req-1", flowPr1, "Add login"), State: dashboard.DemandOpen, Tasks: []dashboard.DemandTaskFact{
		{ID: "task-2", Units: []dashboard.DemandUnitFact{{ID: "unit-3", Status: dashboard.StatusImplementing}, {ID: "unit-4", Status: dashboard.StatusInReview}}},
	}}
	req2 := dashboard.DemandFact{Label: label(dashboard.DemandRequirement, "req-2", flowPr1, "Add search"), State: dashboard.DemandDone, StateAt: flowAt(20), Tasks: []dashboard.DemandTaskFact{
		{ID: "task-1", Ended: true, Units: []dashboard.DemandUnitFact{ended("unit-1", 2), ended("unit-2", 19)}},
	}}
	req3 := dashboard.DemandFact{Label: label(dashboard.DemandRequirement, "req-3", flowPr1, "Drop it"), State: dashboard.DemandWithdrawn, StateAt: flowAt(25)}
	req9 := dashboard.DemandFact{Label: label(dashboard.DemandRequirement, "req-9", flowPr2, "Other"), State: dashboard.DemandOpen}
	rep1 := dashboard.DemandFact{Label: label(dashboard.DemandReport, "rep-1", flowPr1, "Slow API"), State: dashboard.DemandOpen, Tasks: []dashboard.DemandTaskFact{
		{ID: "task-5", Units: []dashboard.DemandUnitFact{{ID: "unit-5", Status: dashboard.StatusPlanning}}},
	}}
	rep2 := dashboard.DemandFact{Label: label(dashboard.DemandReport, "rep-2", flowPr1, "Broken link"), State: dashboard.DemandDone, StateAt: flowAt(35), Tasks: []dashboard.DemandTaskFact{
		{ID: "task-3", Ended: true, Units: []dashboard.DemandUnitFact{ended("unit-6", 29)}},
		{ID: "task-4", Ended: true},
	}}
	rep5 := dashboard.DemandFact{Label: label(dashboard.DemandReport, "rep-5", flowPr2, "Crash"), State: dashboard.DemandDone, StateAt: flowAt(40), Tasks: []dashboard.DemandTaskFact{
		{ID: "task-9", Ended: true, Units: []dashboard.DemandUnitFact{ended("unit-9", 40)}},
	}}

	ctx := context.Background()
	for _, c := range []struct {
		project ids.ProjectID
		want    []dashboard.DemandFact
	}{
		{flowPr1, []dashboard.DemandFact{req1, req2, req3, rep1, rep2}},
		{flowPr2, []dashboard.DemandFact{req9, rep5}},
		{"", []dashboard.DemandFact{req1, req2, req3, req9, rep1, rep2, rep5}},
		{flowPr9, nil},
	} {
		got, err := newDemandsFlow(fake).Demands(ctx, nil, c.project)
		if err != nil || len(got) != len(c.want) || len(got) > 0 && !reflect.DeepEqual(got, c.want) {
			t.Errorf("Demands(%q) = %+v, %v; want %+v", c.project, got, err, c.want)
		}
	}
	var itemProjects []ids.ProjectID
	for _, call := range fake.Calls() {
		if call.Method == "Items" {
			itemProjects = append(itemProjects, call.Project)
		}
	}
	if want := []ids.ProjectID{flowPr1, flowPr2, "", flowPr9}; !slices.Equal(itemProjects, want) {
		t.Errorf("Items read for projects %q, want one read each for %q", itemProjects, want)
	}

	for _, c := range []struct {
		name  string
		items []flow.ItemView
		text  string
		cause error
	}{
		{"a task missing from the items", []flow.ItemView{flowTaskItem("task-1", flowPr1, flow.TaskEnded, 1)}, "dashboard: flow: find task of demand", errFlowMissingTask},
		{"an unknown unit state", []flow.ItemView{flowTaskItem("task-1", flowPr1, flow.TaskEnded, 1), flowTaskItem("task-2", flowPr1, flow.TaskEnded, 1), flowUnitItem("unit-1", "task-2", flowPr1, "mystery", 1)}, "dashboard: flow: map unit state", errUnknownValue},
		{"an unknown task state", []flow.ItemView{flowTaskItem("task-1", flowPr1, flow.TaskEnded, 1), flowTaskItem("task-2", flowPr1, "mystery", 1)}, "dashboard: flow: map task state", errUnknownValue},
	} {
		bad := &flowtest.Fake{}
		bad.SetItems(c.items)
		bad.SetRequirements([]flow.RequirementView{{ID: "req-1", Project: flowPr1, Statement: "x", Tasks: []ids.ItemID{"task-1", "task-2"}, Progress: flow.RequirementInProgress}})
		_, err := newDemandsFlow(bad).Demands(ctx, nil, flowPr1)
		if err == nil || err.Error() != c.text || !errors.Is(err, c.cause) || strings.Contains(err.Error(), "task-2") || strings.Contains(err.Error(), "mystery") {
			t.Errorf("%s: %v; want %q", c.name, err, c.text)
		}
	}
	bad := &flowtest.Fake{}
	bad.SetReports([]flow.ReportView{{ID: "rep-1", Project: flowPr1, From: flowPr2, Content: "x", Progress: "mystery"}})
	if _, err := newDemandsFlow(bad).Demands(ctx, nil, flowPr1); err == nil || err.Error() != "dashboard: flow: map report progress" || !errors.Is(err, errUnknownValue) {
		t.Errorf("an unknown report progress: %v; want the fixed unmapped failure", err)
	}
}

// TestFlowUnits checks the units of one project and of all: the window at
// EndedSince, the demand of each unit's task, and rework read from the
// ledger's submissions of the units in implementing only.
func TestFlowUnits(t *testing.T) {
	fake := &flowtest.Fake{}
	fake.SetItems([]flow.ItemView{
		flowTaskItem("task-1", flowPr1, flow.TaskAwaitingUnits, 1),
		flowUnitItem("unit-7", "task-1", flowPr1, flow.UnitImplementing, 15),
		flowUnitItem("unit-1", "task-1", flowPr1, flow.UnitImplementing, 10),
		func() flow.ItemView {
			v := flowUnitItem("unit-2", "task-1", flowPr1, flow.UnitImplementing, 11)
			v.Behind = []ids.ItemID{"unit-1", "unit-7"}
			return v
		}(),
		flowUnitItem("unit-3", "task-2", flowPr1, flow.UnitInReview, 12),
		flowUnitItem("unit-4", "task-3", flowPr1, flow.UnitImplementing, 13),
		flowUnitItem("unit-5", "task-1", flowPr1, flow.UnitEnded, 7),
		flowUnitItem("unit-6", "task-1", flowPr1, flow.UnitEnded, 8),
		flowUnitItem("unit-8", "task-8", flowPr2, flow.UnitOnTrain, 14),
	})
	fake.SetRequirements([]flow.RequirementView{
		{ID: "req-1", Project: flowPr1, Statement: "Add login", Tasks: []ids.ItemID{"task-1"}, Progress: flow.RequirementInProgress},
		{ID: "req-8", Project: flowPr2, Statement: "Add search", Tasks: []ids.ItemID{"task-8"}, Progress: flow.RequirementInProgress},
	})
	fake.SetReports([]flow.ReportView{{ID: "rep-1", Project: flowPr1, From: flowPr2, Content: "Slow API", Tasks: []ids.ItemID{"task-2"}, Progress: flow.ReportAccepted}})
	submitted := []ledger.Submission{{SubmissionRecord: ledger.SubmissionRecord{ID: "sub-1"}}}
	led := &ledgertest.Fake{PlansFunc: flowPlans(map[ids.ItemID][]ledger.Submission{
		"unit-1": submitted,
		"unit-2": nil,
		"unit-3": submitted,
		"unit-7": {{SubmissionRecord: ledger.SubmissionRecord{ID: "sub-7"}, Deleted: true}},
	})}

	req1 := &dashboard.DemandLabel{Kind: dashboard.DemandRequirement, ID: "req-1", Project: flowPr1, Title: "Add login"}
	req8 := &dashboard.DemandLabel{Kind: dashboard.DemandRequirement, ID: "req-8", Project: flowPr2, Title: "Add search"}
	rep1 := &dashboard.DemandLabel{Kind: dashboard.DemandReport, ID: "rep-1", Project: flowPr1, Title: "Slow API"}
	u1 := dashboard.UnitState{ID: "unit-1", Project: flowPr1, Status: dashboard.StatusImplementing, Since: flowTime(10), Rework: true, Demand: req1}
	u2 := dashboard.UnitState{ID: "unit-2", Project: flowPr1, Status: dashboard.StatusImplementing, Since: flowTime(11), Behind: []ids.ItemID{"unit-1", "unit-7"}, Demand: req1}
	u3 := dashboard.UnitState{ID: "unit-3", Project: flowPr1, Status: dashboard.StatusInReview, Since: flowTime(12), Demand: rep1}
	u4 := dashboard.UnitState{ID: "unit-4", Project: flowPr1, Status: dashboard.StatusImplementing, Since: flowTime(13)}
	u6 := dashboard.UnitState{ID: "unit-6", Project: flowPr1, Status: dashboard.StatusEnded, Since: flowTime(8), Demand: req1}
	u7 := dashboard.UnitState{ID: "unit-7", Project: flowPr1, Status: dashboard.StatusImplementing, Since: flowTime(15), Demand: req1}
	u8 := dashboard.UnitState{ID: "unit-8", Project: flowPr2, Status: dashboard.StatusOnTrain, Since: flowTime(14), Demand: req8}

	ctx := ledgerCtx(t)
	asked := [][]ids.ItemID{{"unit-1", "unit-2", "unit-4", "unit-7"}, {"unit-1", "unit-2", "unit-7"}}
	for _, c := range []struct {
		project ids.ProjectID
		want    []dashboard.UnitState
		asked   [][]ids.ItemID
	}{
		{flowPr1, []dashboard.UnitState{u1, u2, u3, u4, u6, u7}, asked},
		{flowPr2, []dashboard.UnitState{u8}, nil},
		{"", []dashboard.UnitState{u1, u2, u3, u4, u6, u7, u8}, asked},
		{flowPr9, nil, nil},
	} {
		before := len(flowPlansAsked(t, led, nil))
		got, err := newUnitsFlow(fake, led).Units(ctx, nil, dashboard.UnitsQuery{Project: c.project, EndedSince: flowTime(8)})
		if err != nil || len(got) != len(c.want) || len(got) > 0 && !reflect.DeepEqual(got, c.want) {
			t.Errorf("Units(%q) = %+v, %v; want %+v", c.project, got, err, c.want)
		}
		if gotAsked := flowPlansAsked(t, led, nil)[before:]; !reflect.DeepEqual(gotAsked, c.asked) && (len(gotAsked) > 0 || len(c.asked) > 0) {
			t.Errorf("Units(%q) asked the ledger for %q, want %q", c.project, gotAsked, c.asked)
		}
	}

	bad := &flowtest.Fake{}
	bad.SetItems([]flow.ItemView{flowUnitItem("unit-1", "task-1", flowPr1, "mystery", 1)})
	if _, err := newUnitsFlow(bad, led).Units(ctx, nil, dashboard.UnitsQuery{}); err == nil || err.Error() != "dashboard: flow: map unit state" || !errors.Is(err, errUnknownValue) || strings.Contains(err.Error(), "mystery") {
		t.Errorf("an unknown unit state: %v; want the fixed unmapped failure", err)
	}
}

// TestFlowUnitsReworkBatches checks that the ledger is asked for the units in
// implementing at most 1,000 at a time.
func TestFlowUnitsReworkBatches(t *testing.T) {
	var items []flow.ItemView
	known := map[ids.ItemID][]ledger.Submission{}
	for i := range 2001 {
		id := ids.ItemID(fmt.Sprintf("unit-%04d", i))
		items = append(items, flowUnitItem(id, "task-1", flowPr1, flow.UnitImplementing, 1))
		known[id] = nil
	}
	known["unit-2000"] = []ledger.Submission{{SubmissionRecord: ledger.SubmissionRecord{ID: "sub-1"}}}
	fake := &flowtest.Fake{}
	fake.SetItems(items)
	led := &ledgertest.Fake{PlansFunc: flowPlans(known)}
	got, err := newUnitsFlow(fake, led).Units(ledgerCtx(t), nil, dashboard.UnitsQuery{Project: flowPr1})
	if err != nil || len(got) != 2001 {
		t.Fatalf("Units = %d units, %v; want 2001", len(got), err)
	}
	var sizes []int
	for _, batch := range flowPlansAsked(t, led, nil) {
		sizes = append(sizes, len(batch))
	}
	if want := []int{1000, 1000, 1}; !slices.Equal(sizes, want) {
		t.Errorf("ledger batches of %v units, want %v", sizes, want)
	}
	if !got[2000].Rework || got[1999].Rework {
		t.Errorf("rework of the last two units = %v, %v; want true only for the one with a submission", got[2000].Rework, got[1999].Rework)
	}
}

// TestFlowWorkHideFailures checks that a failing read of flow or of the ledger
// gives a fixed text that reaches its cause, a missing tenant included, and
// that the caller's transaction reaches both unchanged.
func TestFlowWorkHideFailures(t *testing.T) {
	items := []flow.ItemView{flowTaskItem("task-1", flowPr1, flow.TaskAwaitingUnits, 1), flowUnitItem("unit-1", "task-1", flowPr1, flow.UnitImplementing, 2)}
	withData := func() *flowtest.Fake {
		f := &flowtest.Fake{}
		f.SetItems(items)
		f.SetRequirements([]flow.RequirementView{{ID: "req-1", Project: flowPr1, Statement: "x", Tasks: []ids.ItemID{"task-1"}, Progress: flow.RequirementInProgress}})
		return f
	}
	plans := flowPlans(map[ids.ItemID][]ledger.Submission{"unit-1": nil})
	demands := func(ctx context.Context, f *flowtest.Fake, _ *ledgertest.Fake, tx *gorm.DB) error {
		_, err := newDemandsFlow(f).Demands(ctx, tx, flowPr1)
		return err
	}
	units := func(ctx context.Context, f *flowtest.Fake, l *ledgertest.Fake, tx *gorm.DB) error {
		_, err := newUnitsFlow(f, l).Units(ctx, tx, dashboard.UnitsQuery{Project: flowPr1})
		return err
	}
	for _, c := range []struct {
		adapter, method, text string
		read                  func(context.Context, *flowtest.Fake, *ledgertest.Fake, *gorm.DB) error
	}{
		{"demands", "Items", "dashboard: flow: read items", demands},
		{"demands", "Requirements", "dashboard: flow: read requirements", demands},
		{"demands", "Reports", "dashboard: flow: read reports", demands},
		{"units", "Items", "dashboard: flow: read items", units},
		{"units", "Requirements", "dashboard: flow: read requirements", units},
		{"units", "Reports", "dashboard: flow: read reports", units},
	} {
		ctx := ledgerCtx(t)
		secret := errors.New(flowSecret)
		fake := withData()
		fake.FailMethod(c.method, secret)
		led := &ledgertest.Fake{PlansFunc: plans}
		err := c.read(ctx, fake, led, nil)
		if err == nil || err.Error() != c.text || strings.Contains(err.Error(), "secret") || !errors.Is(err, secret) {
			t.Errorf("%s with %s failing: %v; want %q that reaches the cause", c.adapter, c.method, err, c.text)
		}
		fake.FailMethod(c.method, fmt.Errorf("lower: %w", tenant.ErrNoTenantInContext))
		if err := c.read(ctx, fake, led, nil); !errors.Is(err, tenant.ErrNoTenantInContext) {
			t.Errorf("%s with %s without a tenant: %v; want it to match tenant.ErrNoTenantInContext", c.adapter, c.method, err)
		}
		if n := flowCalls(t, fake, c.method, true); n != 2 {
			t.Errorf("%s: %d %s calls with a nil transaction, want 2", c.adapter, n, c.method)
		}
	}

	ctx := ledgerCtx(t)
	secret := errors.New(rawLedgerFailure)
	failing := &ledgertest.Fake{PlansFunc: func(context.Context, *gorm.DB, []ids.ItemID) ([]ledger.ItemPlans, error) { return nil, secret }}
	err := units(ctx, withData(), failing, nil)
	if err == nil || err.Error() != "dashboard: ledger: read plans" || strings.Contains(err.Error(), "secret") || !errors.Is(err, secret) {
		t.Errorf("units with Plans failing: %v; want %q that reaches the cause", err, "dashboard: ledger: read plans")
	}
	if err := units(context.Background(), withData(), &ledgertest.Fake{PlansFunc: plans}, nil); !errors.Is(err, tenant.ErrNoTenantInContext) {
		t.Errorf("units without a tenant: %v; want it to match tenant.ErrNoTenantInContext", err)
	}

	for _, c := range []struct {
		adapter string
		read    func(context.Context, *flowtest.Fake, *ledgertest.Fake, *gorm.DB) error
		methods []string
	}{
		{"demands", demands, []string{"Items", "Requirements", "Reports"}},
		{"units", units, []string{"Items", "Requirements", "Reports"}},
	} {
		tx := &gorm.DB{}
		fake := withData()
		led := &ledgertest.Fake{PlansFunc: plans}
		if err := c.read(ctx, fake, led, tx); err != nil {
			t.Errorf("%s in a transaction: %v", c.adapter, err)
		}
		for _, m := range c.methods {
			if n := flowCalls(t, fake, m, false); n != 1 {
				t.Errorf("%s: %d %s calls in the caller's transaction, want 1", c.adapter, n, m)
			}
		}
		if c.adapter == "units" {
			if asked := flowPlansAsked(t, led, tx); len(asked) != 1 {
				t.Errorf("units in a transaction: %d Plans calls, want 1", len(asked))
			}
		}
	}
}
