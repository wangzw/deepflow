package assembly

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/dashboard"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/flowtest"
)

// TestFlowDispatchStops checks that the stops in force of one project or of
// every project become facts in a fixed order, and that ended stops and
// projects flow does not know give none.
func TestFlowDispatchStops(t *testing.T) {
	at := func(minute int) *time.Time { v := flowTime(minute); return &v }
	fake := &flowtest.Fake{}
	fake.SetProjects([]flow.ProjectView{
		{Project: flowPr2, DispatchStops: []flow.DispatchStopView{
			{Reason: flow.DispatchStopUsageLimit, Since: flowTime(3), RetryAt: at(9)},
			{Reason: flow.DispatchStopLoginExpired, Since: flowTime(1), End: at(2)},
		}},
		{Project: flowPr1, DispatchStops: []flow.DispatchStopView{
			{Reason: flow.DispatchStopSandboxBackend, Since: flowTime(5)},
			{Reason: flow.DispatchStopLoginExpired, Since: flowTime(4), RetryAt: at(8)},
			{Reason: flow.DispatchStopPlatformToken, Since: flowTime(1), End: at(3), RetryAt: at(2)},
			{Reason: flow.DispatchStopLoginExpired, Since: flowTime(2)},
		}},
		{Project: flowPr3},
	})
	a := newDispatchStops(fake)
	ctx := context.Background()
	pr1 := []dashboard.DispatchStopFact{
		{Project: flowPr1, Reason: dashboard.DispatchStopLoginExpired, Since: flowTime(2)},
		{Project: flowPr1, Reason: dashboard.DispatchStopLoginExpired, Since: flowTime(4), RetryAt: at(8)},
		{Project: flowPr1, Reason: dashboard.DispatchStopSandboxBackend, Since: flowTime(5)},
	}
	all := append(pr1, dashboard.DispatchStopFact{Project: flowPr2, Reason: dashboard.DispatchStopUsageLimit, Since: flowTime(3), RetryAt: at(9)})
	for _, c := range []struct {
		project ids.ProjectID
		want    []dashboard.DispatchStopFact
	}{{"", all}, {flowPr1, pr1}, {flowPr3, nil}, {flowPr9, nil}} {
		got, err := a.DispatchStops(ctx, nil, c.project)
		if err != nil || len(got) != len(c.want) || len(got) > 0 && !reflect.DeepEqual(got, c.want) {
			t.Errorf("DispatchStops(%q) = %+v, %v; want %+v", c.project, got, err, c.want)
		}
	}
	var asked []ids.ProjectID
	for _, c := range fake.Calls() {
		asked = append(asked, c.Project)
	}
	if want := []ids.ProjectID{"", flowPr1, flowPr3, flowPr9}; !reflect.DeepEqual(asked, want) {
		t.Errorf("projects asked = %q, want %q", asked, want)
	}
}

// TestFlowActionOwners checks that each asked key of an open action on a unit
// or a task names its object, across pages, and that every other key is left
// out.
func TestFlowActionOwners(t *testing.T) {
	done := flowTime(5)
	unit := func(id string) flow.ObjectRef { return flow.ObjectRef{Kind: flow.ObjectUnit, Project: flowPr1, ID: id} }
	fake := &flowtest.Fake{}
	fake.SetActions([]flow.ActionRecord{
		{Key: "start/unit-1", Object: unit("unit-1")},
		{Key: "verify/task-1", Project: flowPr2, Object: flow.ObjectRef{Kind: flow.ObjectTask, Project: flowPr2, ID: "task-1"}},
		{Key: "resume/session-1", Object: flow.ObjectRef{Kind: flow.ObjectSession, Project: flowPr1, ID: "session-1"}},
		{Key: "land/unit-2", Object: unit("unit-2"), DoneAt: &done},
		{Key: "start/unit-3", Object: unit("unit-3")},
		{Key: "check/project", Object: flow.ObjectRef{Kind: flow.ObjectProject, Project: flowPr1}},
		{Key: "board/unit-4", Object: unit("unit-4")},
	})
	paged := &flowPaged{Fake: fake}
	keys := []string{"board/unit-4", "verify/task-1", "start/unit-1", "resume/session-1", "land/unit-2", "check/project", "start/unit-9", "not a key", ""}
	got, err := newActionOwners(paged).ActionOwners(context.Background(), nil, keys)
	want := []dashboard.OwnerFact{
		{ID: "board/unit-4", Item: "unit-4"},
		{ID: "start/unit-1", Item: "unit-1"},
		{ID: "verify/task-1", Item: "task-1"},
	}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("ActionOwners = %+v, %v; want %+v", got, err, want)
	}
	if n := flowCalls(t, fake, "Actions", true); n != 3 {
		t.Errorf("%d action reads, want 3 pages of the open actions", n)
	}
	for _, c := range fake.Calls() {
		if c.Project != "" {
			t.Errorf("actions asked for project %q, want every project", c.Project)
		}
	}
	if !reflect.DeepEqual(paged.limits, []int{flowPage, flowPage, flowPage}) {
		t.Errorf("page sizes asked = %v, want %d each", paged.limits, flowPage)
	}

	empty := &flowtest.Fake{}
	if got, err := newActionOwners(empty).ActionOwners(context.Background(), nil, nil); err != nil || got != nil || len(empty.Calls()) != 0 {
		t.Errorf("ActionOwners(nil) = %+v, %v with %d calls; want nothing and no call", got, err, len(empty.Calls()))
	}
}

// TestFlowCurrentHideFailures checks that a failing read of flow gives a
// fixed text that reaches its cause, a missing tenant included, and that the
// caller's transaction reaches flow unchanged.
func TestFlowCurrentHideFailures(t *testing.T) {
	ctx := context.Background()
	for _, c := range []struct {
		method, text string
		read         func(f *flowtest.Fake, tx *gorm.DB) error
	}{
		{"Projects", "dashboard: flow: read projects", func(f *flowtest.Fake, tx *gorm.DB) error {
			_, err := newDispatchStops(f).DispatchStops(ctx, tx, flowPr1)
			return err
		}},
		{"Actions", "dashboard: flow: read actions", func(f *flowtest.Fake, tx *gorm.DB) error {
			_, err := newActionOwners(f).ActionOwners(ctx, tx, []string{"start/unit-1"})
			return err
		}},
		{"Requirements", "dashboard: flow: read requirements", func(f *flowtest.Fake, tx *gorm.DB) error {
			_, err := flowRequirements(ctx, tx, f, flowPr1)
			return err
		}},
		{"Reports", "dashboard: flow: read reports", func(f *flowtest.Fake, tx *gorm.DB) error {
			_, err := flowReports(ctx, tx, f, flowPr1)
			return err
		}},
	} {
		secret := errors.New(flowSecret)
		fake := &flowtest.Fake{}
		fake.FailMethod(c.method, secret)
		err := c.read(fake, nil)
		if err == nil || err.Error() != c.text || strings.Contains(err.Error(), "secret") || !errors.Is(err, secret) {
			t.Errorf("%s failing: %v; want %q that reaches the cause", c.method, err, c.text)
		}
		fake.FailMethod(c.method, fmt.Errorf("lower: %w", tenant.ErrNoTenantInContext))
		if err := c.read(fake, nil); !errors.Is(err, tenant.ErrNoTenantInContext) {
			t.Errorf("%s without a tenant: %v; want it to match tenant.ErrNoTenantInContext", c.method, err)
		}
		if n := flowCalls(t, fake, c.method, true); n != 2 {
			t.Errorf("%s: %d calls with a nil transaction, want 2", c.method, n)
		}

		inTx := &flowtest.Fake{}
		if err := c.read(inTx, &gorm.DB{}); err != nil {
			t.Errorf("%s in a transaction: %v", c.method, err)
		}
		if n := flowCalls(t, inTx, c.method, false); n != 1 {
			t.Errorf("%s: %d calls in the caller's transaction, want 1", c.method, n)
		}
	}
}
