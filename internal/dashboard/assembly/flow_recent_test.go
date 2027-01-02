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

const (
	flowConv    ids.ConversationID = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
	flowSession ids.SessionID      = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"
)

// flowClockFake is a Fake whose records are written one minute apart.
func flowClockFake() *flowtest.Fake {
	minute := 0
	return &flowtest.Fake{Now: func() time.Time { minute++; return flowTime(minute) }}
}

func flowPause(t *testing.T, f *flowtest.Fake, key string, project ids.ProjectID) ids.IdempotencyKey {
	t.Helper()
	id := ids.IdempotencyKey(key)
	req := flow.ControlRequest{ID: id, Conversation: flowConv, Control: flow.PauseProject{Project: project}}
	if _, err := f.Call(context.Background(), req); err != nil {
		t.Fatalf("Call(%s): %v", key, err)
	}
	return id
}

func flowNotApplied(t *testing.T, f *flowtest.Fake, id ids.IdempotencyKey, reason string) flow.ControlRecord {
	t.Helper()
	rec, err := f.Result(id, flow.ControlReply{Outcome: flow.OutcomeNotApplied, Reason: reason})
	if err != nil {
		t.Fatalf("Result(%s): %v", id, err)
	}
	return rec
}

func flowControlEvent(r flow.ControlRecord) dashboard.FlowEventFact {
	return dashboard.FlowEventFact{
		ID: fmt.Sprintf("control:%d", r.Pos), Kind: dashboard.RecentControlNotApplied, At: r.At,
		Project: r.Project, Outcome: r.Control.String(), Detail: r.Reason,
	}
}

func flowRecent(t *testing.T, f flow.Service, project ids.ProjectID, limit int) []dashboard.FlowEventFact {
	t.Helper()
	got, err := newRecentFlow(f).RecentFlow(context.Background(), nil, project, limit)
	if err != nil {
		t.Fatalf("RecentFlow(%q, %d): %v", project, limit, err)
	}
	return got
}

// TestFlowRecentDemands checks that done and withdrawn requirements give
// events at their moments, that the others give none, and that a project
// narrows them.
func TestFlowRecentDemands(t *testing.T) {
	at := func(minute int) *time.Time { v := flowTime(minute); return &v }
	fake := &flowtest.Fake{}
	fake.SetRequirements([]flow.RequirementView{
		{ID: "req-1", Project: flowPr1, Statement: "\n  Add   the\tlogin page\nmore", Progress: flow.RequirementDone, EndedAt: at(5)},
		{ID: "req-2", Project: flowPr1, Statement: "Drop it", Progress: flow.RequirementWithdrawn, WithdrawnAt: at(6)},
		{ID: "req-3", Project: flowPr1, Statement: "Still going", Progress: flow.RequirementInProgress},
		{ID: "req-4", Project: flowPr1, Statement: "No end", Progress: flow.RequirementDone},
		{ID: "req-5", Project: flowPr2, Statement: "Other project", Progress: flow.RequirementDone, EndedAt: at(7)},
	})
	label := func(id string, p ids.ProjectID, title string) *dashboard.DemandLabel {
		return &dashboard.DemandLabel{Kind: dashboard.DemandRequirement, ID: id, Project: p, Title: title}
	}
	e1 := dashboard.FlowEventFact{ID: "requirement:req-1:done", Kind: dashboard.RecentDemandDone, At: flowTime(5), Project: flowPr1, Demand: label("req-1", flowPr1, "Add the login page"), Outcome: "done"}
	e2 := dashboard.FlowEventFact{ID: "requirement:req-2:withdrawn", Kind: dashboard.RecentDemandDone, At: flowTime(6), Project: flowPr1, Demand: label("req-2", flowPr1, "Drop it"), Outcome: "withdrawn"}
	e5 := dashboard.FlowEventFact{ID: "requirement:req-5:done", Kind: dashboard.RecentDemandDone, At: flowTime(7), Project: flowPr2, Demand: label("req-5", flowPr2, "Other project"), Outcome: "done"}
	for _, c := range []struct {
		project ids.ProjectID
		want    []dashboard.FlowEventFact
	}{{"", []dashboard.FlowEventFact{e5, e2, e1}}, {flowPr1, []dashboard.FlowEventFact{e2, e1}}, {flowPr2, []dashboard.FlowEventFact{e5}}, {flowPr9, nil}} {
		got := flowRecent(t, fake, c.project, 10)
		if len(got) != len(c.want) || len(got) > 0 && !reflect.DeepEqual(got, c.want) {
			t.Errorf("RecentFlow(%q) = %+v, want %+v", c.project, got, c.want)
		}
	}

	bad := &flowtest.Fake{}
	bad.SetRequirements([]flow.RequirementView{{ID: "req-1", Project: flowPr1, Statement: "x", Progress: "mystery"}})
	_, err := newRecentFlow(bad).RecentFlow(context.Background(), nil, "", 10)
	if err == nil || err.Error() != "dashboard: flow: map requirement progress" || !errors.Is(err, errUnknownValue) {
		t.Errorf("unknown progress: %v, want the fixed unmapped failure", err)
	}
}

// TestFlowRecentControls checks which control records become events: only a
// later not-applied result, once for each control, with the control's name
// and the reason, narrowed by project.
func TestFlowRecentControls(t *testing.T) {
	fake := flowClockFake()
	c1 := flowPause(t, fake, "c1", flowPr1)
	r1 := flowNotApplied(t, fake, c1, "project is gone")

	if err := fake.SetReply(flow.ControlResumeProject, flow.ControlReply{Outcome: flow.OutcomeNotApplied, Reason: "not paused"}); err != nil {
		t.Fatal(err)
	}
	if _, err := fake.Call(context.Background(), flow.ControlRequest{ID: "c2", Conversation: flowConv, Control: flow.ResumeProject{Project: flowPr1}}); err != nil {
		t.Fatal(err)
	}

	c3 := flowPause(t, fake, "c3", flowPr1)
	if _, err := fake.Result(c3, flow.ControlReply{Outcome: flow.OutcomeApplied}); err != nil {
		t.Fatal(err)
	}

	c4 := flowPause(t, fake, "c4", flowPr2)
	flowNotApplied(t, fake, c4, "first reason")
	r4 := flowNotApplied(t, fake, c4, "second reason")

	if _, err := fake.Call(context.Background(), flow.ControlRequest{ID: "c5", Control: flow.DiscardConversation{Conversation: flowConv, Session: flowSession}}); err != nil {
		t.Fatal(err)
	}
	r5 := flowNotApplied(t, fake, "c5", "no session")
	if r5.Project != "" {
		t.Fatalf("the discard names project %q, want none", r5.Project)
	}

	for _, c := range []struct {
		project ids.ProjectID
		want    []dashboard.FlowEventFact
	}{
		{"", []dashboard.FlowEventFact{flowControlEvent(r5), flowControlEvent(r4), flowControlEvent(r1)}},
		{flowPr1, []dashboard.FlowEventFact{flowControlEvent(r1)}},
		{flowPr2, []dashboard.FlowEventFact{flowControlEvent(r4)}},
	} {
		got := flowRecent(t, fake, c.project, 10)
		if !reflect.DeepEqual(got, c.want) {
			t.Errorf("RecentFlow(%q) = %+v, want %+v", c.project, got, c.want)
		}
	}
	if got := flowRecent(t, fake, flowPr2, 10); len(got) != 1 || got[0].Outcome != "pause-project" || got[0].Detail != "second reason" {
		t.Errorf("events = %+v; want the control's name and its newest reason", got)
	}
}

// TestFlowRecentControlWindow checks how far back the stream is read: the
// window doubles until enough events are found, and never asks for more than
// 1,000 records in all.
func TestFlowRecentControlWindow(t *testing.T) {
	empty := &flowtest.Fake{}
	if got := flowRecent(t, empty, "", 5); len(got) != 0 {
		t.Errorf("empty stream gave %+v", got)
	}
	if n := flowCalls(t, empty, "ControlRecords", true); n != 0 {
		t.Errorf("empty stream: %d record reads, want none", n)
	}

	fake := flowClockFake()
	first := flowNotApplied(t, fake, flowPause(t, fake, "k0", flowPr1), "old failure")
	for i := 1; i < 9; i++ {
		flowPause(t, fake, fmt.Sprintf("k%d", i), flowPr1)
	}
	got := flowRecent(t, fake, "", 1)
	if want := []dashboard.FlowEventFact{flowControlEvent(first)}; !reflect.DeepEqual(got, want) {
		t.Errorf("RecentFlow = %+v, want %+v", got, want)
	}
	var afters []uint64
	var limits []int
	for _, c := range fake.Calls() {
		if c.Method == "ControlRecords" {
			afters, limits = append(afters, c.After), append(limits, c.Limit)
		}
	}
	if want := []uint64{9, 8, 6, 2, 0}; !reflect.DeepEqual(afters, want) {
		t.Errorf("positions read after = %v, want %v", afters, want)
	}
	if want := []int{1, 1, 2, 4, 2}; !reflect.DeepEqual(limits, want) {
		t.Errorf("record limits = %v, want %v", limits, want)
	}

	long := flowClockFake()
	flowNotApplied(t, long, flowPause(t, long, "old", flowPr1), "too old")
	for i := range 1003 {
		flowPause(t, long, fmt.Sprintf("n%d", i), flowPr1)
	}
	if got := flowRecent(t, long, "", 5); len(got) != 0 {
		t.Errorf("a failure beyond 1,000 records gave %+v", got)
	}
	asked := 0
	for _, c := range long.Calls() {
		if c.Method == "ControlRecords" {
			asked += c.Limit
		}
	}
	if asked != 1000 {
		t.Errorf("%d records asked for in all, want 1000", asked)
	}
}

// TestFlowRecentOrder checks that events of every source are merged newest
// first, ties by identifier descending, cut to the limit, and that a limit
// below 1 asks nothing.
func TestFlowRecentOrder(t *testing.T) {
	fake := flowClockFake()
	rec := flowNotApplied(t, fake, flowPause(t, fake, "c1", flowPr1), "failed")
	tie := rec.At
	later := tie.Add(time.Minute)
	fake.SetRequirements([]flow.RequirementView{
		{ID: "req-a", Project: flowPr1, Statement: "a", Progress: flow.RequirementDone, EndedAt: &tie},
		{ID: "req-b", Project: flowPr1, Statement: "b", Progress: flow.RequirementDone, EndedAt: &tie},
		{ID: "req-c", Project: flowPr1, Statement: "c", Progress: flow.RequirementDone, EndedAt: &later},
	})
	want := []string{"requirement:req-c:done", "requirement:req-b:done", "requirement:req-a:done", fmt.Sprintf("control:%d", rec.Pos)}
	idsOf := func(events []dashboard.FlowEventFact) (out []string) {
		for _, e := range events {
			out = append(out, e.ID)
		}
		return out
	}
	if got := idsOf(flowRecent(t, fake, "", 10)); !reflect.DeepEqual(got, want) {
		t.Errorf("order = %v, want %v", got, want)
	}
	if got := idsOf(flowRecent(t, fake, "", 2)); !reflect.DeepEqual(got, want[:2]) {
		t.Errorf("cut to 2 = %v, want %v", got, want[:2])
	}

	calls := len(fake.Calls())
	for _, limit := range []int{0, -3} {
		if got := flowRecent(t, fake, "", limit); len(got) != 0 {
			t.Errorf("limit %d gave %+v", limit, got)
		}
	}
	if n := len(fake.Calls()); n != calls {
		t.Errorf("a limit below 1 made %d calls", n-calls)
	}
}

// TestFlowRecentHideFailures checks that each failing read gives a fixed
// text that reaches its cause, a missing tenant included, and that the
// caller's transaction reaches flow unchanged.
func TestFlowRecentHideFailures(t *testing.T) {
	seeded := func() *flowtest.Fake {
		f := flowClockFake()
		flowNotApplied(t, f, flowPause(t, f, "c1", flowPr1), "failed")
		return f
	}
	read := func(f *flowtest.Fake, tx *gorm.DB) error {
		_, err := newRecentFlow(f).RecentFlow(context.Background(), tx, "", 5)
		return err
	}
	for _, c := range []struct{ method, text string }{
		{"Requirements", "dashboard: flow: read requirements"},
		{"ControlTail", "dashboard: flow: read control tail"},
		{"ControlRecords", "dashboard: flow: read control records"},
	} {
		secret := errors.New(flowSecret)
		fake := seeded()
		fake.FailMethod(c.method, secret)
		err := read(fake, nil)
		if err == nil || err.Error() != c.text || strings.Contains(err.Error(), "secret") || !errors.Is(err, secret) {
			t.Errorf("%s failing: %v; want %q that reaches the cause", c.method, err, c.text)
		}
		fake.FailMethod(c.method, fmt.Errorf("lower: %w", tenant.ErrNoTenantInContext))
		if err := read(fake, nil); !errors.Is(err, tenant.ErrNoTenantInContext) {
			t.Errorf("%s without a tenant: %v; want it to match tenant.ErrNoTenantInContext", c.method, err)
		}

		inTx := seeded()
		if err := read(inTx, &gorm.DB{}); err != nil {
			t.Errorf("%s in a transaction: %v", c.method, err)
		}
		if n := flowCalls(t, inTx, c.method, false); n < 1 {
			t.Errorf("%s: %d calls in the caller's transaction, want at least 1", c.method, n)
		}
	}
}
