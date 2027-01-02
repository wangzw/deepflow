package flow_test

import (
	"math"
	"slices"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
)

// init adds the enums of the query files to the checks of
// TestVocabularyEnums.
func init() {
	enums["DispatcherKind"] = enum(flow.ParseDispatcherKind)
	enums["BatchStage"] = enum(flow.ParseBatchStage)
}

const unitC = ids.ItemID("3e4f5a6b-7c8d-4e9f-8a0b-2c3d4e5f6a7b")

var (
	hour0 = time.Date(2027, 2, 2, 8, 0, 0, 0, time.UTC)
	hour1 = hour0.Add(time.Hour)
	hour2 = hour0.Add(2 * time.Hour)
	hour3 = hour0.Add(3 * time.Hour)
)

// TestWaitRecordValidate checks every edge with and without a counterpart,
// every pair of edge and cause, and dependencies on and off the item edge,
// against design-reconcile "条目在等什么的对照表".
func TestWaitRecordValidate(t *testing.T) {
	counterparts := map[flow.WaitEdge]string{
		flow.EdgeItem: string(unitB), flow.EdgeSession: string(sessionID), flow.EdgeRun: string(runID),
		flow.EdgeAction: "start-engineer:" + string(unitA), flow.EdgeEntry: "entry-7",
		flow.EdgeSegment: "segment-3", flow.EdgeUserReply: string(pendingID),
	}
	// endsIn is the column 终点类别 of the table for the edges that end a wait.
	endsIn := map[flow.WaitEdge][]flow.WaitCause{
		flow.EdgeUserReply: {flow.CausePendingMatterReply},
		flow.EdgeInstant:   {flow.CauseResumeAt},
		flow.EdgeQuota:     {flow.CauseEngineerQuota, flow.CauseCheckCapacity},
		flow.EdgeNone: {
			flow.CauseHoldWithoutCounterpart, flow.CauseUserPause, flow.CauseStopDispatch,
			flow.CauseTargetBranchFault, flow.CauseEngineStallRecord,
		},
	}
	on := func(edge flow.WaitEdge, cause flow.WaitCause) flow.WaitRecord {
		return flow.WaitRecord{Edge: edge, Counterpart: counterparts[edge], Since: hour0, Cause: cause}
	}
	texts := constantTexts(t)

	for _, e := range texts["WaitEdge"] {
		edge := flow.WaitEdge(e)
		t.Run(e, func(t *testing.T) {
			causes := endsIn[edge]
			if len(causes) == 0 || edge == flow.EdgeNone {
				if err := on(edge, "").Validate(); err != nil {
					t.Errorf("without a cause: %v", err)
				}
			} else {
				wantInvalid(t, on(edge, "").Validate(), "cause")
			}
			for _, c := range texts["WaitCause"] {
				err := on(edge, flow.WaitCause(c)).Validate()
				if slices.Contains(causes, flow.WaitCause(c)) {
					if err != nil {
						t.Errorf("cause %s: %v", c, err)
					}
				} else {
					wantInvalid(t, err, "cause")
				}
			}
			w := on(edge, "")
			if len(causes) > 0 {
				w.Cause = causes[0]
			}
			if _, points := counterparts[edge]; points {
				w.Counterpart = ""
			} else {
				w.Counterpart = string(unitB)
			}
			wantInvalid(t, w.Validate(), "counterpart")
		})
	}

	dep := flow.DependencyRef{
		Kind: flow.DependencyKindDependency, Project: project, Waiting: unitA, Counterpart: unitB,
		Until: "landed", Blocks: "board",
	}
	wait := flow.DependencyRef{Kind: flow.DependencyKindWait, Project: project, Waiting: unitA, Counterpart: unitB}
	for name, d := range map[string]flow.DependencyRef{"dependency": dep, "wait": wait} {
		w := on(flow.EdgeItem, "")
		w.Dependency, w.Detail = &d, "waits for "+d.String()
		if err := w.Validate(); err != nil {
			t.Errorf("item edge from a %s: %v", name, err)
		}
	}

	edited := func(edge flow.WaitEdge, cause flow.WaitCause, edit func(*flow.WaitRecord)) flow.WaitRecord {
		w := on(edge, cause)
		edit(&w)
		return w
	}
	refusals := []struct {
		name  string
		w     flow.WaitRecord
		field string
	}{
		{"unknown edge", edited(flow.EdgeItem, "", func(w *flow.WaitRecord) { w.Edge = "queue" }), "edge"},
		{"malformed item", edited(flow.EdgeItem, "", func(w *flow.WaitRecord) { w.Counterpart = "u1" }), "counterpart"},
		{"malformed session", edited(flow.EdgeSession, "", func(w *flow.WaitRecord) { w.Counterpart = "s1" }), "counterpart"},
		{"malformed run", edited(flow.EdgeRun, "", func(w *flow.WaitRecord) { w.Counterpart = "r1" }), "counterpart"},
		{"malformed pending item", edited(flow.EdgeUserReply, flow.CausePendingMatterReply, func(w *flow.WaitRecord) {
			w.Counterpart = "p1"
		}), "counterpart"},
		{"blank in an action key", edited(flow.EdgeAction, "", func(w *flow.WaitRecord) {
			w.Counterpart = "start engineer"
		}), "counterpart"},
		{"blank entry", edited(flow.EdgeEntry, "", func(w *flow.WaitRecord) { w.Counterpart = " " }), "counterpart"},
		{"no start", edited(flow.EdgeRun, "", func(w *flow.WaitRecord) { w.Since = time.Time{} }), "since"},
		{"unknown cause", edited(flow.EdgeNone, "", func(w *flow.WaitRecord) { w.Cause = "forever" }), "cause"},
		{"dependency on a session edge", edited(flow.EdgeSession, "", func(w *flow.WaitRecord) {
			w.Dependency = &dep
		}), "dependency"},
		{"malformed dependency", edited(flow.EdgeItem, "", func(w *flow.WaitRecord) {
			d := dep
			d.Blocks = "merge"
			w.Dependency = &d
		}), "dependency"},
		{"dependency on another counterpart", edited(flow.EdgeItem, "", func(w *flow.WaitRecord) {
			w.Counterpart, w.Dependency = string(unitC), &dep
		}), "dependency"},
	}
	for _, c := range refusals {
		t.Run(c.name, func(t *testing.T) { wantInvalid(t, c.w.Validate(), c.field) })
	}
}

// TestQueryValidate checks the filters of the item, action and stall queries,
// the action query's limit and cursor included.
func TestQueryValidate(t *testing.T) {
	valid := map[string]interface{ Validate() error }{
		"every item":              flow.ItemQuery{},
		"open items of project":   flow.ItemQuery{Project: project, Items: []ids.ItemID{unitA, unitB}, Open: true},
		"first page of actions":   flow.ActionQuery{Limit: 1},
		"largest page of actions": flow.ActionQuery{Limit: math.MaxInt - 1},
		"later page of an object's open actions": flow.ActionQuery{
			Project: project, Object: &flow.ObjectRef{Kind: flow.ObjectUnit, Project: project, ID: string(unitA)},
			Open: true, Cursor: "opaque-page-2", Limit: 50,
		},
		"every project's stalls":        flow.StallQuery{},
		"stalls with the service level": flow.StallQuery{ServiceLevel: true},
		"one project's stalls":          flow.StallQuery{Project: project, ServiceLevel: true},
	}
	for name, q := range valid {
		if err := q.Validate(); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}

	refusals := []struct {
		name  string
		q     interface{ Validate() error }
		field string
	}{
		{"item query, malformed project", flow.ItemQuery{Project: "p1"}, "project"},
		{"item query, malformed item", flow.ItemQuery{Items: []ids.ItemID{unitA, "u2"}}, "items"},
		{"item query, item named twice", flow.ItemQuery{Items: []ids.ItemID{unitA, unitB, unitA}}, "items"},
		{"action query, no limit", flow.ActionQuery{}, "limit"},
		{"action query, limit past the bound", flow.ActionQuery{Limit: math.MaxInt}, "limit"},
		{"action query, negative limit", flow.ActionQuery{Limit: -5}, "limit"},
		{"action query, cursor without limit", flow.ActionQuery{Cursor: "opaque-page-2"}, "limit"},
		{"action query, malformed project", flow.ActionQuery{Project: "p1", Limit: 10}, "project"},
		{"action query, object of unknown kind", flow.ActionQuery{
			Object: &flow.ObjectRef{Kind: "team", ID: "a"}, Limit: 10,
		}, "object"},
		{"stall query, malformed project", flow.StallQuery{Project: "p1", ServiceLevel: true}, "project"},
	}
	for _, c := range refusals {
		t.Run(c.name, func(t *testing.T) { wantInvalid(t, c.q.Validate(), c.field) })
	}
}

// TestPeriodsOrdered checks ProjectView.Validate: the user's pauses in order
// with only the last one open and none ending before it starts, and the rules
// on the policy, the stops of dispatch, the engineer count and the
// unmeetable dependencies.
func TestPeriodsOrdered(t *testing.T) {
	never := flow.DependencyRef{
		Kind: flow.DependencyKindDependency, Project: project, Waiting: unitA, Counterpart: unitB,
		Until: "boarded", Blocks: "board",
	}
	view := func() flow.ProjectView {
		return flow.ProjectView{
			Project: project, Policy: validPolicy(),
			Pauses: []flow.Period{{Start: hour0, End: ptr(hour1)}, {Start: hour2}},
			DispatchStops: []flow.DispatchStopView{
				{Reason: flow.DispatchStopLoginExpired, Since: hour0, End: ptr(hour1)},
				{Reason: flow.DispatchStopUsageLimit, Since: hour2, RetryAt: ptr(hour3)},
				{Reason: flow.DispatchStopPlatformToken, Since: hour1},
			},
			RunningEngineers: 2,
			Unmeetable:       []flow.UnmeetableView{{Ref: never, Since: hour2}},
		}
	}
	edited := func(edit func(*flow.ProjectView)) flow.ProjectView {
		v := view()
		edit(&v)
		return v
	}

	valid := map[string]flow.ProjectView{
		"open pause last": view(),
		"never paused": edited(func(v *flow.ProjectView) {
			v.Pauses, v.DispatchStops, v.Unmeetable, v.RunningEngineers = nil, nil, nil, 0
		}),
		"every pause ended":         edited(func(v *flow.ProjectView) { v.Pauses[1].End = ptr(hour3) }),
		"pause right after another": edited(func(v *flow.ProjectView) { v.Pauses[1].Start = hour1 }),
		"pause ending as it starts": edited(func(v *flow.ProjectView) { v.Pauses[0].End = ptr(hour0) }),
	}
	for name, v := range valid {
		if err := v.Validate(); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}

	refusals := []struct {
		name  string
		edit  func(*flow.ProjectView)
		field string
	}{
		{"open pause not last", func(v *flow.ProjectView) { v.Pauses[0].End = nil }, "pauses[0]: end"},
		{"pause ending before it starts", func(v *flow.ProjectView) {
			v.Pauses[1].End = ptr(hour1)
		}, "pauses[1]: end"},
		{"pause starting before the previous ended", func(v *flow.ProjectView) {
			v.Pauses[1].Start = hour0.Add(30 * time.Minute)
		}, "pauses[1]: start"},
		{"pause without a start", func(v *flow.ProjectView) { v.Pauses[0].Start = time.Time{} }, "pauses[0]: start"},
		{"malformed project", func(v *flow.ProjectView) { v.Project = "p1" }, "project"},
		{"invalid policy", func(v *flow.ProjectView) { v.Policy.Engineers = 0 }, "policy"},
		{"stop of unknown reason", func(v *flow.ProjectView) { v.DispatchStops[0].Reason = "offline" }, "reason"},
		{"stop without a start", func(v *flow.ProjectView) { v.DispatchStops[1].Since = time.Time{} }, "since"},
		{"stop ending before it starts", func(v *flow.ProjectView) {
			v.DispatchStops[2].End = ptr(hour0)
		}, "dispatch stops[2]: end"},
		{"negative engineer count", func(v *flow.ProjectView) { v.RunningEngineers = -1 }, "running engineers"},
		{"malformed unmeetable", func(v *flow.ProjectView) { v.Unmeetable[0].Ref.Until = "merged" }, "until"},
		{"unmeetable of another project", func(v *flow.ProjectView) {
			v.Unmeetable[0].Ref.Project = ids.ProjectID("4f5a6b7c-8d9e-4f0a-9b1c-3d4e5f6a7b8c")
		}, "unmeetable[0]: project"},
		{"unmeetable without a time", func(v *flow.ProjectView) { v.Unmeetable[0].Since = time.Time{} }, "unmeetable[0]: since"},
	}
	for _, c := range refusals {
		t.Run(c.name, func(t *testing.T) { wantInvalid(t, edited(c.edit).Validate(), c.field) })
	}
}
