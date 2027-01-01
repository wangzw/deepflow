package reconcile

import (
	"testing"
	"time"
)

// boundFacts are the facts periodBound reads.
type boundFacts struct {
	flow     FlowFacts
	agent    AgentFacts
	train    TrainFacts
	external ExternalFacts
}

// TestPeriodBoundEarliestStart checks that the bound is the earliest start a
// timed judgement can measure from, ignoring what no judgement measures from,
// and never later than now.
func TestPeriodBoundEarliestStart(t *testing.T) {
	now := time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)
	late := now.Add(-time.Hour)
	early := now.Add(-5 * time.Hour)
	ptr := func(t time.Time) *time.Time { return &t }

	// Every instant in the baseline is late, so the one a case makes early
	// decides the bound.
	baseline := func() boundFacts {
		return boundFacts{
			flow: FlowFacts{
				Items: []FlowItem{{Since: late}},
				Actions: []FlowAction{
					{ID: "retrying", CreatedAt: late, Retrying: true, FirstFailureAt: late},
					{ID: "waiting", CreatedAt: late, FirstFailureAt: late},
				},
			},
			agent: AgentFacts{Runs: []RunFact{
				{ID: "r1", StartedAt: late, LastOutputAt: ptr(late), StopSentAt: ptr(late)},
			}},
			train: TrainFacts{
				Entries:  []TrainEntryFact{{Since: late}},
				Segments: []SegmentFact{{CheckStartedAt: ptr(late)}},
				Blocked:  []BlockedActionFact{{FirstFailureAt: late}},
			},
			external: ExternalFacts{Projects: []ExternalProjectFact{{Project: "p1", LastSuccessAt: ptr(late)}}},
		}
	}

	cases := []struct {
		name   string
		mutate func(*boundFacts)
		want   time.Time
	}{
		{"run started", func(f *boundFacts) { f.agent.Runs[0].StartedAt = early }, early},
		{"run last output", func(f *boundFacts) { f.agent.Runs[0].LastOutputAt = ptr(early) }, early},
		{"run stop sent", func(f *boundFacts) { f.agent.Runs[0].StopSentAt = ptr(early) }, early},
		{"action created", func(f *boundFacts) { f.flow.Actions[1].CreatedAt = early }, early},
		{"retrying action first failure", func(f *boundFacts) { f.flow.Actions[0].FirstFailureAt = early }, early},
		{"flow item since", func(f *boundFacts) { f.flow.Items[0].Since = early }, early},
		{"train entry since", func(f *boundFacts) { f.train.Entries[0].Since = early }, early},
		{"segment check started", func(f *boundFacts) { f.train.Segments[0].CheckStartedAt = ptr(early) }, early},
		{"blocked train action first failure", func(f *boundFacts) { f.train.Blocked[0].FirstFailureAt = early }, early},
		{"external last success", func(f *boundFacts) { f.external.Projects[0].LastSuccessAt = ptr(early) }, early},
		{"non-retrying action first failure ignored", func(f *boundFacts) { f.flow.Actions[1].FirstFailureAt = early }, late},
		{"nil and zero instants ignored", func(f *boundFacts) {
			f.agent.Runs = append(f.agent.Runs, RunFact{ID: "r2", LastOutputAt: ptr(time.Time{})})
			f.flow.Actions = append(f.flow.Actions, FlowAction{ID: "zero", Retrying: true})
			f.flow.Items = append(f.flow.Items, FlowItem{})
			f.train.Entries = append(f.train.Entries, TrainEntryFact{})
			f.train.Segments = append(f.train.Segments, SegmentFact{}, SegmentFact{CheckStartedAt: ptr(time.Time{})})
			f.train.Blocked = append(f.train.Blocked, BlockedActionFact{})
			f.external.Projects = append(f.external.Projects, ExternalProjectFact{Project: "p2"})
		}, late},
		{"only nil and zero instants give now", func(f *boundFacts) {
			*f = boundFacts{
				flow: FlowFacts{Items: []FlowItem{{}}, Actions: []FlowAction{{Retrying: true}}},
				agent: AgentFacts{Runs: []RunFact{{
					LastOutputAt: ptr(time.Time{}), StopSentAt: ptr(time.Time{}),
				}}},
				train: TrainFacts{
					Entries:  []TrainEntryFact{{}},
					Segments: []SegmentFact{{}},
					Blocked:  []BlockedActionFact{{}},
				},
				external: ExternalFacts{Projects: []ExternalProjectFact{{Project: "p1"}}},
			}
		}, now},
		{"instants after now give now", func(f *boundFacts) {
			after := now.Add(time.Minute)
			*f = boundFacts{
				flow:     FlowFacts{Items: []FlowItem{{Since: after}}, Actions: []FlowAction{{CreatedAt: after}}},
				agent:    AgentFacts{Runs: []RunFact{{StartedAt: after, LastOutputAt: ptr(after)}}},
				external: ExternalFacts{Projects: []ExternalProjectFact{{Project: "p1", LastSuccessAt: ptr(after)}}},
			}
		}, now},
		{"no facts give now", func(f *boundFacts) { *f = boundFacts{} }, now},
	}

	if got := boundOf(baseline(), now); !got.Equal(late) {
		t.Fatalf("baseline bound = %v, want %v", got, late)
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := baseline()
			c.mutate(&f)
			if got := boundOf(f, now); !got.Equal(c.want) {
				t.Fatalf("bound = %v, want %v", got, c.want)
			}
		})
	}
}

func boundOf(f boundFacts, now time.Time) time.Time {
	return periodBound(now, f.flow, f.agent, f.train, f.external)
}
