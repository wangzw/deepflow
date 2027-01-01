package reconcile

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"
)

func timedJudgeAt(h, m int) time.Time { return time.Date(2026, 3, 2, h, m, 0, 0, time.UTC) }

func timedJudgePtr(t time.Time) *time.Time { return &t }

// timedJudgeSnapshot has a case of every row, all judged at 11:00 against
// limits of 30 minutes, except that StopGrace is 10 minutes.
func timedJudgeSnapshot() Snapshot {
	lim := ResolvedLimits{
		SilentFor: 30 * time.Minute, StopGrace: 10 * time.Minute,
		SegmentBuild: 30 * time.Minute, SegmentCheck: 30 * time.Minute,
		ActionBlocked: 30 * time.Minute, Retrying: 30 * time.Minute,
		Mismatch: 30 * time.Minute, PlatformUnreadable: 30 * time.Minute,
	}
	item := func(id string) Object { return Object{Project: "p", Kind: ObjectItem, ID: id} }
	entry := func(id string) Object { return Object{Project: "p", Kind: ObjectTrainEntry, ID: id} }
	shared := CausePlatformUnreadable
	return Snapshot{
		Now:    timedJudgeAt(11, 0),
		Limits: LimitSet{Default: Limits{Resolved: lim}},
		Agent: AgentFacts{Runs: []RunFact{
			{ID: "r1", Project: "p", StartedAt: timedJudgeAt(9, 0)},
			{ID: "r2", Project: "p", StartedAt: timedJudgeAt(9, 0), LastOutputAt: timedJudgePtr(timedJudgeAt(10, 59)), StopSentAt: timedJudgePtr(timedJudgeAt(10, 30))},
		}},
		Flow: FlowFacts{
			Items: []FlowItem{
				{Object: item("u1"), OnTrain: true, Since: timedJudgeAt(9, 0)},
				{Object: item("u2"), OnTrain: true, Since: timedJudgeAt(9, 0)},
				{Object: item("u3"), OnTrain: true, Since: timedJudgeAt(10, 0)},
			},
			Actions: []FlowAction{
				{ID: "a1", Item: item("u1"), CreatedAt: timedJudgeAt(10, 0)},
				{ID: "a2", Item: item("u1"), CreatedAt: timedJudgeAt(9, 0), Retrying: true, FirstFailureAt: timedJudgeAt(10, 0), LastError: "boom"},
				{ID: "a3", Item: item("u1"), CreatedAt: timedJudgeAt(9, 0), Retrying: true, FirstFailureAt: timedJudgeAt(10, 50), Cause: &shared},
			},
		},
		Train: TrainFacts{
			Entries: []TrainEntryFact{
				{Object: entry("e1"), Unit: "u1", Branch: "main", State: EntryBuilding, Since: timedJudgeAt(10, 0)},
				{Object: entry("e2"), Unit: "u2", Branch: "main", State: EntryOnTrain, Since: timedJudgeAt(10, 0)},
			},
			Segments: []SegmentFact{
				{Object: Object{Project: "p", Kind: ObjectMergeSegment, ID: "sg1"}, Entry: entry("e2"), State: SegmentChecking, CheckStartedAt: timedJudgePtr(timedJudgeAt(10, 0))},
			},
			Blocked: []BlockedActionFact{
				{Entry: entry("e2"), ID: "b1", Step: BlockedStepOther, FirstFailureAt: timedJudgeAt(10, 0), LastError: "stuck"},
			},
		},
		External: ExternalFacts{Projects: []ExternalProjectFact{
			{Project: "p", LastSuccessAt: timedJudgePtr(timedJudgeAt(10, 0)), Failure: PlatformUnreadable},
		}},
	}
}

func timedJudgeKeys(as []Anomaly) []string {
	var out []string
	for _, a := range as {
		out = append(out, string(a.Key))
	}
	return out
}

// TestJudgeTimedCollectsEveryRow checks that a Snapshot with a case of each
// of the nine rows gives each expected entry exactly once, in key order.
func TestJudgeTimedCollectsEveryRow(t *testing.T) {
	s := timedJudgeSnapshot()
	res, err := JudgeTimed(s, NewElapsed(s.Now, nil))
	if err != nil {
		t.Fatal(err)
	}

	want := []string{
		"action-blocked:a2", "action-blocked:b1", "action-pending:a1",
		"entry-mismatch:u3", string(CausePlatformUnreadable),
		"segment-build:e1", "segment-check:sg1",
	}
	if got := timedJudgeKeys(res.Found); !slices.Equal(got, want) {
		t.Errorf("Found keys = %v, want %v", got, want)
	}
	if got := timedJudgeKeys(res.Candidates); !slices.Equal(got, []string{string(CausePlatformUnreadable)}) {
		t.Errorf("Candidates keys = %v, want the unreadable platform of action a3", got)
	}
	if len(res.Propose) != 2 || res.Propose[0].Run != "r1" || res.Propose[0].Situation != SituationNoOutput ||
		res.Propose[1].Run != "r2" || res.Propose[1].Situation != SituationNotStopping {
		t.Errorf("Propose = %+v, want r1 without output and r2 not stopping", res.Propose)
	}
	if len(res.Clear) != 0 {
		t.Errorf("Clear = %+v, want none", res.Clear)
	}
}

// TestJudgeTimedFailsOnBadFact checks that a fact that cannot be keyed and a
// limit that is not resolved make the result an error and the result empty.
func TestJudgeTimedFailsOnBadFact(t *testing.T) {
	t.Run("empty action identifier", func(t *testing.T) {
		s := timedJudgeSnapshot()
		s.Flow.Actions[0].ID = ""
		res, err := JudgeTimed(s, NewElapsed(s.Now, nil))
		if err == nil || !strings.Contains(err.Error(), "action") {
			t.Fatalf("err = %v, want one that names the action", err)
		}
		if len(res.Found)+len(res.Candidates)+len(res.Propose)+len(res.Clear) != 0 {
			t.Errorf("result with an error = %+v, want empty", res)
		}
	})

	// Each case breaks one fact that a row needs; the error matches
	// ErrInvalidCauseKey and names the fact and what is wrong with it.
	zero := time.Time{}
	bad := []struct {
		name  string
		mut   func(*Snapshot)
		names []string
	}{
		{"zero start of a run", func(s *Snapshot) { s.Agent.Runs[0].StartedAt = zero }, []string{"r1", "StartedAt"}},
		{"zero last output of a run", func(s *Snapshot) { s.Agent.Runs[1].LastOutputAt = &zero }, []string{"r2", "LastOutputAt"}},
		{"zero stop of a run", func(s *Snapshot) { s.Agent.Runs[1].StopSentAt = &zero }, []string{"r2", "StopSentAt"}},
		{"zero start of a building entry", func(s *Snapshot) { s.Train.Entries[0].Since = zero }, []string{"e1", "Since"}},
		{"unknown state of an entry", func(s *Snapshot) { s.Train.Entries[1].State = EntryStateUnknown }, []string{"e2", "state"}},
		{"checking segment without its start", func(s *Snapshot) { s.Train.Segments[0].CheckStartedAt = nil }, []string{"sg1", "CheckStartedAt"}},
		{"checking segment with a zero start", func(s *Snapshot) { s.Train.Segments[0].CheckStartedAt = &zero }, []string{"sg1", "CheckStartedAt"}},
		{"unknown state of a segment", func(s *Snapshot) { s.Train.Segments[0].State = SegmentStateUnknown }, []string{"sg1", "state"}},
		{"zero first failure of a blocked action", func(s *Snapshot) { s.Train.Blocked[0].FirstFailureAt = zero }, []string{"b1", "FirstFailureAt"}},
		{"unknown step of a blocked action", func(s *Snapshot) { s.Train.Blocked[0].Step = BlockedStepUnknown }, []string{"b1", "step"}},
		{"zero creation of an action not done", func(s *Snapshot) { s.Flow.Actions[0].CreatedAt = zero }, []string{"a1", "CreatedAt"}},
		{"zero first failure of a retrying action", func(s *Snapshot) { s.Flow.Actions[1].FirstFailureAt = zero }, []string{"a2", "FirstFailureAt"}},
		{"zero change of a mismatched unit", func(s *Snapshot) { s.Flow.Items[2].Since = zero }, []string{"u3", "Since"}},
		{"zero change of an entry of a mismatched unit", func(s *Snapshot) {
			s.Train.Entries = append(s.Train.Entries, TrainEntryFact{
				Object: Object{Project: "p", Kind: ObjectTrainEntry, ID: "e3"}, Unit: "u3", State: EntryLanded,
			})
		}, []string{"e3", "Since"}},
		{"zero last success of a project", func(s *Snapshot) { s.External.Projects[0].LastSuccessAt = &zero }, []string{`"p"`, "LastSuccessAt"}},
		{"unknown platform failure", func(s *Snapshot) { s.External.Projects[0].Failure = PlatformFailure(99) }, []string{`"p"`, "failure"}},
	}
	for _, c := range bad {
		t.Run(c.name, func(t *testing.T) {
			s := timedJudgeSnapshot()
			c.mut(&s)
			res, err := JudgeTimed(s, NewElapsed(s.Now, nil))
			if !errors.Is(err, ErrInvalidCauseKey) {
				t.Fatalf("err = %v, want an ErrInvalidCauseKey error", err)
			}
			for _, n := range c.names {
				if !strings.Contains(err.Error(), n) {
					t.Errorf("err = %v, want it to name %s", err, n)
				}
			}
			if len(res.Found)+len(res.Candidates)+len(res.Propose)+len(res.Clear) != 0 {
				t.Errorf("result with an error = %+v, want empty", res)
			}
		})
	}

	t.Run("unresolved limit and bad fact are both reported", func(t *testing.T) {
		s := timedJudgeSnapshot()
		s.Flow.Actions[0].ID = ""
		s.Limits.Default.Resolved.Mismatch = 0
		_, err := JudgeTimed(s, NewElapsed(s.Now, nil))
		if err == nil || !strings.Contains(err.Error(), "Mismatch") || !strings.Contains(err.Error(), "action") {
			t.Fatalf("err = %v, want both the limit and the action", err)
		}
	})
}

// TestJudgeTimedDeterministic checks that the order of the facts does not
// change the result.
func TestJudgeTimedDeterministic(t *testing.T) {
	s := timedJudgeSnapshot()
	first, err := JudgeTimed(s, NewElapsed(s.Now, nil))
	if err != nil {
		t.Fatal(err)
	}

	r := timedJudgeSnapshot()
	slices.Reverse(r.Agent.Runs)
	slices.Reverse(r.Flow.Items)
	slices.Reverse(r.Flow.Actions)
	slices.Reverse(r.Train.Entries)
	second, err := JudgeTimed(r, NewElapsed(r.Now, nil))
	if err != nil {
		t.Fatal(err)
	}

	if !slices.EqualFunc(first.Found, second.Found, timedJudgeSame) ||
		!slices.EqualFunc(first.Candidates, second.Candidates, timedJudgeSame) ||
		!slices.Equal(first.Propose, second.Propose) || !slices.Equal(first.Clear, second.Clear) {
		t.Errorf("reversed input gave %+v, want %+v", second, first)
	}
}

func timedJudgeSame(a, b Anomaly) bool {
	return a.Key == b.Key && a.Since.Equal(b.Since) && len(a.Affected) == len(b.Affected) &&
		a.Affected[0].Object == b.Affected[0].Object
}
