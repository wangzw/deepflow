package core

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"
)

// explainWaitOns are the values Explain may produce.
var explainWaitOns = []WaitOn{
	WaitOnUnitAhead, WaitOnDependency, WaitOnHeldInBase, WaitOnOwnUnit, WaitOnSegment, WaitOnAction, WaitOnBuild,
	WaitOnCheck, WaitOnTargetBroken, WaitOnTargetMissing, WaitOnPaused, WaitOnProjectSandbox,
}

// explainRounds wraps the round entry point of sc so that checkExplanation checks every state a round returns. The
// function it returns gives the first failed check, nil while every check passed.
func explainRounds(sc *scenario) func() error {
	round := sc.round
	if round == nil {
		round = Round
	}
	var failed error
	sc.round = func(s State, now time.Time) Decision {
		d := round(s, now)
		if failed == nil {
			failed = checkExplanation(d.State)
		}
		return d
	}
	return func() error { return failed }
}

// explainViolation searches sc again with its rounds checked by explainRounds and returns the first failed check
// with the shortest trace to the round that failed it; err when that search finds none.
func explainViolation(sc scenario, err error) error {
	if sc.params.MaxSegments == 0 {
		sc.params = quickParams()
	}
	failed := explainRounds(&sc)
	sys := sc.system()
	sys.step = func(_ world, t transition[world, step]) error {
		if t.kind != kindRound {
			return nil
		}
		return failed()
	}
	if _, v := explore(sys); v != nil {
		return v
	}
	return err
}

// checkExplanation checks Explain on s, a state a round returned: every unfinished boarding entry, every alighted
// one whose step still runs and every segment on the train waits for something or, for a segment, claims capacity;
// what it waits for is in the state; no queue head could start a build and no head segment could record a landing
// intent.
func checkExplanation(s State) error {
	x := Explain(s)
	keys := actionKeysOf(&s)
	claims := map[SegmentID]bool{}
	for _, c := range x.Claims {
		claims[c.Segment] = true
	}
	for i := range s.Entries {
		e := &s.Entries[i]
		if !e.unfinished() && (e.Status != EntryAlighted || e.Build == nil) {
			if _, ok := x.Entries[e.Sequence]; ok {
				return fmt.Errorf("ended entry %d is explained", e.Sequence)
			}
			continue
		}
		ex, ok := x.Entries[e.Sequence]
		if !ok || len(ex.Waits) == 0 {
			return fmt.Errorf("entry %d of %s (%s) waits for nothing", e.Sequence, e.Unit, e.Status)
		}
		if err := checkWaits(&s, e, ex.Waits, keys); err != nil {
			return fmt.Errorf("entry %d of %s: %w", e.Sequence, e.Unit, err)
		}
	}
	for _, i := range s.trainOrder() {
		g := &s.Segments[i]
		ws, ok := x.Segments[g.ID]
		if !ok || len(ws) == 0 && !claims[g.ID] {
			return fmt.Errorf("segment %d (%s) waits for nothing", g.ID, g.Status)
		}
		if err := checkWaits(&s, nil, ws, keys); err != nil {
			return fmt.Errorf("segment %d: %w", g.ID, err)
		}
	}
	if len(x.Segments) != len(s.trainOrder()) {
		return fmt.Errorf("%d segments explained, %d on the train", len(x.Segments), len(s.trainOrder()))
	}
	if e := startableHead(&s); e != nil {
		return fmt.Errorf("entry %d of %s could start a build", e.Sequence, e.Unit)
	}
	if g := s.headSegment(); g != nil && g.Status == SegmentPassed && g.Landing == "" && g.Base == s.Branch.RecordedTip {
		if e := s.entryBySequence(g.Entry); e != nil && e.Status != EntryAwaitingAnswer && !e.Held && !s.Paused &&
			(!s.Branch.Broken || g.Urgent) {
			return fmt.Errorf("segment %d could record its landing intent", g.ID)
		}
	}
	return nil
}

// checkWaits checks that each wait of ws is a declared kind naming what the state holds: a unit of an entry, or for
// a dependency one of e's dependencies; a segment on the train; a key the state waits for.
func checkWaits(s *State, e *BoardingEntry, ws []Wait, keys map[ActionKey]bool) error {
	if err := checkSandboxWaitHasAction(ws); err != nil {
		return err
	}
	for _, w := range ws {
		switch {
		case !slices.Contains(explainWaitOns, w.On):
			return fmt.Errorf("undeclared wait %q", w.On)
		case w.On == WaitOnDependency:
			if e == nil || !slices.ContainsFunc(e.Dependencies, func(d Dependency) bool { return d.Unit == w.Unit }) {
				return fmt.Errorf("dependency wait on %s is not a dependency", w.Unit)
			}
		case w.Unit != "" && s.latestEntry(w.Unit) == nil:
			return fmt.Errorf("wait %s on unit %s that has no entry", w.On, w.Unit)
		case w.On == WaitOnSegment && !slices.ContainsFunc(s.Segments, func(g Segment) bool { return g.ID == w.Segment && onTrain(g.Status) }):
			return fmt.Errorf("wait on segment %d that is not on the train", w.Segment)
		case w.On == WaitOnAction && !keys[w.Action]:
			return fmt.Errorf("wait on action %q the state does not wait for", w.Action)
		}
	}
	return nil
}

// checkSandboxWaitHasAction checks the contract of train.Wait: a wait on the project sandbox comes with a wait on
// an action of the same entry.
func checkSandboxWaitHasAction(ws []Wait) error {
	if slices.ContainsFunc(ws, func(w Wait) bool { return w.On == WaitOnProjectSandbox }) &&
		!slices.ContainsFunc(ws, func(w Wait) bool { return w.On == WaitOnAction }) {
		return fmt.Errorf("wait on the project sandbox without a wait on an action")
	}
	return nil
}

// actionKeysOf returns every action key s waits for the result of.
func actionKeysOf(s *State) map[ActionKey]bool {
	keys := map[ActionKey]bool{}
	add := func(ks ...ActionKey) {
		for _, k := range ks {
			if k != "" {
				keys[k] = true
			}
		}
	}
	add(s.Branch.TipRead)
	if p := s.YieldPreparation; p != nil {
		add(p.ResumeKey, p.CredentialsKey)
	}
	for i := range s.Entries {
		if b := s.Entries[i].Build; b != nil {
			add(b.StepKey, b.ContainsKey, b.CredentialsKey)
		}
	}
	for i := range s.Segments {
		add(s.Segments[i].CheckKey, s.Segments[i].Landing)
	}
	return keys
}

// startableHead returns the entry a round on s would start building with nothing to wait for first, nil when none.
func startableHead(s *State) *BoardingEntry {
	if slices.ContainsFunc(s.Entries, func(e BoardingEntry) bool { return e.Build != nil }) || s.YieldPreparation != nil {
		return nil
	}
	var e *BoardingEntry
	switch {
	case s.Branch.Broken:
		e = s.urgentNext()
	case s.buildMayStart():
		e = s.queueHead()
	}
	if e == nil || e.Held {
		return nil
	}
	return e
}

// TestExplainCheckReportsUnexplained checks that checkExplanation reports the two states no scenario of the quick
// tier reaches and Explain gives no wait for, and accepts the queued head whose turn came while the target branch
// is missing.
func TestExplainCheckReportsUnexplained(t *testing.T) {
	for _, c := range []struct {
		name  string
		state func() State
		want  string
	}{
		{"land-as-landed base voided", func() State {
			s := explainState()
			e := queuedEntry(3, "c", 4)
			e.LandAsLandedBase = "t1"
			s.Entries = []BoardingEntry{entryIn(1, "a", EntryAlighted, 1), e}
			s.Segments = []Segment{trainSegment(1, 1, 1, SegmentVoided, 2)}
			return s
		}, "entry 3 of c (queued) waits for nothing"},
		{"passed head on another base", func() State {
			s := explainState()
			g := trainSegment(1, 1, 1, SegmentPassed, 2)
			g.Base = "T9"
			s.Entries = []BoardingEntry{entryIn(1, "a", EntryOnTrain, 1)}
			s.Segments = []Segment{g}
			return s
		}, "segment 1 (passed) waits for nothing"},
		{"head while the target branch is missing", func() State {
			s := explainState()
			s.Branch.Missing = true
			a := entryIn(1, "a", EntryAwaitingAnswer, 1)
			a.Report = 1
			s.Entries = []BoardingEntry{a, queuedEntry(2, "b", 2), queuedEntry(3, "c", 3)}
			s.Reports = []TrainReport{{Number: 1, Entry: 1, Reason: ReasonTargetMissing, IssuedAt: at(3)}}
			return s
		}, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			err := checkExplanation(c.state())
			switch {
			case c.want == "" && err != nil:
				t.Fatalf("check failed: %v", err)
			case c.want != "" && (err == nil || !strings.Contains(err.Error(), c.want)):
				t.Fatalf("check gave %v, want %q", err, c.want)
			}
		})
	}
}
