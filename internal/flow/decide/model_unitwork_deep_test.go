//go:build deepcheck

package decide_test

import (
	"slices"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/core/modelcheck"
	"github.com/wangzw/deepflow/internal/flow/decide/decidetest"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const (
	mUnitD ids.ItemID = "0190a0b2-0000-7000-8000-0000000095a4"

	mEngineerD    ids.SessionID = "0190a0b2-0000-7000-8000-0000000095d3"
	mEngineerRunD ids.RunID     = "0190a0b2-0000-7000-8000-0000000095d4"
	mReviewA      ids.SessionID = "0190a0b2-0000-7000-8000-0000000095e1"
	mReviewRunA   ids.RunID     = "0190a0b2-0000-7000-8000-0000000095e2"
	mReviewB      ids.SessionID = "0190a0b2-0000-7000-8000-0000000095e3"
	mReviewRunB   ids.RunID     = "0190a0b2-0000-7000-8000-0000000095e4"

	mTipA  port.Commit = "00000000000000000000000000000000000095c1"
	mTipB  port.Commit = "00000000000000000000000000000000000095c2"
	mTipB2 port.Commit = "00000000000000000000000000000000000095c3"
	mOld   port.Commit = "00000000000000000000000000000000000095c0"
)

// unitworkBy is who registers the writes the counterpart's events make.
var unitworkBy = port.By{Registrant: port.Registrant{Kind: port.RegistrantKindEngine}, Reason: "the counterpart moved on"}

// inReviewOf puts the unit in review with the valid submission id of the
// commits from base to tip, under review by a session whose run goes on.
func inReviewOf(unit ids.ItemID, id ids.SubmissionID, base, tip port.Commit, session ids.SessionID, run ids.RunID, edits ...coretest.UnitEdit) []coretest.Option {
	submitted := func(u *core.UnitView) {
		u.Ledger.ValidSubmission = id
		u.Ledger.Submissions = []port.Submission{{
			ID: id, PlanVersion: u.Ledger.Current, Commits: &port.CommitRange{Base: base, Tip: tip}, RegisteredAt: mT0.Add(-time.Hour),
		}}
	}
	return []coretest.Option{
		coretest.WithUnit(unit, flow.UnitInReview, append([]coretest.UnitEdit{coretest.OfTask(mTask), plan(true, true), submitted, coretest.WithRun(flow.RunRunning)}, edits...)...),
		coretest.WithSession(session, port.SessionKindReviewer, core.ObjectRef{Kind: core.ObjectUnit, ID: string(unit)}),
		coretest.WithSessionRun(session, run),
	}
}

// dependsOn adds a dependency of the unit on the counterpart that limits
// blocks, waiting for its submission, with value.
func dependsOn(counterpart ids.ItemID, blocks port.Blocks, value port.ConstraintValue) coretest.UnitEdit {
	return func(u *core.UnitView) {
		u.Ledger.Dependencies = append(u.Ledger.Dependencies, port.DependencyValue{
			Dependency: port.Dependency{
				Kind: port.ConstraintKindDependency, Waiting: u.Ledger.ID, Counterpart: counterpart,
				Until: port.UntilSubmitted, Blocks: blocks,
			},
			Value: value, CounterpartKind: port.ItemKindUnit, CounterpartProject: mProject,
		})
	}
}

// unitworkSubmission is the ledger write of the unit's submission of the commits
// from base to tip, as a passing check registers it.
func unitworkSubmission(unit ids.ItemID, base, tip port.Commit) port.RegisterSubmission {
	return port.RegisterSubmission{
		Unit: unit, PlanVersion: 1, Commits: &port.CommitRange{Base: base, Tip: tip},
		Evidence: &port.Artifact{Path: "evidence", Digest: "sha256:evidence"}, Export: &port.Artifact{Path: "export", Digest: "sha256:export"},
		Size: &port.ChangeSize{Files: 1, CodeAdded: 10}, By: unitworkBy,
	}
}

// onceSource is the source named name of one normal event that makes the
// ledger writes in order, as the tools of other sessions make them.
func onceSource(name string, writes ...port.LedgerWrite) modelcheck.Source {
	return modelcheck.Source{Name: name, Events: func(w *modelcheck.World) []modelcheck.Event {
		if w.Env[name] != "" {
			return nil
		}
		return []modelcheck.Event{{Label: name, Apply: func(w *modelcheck.World) ([]core.Input, error) {
			if w.Env == nil {
				w.Env = map[string]string{}
			}
			w.Env[name] = "done"
			for _, lw := range writes {
				if _, err := w.WriteLedger(lw); err != nil {
					return nil, err
				}
			}
			return nil, nil
		}}}
	}}
}

// startsFrom reports whether unit's worktree is ready with its work branch
// starting at commit on the submission of source, empty for the target
// branch.
func startsFrom(unit ids.ItemID, commit port.Commit, source ids.ItemID) func(*modelcheck.World) bool {
	return func(w *modelcheck.World) bool {
		u := w.Snapshot.Units[unit]
		return u != nil && u.Flow.Worktree != nil && u.Flow.Worktree.Ready && u.Flow.Worktree.StartCommit == commit && u.Flow.Worktree.StartUnit == source
	}
}

// movedStart reports whether unit's worktree starts at to on the submission
// of source while an earlier start of its engineer carried the start from:
// the start moved while the unit was implementing, since a worktree prepared
// anew would have given the first start to as well.
func movedStart(unit ids.ItemID, from, to port.Commit, source ids.ItemID) func(*modelcheck.World) bool {
	at := startsFrom(unit, to, source)
	return func(w *modelcheck.World) bool {
		return at(w) && slices.ContainsFunc(w.Actions, func(r modelcheck.ActionRecord) bool {
			if r.Action.Kind != core.ActionStartEngineer || r.Action.Object.ID != string(unit) {
				return false
			}
			b, err := core.DecodeSessionBrief(r.Action)
			return err == nil && b.Start != nil && b.Start.Commit == from
		})
	}
}

// only gives the engineer of unit the results results gives, none for the
// others.
func only(unit ids.ItemID, results func(*modelcheck.World, ids.ItemID) []kinds.Result) func(*modelcheck.World, ids.ItemID) []kinds.Result {
	return func(w *modelcheck.World, u ids.ItemID) []kinds.Result {
		if u != unit {
			return nil
		}
		return results(w, u)
	}
}

// unitworkDeep returns the scenarios of the unit's start, worktree and
// submission check with more than one unit.
func unitworkDeep(t *testing.T) []unitworkCase {
	t.Helper()
	priority := func(u *core.UnitView) { u.Ledger.Priority = port.PriorityHigh }
	look := func(w *modelcheck.World, u ids.ItemID) []kinds.Result {
		if u == mUnitA {
			return []kinds.Result{&kinds.EngineerRevisit{Envelope: kinds.Envelope{Kind: kinds.KindEngineerRevisit}, At: mT0.Add(time.Hour), Observed: "the job still runs"}}
		}
		return returns(w, u)
	}
	issue := port.ReviewIssue{ID: "i1", Owner: port.IssueOwnerImplementation, Text: "a test is missing"}
	return []unitworkCase{
		{"two units and one place", 3752, unitworkSpec{
			snap: coretest.NewSnapshot(mProject, mT0, places(1),
				coretest.WithUnit(mUnitA, flow.UnitAwaitingStart, coretest.OfTask(mTask), plan(false, false), priority),
				coretest.WithUnit(mUnitB, flow.UnitAwaitingStart, coretest.OfTask(mTask), plan(true, true)), unitworkTask()),
			results: returns,
			goal:    inState(flow.UnitInReview),
			rows:    []string{uwRowConditions, uwRowPrepareBefore, uwRowReadyBefore, uwRowStart, uwRowReturned, uwRowCheck, uwRowChecked},
		}.build("two units and one place")},
		{"a place freed by a look", 38, unitworkSpec{
			snap: coretest.NewSnapshot(mProject, mT0, append(unitworkEngineer(mUnitA, mEngineer, mEngineerRun, 1), places(1),
				coretest.WithUnit(mUnitA, flow.UnitImplementing, coretest.OfTask(mTask), plan(false, false), coretest.WithRun(flow.RunRunning)),
				coretest.WithUnit(mUnitB, flow.UnitAwaitingStart, coretest.OfTask(mTask), plan(false, false)), unitworkTask())...),
			results: look,
			goal:    unitIn(mUnitB, flow.UnitInReview),
			rows:    []string{uwRowLook, uwRowStart, uwRowReturned, uwRowCheck, uwRowChecked},
		}.build("a place freed by a look")},
		{"two counterparts and the start", 938, unitworkSpec{
			snap: coretest.NewSnapshot(mProject, mT0, append(append(append(
				inReviewOf(mUnitA, "sub-a", decidetest.TargetTip, mTipA, mReviewA, mReviewRunA),
				inReviewOf(mUnitB, "sub-b", mTipA, mTipB, mReviewB, mReviewRunB, coretest.WithWorktree(core.WorktreeRecord{
					Needed: true, ChangesCode: true, Ready: true, StartCommit: mTipA, StartUnit: mUnitA, Path: "b", Branch: "unit/b",
				}))...), places(2),
				coretest.WithUnit(mUnitD, flow.UnitAwaitingStart, coretest.OfTask(mTask), plan(true, true),
					dependsOn(mUnitA, port.BlocksStart, port.ConstraintValueMet), dependsOn(mUnitB, port.BlocksStart, port.ConstraintValueMet))),
				unitworkTask())...),
			results: only(mUnitD, returns),
			sources: []modelcheck.Source{onceSource("counterpart returned and submitted again",
				port.RecordEvent{Item: mUnitB, Payload: port.Returned{Submission: "sub-b", ReturnKind: port.ReturnKindReview, Issues: []port.ReviewIssue{issue}}, By: unitworkBy},
				unitworkSubmission(mUnitB, mTipA, mTipB2),
			)},
			budgets: map[string]int{decidetest.ClassCheckFailed: 1},
			goal:    unitIn(mUnitD, flow.UnitInReview),
			rows:    []string{uwRowReadyBefore, uwRowStart, uwRowUnmet, uwRowMet, uwRowHandOver, uwRowChecked},
			reach: []unitworkReach{
				{"the start lies on the counterpart that contains the other", startsFrom(mUnitD, mTipB, mUnitB)},
				{"the start moved from the counterpart's submission to its new one", movedStart(mUnitD, mTipB, mTipB2, mUnitB)},
			},
		}.build("two counterparts and the start")},
		{"the start moved to the target branch", 209, unitworkSpec{
			snap: coretest.NewSnapshot(mProject, mT0, append(append(
				unitworkEngineer(mUnitA, mEngineer, mEngineerRun, 1),
				unitworkEngineer(mUnitD, mEngineerD, mEngineerRunD, 1)...), places(2),
				coretest.WithUnit(mUnitA, flow.UnitImplementing, coretest.OfTask(mTask), plan(false, true), coretest.WithRun(flow.RunRunning)),
				coretest.WithUnit(mUnitD, flow.UnitImplementing, coretest.OfTask(mTask), plan(true, true), coretest.WithRun(flow.RunRunning),
					dependsOn(mUnitA, port.BlocksPlan, port.ConstraintValueNotMet), coretest.WithWorktree(core.WorktreeRecord{
						Needed: true, ChangesCode: true, Ready: true, StartCommit: mOld, Path: "d", Branch: "unit/d",
					})),
				unitworkTask())...),
			results: only(mUnitD, returns),
			sources: []modelcheck.Source{onceSource("counterpart submitted", unitworkSubmission(mUnitA, decidetest.TargetTip, mTipA))},
			budgets: map[string]int{decidetest.ClassCheckFailed: 1},
			goal:    unitIn(mUnitD, flow.UnitInReview),
			rows:    []string{uwRowMet, uwRowHandOver, uwRowReturned, uwRowCheck, uwRowChecked},
			reach:   []unitworkReach{{"the resume resolved the start on the target branch", startsFrom(mUnitD, decidetest.TargetTip, "")}},
		}.build("the start moved to the target branch")},
	}
}

// TestModelUnitWorkDeep runs the gate scenarios of the unit's start,
// worktree and submission check with the agreement check, and the
// scenarios with more than one unit; about 10 seconds without -race
// (measured alone).
func TestModelUnitWorkDeep(t *testing.T) {
	runUnitwork(t, append(unitworkGate(t), unitworkDeep(t)...), true)
}
