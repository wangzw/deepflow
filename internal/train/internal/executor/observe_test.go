package executor

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/core"
	"github.com/wangzw/deepflow/internal/train/internal/store"
	"github.com/wangzw/deepflow/internal/train/port"
	"github.com/wangzw/deepflow/internal/train/port/porttest"
)

func tipAt(c train.Commit) port.Tip { return port.Tip{Commit: c, Exists: true} }

// callLines returns each call as its method followed by its arguments after the first, the project.
func callLines(calls []porttest.Call) []string {
	var lines []string
	for _, c := range calls {
		lines = append(lines, strings.TrimSpace(fmt.Sprintln(append([]any{c.Method}, c.Args[1:]...)...)))
	}
	return lines
}

// TestObservationMapping checks one observation of the target branch: an unchanged tip answers no candidate and
// makes no containment call; a moved tip answers every candidate, the read tip itself without a call; a missing
// branch reads nothing else; a branch back at the recorded tip after it was missing answers the candidates; a
// segment branch gone or moved is listed; the tip's checks passed, failed or pending; a new target's first
// observation, without a recorded tip, answers the empty candidate not on the branch and reads no conclusion, with
// no call for either; a failing call keeps the record running with its kind in Step; and a result for a key the core
// no longer waits for is delivered and discarded.
func TestObservationMapping(t *testing.T) {
	env := newPlatformEnv(t)
	tips := map[string]port.Tip{}
	fails := map[string]error{}
	var conclusion port.Conclusion
	// The platform refuses an empty commit, as external does.
	errEmpty := errors.New("empty commit")
	env.ext.BranchTipFunc = func(_ context.Context, _ ids.ProjectID, branch string) (port.Tip, error) {
		return tips[branch], fails["BranchTip "+branch]
	}
	env.ext.ContainsCommitFunc = func(_ context.Context, _ ids.ProjectID, _ string, c train.Commit) (bool, error) {
		if c == "" {
			return false, errEmpty
		}
		return c == "c0", fails["ContainsCommit"]
	}
	env.ext.TipConclusionFunc = func(_ context.Context, _ ids.ProjectID, _ string, c train.Commit) (port.Conclusion, error) {
		if c == "" {
			return port.Conclusion{}, errEmpty
		}
		return conclusion, fails["TipConclusion"]
	}
	payload := tipReadPayload{
		Target: "main", Candidates: []core.CommitRef{"c1", "c2", "c0"}, Recorded: "c0", ChecksOf: "c0",
		Branches: []branchTipPayload{{Branch: "train/7", Tip: "c1"}, {Branch: "train/8", Tip: "c2"}},
	}
	passed, pending := port.Conclusion{State: port.ConclusionPassed}, port.Conclusion{State: port.ConclusionPending}
	failed := port.Conclusion{State: port.ConclusionFailed, Failures: []train.FailedCheck{{Name: "build", Class: train.FailureTimeout}}}
	segments := []string{"BranchTip train/7", "BranchTip train/8", "TipConclusion main c0"}
	for _, c := range []struct {
		what             string
		main, seg7, seg8 port.Tip
		missing          bool
		conclusion       port.Conclusion
		calls            []string
		want             core.TipReadDone
	}{
		{
			"unchanged", tipAt("c0"), tipAt("c1"), tipAt("c2"), false, passed, append([]string{"BranchTip main"}, segments...),
			core.TipReadDone{Tip: "c0", Exists: true, TipPassed: true},
		},
		{
			"moved", tipAt("c1"), tipAt("c1"), tipAt("c2"), false, pending,
			append([]string{"BranchTip main", "ContainsCommit main c2", "ContainsCommit main c0"}, segments...),
			core.TipReadDone{Tip: "c1", Exists: true, Commits: []core.CommitOnBranch{{Commit: "c1", On: true}, {Commit: "c2"}, {Commit: "c0", On: true}}},
		},
		{"missing", port.Tip{}, tipAt("c1"), tipAt("c2"), false, passed, []string{"BranchTip main"}, core.TipReadDone{}},
		{
			"back at the recorded tip", tipAt("c0"), tipAt("c1"), tipAt("c2"), true, pending,
			append([]string{"BranchTip main", "ContainsCommit main c1", "ContainsCommit main c2"}, segments...),
			core.TipReadDone{Tip: "c0", Exists: true, Commits: []core.CommitOnBranch{{Commit: "c1"}, {Commit: "c2"}, {Commit: "c0", On: true}}},
		},
		{
			"segment branches gone and moved", tipAt("c0"),
			port.Tip{},
			tipAt("c3"), false, failed, append([]string{"BranchTip main"}, segments...),
			core.TipReadDone{
				Tip: "c0", Exists: true, Branches: []core.BranchTip{{Branch: "train/7"}, {Branch: "train/8", Tip: "c3"}},
				TipFailures: []core.CheckFailure{{Check: "build", Class: core.FailureTimeout}},
			},
		},
	} {
		tips["main"], tips["train/7"], tips["train/8"], payload.Missing, conclusion = c.main, c.seg7, c.seg8, c.missing, c.conclusion
		r, res, calls := env.try(t, train.ActionReadTip, payload)
		want := c.want
		want.Key = core.ActionKey(r.Key)
		if got := callLines(calls); !reflect.DeepEqual(res.input, want) || res.failure != nil || !slices.Equal(got, c.calls) {
			t.Errorf("%s: %+v after %q; want %#v after %q", c.what, res, got, want, c.calls)
		}
	}

	tips["main"] = tipAt("c0")
	fresh, res, calls := env.try(t, train.ActionReadTip, tipReadPayload{Target: "main", Candidates: []core.CommitRef{""}})
	first := core.TipReadDone{Key: core.ActionKey(fresh.Key), Tip: "c0", Exists: true, Commits: []core.CommitOnBranch{{Commit: ""}}}
	if got := callLines(calls); !reflect.DeepEqual(res.input, first) || res.failure != nil || !slices.Equal(got, []string{"BranchTip main"}) {
		t.Errorf("first observation of a new target: %+v after %q; want %#v after the target's tip read alone", res, got, first)
	}

	tips["main"], tips["train/7"], tips["train/8"], payload.Missing = tipAt("c1"), tipAt("c1"), tipAt("c2"), false
	for _, c := range []struct {
		fail string
		call train.ActionKind
	}{
		{"BranchTip main", train.ActionReadTip},
		{"ContainsCommit", train.ActionCheckContains},
		{"BranchTip train/8", train.ActionReadTip},
		{"TipConclusion", train.ActionReadTipConclusion},
	} {
		fails = map[string]error{c.fail: port.ErrUnreachable}
		r, res, _ := env.try(t, train.ActionReadTip, payload)
		if step := res.tried(r, testStart).Step; res.input != nil || res.failure == nil || step != string(c.call) {
			t.Errorf("%s failing: %+v, step %q; want a failure naming %s", c.fail, res, step, c.call)
		}
	}

	fails = map[string]error{}
	line := env.line(t)
	main := line.state["main"]
	main.Branch.TipRead = "tip/c9"
	line.state["main"] = main
	env.exec.line = &syncLine{mem: line}
	r := env.addStep(t, "tip/c0", train.ActionReadTip, payload)
	env.exec.settle(env.ctx, r, env.exec.handlers[train.ActionReadTip](env.ctx, r, func() {}))
	if got := env.record(t, "tip/c0"); got.FinishedAt.IsZero() || !reflect.DeepEqual(line.state["main"].Branch, main.Branch) {
		t.Errorf("stale observation: record %+v, branch %+v; want the record finished and the branch unchanged from %+v",
			got, line.state["main"].Branch, main.Branch)
	}
}

// TestContainsCheckedTip checks a containment check: the commits on the target branch with the tip read before
// and after the containment reads when both agree; a branch that moved between them keeps the record running
// without an input; a missing branch contains nothing, has no tip and is not read further.
func TestContainsCheckedTip(t *testing.T) {
	env := newPlatformEnv(t)
	var reads []port.Tip
	env.ext.BranchTipFunc = func(context.Context, ids.ProjectID, string) (port.Tip, error) {
		tip := reads[0]
		reads = reads[1:]
		return tip, nil
	}
	env.ext.ContainsCommitFunc = func(_ context.Context, _ ids.ProjectID, _ string, c train.Commit) (bool, error) {
		return c == "c1", nil
	}
	read := []string{"BranchTip main", "ContainsCommit main c1", "ContainsCommit main c2", "BranchTip main"}
	for _, c := range []struct {
		what  string
		reads []port.Tip
		calls []string
		want  func(core.ActionKey) core.Input
	}{
		{"steady", []port.Tip{tipAt("c5"), tipAt("c5")}, read, func(k core.ActionKey) core.Input {
			return core.ContainsChecked{Key: k, On: []core.CommitRef{"c1"}, Tip: "c5"}
		}},
		{"moved", []port.Tip{tipAt("c5"), tipAt("c6")}, read, nil},
		{"missing", []port.Tip{{}}, []string{"BranchTip main"}, func(k core.ActionKey) core.Input { return core.ContainsChecked{Key: k} }},
	} {
		reads = c.reads
		r, res, calls := env.try(t, train.ActionCheckContains, containsPayload{Target: "main", Commits: []core.CommitRef{"c1", "c2"}})
		var want core.Input
		if c.want != nil {
			want = c.want(core.ActionKey(r.Key))
		}
		if got := callLines(calls); !reflect.DeepEqual(res.input, want) || (res.failure == nil) != (want != nil) || !slices.Equal(got, c.calls) {
			t.Errorf("%s: %+v after %q; want %#v after %q, a failure only without it", c.what, res, got, want, c.calls)
		}
	}
}

// TestLandedPageChecks checks a page of the rollback walk: the landed entries below the payload's update, newest
// update first and whole updates until the page holds at least ten; each with its unit, approval and landed tip,
// the base of an entry that ended as landed, FromTrain from its landed segment's state times, Reported, and whether
// the target branch contains its landed tip; and a branch gone keeping the record running.
func TestLandedPageChecks(t *testing.T) {
	env := newPlatformEnv(t)
	update := func(seq int64) int64 { return (seq-10)/3 + 1 }
	env.commit(t, func(ctx context.Context, tx *gorm.DB) error {
		for seq := int64(10); seq <= 25; seq++ {
			e := testEntry(testProject, seq, "main", 0, false)
			e.State, e.EndedAt, e.LandedTipUpdate = train.EntryLanded, testStart, update(seq)
			if seq == 22 {
				e.LandAsLandedBase, e.GoneReported = commitA, true
			}
			if err := env.repo.PutEntry(ctx, tx, e); err != nil {
				return err
			}
			if seq == 22 {
				continue
			}
			g := testSegment(seq+100, seq, train.SegmentLanded)
			g.Tip = train.Commit(fmt.Sprintf("tip-%d", seq))
			if seq == 23 {
				g.StateTimes = store.StateTimes{train.SegmentVoided: testStart}
			}
			if err := env.repo.PutSegment(ctx, tx, g); err != nil {
				return err
			}
		}
		return nil
	})
	var gone error
	env.ext.ContainsCommitFunc = func(_ context.Context, _ ids.ProjectID, _ string, c train.Commit) (bool, error) {
		return c == "tip-24", gone
	}
	var want []core.LandedCheck
	var calls []string
	for seq := int64(24); seq >= 13; seq-- {
		c := core.LandedCheck{
			GoneUnit: core.GoneUnit{
				Entry: core.SequenceNumber(seq), Unit: core.UnitRef(fmt.Sprintf("unit-%d", seq)), Approval: "approval",
				LandedTip: core.CommitRef(fmt.Sprintf("tip-%d", seq)),
			},
			Update: core.TipUpdate(update(seq)), FromTrain: seq != 23, On: seq == 24,
		}
		if seq == 22 {
			c.LandedTip, c.AsLanded, c.FromTrain, c.Reported = commitA, true, false, true
		}
		want, calls = append(want, c), append(calls, "ContainsCommit main "+string(c.LandedTip))
	}
	payload := landedPagePayload{Target: "main", Tip: "c9", Below: 6}
	r, res, got := env.try(t, train.ActionCheckLanded, payload)
	if in := (core.LandedPageChecked{Key: core.ActionKey(r.Key), Entries: want}); !reflect.DeepEqual(res.input, in) ||
		res.failure != nil || !slices.Equal(callLines(got), calls) {
		t.Errorf("page: %+v after %q; want %#v after %q", res, callLines(got), in, calls)
	}
	gone = port.ErrNotFound
	if _, res, _ := env.try(t, train.ActionCheckLanded, payload); res.input != nil || res.failure == nil {
		t.Errorf("page of a branch gone: %+v; want a failure that keeps the record running", res)
	}
}
