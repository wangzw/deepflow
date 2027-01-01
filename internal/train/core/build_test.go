package core

import (
	"reflect"
	"strconv"
	"testing"

	"github.com/wangzw/deepflow/internal/train/steps"
)

// TestSegmentBranchMatchesStep checks that a build pushes to the branch the push step names for a build identified
// by the segment: train/<segment>, without the target branch, whose slashes could make one segment branch a
// directory of another.
func TestSegmentBranchMatchesStep(t *testing.T) {
	s := baseState()
	s.Branch.Name = "release/v1"
	h := newHarness(t, s)
	h.apply(submit("U"))
	check := toBasicCheck(h, "U1", "a.go")
	h.apply(BasicCheckDone{Key: check.Key()})
	push := only[Push](t, h.round())
	seg := h.entry(1).Build.Segment
	if want := BranchRef(steps.SegmentBranch(strconv.FormatInt(int64(seg), 10))); push.Branch != want {
		t.Fatalf("push branch %q, want %q", push.Branch, want)
	}
}

// TestBoardingStartsNextBuild follows the shortest trace of the quick tier in which a round boarded a build and
// left the next queue head able to start: the round in which a build ends goes on to start the next one, so no
// queue head that meets the conditions for building is left queued when the round commits.
func TestBoardingStartsNextBuild(t *testing.T) {
	sc := scenario{params: quickParams()}
	h := newHarness(t, sc.initial().State)
	h.apply(submit("a"))
	h.apply(submit("b"))
	fetch := find[Fetch](t, h.round())
	h.apply(FetchDone{Key: fetch.Key(), Tip: "T0"})
	replay := find[Replay](t, h.round())
	h.apply(ReplayDone{Key: replay.Key(), Tip: "T0+a", ChangedFiles: []string{"changed"}})
	check := find[RunBasicCheck](t, h.round())
	h.apply(BasicCheckDone{Key: check.Key()})
	push := find[Push](t, h.round())
	h.apply(PushDone{Key: push.Key(), Branch: push.Branch})
	if got := []ActionKey{fetch.Key(), replay.Key(), check.Key(), push.Key()}; !reflect.DeepEqual(got,
		[]ActionKey{"fetch/1/1", "replay/1/1", "basic_check/1/1", "push/1/1"}) {
		t.Fatalf("step keys %v", got)
	}
	d := h.round()
	if len(d.Events) != 1 {
		t.Fatalf("events %+v, want a's boarding", d.Events)
	}
	if _, ok := d.Events[0].(Boarded); !ok || h.entry(1).Status != EntryOnTrain {
		t.Fatalf("event %+v, entry %+v", d.Events[0], h.entry(1))
	}
	next := find0[Fetch](d)
	if e := h.entry(2); e.Status != EntryBuilding || e.Build == nil || e.Build.Base != "T0+a" || len(next) != 1 ||
		next[0].Key() != "fetch/2/2" || next[0].Location != location("b") {
		t.Fatalf("entry %+v, build %+v, fetches %+v; want b building on T0+a", e, e.Build, next)
	}
}

// TestBoardingKeepsChangedFiles checks that the segment keeps the files its replay changed once the build that
// recorded them has ended at boarding.
func TestBoardingKeepsChangedFiles(t *testing.T) {
	h := newHarness(t, baseState())
	h.apply(submit("U"))
	check := toBasicCheck(h, "U1", "b.go", "a.go")
	h.apply(BasicCheckDone{Key: check.Key()})
	push := only[Push](t, h.round())
	h.apply(PushDone{Key: push.Key(), Branch: push.Branch})
	h.round()
	if len(h.state.Segments) != 1 || h.entry(1).Build != nil {
		t.Fatalf("segments %+v, build %+v", h.state.Segments, h.entry(1).Build)
	}
	if got, want := h.state.Segments[0].ChangedFiles, []string{"b.go", "a.go"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("segment changed files %q, want %q", got, want)
	}
}
