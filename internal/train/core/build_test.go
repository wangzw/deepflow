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
