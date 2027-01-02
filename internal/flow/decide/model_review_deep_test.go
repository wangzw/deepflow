//go:build deepcheck

package decide_test

import (
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/flow/core/modelcheck"
)

// reviewDeepStates is how many states the scenarios of TestModelReviewDeep
// reach in all, as design-flow "算法保持的性质和验证" states it.
const reviewDeepStates = 12_685

// TestModelReviewDeep runs the gate scenarios of the review and look rules
// with the agreement check, and the wider ones: the limit of review
// returns reached a second time; every review result of
// units with and without commits; the comparison of a new plan before the
// re-review, and every re-review result; looks of an engineer that runs,
// with looks already passed, the user's words and the submission that
// follows them, over two time moves; and both answers with the look ahead
// or passed. When every scenario ran, their states add up to
// reviewDeepStates.
func TestModelReviewDeep(t *testing.T) {
	specs := append(reviewGate(t), revisitGate(t)...)
	specs = append(specs,
		reviewSpec(t, "review, limit reached again", 1, true, []int{1, 2}, 128),
		reviewSpec(t, "review, every result", 0, false, []int{0, 1, 2}, 153),
		withoutCommitsSpec(t, "without commits, every result", []int{0, 1}, 135),
		reReviewSpec(t, "re-review, approved, every result", false, true, []int{0, 1, 2}, 261),
		reReviewSpec(t, "re-review, on the train, every result", true, true, []int{0, 1, 2}, 203),
		reReviewSpec(t, "collation and re-review, approved", false, false, []int{0, 1, 2}, 369),
		reReviewSpec(t, "collation and re-review, on the train", true, false, []int{0, 1, 2}, 225),
		looksSpec(t, "looks, engineer running", false, map[string]int{modelcheck.ClassTime: 2, otherReason: 1}, true, true, 7721),
		looksSpec(t, "looks, written", true, map[string]int{modelcheck.ClassTime: 2, otherReason: 1}, true, true, 4872),
		answersSpec(t, "answers, look ahead, two time moves", t0.Add(time.Hour), map[string]int{"answer": 1, modelcheck.ClassTime: 2}, 118),
		answersSpec(t, "answers, look passed", t0.Add(-time.Hour), map[string]int{"answer": 1, modelcheck.ClassTime: 1}, 111),
	)
	var ran, states int
	for _, sp := range specs {
		t.Run(sp.name, func(t *testing.T) {
			states += run(t, sp).States
			ran++
		})
	}
	if ran == len(specs) && states != reviewDeepStates {
		t.Errorf("the scenarios reached %d states in all, want the %d measured", states, reviewDeepStates)
	}
}
