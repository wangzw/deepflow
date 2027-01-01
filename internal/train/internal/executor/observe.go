package executor

import (
	"context"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/core"
	"github.com/wangzw/deepflow/internal/train/internal/store"
	"github.com/wangzw/deepflow/internal/train/port"
)

// landedPageMin is how many landed boarding entries a page of the rollback walk holds at least, unless fewer remain.
const landedPageMin = 10

// observe runs a try of r, one observation of the target branch. A missing branch is read no further. The
// candidates are answered when the read tip is not the recorded tip or the branch was found missing before, the
// read tip itself on the branch and an empty candidate, the recorded tip of a new target, not on it, both without a
// call; the segment branches missing or at another tip are listed; the checks of the payload's commit give the
// conclusion, not read when the payload names none. A call that fails keeps r running and names its kind as the
// failing call.
func (e *Executor) observe(ctx context.Context, r store.ActionRecord, p tipReadPayload) result {
	target := string(p.Target)
	tip, err := e.external.BranchTip(ctx, r.Project, target)
	if err != nil {
		return callFailed(err, train.ActionReadTip)
	}
	in := core.TipReadDone{Key: core.ActionKey(r.Key)}
	if !tip.Exists {
		return result{input: in}
	}
	in.Tip, in.Exists = core.CommitRef(tip.Commit), true
	if in.Tip != p.Recorded || p.Missing {
		for _, c := range p.Candidates {
			on := c == in.Tip
			if !on && c != "" {
				if on, err = e.external.ContainsCommit(ctx, r.Project, target, train.Commit(c)); err != nil {
					return callFailed(err, train.ActionCheckContains)
				}
			}
			in.Commits = append(in.Commits, core.CommitOnBranch{Commit: c, On: on})
		}
	}
	for _, b := range p.Branches {
		got, tipErr := e.external.BranchTip(ctx, r.Project, string(b.Branch))
		if tipErr != nil {
			return callFailed(tipErr, train.ActionReadTip)
		}
		at := core.CommitRef("")
		if got.Exists {
			at = core.CommitRef(got.Commit)
		}
		if at != b.Tip {
			in.Branches = append(in.Branches, core.BranchTip{Branch: b.Branch, Tip: at})
		}
	}
	if p.ChecksOf == "" {
		return result{input: in}
	}
	c, err := e.external.TipConclusion(ctx, r.Project, target, train.Commit(p.ChecksOf))
	if err != nil {
		return callFailed(err, train.ActionReadTipConclusion)
	}
	switch c.State {
	case port.ConclusionPassed:
		in.TipPassed = true
	case port.ConclusionFailed:
		in.TipFailures = coreFailures(c.Failures)
	}
	return result{input: in}
}

// checkLanded runs a try of r, one page of the rollback walk: the landed boarding entries below the payload's
// update, whole updates, read with their landed segments in one read-only transaction, each with whether the
// target branch contains its landed tip. An entry landed from the train when its landed segment was never voided.
// A failed containment read, a branch gone included, keeps r running: the walk started when the branch reappears
// takes over.
func (e *Executor) checkLanded(ctx context.Context, r store.ActionRecord, p landedPagePayload) result {
	var page []store.LandedEntry
	segments := map[int64]store.SegmentRecord{}
	err := e.repo.ReadOnly(ctx, func(tx *gorm.DB) error {
		var readErr error
		page, readErr = e.repo.LandedEntries(ctx, tx, store.LandedFilter{
			Project: r.Project, Target: string(p.Target), BeforeUpdate: int64(p.Below), Min: landedPageMin,
		})
		if readErr != nil || len(page) == 0 {
			return readErr
		}
		seqs := make([]int64, len(page))
		for i, n := range page {
			seqs[i] = n.Seq
		}
		landed, readErr := e.repo.Segments(ctx, tx, store.SegmentFilter{
			Projects: []ids.ProjectID{r.Project}, Entries: seqs, States: []train.SegmentState{train.SegmentLanded},
		})
		for _, g := range landed {
			segments[g.Entry] = g
		}
		return readErr
	})
	if err != nil {
		return callFailed(err, "")
	}
	in := core.LandedPageChecked{Key: core.ActionKey(r.Key)}
	for _, n := range page {
		on, containsErr := e.external.ContainsCommit(ctx, r.Project, string(p.Target), n.LandedTip)
		if containsErr != nil {
			return callFailed(containsErr, "")
		}
		g, fromSegment := segments[n.Seq]
		in.Entries = append(in.Entries, core.LandedCheck{
			GoneUnit: core.GoneUnit{
				Entry: core.SequenceNumber(n.Seq), Unit: core.UnitRef(n.Unit), Approval: core.ApprovalRef(n.Approval),
				LandedTip: core.CommitRef(n.LandedTip), AsLanded: !fromSegment,
			},
			Update: core.TipUpdate(n.LandedTipUpdate), FromTrain: fromSegment && g.StateTimes[train.SegmentVoided].IsZero(),
			Reported: n.GoneReported, On: on,
		})
	}
	return result{input: in}
}
