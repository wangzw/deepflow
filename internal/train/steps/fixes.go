package steps

import (
	"context"
	"slices"
)

// fixOrders builds from a fixed segment: order 1 re-commits the segment when it applies;
// otherwise order 2 replays the approved commits and then the listed fixes, and when it
// conflicts order 3 replays the whole segment. When both conflict, order 3's conflict is
// reported.
func (p *replayer) fixOrders(ctx context.Context, approved []string) (Outcome, *ReplayResult, *replayFailure) {
	q := p.q
	segment, f := p.chain(ctx, q.FixedBase, q.FixedTip, ReasonFixedSegmentInvalid, "the fixed base is not an ancestor of the fixed tip")
	if f != nil {
		return "", nil, f
	}
	listed := make(map[string]bool, len(q.Fixes))
	for _, x := range q.Fixes {
		if !slices.Contains(segment, x) {
			return "", nil, failure(ReasonFixNotInSegment, "fix "+x+" is not on the first-parent chain of the fixed segment", nil)
		}
		listed[x] = true
	}
	order1, f := p.order1(ctx, segment)
	if f != nil {
		return "", nil, f
	}
	if order1.skipped == "" {
		return p.finish(ctx, order1, order1)
	}
	order2 := p.start("order2")
	if f = p.replayAll(ctx, order2, roleApproved, approved); f != nil {
		return "", nil, f
	}
	fixes := slices.DeleteFunc(slices.Clone(segment), func(c string) bool { return !listed[c] })
	if f = p.replayAll(ctx, order2, roleFix, fixes); f != nil {
		return "", nil, f
	}
	if order2.conflict == nil {
		return p.finish(ctx, order2, order1, order2)
	}
	order3, f := p.order3(ctx, segment)
	if f != nil {
		return "", nil, f
	}
	return p.finish(ctx, order3, order1, order2, order3)
}

// order1 re-commits every commit of the fixed segment with its own tree and the build's
// committer when the segment starts at the base and has no merge commit; otherwise the
// attempt is skipped with the reason.
func (p *replayer) order1(ctx context.Context, segment []string) (*attempt, *replayFailure) {
	a := p.start("order1")
	if p.q.FixedBase != p.q.Base {
		a.skipped = "fixed base differs from the base"
		return a, nil
	}
	for _, id := range segment {
		c, f := p.commit(ctx, id)
		if f != nil {
			return nil, f
		}
		// The fixed base is an ancestor of the fixed tip, so a chain without merge commits
		// is linear from the base.
		if len(c.parents) > 1 {
			a.skipped = "fixed segment contains a merge commit"
			return a, nil
		}
	}
	for _, id := range segment {
		tree := p.commits[id].tree
		if f := p.recommit(ctx, a, roleSegment, id, tree, false, tree == a.tree); f != nil {
			return nil, f
		}
	}
	return a, nil
}

// order3 replays the fixed segment's first-parent chain onto the base.
func (p *replayer) order3(ctx context.Context, segment []string) (*attempt, *replayFailure) {
	a := p.start("order3")
	return a, p.replayAll(ctx, a, roleSegment, segment)
}
