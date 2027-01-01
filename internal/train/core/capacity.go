package core

import (
	"cmp"
	"slices"
)

// CapacityGrant is the check capacity a target branch may use in one round.
type CapacityGrant struct {
	// Provided tells whether the platform gives a capacity reading; when false every claim starts.
	Provided bool
	// Grant is how much capacity the target branch may use; Round lowers it by the usage of the checks it starts.
	Grant int
}

// CapacityClaim is a segment that may start or retry its check now, with what orders it and the capacity it uses.
type CapacityClaim struct {
	// Segment is the segment.
	Segment SegmentID
	// Urgent tells whether it is an urgent segment.
	Urgent bool
	// Priority is the priority of its boarding entry.
	Priority Priority
	// Sequence is the sequence number of its boarding entry.
	Sequence SequenceNumber
	// Usage is the estimated capacity its check uses, at least 1.
	Usage int
	// Retry tells that the claim retries the failed check of the segment instead of starting its first.
	Retry bool
}

// CapacityClaims returns the claims of the target branch of s in the order capacity is given to them: urgent
// segments first, then high priority before regular, then by sequence number. The segments awaiting check and the
// failed ones whose retry is due claim. A segment whose boarding entry is held, every segment while the project is
// paused, and a segment that is not urgent while the branch is broken make no claim.
func CapacityClaims(s State) []CapacityClaim {
	usage := max(s.Branch.CheckUsage, 1)
	var claims []CapacityClaim
	for i := range s.Segments {
		g := &s.Segments[i]
		retry := g.Status == SegmentFailed && g.RetryDue
		if g.Status != SegmentAwaitingCheck && !retry {
			continue
		}
		e := s.entryBySequence(g.Entry)
		if e == nil || e.Held || s.Paused || s.Branch.Broken && !g.Urgent {
			continue
		}
		claims = append(claims, CapacityClaim{
			Segment: g.ID, Urgent: g.Urgent, Priority: e.Priority, Sequence: e.Sequence, Usage: usage, Retry: retry,
		})
	}
	slices.SortStableFunc(claims, CompareClaims)
	return claims
}

// CompareClaims orders two capacity claims as CapacityClaims does: urgent first, then high priority before regular,
// then by sequence number. It returns a negative number when a comes first, a positive one when b does, and zero
// otherwise.
func CompareClaims(a, b CapacityClaim) int {
	return cmp.Or(cmp.Compare(claimRank(a), claimRank(b)), cmp.Compare(a.Sequence, b.Sequence))
}

func claimRank(c CapacityClaim) int {
	rank := 0
	if !c.Urgent {
		rank += 2
	}
	if c.Priority != PriorityHigh {
		rank++
	}
	return rank
}

// AllocateCapacity returns, for each of claims, whether it starts, given the free capacity and whether any check of
// the project is running. claims are the claims of every target branch of the project, merged in the order
// CapacityClaims gives. Claims start from the front while their usage fits in what remains of free; the first that
// does not fit stops every claim behind it. A first claim larger than free starts alone when no check of the project
// is running and free is above zero, so that a claim larger than the capacity is not left waiting for ever. With free
// at zero nothing starts, even when no check of the project is running: the capacity is then in use outside it.
func AllocateCapacity(claims []CapacityClaim, free int, othersRunning bool) []bool {
	start := make([]bool, len(claims))
	for i, c := range claims {
		if c.Usage > free && (i > 0 || othersRunning || free <= 0) {
			break
		}
		start[i] = true
		free -= c.Usage
	}
	return start
}
