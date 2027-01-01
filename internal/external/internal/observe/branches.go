package observe

import (
	"context"
	"errors"
	"fmt"

	"github.com/wangzw/deepflow/internal/external"
)

func (k kinds) observeBranches(ctx context.Context) (int, error) {
	targets, err := k.store.TargetBranches(ctx, k.project)
	if err != nil {
		return 0, storeError{err}
	}
	observed, err := k.store.Branches(ctx, k.project)
	if err != nil {
		return 0, storeError{err}
	}
	before := map[string]external.BranchState{}
	for _, b := range observed {
		before[b.Branch] = b
	}
	var states []external.BranchState
	var changes []external.Change
	for _, name := range targets {
		st, err := k.readBranch(ctx, name)
		if err != nil {
			return 0, err
		}
		states = append(states, st)
		old, ok := before[name]
		if ok && (old.Head != st.Head || old.Exists != st.Exists) {
			changes = append(changes, external.Change{
				Project: k.project, Kind: external.ChangeBranchMoved,
				Branch: name, OldHead: old.Head, NewHead: st.Head, BranchGone: !st.Exists,
			})
		}
	}
	k.stamp(changes)
	if err := k.store.SaveBranches(ctx, k.project, states, changes); err != nil {
		return 0, storeError{err}
	}
	return len(changes), nil
}

// readBranch reads the head of a branch and the checks on it. A branch that
// does not exist has an empty head; a refused check read leaves the summary
// empty.
func (k kinds) readBranch(ctx context.Context, name string) (external.BranchState, error) {
	h, err := k.reader.Head(ctx, k.repo, name)
	if err != nil {
		return external.BranchState{}, fmt.Errorf("read head of %s: %w", name, err)
	}
	if !h.Exists {
		return external.BranchState{Branch: name}, nil
	}
	st := external.BranchState{Branch: name, Head: h.Head, Exists: true}
	c, err := k.reader.BranchConclusion(ctx, k.repo, name, h.Head)
	if err == nil {
		st.Check = summary(c)
		return st, nil
	}
	var refused *external.RejectedError
	if errors.As(err, &refused) {
		return st, nil
	}
	return external.BranchState{}, fmt.Errorf("read checks of %s: %w", name, err)
}

func summary(c external.Conclusion) external.CheckSummary {
	s := external.CheckSummary{State: c.State}
	switch {
	case c.State == external.ConclusionFailed:
		if len(c.Evidence) > 0 {
			s.URL = c.Evidence[0].LogURL
		}
	case len(c.Runs) > 0:
		s.URL = c.Runs[0].URL
	}
	return s
}
