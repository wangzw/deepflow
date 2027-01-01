package observe

import (
	"context"
	"fmt"
	"time"

	"github.com/vislake/speed/pkg/clock"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
)

// kinds observes the three kinds of object of one project: each method reads
// the forge and commits with one Save call, and returns the number of changes
// that save appended.
type kinds struct {
	store   Store
	reader  forge.Reader
	clock   clock.Clock
	project ids.ProjectID
	repo    forge.Repo
}

// storeError marks a failure of the store, as opposed to one of the forge.
type storeError struct{ err error }

func (e storeError) Error() string { return e.err.Error() }

func (e storeError) Unwrap() error { return e.err }

func (k kinds) observeIssues(ctx context.Context) (int, error) {
	since, _, err := k.store.Progress(ctx, k.project)
	if err != nil {
		return 0, storeError{err}
	}
	stored, err := k.store.Issues(ctx, k.project)
	if err != nil {
		return 0, storeError{err}
	}
	read, err := readList(ctx, since, k.issuePage, issueUpdated)
	if err != nil {
		return 0, fmt.Errorf("list issues: %w", err)
	}
	byRef := map[string]int{}
	for i, s := range stored {
		byRef[s.Issue.Ref] = i
	}
	var saved []external.IssueState
	var changes []external.Change
	for _, is := range latest(read.Entries, func(is forge.Issue) string { return is.Ref.Ref }, issueUpdated) {
		i, ok := byRef[is.Ref.Ref]
		if !ok || stored[i].Open == is.Open {
			continue
		}
		s := stored[i]
		s.Open = is.Open
		saved = append(saved, s)
		c := external.Change{Project: k.project, Kind: external.ChangeIssueReopened, Issue: s.Issue}
		if !is.Open {
			c.Kind, c.CloseReason = external.ChangeIssueClosed, is.CloseReason
		}
		changes = append(changes, c)
	}
	k.stamp(changes)
	if err := k.store.SaveIssues(ctx, k.project, saved, changes, read.Position); err != nil {
		return 0, storeError{err}
	}
	return len(changes), nil
}

func (k kinds) issuePage(ctx context.Context, q forge.ListQuery) (listPage[forge.Issue], error) {
	p, err := k.reader.ListIssues(ctx, k.repo, q)
	return listPage[forge.Issue]{Entries: p.Issues, Full: p.Full, NotModified: p.NotModified}, err
}

func issueUpdated(is forge.Issue) time.Time { return is.Updated }

func (k kinds) stamp(changes []external.Change) {
	now := clock.NowUTC(k.clock)
	for i := range changes {
		changes[i].At = now
	}
}

// latest keeps one entry per key, the one updated last (the later one read on
// a tie), in the order the kept entries were read.
func latest[T any](entries []T, key func(T) string, updated func(T) time.Time) []T {
	keep := map[string]int{}
	for i, e := range entries {
		if j, ok := keep[key(e)]; !ok || !updated(e).Before(updated(entries[j])) {
			keep[key(e)] = i
		}
	}
	out := make([]T, 0, len(keep))
	for i, e := range entries {
		if keep[key(e)] == i {
			out = append(out, e)
		}
	}
	return out
}
