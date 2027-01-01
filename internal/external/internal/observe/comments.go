package observe

import (
	"context"
	"fmt"
	"time"

	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
)

func (k kinds) observeComments(ctx context.Context) (int, error) {
	_, since, err := k.store.Progress(ctx, k.project)
	if err != nil {
		return 0, storeError{err}
	}
	stored, err := k.store.Issues(ctx, k.project)
	if err != nil {
		return 0, storeError{err}
	}
	read, err := readList(ctx, since, k.commentPage, commentUpdated)
	if err != nil {
		return 0, fmt.Errorf("list comments: %w", err)
	}
	issues := map[string]external.IssueRef{}
	for _, s := range stored {
		issues[s.Issue.Ref] = s.Issue
	}
	var candidates []forge.Comment
	var commentIDs []string
	for _, c := range latest(read.Entries, func(c forge.Comment) string { return c.ID }, commentUpdated) {
		if _, ok := issues[c.Issue.Ref]; ok {
			candidates = append(candidates, c)
			commentIDs = append(commentIDs, c.ID)
		}
	}
	known := map[string]bool{}
	if len(commentIDs) > 0 {
		got, err := k.store.StoredComments(ctx, k.project, commentIDs)
		if err != nil {
			return 0, storeError{err}
		}
		for _, id := range got {
			known[id] = true
		}
	}
	var fresh []forge.Comment
	var changes []external.Change
	for _, c := range candidates {
		if known[c.ID] {
			continue
		}
		fresh = append(fresh, c)
		comment := c.Comment
		changes = append(changes, external.Change{Project: k.project, Kind: external.ChangeIssueCommented, Issue: issues[c.Issue.Ref], Comment: &comment})
	}
	k.stamp(changes)
	if err := k.store.SaveComments(ctx, k.project, fresh, changes, read.Position); err != nil {
		return 0, storeError{err}
	}
	return len(changes), nil
}

func (k kinds) commentPage(ctx context.Context, q forge.ListQuery) (listPage[forge.Comment], error) {
	p, err := k.reader.ListComments(ctx, k.repo, q)
	return listPage[forge.Comment]{Entries: p.Comments, Full: p.Full, NotModified: p.NotModified}, err
}

func commentUpdated(c forge.Comment) time.Time { return c.Updated }
