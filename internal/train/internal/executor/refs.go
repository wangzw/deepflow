package executor

import (
	"context"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/internal/store"
	"github.com/wangzw/deepflow/internal/train/steps"
)

// refArgs returns the arguments of r's ref step on mainClone; a sweep keeps the refs keptRefs reads.
func (e *Executor) refArgs(ctx context.Context, r store.ActionRecord, mainClone string) (stepArgs, error) {
	switch r.Kind {
	case train.ActionHoldRef:
		var p holdPayload
		err := decodePayload(r, &p)
		return steps.HoldRequest{Repo: mainClone, Entry: decimal(p.Entry), Commit: string(p.Commit)}, err
	case train.ActionDropRefs:
		var p refsPayload
		err := decodePayload(r, &p)
		q := steps.DropRequest{Repo: mainClone}
		if p.Build != 0 {
			q.Builds = []string{decimal(p.Build)}
		}
		if p.Entry != 0 {
			q.Entries = []string{decimal(p.Entry)}
		}
		return q, err
	}
	builds, entries, err := e.keptRefs(ctx, r.Project)
	return steps.SweepRequest{Repo: mainClone, KeepBuilds: builds, KeepEntries: entries}, err
}

// keptRefs returns the builds and entries whose refs a sweep of project keeps, read in one read-only transaction:
// the builds of the segments on the train and of the builds in progress, on every target branch, and the unfinished
// entries with a fixed segment.
func (e *Executor) keptRefs(ctx context.Context, project ids.ProjectID) (builds, entries []string, err error) {
	err = e.repo.ReadOnly(ctx, func(tx *gorm.DB) error {
		builds, entries = nil, nil
		segments, readErr := e.repo.Segments(ctx, tx, store.SegmentFilter{Projects: []ids.ProjectID{project}, OnTrain: true})
		if readErr != nil {
			return readErr
		}
		open, readErr := e.repo.Entries(ctx, tx, store.EntryFilter{Projects: []ids.ProjectID{project}, Unfinished: true})
		for _, g := range segments {
			builds = append(builds, decimal(g.Number))
		}
		for _, n := range open {
			if n.Build != nil {
				builds = append(builds, decimal(n.Build.Segment))
			}
			if n.Fix != nil {
				entries = append(entries, decimal(n.Seq))
			}
		}
		return readErr
	})
	return builds, entries, err
}
