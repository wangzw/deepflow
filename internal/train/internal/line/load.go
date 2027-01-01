package line

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/core"
	"github.com/wangzw/deepflow/internal/train/internal/mapping"
	"github.com/wangzw/deepflow/internal/train/internal/store"
)

// Loader builds the core's states of a project's target branches from the
// store, as the project's processings load them. It never writes and is safe
// for concurrent use.
type Loader struct {
	store store.ReadRepository
}

// NewLoader returns a loader reading through r, or an error when r is nil.
func NewLoader(r store.ReadRepository) (*Loader, error) {
	if r == nil {
		return nil, errors.New("train line: NewLoader: the repository is nil")
	}
	return &Loader{store: r}, nil
}

// Branches returns the state of every target branch of project that has a
// row, in name order, with every field of the core, as the project's next
// processing loads it. It reads in tx, the caller's read-only or write
// transaction; with a nil tx all its reads run in one read-only transaction
// the store opens, so they see one snapshot. An error names the project.
func (l *Loader) Branches(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]core.State, error) {
	s, err := l.snapshot(ctx, tx, project, nil)
	if err != nil {
		return nil, err
	}
	return mapping.States(s)
}

// snapshot reads what a processing of project needs, in tx or, when tx is
// nil, in one read-only transaction: the project's row, every target row, the
// unfinished boarding entries, the latest entry of each unit of units and of
// each unit those entries depend on, the entries a rollback walk found gone,
// every segment and report of the entries read, and the results of the
// project's basic check command on the bases of their builds.
func (l *Loader) snapshot(ctx context.Context, tx *gorm.DB, project ids.ProjectID, units []ids.ItemID) (mapping.Snapshot, error) {
	var s mapping.Snapshot
	var err error
	if tx != nil {
		s, err = l.read(ctx, tx, project, units)
	} else {
		err = l.store.ReadOnly(ctx, func(tx *gorm.DB) error {
			var readErr error
			s, readErr = l.read(ctx, tx, project, units)
			return readErr
		})
	}
	if err != nil {
		return mapping.Snapshot{}, fmt.Errorf("train line: load project %s: %w", project, err)
	}
	return s, nil
}

func (l *Loader) read(ctx context.Context, tx *gorm.DB, project ids.ProjectID, units []ids.ItemID) (mapping.Snapshot, error) {
	projects := []ids.ProjectID{project}
	var s mapping.Snapshot
	var err error
	if s.Project, err = l.store.Project(ctx, tx, project); err != nil {
		return s, err
	}
	if s.Targets, err = l.store.Targets(ctx, tx, store.TargetFilter{Projects: projects}); err != nil {
		return s, err
	}
	if s.Entries, err = l.store.Entries(ctx, tx, store.EntryFilter{Projects: projects, Unfinished: true}); err != nil {
		return s, err
	}
	wanted := map[ids.ItemID]bool{}
	for _, u := range units {
		wanted[u] = true
	}
	for _, e := range s.Entries {
		for _, d := range e.Dependencies {
			wanted[d.Unit] = true
		}
	}
	if len(wanted) > 0 {
		f := store.EntryFilter{Projects: projects, Units: slices.Sorted(maps.Keys(wanted)), NewestFirst: true}
		all, readErr := l.store.Entries(ctx, tx, f)
		if readErr != nil {
			return s, readErr
		}
		s.Entries = withLatest(s.Entries, all)
	}
	if gone := goneEntries(s); len(gone) > 0 {
		found, readErr := l.store.Entries(ctx, tx, store.EntryFilter{Projects: projects, Seqs: gone})
		if readErr != nil {
			return s, readErr
		}
		s.Entries = append(s.Entries, found...)
	}
	if len(s.Entries) == 0 {
		return s, nil
	}
	seqs := make([]int64, len(s.Entries))
	var bases []train.Commit
	for i, e := range s.Entries {
		seqs[i] = e.Seq
		if b := e.Build; b != nil && b.Base != "" && !slices.Contains(bases, b.Base) {
			bases = append(bases, b.Base)
		}
	}
	if s.Segments, err = l.store.Segments(ctx, tx, store.SegmentFilter{Projects: projects, Entries: seqs}); err != nil {
		return s, err
	}
	if s.Reports, err = l.store.Reports(ctx, tx, store.ReportFilter{Projects: projects, Entries: seqs}); err != nil {
		return s, err
	}
	s.BaseChecks, err = l.store.BaseChecks(ctx, tx, project, store.DigestCommand(s.Project.Params.BasicCheckCommand), bases)
	return s, err
}

// goneEntries returns the sequence numbers of the entries the rollback walks
// of s's targets found gone that s lacks: the end of a walk marks them
// reported, which only entries in the state can be.
func goneEntries(s mapping.Snapshot) []int64 {
	var gone []int64
	for _, t := range s.Targets {
		if t.RollbackWalk == nil {
			continue
		}
		for _, g := range t.RollbackWalk.Gone {
			if !slices.ContainsFunc(s.Entries, func(e store.EntryRecord) bool { return e.Seq == g.Entry }) && !slices.Contains(gone, g.Entry) {
				gone = append(gone, g.Entry)
			}
		}
	}
	return gone
}

// withLatest adds to entries the first entry of each unit in newestFirst that
// entries lacks.
func withLatest(entries, newestFirst []store.EntryRecord) []store.EntryRecord {
	have := make(map[int64]bool, len(entries))
	for _, e := range entries {
		have[e.Seq] = true
	}
	seen := map[ids.ItemID]bool{}
	for _, e := range newestFirst {
		if seen[e.Unit] {
			continue
		}
		seen[e.Unit] = true
		if !have[e.Seq] {
			entries = append(entries, e)
		}
	}
	return entries
}
