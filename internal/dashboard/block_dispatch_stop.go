package dashboard

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// DispatchStopFact is one dispatch stop in force for one project.
type DispatchStopFact struct {
	Project ids.ProjectID
	Reason  DispatchStopReason
	Since   time.Time
	RetryAt *time.Time
}

// DispatchStopsPort is the source of the dispatch-stop block. It returns the
// stops in force only; an empty project means every project.
type DispatchStopsPort interface {
	DispatchStops(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]DispatchStopFact, error)
}

var dispatchStopReasons = []DispatchStopReason{
	DispatchStopPlatformToken, DispatchStopLoginExpired, DispatchStopUsageLimit, DispatchStopSandboxBackend,
}

type dispatchStopReader struct {
	db    *gorm.DB
	stops DispatchStopsPort
}

// newDispatchStopReader returns the reader of the dispatch_stop block. db is
// the handle a read opens its transaction on when it gets none.
func newDispatchStopReader(db *gorm.DB, stops DispatchStopsPort) (BlockReader, error) {
	var problems []string
	if db == nil {
		problems = append(problems, "nil db")
	}
	if stops == nil {
		problems = append(problems, "nil stops")
	}
	if err := joinProblems("dashboard: dispatch stop reader", problems); err != nil {
		return nil, err
	}
	return &dispatchStopReader{db: db, stops: stops}, nil
}

func (*dispatchStopReader) Name() BlockName { return BlockDispatchStop }

// Read merges the stops by reason, oldest reason first. A reason outside the
// four known ones is an error.
func (r *dispatchStopReader) Read(ctx context.Context, tx *gorm.DB, req ReadRequest) (BlockValue, error) {
	if err := checkTenant(ctx); err != nil {
		return nil, err
	}
	var facts []DispatchStopFact
	err := readIn(ctx, r.db, tx, func(tx *gorm.DB) error {
		var err error
		facts, err = r.stops.DispatchStops(ctx, tx, req.Project)
		return err
	})
	if err != nil {
		return nil, blockError(BlockDispatchStop, err)
	}
	byReason := make(map[DispatchStopReason]*DispatchStop)
	for _, f := range facts {
		if req.Project != "" && f.Project != req.Project {
			continue
		}
		if !slices.Contains(dispatchStopReasons, f.Reason) {
			return nil, blockError(BlockDispatchStop, fmt.Errorf("unknown dispatch stop reason %q", f.Reason))
		}
		since, retry := utc(f.Since), utcPtr(f.RetryAt)
		s := byReason[f.Reason]
		if s == nil {
			s = &DispatchStop{Reason: f.Reason, Since: since, Projects: []DispatchStopProject{}}
			byReason[f.Reason] = s
		}
		if since.Before(s.Since) {
			s.Since = since
		}
		if retry != nil && (s.NextRetry == nil || retry.Before(*s.NextRetry)) {
			s.NextRetry = retry
		}
		s.Projects = append(s.Projects, DispatchStopProject{Project: f.Project, Since: since, NextRetry: retry})
	}
	out := DispatchStopBlock{Reasons: make([]DispatchStop, 0, len(byReason))}
	for _, s := range byReason {
		slices.SortFunc(s.Projects, func(a, b DispatchStopProject) int {
			return cmp.Or(a.Since.Compare(b.Since), cmp.Compare(a.Project, b.Project))
		})
		out.Reasons = append(out.Reasons, *s)
	}
	slices.SortFunc(out.Reasons, func(a, b DispatchStop) int {
		return cmp.Or(a.Since.Compare(b.Since),
			cmp.Compare(slices.Index(dispatchStopReasons, a.Reason), slices.Index(dispatchStopReasons, b.Reason)))
	})
	return out, nil
}
