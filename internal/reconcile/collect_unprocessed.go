package reconcile

import (
	"context"
	"fmt"
	"sort"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// collectUnprocessed returns, per project, the objects whose changes lie after
// the engine's processing position of the source that reports them. Each
// source gets its own position map, unchanged. An object reported by several
// sources appears once. Objects of a project are ordered by kind, then id;
// projects without objects are absent. The map is never nil.
func collectUnprocessed(
	ctx context.Context, tx *gorm.DB, positions ProcessingPositions,
	ledger LedgerSource, agent AgentSource, train TrainSource,
) (map[ids.ProjectID][]Object, error) {
	sources := []struct {
		name string
		list func() ([]Object, error)
	}{
		{"ledger unprocessed", func() ([]Object, error) { return ledger.Unprocessed(ctx, tx, positions.Ledger) }},
		{"agent unprocessed", func() ([]Object, error) { return agent.Unprocessed(ctx, tx, positions.Agent) }},
		{"train unprocessed", func() ([]Object, error) { return train.Unprocessed(ctx, tx, positions.Train) }},
	}

	seen := make(map[Object]struct{})
	byProject := make(map[ids.ProjectID][]Object)
	for _, s := range sources {
		objects, err := s.list()
		if err != nil {
			return nil, fmt.Errorf("reconcile: %s: %w", s.name, err)
		}
		for _, o := range objects {
			if _, dup := seen[o]; dup {
				continue
			}
			seen[o] = struct{}{}
			byProject[o.Project] = append(byProject[o.Project], o)
		}
	}
	for _, objects := range byProject {
		sort.Slice(objects, func(i, j int) bool {
			if objects[i].Kind != objects[j].Kind {
				return objects[i].Kind < objects[j].Kind
			}
			return objects[i].ID < objects[j].ID
		})
	}
	return byProject, nil
}
