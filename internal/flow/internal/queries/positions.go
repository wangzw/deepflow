package queries

import (
	"context"
	"encoding/json"
	"fmt"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
)

// Positions returns every project's processing position in each source, and
// the service level's position in agent's source.
func (q *Queries) Positions(ctx context.Context, tx *gorm.DB) (flow.Positions, error) {
	return delegate(ctx, q, tx, nil, func(tx *gorm.DB) (flow.Positions, error) {
		stored, err := q.store.Positions(ctx, tx, nil)
		if err != nil {
			return flow.Positions{}, readFailed("the positions", err)
		}
		out := flow.Positions{Projects: map[ids.ProjectID]map[flow.InputSource]uint64{}}
		for _, p := range stored {
			source, err := flow.ParseInputSource(p.Source)
			if err != nil {
				return flow.Positions{}, fmt.Errorf("%w: position of %q: %w", core.ErrInvalid, p.Project, err)
			}
			switch {
			case p.Project != "":
				if out.Projects[p.Project] == nil {
					out.Projects[p.Project] = map[flow.InputSource]uint64{}
				}
				out.Projects[p.Project][source] = uint64(max(p.Position, 0))
			case source == flow.SourceAgent:
				out.Assistant = uint64(max(p.Position, 0))
			}
		}
		return out, nil
	})
}

// AssistantPolicy returns the assistant policy in project's stored policy.
func (q *Queries) AssistantPolicy(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (flow.AssistantPolicy, error) {
	check := checkProject(project)
	if project == "" {
		check = fmt.Errorf("%w: project: required", flow.ErrInvalidRequest)
	}
	return delegate(ctx, q, tx, check, func(tx *gorm.DB) (flow.AssistantPolicy, error) {
		policies, err := q.store.Policies(ctx, tx, []ids.ProjectID{project})
		if err != nil {
			return flow.AssistantPolicy{}, readFailed("the policy", err)
		}
		if len(policies) == 0 {
			return flow.AssistantPolicy{}, fmt.Errorf("%w: %s", flow.ErrUnknownProject, project)
		}
		var p flow.Policy
		if err := json.Unmarshal(policies[0].Document, &p); err != nil {
			return flow.AssistantPolicy{}, fmt.Errorf("%w: the policy of %s does not decode", core.ErrInvalid, project)
		}
		return p.Assistant(), nil
	})
}
