package queries

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/internal/records"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
)

// Grants returns one page of the grants of gq.Project, or of every project,
// by project and then in the order they were given, expired and revoked ones
// included. A row stored before grants had identifiers is left out.
func (q *Queries) Grants(ctx context.Context, tx *gorm.DB, gq flow.GrantQuery) (flow.GrantPage, error) {
	check := checkList(listGrants, gq.Validate(), gq.Cursor)
	return delegate(ctx, q, tx, check, func(tx *gorm.DB) (flow.GrantPage, error) {
		stored, err := q.store.Grants(ctx, tx, store.GrantFilter{Projects: projectFilter(gq.Project)})
		if err != nil {
			return flow.GrantPage{}, readFailed("the grants", err)
		}
		stored = slices.DeleteFunc(stored, func(g store.Grant) bool { return g.ID == "" })
		slices.SortStableFunc(stored, func(a, b store.Grant) int { return strings.Compare(grantKey(a), grantKey(b)) })
		page, next, err := paged(listGrants, stored, gq.Cursor, gq.Limit, grantKey)
		if err != nil {
			return flow.GrantPage{}, err
		}
		out := flow.GrantPage{Next: next}
		for _, g := range page {
			v, err := grantView(g)
			if err != nil {
				return flow.GrantPage{}, err
			}
			out.Grants = append(out.Grants, v)
		}
		return out, nil
	})
}

func grantKey(g store.Grant) string { return fmt.Sprintf("%s/%020d", g.Project, g.No) }

func grantView(g store.Grant) (flow.GrantView, error) {
	var source flow.GrantSource
	switch g.Source {
	case records.GrantByUser:
		source = flow.GrantSourceUser
	case records.GrantByPending:
		source = flow.GrantSourcePendingAnswer
	default:
		return flow.GrantView{}, fmt.Errorf("%w: grant %s: unknown source %q", core.ErrInvalid, g.ID, g.Source)
	}
	return flow.GrantView{
		ID: flow.GrantID(g.ID), Project: g.Project, Words: g.Words,
		Terms: flow.GrantTerms{
			Scope: g.Scope, Until: g.ExpiresAt, UntilRevoked: g.ExpiresAt == nil, Credentials: slices.Clone(g.Credentials),
		},
		Source: source, Pending: g.Pending, Control: g.Control, GivenAt: g.GrantedAt, RevokedAt: g.RevokedAt,
		RevokeControl: g.RevokeControl,
	}, nil
}

// Instructions returns the instructions of project, or of every project, that
// are not deleted, by project and then in the order they were added. A row
// stored before instructions had identifiers is left out.
func (q *Queries) Instructions(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]flow.InstructionView, error) {
	return delegate(ctx, q, tx, checkProject(project), func(tx *gorm.DB) ([]flow.InstructionView, error) {
		stored, err := q.store.Directives(ctx, tx, store.DirectiveFilter{Projects: projectFilter(project)})
		if err != nil {
			return nil, readFailed("the instructions", err)
		}
		var out []flow.InstructionView
		for _, d := range stored {
			if d.ID == "" {
				continue
			}
			out = append(out, flow.InstructionView{
				ID: flow.InstructionID(d.ID), Project: d.Project, Words: d.Words, Control: d.Control, AddedAt: d.AddedAt,
			})
		}
		return out, nil
	})
}
