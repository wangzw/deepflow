package assembly

import (
	"context"
	"fmt"
	"math"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/reconcile"
)

// ledgerPageSize is the number of items, pending items or changes read per
// page.
const ledgerPageSize = 500

var _ reconcile.LedgerSource = (*ledgerSource)(nil)

// ledgerSource is reconcile's LedgerSource over the ledger's reads.
type ledgerSource struct {
	projects *projectLister
	ledger   ledger.Reader
	pageSize int
}

func newLedgerSource(l *projectLister, r ledger.Reader) *ledgerSource {
	return &ledgerSource{projects: l, ledger: r, pageSize: ledgerPageSize}
}

var (
	itemKinds = map[ledger.ItemKind]reconcile.ItemKind{
		ledger.ItemTask: reconcile.ItemTask, ledger.ItemUnit: reconcile.ItemUnit, ledger.ItemWorkItem: reconcile.ItemWorkItem,
	}
	constraintKinds = map[ledger.ConstraintKind]reconcile.DependencyKind{
		ledger.ConstraintDependency: reconcile.DependencyKindDependency, ledger.ConstraintWait: reconcile.DependencyKindWait,
	}
	constraintValues = map[ledger.ConstraintValue]reconcile.DependencyValue{
		ledger.Met: reconcile.Met, ledger.NotMet: reconcile.NotMet, ledger.NeverMet: reconcile.NeverMet,
	}
)

func ledgerRefused(format string, args ...any) error {
	return fmt.Errorf("reconcile ledger adapter: "+format, args...)
}

// Facts reads in tx the open items, the live dependencies and waits of open
// items, the holds of open items, released ones included, and every pending
// item. A failing query's error is returned unchanged; a record that cannot
// be converted, or a page that does not advance, fails the read with an
// error naming it.
func (s *ledgerSource) Facts(ctx context.Context, tx *gorm.DB) (reconcile.LedgerFacts, error) {
	notEnded := false
	items, err := readPages("the open items", func(cursor string) ([]ledger.Item, string, error) {
		p, err := s.ledger.ListItems(ctx, tx, ledger.ItemFilter{Ended: &notEnded, Cursor: cursor, Limit: s.pageSize})
		return p.Items, p.Next, err
	})
	if err != nil {
		return reconcile.LedgerFacts{}, err
	}
	open := make(map[ids.ItemID]ids.ProjectID, len(items))
	openIDs := make([]ids.ItemID, 0, len(items))
	for _, it := range items {
		open[it.ID] = it.Project
		openIDs = append(openIDs, it.ID)
	}
	var f reconcile.LedgerFacts
	f.Open, err = convertAll(items, openItem)
	if err == nil {
		f.Dependencies, err = s.dependencies(ctx, tx, open)
	}
	if err == nil && len(openIDs) > 0 {
		f.Holds, err = s.holds(ctx, tx, openIDs, open)
	}
	if err == nil {
		f.Pending, err = s.pendings(ctx, tx)
	}
	if err != nil {
		return reconcile.LedgerFacts{}, err
	}
	return f, nil
}

func (s *ledgerSource) dependencies(ctx context.Context, tx *gorm.DB, open map[ids.ItemID]ids.ProjectID) ([]reconcile.DependencyFact, error) {
	constraints, err := s.ledger.Constraints(ctx, tx, ledger.ConstraintFilter{OpenWaiting: true})
	if err != nil {
		return nil, err
	}
	return convertAll(constraints, func(c ledger.Constraint) (reconcile.DependencyFact, error) { return dependency(c, open) })
}

func (s *ledgerSource) holds(ctx context.Context, tx *gorm.DB, items []ids.ItemID, open map[ids.ItemID]ids.ProjectID) ([]reconcile.HoldFact, error) {
	holds, err := s.ledger.Holds(ctx, tx, ledger.HoldFilter{Items: items, IncludeReleased: true})
	if err != nil {
		return nil, err
	}
	return convertAll(holds, func(h ledger.HoldRecord) (reconcile.HoldFact, error) { return hold(h, open) })
}

func (s *ledgerSource) pendings(ctx context.Context, tx *gorm.DB) ([]reconcile.PendingFact, error) {
	pendings, err := readPages("the pending items", func(cursor string) ([]ledger.PendingRecord, string, error) {
		p, err := s.ledger.Pendings(ctx, tx, ledger.PendingFilter{Cursor: cursor, Limit: s.pageSize})
		return p.Pendings, p.Next, err
	})
	if err != nil {
		return nil, err
	}
	return convertAll(pendings, pending)
}

// readPages reads from the first page until one has no next cursor.
func readPages[T any](what string, read func(cursor string) ([]T, string, error)) ([]T, error) {
	var out []T
	cursor := ""
	for {
		page, next, err := read(cursor)
		if err != nil {
			return nil, err
		}
		out = append(out, page...)
		if next == "" {
			return out, nil
		}
		if next == cursor {
			return nil, ledgerRefused("a page of %s did not advance the cursor", what)
		}
		cursor = next
	}
}

func openItem(it ledger.Item) (reconcile.OpenItemFact, error) {
	kind, ok := itemKinds[it.Kind]
	switch {
	case !ok:
		return reconcile.OpenItemFact{}, ledgerRefused("item %s: unknown kind %q", it.ID, it.Kind)
	case it.StatusSince.IsZero():
		return reconcile.OpenItemFact{}, ledgerRefused("item %s: no time its status began", it.ID)
	}
	return reconcile.OpenItemFact{Object: itemObject(it.Project, it.ID), State: string(it.Status), Since: it.StatusSince, Type: kind}, nil
}

// dependency converts c, whose waiting item must be among open.
func dependency(c ledger.Constraint, open map[ids.ItemID]ids.ProjectID) (reconcile.DependencyFact, error) {
	k := c.Key
	ref := reconcile.DependencyRef{
		Kind: constraintKinds[k.Kind], Project: open[k.Waiting], Waiting: k.Waiting, Counterpart: k.Counterpart,
		Until: string(k.Until), Blocks: string(k.Blocks),
	}
	value, known := constraintValues[c.Value]
	_, waitingOpen := open[k.Waiting]
	what := fmt.Sprintf("%s of %s on %s", k.Kind, k.Waiting, k.Counterpart)
	switch {
	case !ref.Kind.Valid():
		return reconcile.DependencyFact{}, ledgerRefused("%s: unknown kind", what)
	case !known:
		return reconcile.DependencyFact{}, ledgerRefused("%s: unknown value %q", what, c.Value)
	case !waitingOpen:
		return reconcile.DependencyFact{}, ledgerRefused("%s: the waiting item is not open", what)
	case c.RegisteredAt.IsZero():
		return reconcile.DependencyFact{}, ledgerRefused("%s: no time it was registered", what)
	}
	return reconcile.DependencyFact{
		Project: ref.Project, From: k.Waiting, To: k.Counterpart, Ref: ref.String(), Value: value, Since: c.RegisteredAt,
	}, nil
}

// hold converts h, whose item must be among open.
func hold(h ledger.HoldRecord, open map[ids.ItemID]ids.ProjectID) (reconcile.HoldFact, error) {
	project, ok := open[h.Item]
	switch {
	case !ok:
		return reconcile.HoldFact{}, ledgerRefused("hold %s: item %s is not open", h.ID, h.Item)
	case h.PlacedAt.IsZero():
		return reconcile.HoldFact{}, ledgerRefused("hold %s: no time it was placed", h.ID)
	case h.Released != nil && h.Released.At.IsZero():
		return reconcile.HoldFact{}, ledgerRefused("hold %s: released without a time", h.ID)
	}
	f := reconcile.HoldFact{Project: project, Item: h.Item, At: h.PlacedAt}
	if h.Counterpart != "" {
		counterpart := h.Counterpart
		f.Counterpart = &counterpart
	}
	if h.Released != nil {
		released := h.Released.At
		f.ReleasedAt = &released
	}
	return f, nil
}

func pending(p ledger.PendingRecord) (reconcile.PendingFact, error) {
	if p.RaisedAt.IsZero() {
		return reconcile.PendingFact{}, ledgerRefused("pending item %s: no time it was raised", p.ID)
	}
	f := reconcile.PendingFact{
		Project: p.Subject.Project, ID: p.ID, Unanswered: p.Answer == nil && p.Withdrawn == nil,
		Since: p.RaisedAt, Credential: p.Subject.Credential,
	}
	if p.Subject.Item != "" {
		f.Items = []ids.ItemID{p.Subject.Item}
	}
	return f, nil
}

// Unprocessed reads in tx, for each confirmed project, the ledger's changes
// after the project's position and returns the items they are recorded
// under, each once, in the order first read. A failing query's error is
// returned unchanged; a position above the ledger's change numbers, or a page
// that does not advance, fails the read naming the project.
func (s *ledgerSource) Unprocessed(ctx context.Context, tx *gorm.DB, positions reconcile.Positions) ([]reconcile.Object, error) {
	projects, err := s.projects.list(ctx, tx)
	if err != nil {
		return nil, err
	}
	var out []reconcile.Object
	seen := map[reconcile.Object]bool{}
	for _, p := range projects {
		after := positions[p]
		if after > math.MaxInt64 {
			return nil, ledgerRefused("position %d of project %s is above the ledger's change numbers", after, p)
		}
		q := ledger.ChangeQuery{Project: p, After: int64(after), Limit: s.pageSize}
		for {
			page, err := s.ledger.Changes(ctx, tx, q)
			if err != nil {
				return nil, err
			}
			for _, c := range page.Changes {
				if o := itemObject(c.Project, c.Item); c.Item != "" && !seen[o] {
					seen[o] = true
					out = append(out, o)
				}
			}
			if !page.More {
				break
			}
			if page.Next <= q.After {
				return nil, ledgerRefused("a page of the changes of project %s did not advance", p)
			}
			q.After = page.Next
		}
	}
	return out, nil
}
