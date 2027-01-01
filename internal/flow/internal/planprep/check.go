package planprep

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// Check answers, in tx, the constraint proposals the registered ProposalFunc
// makes about in, passing it the answers so far until it has no more, and
// returns in with the answers appended to its Prepared. With no ProposalFunc
// registered it returns in unchanged.
func (p *Prep) Check(ctx context.Context, tx *gorm.DB, pre *core.Snapshot, in core.Input) (core.Input, error) {
	propose, ok := p.rules.Proposals()
	if !ok {
		return in, nil
	}
	prepared := core.Prepared{}
	if in.Prepared != nil {
		prepared.Copies = in.Prepared.Copies
		prepared.Checks = slices.Clone(in.Prepared.Checks)
	}
	limit := pre.ProjectView.Policy.Sizes.DependencyDepth
	for {
		prop, more := propose(pre, in, prepared.Checks)
		if !more {
			break
		}
		if _, dup := prepared.Check(prop.Key); dup {
			return core.Input{}, fmt.Errorf("%w: constraint proposal %q is repeated", core.ErrInvalid, prop.Key)
		}
		c, err := p.answer(ctx, tx, limit, prop)
		if err != nil {
			return core.Input{}, err
		}
		prepared.Checks = append(prepared.Checks, c)
	}
	in.Prepared = &prepared
	return in, nil
}

// answer checks prop: the counterparts the ledger does not have, the cycle
// the constraints make (not asked when a counterpart is missing, since the
// proposal is refused anyway) and the chain depth of each Depths item.
func (p *Prep) answer(ctx context.Context, tx *gorm.DB, limit int, prop core.ConstraintProposal) (core.ConstraintCheck, error) {
	c := core.ConstraintCheck{Key: prop.Key}
	var err error
	if c.Missing, err = p.missing(ctx, tx, prop.Counterparts); err != nil {
		return c, err
	}
	if len(c.Missing) == 0 {
		var res port.CycleResult
		if res, err = p.ledger.CheckCycle(ctx, tx, prop.Cycle); err != nil {
			return c, failure("check for a cycle", err)
		}
		c.Cycle, c.CycleItems, c.CycleRefs = res.Cycle, res.Items, res.Refs
	}
	if len(prop.Depths) > 0 {
		if c.Depths, err = p.depths(ctx, tx, limit, prop); err != nil {
			return c, err
		}
	}
	return c, nil
}

// missing returns, sorted, the items of want the ledger has no record of,
// whether it leaves them out of its answer or fails naming one.
func (p *Prep) missing(ctx context.Context, tx *gorm.DB, want []ids.ItemID) ([]ids.ItemID, error) {
	rest := slices.Clone(want)
	slices.Sort(rest)
	rest = slices.Compact(rest)
	var missing []ids.ItemID
	for len(rest) > 0 {
		got, err := p.ledger.Items(ctx, tx, rest)
		var notFound *port.NotFoundError
		if errors.As(err, &notFound) && slices.Contains(rest, ids.ItemID(notFound.ID)) {
			gone := ids.ItemID(notFound.ID)
			missing = append(missing, gone)
			rest = slices.DeleteFunc(rest, func(id ids.ItemID) bool { return id == gone })
			continue
		}
		if err != nil {
			return nil, failure("read the counterparts", err)
		}
		have := make(map[ids.ItemID]bool, len(got))
		for _, it := range got {
			have[it.ID] = true
		}
		for _, id := range rest {
			if !have[id] {
				missing = append(missing, id)
			}
		}
		break
	}
	slices.Sort(missing)
	return missing, nil
}

func (p *Prep) depths(ctx context.Context, tx *gorm.DB, limit int, prop core.ConstraintProposal) (map[string]int, error) {
	c := &chains{
		ctx: ctx, tx: tx, ledger: p.ledger, limit: limit,
		proposed: map[port.ItemRef][]port.ItemRef{},
		stored:   map[ids.ItemID][]port.ItemRef{},
		memo:     map[port.ItemRef]int{},
		visiting: map[port.ItemRef]bool{},
	}
	for _, k := range prop.Cycle.Constraints {
		if k.Kind == port.ConstraintKindDependency {
			c.proposed[k.Waiting] = append(c.proposed[k.Waiting], k.Counterpart)
		}
	}
	out := make(map[string]int, len(prop.Depths))
	for _, root := range prop.Depths {
		h, ok := c.height(root, 0)
		if c.err != nil {
			return nil, c.err
		}
		if !ok {
			h = limit + 1
		}
		out[refKey(root)] = h
	}
	return out, nil
}

// refKey is the key of an item reference in ConstraintCheck.Depths: the
// item's identifier, or the reference of an item not yet created.
func refKey(r port.ItemRef) string {
	if r.ID != "" {
		return string(r.ID)
	}
	return r.Ref
}

// chains measures dependency chains over the ledger's unit dependencies
// joined with the proposed ones, reading a unit's dependencies once.
type chains struct {
	ctx      context.Context
	tx       *gorm.DB
	ledger   port.LedgerReader
	limit    int
	proposed map[port.ItemRef][]port.ItemRef
	stored   map[ids.ItemID][]port.ItemRef
	memo     map[port.ItemRef]int
	visiting map[port.ItemRef]bool
	err      error
}

// height returns the number of levels of the longest chain that starts at n
// when above items are already on the path to it, and false once a chain
// passes the limit (a limit of 0 or less is no limit) or a read failed.
func (c *chains) height(n port.ItemRef, above int) (int, bool) {
	if c.limit > 0 && above+1 > c.limit {
		return 0, false
	}
	if h, ok := c.memo[n]; ok {
		return h, c.limit <= 0 || above+h <= c.limit
	}
	if c.visiting[n] {
		return 0, true
	}
	c.visiting[n] = true
	defer delete(c.visiting, n)
	best := 0
	for _, next := range c.next(n) {
		h, ok := c.height(next, above+1)
		if !ok {
			return 0, false
		}
		best = max(best, h)
	}
	c.memo[n] = best + 1
	return best + 1, true
}

func (c *chains) next(n port.ItemRef) []port.ItemRef {
	out := slices.Clone(c.proposed[n])
	if n.ID == "" || c.err != nil {
		return out
	}
	deps, ok := c.stored[n.ID]
	if !ok {
		units, err := c.ledger.Units(c.ctx, c.tx, []ids.ItemID{n.ID})
		var notFound *port.NotFoundError
		switch {
		case errors.As(err, &notFound):
		case err != nil:
			c.err = failure("read unit dependencies", err)
			return out
		}
		for _, u := range units {
			for _, d := range u.Dependencies {
				if d.Dependency.Kind == port.ConstraintKindDependency && d.CounterpartKind == port.ItemKindUnit {
					deps = append(deps, port.ItemRef{ID: d.Dependency.Counterpart})
				}
			}
		}
		c.stored[n.ID] = deps
	}
	return append(out, deps...)
}
