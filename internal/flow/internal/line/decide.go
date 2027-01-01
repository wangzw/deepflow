package line

import (
	"context"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// decideRounds is how many times core.DecidedSet can lack relations; its doc
// gives the bound.
const decideRounds = 3

// Decide returns the DecideFunc of core.DecidedSet: the objects are the
// routes' objects, each once; what the set lacks is read through ledger in
// tx, at most three times; the set's items become the scope's units and
// tasks by the ledger's answer for each, read in tx when the relations lack
// it, and an item the ledger does not know is left out. A set of the whole
// project, or one still lacking relations after the third read, gives the
// whole project. A failed read's error is returned unchanged.
func Decide(ledger port.LedgerReader) DecideFunc {
	return func(ctx context.Context, tx *gorm.DB, pre *core.Snapshot, reg core.Registration) (core.Scope, error) {
		var objects []core.ObjectRef
		for _, r := range reg.Routes {
			objects = appendNew(objects, r.Object)
		}
		registered := core.Registered{Flow: reg.Flow, Actions: reg.Actions, Changed: reg.Changed}
		var rel core.Relations
		for round := 0; ; round++ {
			d := core.DecidedSet(pre, reg.Input, objects, registered, rel)
			switch {
			case d.Whole || round == decideRounds && !d.Need.Empty():
				return core.Scope{Whole: true}, nil
			case d.Need.Empty():
				return decidedScope(ctx, tx, ledger, d, rel)
			}
			if err := readNeed(ctx, tx, ledger, pre.Project, d.Need, &rel); err != nil {
				return core.Scope{}, err
			}
		}
	}
}

func readNeed(ctx context.Context, tx *gorm.DB, ledger port.LedgerReader, project ids.ProjectID, n core.Need, rel *core.Relations) error {
	if len(n.Info) > 0 {
		got, err := ledger.Items(ctx, tx, n.Info)
		if err != nil {
			return err
		}
		rel.AddInfo(n.Info, got)
	}
	if len(n.Waiters) > 0 {
		got, err := ledger.Waiters(ctx, tx, n.Waiters)
		if err != nil {
			return err
		}
		rel.AddWaiters(n.Waiters, got)
	}
	if len(n.HoldsNaming) > 0 {
		got, err := ledger.HoldsNaming(ctx, tx, n.HoldsNaming)
		if err != nil {
			return err
		}
		rel.AddHoldsNaming(n.HoldsNaming, got)
	}
	if n.Open {
		got, err := ledger.OpenItems(ctx, tx, project)
		if err != nil {
			return err
		}
		rel.AddOpen(got)
	}
	return nil
}

func decidedScope(ctx context.Context, tx *gorm.DB, ledger port.LedgerReader, d core.Decided, rel core.Relations) (core.Scope, error) {
	kinds := map[ids.ItemID]port.ItemKind{}
	for _, info := range rel.Open {
		kinds[info.ID] = info.Kind
	}
	for id, info := range rel.Info {
		kinds[id] = info.Kind
	}
	var unknown []ids.ItemID
	for _, id := range d.Items {
		if _, ok := kinds[id]; !ok {
			unknown = append(unknown, id)
		}
	}
	if len(unknown) > 0 {
		got, err := ledger.Items(ctx, tx, unknown)
		if err != nil {
			return core.Scope{}, err
		}
		for _, info := range got {
			kinds[info.ID] = info.Kind
		}
	}
	s := core.Scope{Reports: d.Reports, Dispatcher: d.Dispatcher}
	for _, id := range d.Items {
		switch kinds[id] {
		case port.ItemKindUnit:
			s.Units = append(s.Units, id)
		case port.ItemKindTask:
			s.Tasks = append(s.Tasks, id)
		}
	}
	return s, nil
}
