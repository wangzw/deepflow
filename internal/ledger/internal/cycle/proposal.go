package cycle

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// CheckProposal reports whether adding what p proposes to b would close a
// cycle, judged as Check judges the addition of the same items, with
// identifiers assigned, and the same constraints. When it would, Items of the
// result are the existing items on the reported cycle and Refs the new ones,
// each in the order Check lists them; otherwise Cycle is false and both are
// nil. An existing item that b does not hold is a *ledger.NotFoundError of
// kind ledger.RecordKindItem. A malformed proposal is an error wrapping
// ledger.ErrInvalidQuery that names the offending entry: an empty or repeated
// Ref, an ItemRef with both or neither of ID and Ref, a Ref no proposed item
// has, an invalid item or constraint kind, a task with a parent or another
// item whose parent is not a task for a unit or a unit for a work item, or
// steps the ledger does not allow. The refs and kinds of the items are checked
// first, then their parents, then the constraints, each in input order, and
// the first error is returned. open is as in Check.
func CheckProposal(b *model.Book, open func(ids.ItemID) bool, p ledger.CycleProposal) (ledger.CycleResult, error) {
	r, err := resolve(b, p)
	if err != nil {
		return ledger.CycleResult{}, err
	}
	items, err := find(b, open, r.add)
	if err != nil || items == nil {
		return ledger.CycleResult{}, err
	}
	res := ledger.CycleResult{Cycle: true}
	for _, id := range items {
		if j, ok := r.byKey[id]; ok {
			res.Refs = append(res.Refs, p.Items[j].Ref)
		} else {
			res.Items = append(res.Items, id)
		}
	}
	return res, nil
}

// resolution is a valid proposal turned into an addition. keys[j] is the
// identifier given to p.Items[j]; byRef and byKey map a new item's Ref and
// identifier back to j.
type resolution struct {
	book  map[ids.ItemID]ledger.ItemRecord
	p     ledger.CycleProposal
	keys  []ids.ItemID
	byRef map[string]int
	byKey map[ids.ItemID]int
	add   Addition
}

func resolve(b *model.Book, p ledger.CycleProposal) (*resolution, error) {
	r := &resolution{
		p:     p,
		keys:  make([]ids.ItemID, len(p.Items)),
		byRef: make(map[string]int, len(p.Items)),
		byKey: make(map[ids.ItemID]int, len(p.Items)),
	}
	if b != nil {
		r.book = b.Items
	}
	prefix := keyPrefix(b)
	for j, it := range p.Items {
		entry := fmt.Sprintf("proposed item %d", j)
		if it.Ref == "" {
			return nil, invalid(entry, "ref is empty")
		}
		if i, ok := r.byRef[it.Ref]; ok {
			return nil, invalid(entry, "ref %q repeats that of proposed item %d", it.Ref, i)
		}
		if !it.Kind.Valid() {
			return nil, invalid(entry, "kind %q is not an item kind", it.Kind)
		}
		r.byRef[it.Ref] = j
		r.keys[j] = ids.ItemID(prefix + strconv.Itoa(j))
		r.byKey[r.keys[j]] = j
	}
	for j, it := range p.Items {
		rec, err := r.item(fmt.Sprintf("proposed item %d", j), j, it)
		if err != nil {
			return nil, err
		}
		r.add.Items = append(r.add.Items, rec)
	}
	for i, c := range p.Constraints {
		k, err := r.constraint(fmt.Sprintf("proposed constraint %d", i), c)
		if err != nil {
			return nil, err
		}
		r.add.Constraints = append(r.add.Constraints, k)
	}
	return r, nil
}

// keyPrefix returns a run of NUL bytes longer than any that starts an
// identifier b holds, so that no identifier given to a new item equals one.
func keyPrefix(b *model.Book) string {
	longest := 0
	note := func(id ids.ItemID) {
		longest = max(longest, len(id)-len(strings.TrimLeft(string(id), "\x00")))
	}
	if b != nil {
		for id, rec := range b.Items {
			note(id)
			note(rec.Parent)
		}
		for _, c := range b.Constraints {
			note(c.Key.Waiting)
			note(c.Key.Counterpart)
		}
	}
	return strings.Repeat("\x00", longest+1)
}

func (r *resolution) item(entry string, j int, it ledger.ProposedItem) (ledger.ItemRecord, error) {
	rec := ledger.ItemRecord{ID: r.keys[j], Kind: it.Kind}
	var want ledger.ItemKind
	switch it.Kind {
	case ledger.ItemTask:
		if it.Parent != (ledger.ItemRef{}) {
			return rec, invalid(entry, "a task has no parent")
		}
		return rec, nil
	case ledger.ItemUnit:
		want = ledger.ItemTask
	default:
		want = ledger.ItemUnit
	}
	id, kind, err := r.ref(entry, "parent", it.Parent)
	if err != nil {
		return rec, err
	}
	if kind != want {
		return rec, invalid(entry, "parent is a %q, want a %q", kind, want)
	}
	rec.Parent = id
	return rec, nil
}

func (r *resolution) constraint(entry string, c ledger.ProposedConstraint) (ledger.ConstraintKey, error) {
	k := ledger.ConstraintKey{Kind: c.Kind, Until: c.Until, Blocks: c.Blocks}
	if !c.Kind.Valid() {
		return k, invalid(entry, "kind %q is not a constraint kind", c.Kind)
	}
	var wk, onk ledger.ItemKind
	var err error
	if k.Waiting, wk, err = r.ref(entry, "waiting item", c.Waiting); err != nil {
		return k, err
	}
	if k.Counterpart, onk, err = r.ref(entry, "counterpart", c.Counterpart); err != nil {
		return k, err
	}
	if !allowed(k, wk, onk) {
		return k, invalid(entry, "a %s of a %q on a %q with until %q and blocks %q is not allowed", c.Kind, wk, onk, c.Until, c.Blocks)
	}
	return k, nil
}

// ref returns the identifier and kind of the item ref names in role.
func (r *resolution) ref(entry, role string, ref ledger.ItemRef) (ids.ItemID, ledger.ItemKind, error) {
	switch {
	case ref.ID != "" && ref.Ref != "":
		return "", "", invalid(entry, "%s names both an identifier and a ref", role)
	case ref.ID != "":
		rec, ok := r.book[ref.ID]
		if !ok {
			return "", "", &ledger.NotFoundError{Kind: ledger.RecordKindItem, ID: string(ref.ID)}
		}
		return ref.ID, rec.Kind, nil
	case ref.Ref != "":
		j, ok := r.byRef[ref.Ref]
		if !ok {
			return "", "", invalid(entry, "%s ref %q names no proposed item", role, ref.Ref)
		}
		return r.keys[j], r.p.Items[j].Kind, nil
	default:
		return "", "", invalid(entry, "%s names no item", role)
	}
}

func invalid(entry, format string, args ...any) error {
	return fmt.Errorf("cycle: %s: %s: %w", entry, fmt.Sprintf(format, args...), ledger.ErrInvalidQuery)
}
