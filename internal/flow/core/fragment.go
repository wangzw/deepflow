package core

import "github.com/wangzw/deepflow/internal/flow/port"

// Fragment is a group of writes and actions that a rule builds apart from the
// plan or step it goes into. Each bound write's After counts in Ledger.
type Fragment struct {
	Ledger  []port.LedgerWrite
	Bound   []BoundWrite
	Flow    []FlowWrite
	Actions []Action
}

// AppendTo appends f to p after p's own writes. Each bound write's After is
// shifted past the ledger writes p already has, and its function is handed
// only the results of f's own writes on, not those of p's.
func (f Fragment) AppendTo(p *Plan) {
	p.Bound = append(p.Bound, f.shifted(p.Ledger, p.Bound)...)
	p.Ledger = append(p.Ledger, f.Ledger...)
	p.Flow = append(p.Flow, f.Flow...)
	p.Actions = append(p.Actions, f.Actions...)
}

// AppendToNext appends f to n as AppendTo does to a plan; the actions go to
// n.Actions, which Next.Validate accepts only when they do not advance.
func (f Fragment) AppendToNext(n *Next) {
	n.Bound = append(n.Bound, f.shifted(n.Ledger, n.Bound)...)
	n.Ledger = append(n.Ledger, f.Ledger...)
	n.Flow = append(n.Flow, f.Flow...)
	n.Actions = append(n.Actions, f.Actions...)
}

// shifted returns f's bound writes for a plan or step that has the ledger
// writes and bound writes given. The results before f's own are those of the
// ledger writes and of the bound ledger writes, all applied before f's.
func (f Fragment) shifted(ledger []port.LedgerWrite, bound []BoundWrite) []BoundWrite {
	skip := len(ledger)
	for _, b := range bound {
		if b.Ledger != nil {
			skip++
		}
	}
	out := make([]BoundWrite, len(f.Bound))
	for i, b := range f.Bound {
		b.After += len(ledger)
		if fn := b.Ledger; fn != nil {
			b.Ledger = func(r []port.WriteResult) (port.LedgerWrite, error) {
				own, err := ownResults(r, skip)
				if err != nil {
					return nil, err
				}
				return fn(own)
			}
		}
		if fn := b.Flow; fn != nil {
			b.Flow = func(r []port.WriteResult) (FlowWrite, error) {
				own, err := ownResults(r, skip)
				if err != nil {
					return nil, err
				}
				return fn(own)
			}
		}
		out[i] = b
	}
	return out
}

func ownResults(r []port.WriteResult, skip int) ([]port.WriteResult, error) {
	if len(r) < skip {
		return nil, invalid("bound write handed %d results, %d come before its fragment", len(r), skip)
	}
	return r[skip:], nil
}
