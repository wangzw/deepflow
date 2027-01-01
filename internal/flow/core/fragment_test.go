package core_test

import (
	"slices"
	"testing"

	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const fragRow = "design-flow#单元的判定表|fragment"

// fragSeen is the holds of the results a bound write was handed.
type fragSeen []port.HoldID

func fragHolds(r []port.WriteResult) fragSeen {
	var s fragSeen
	for _, x := range r {
		s = append(s, x.Hold)
	}
	return s
}

// fragApply applies ledger and bound writes as the processing line does:
// each ledger write gets a result with the next hold number h0, h1 and so on,
// and the bound writes after it follow in the order listed, each handed every
// result so far.
func fragApply(t *testing.T, ledger []port.LedgerWrite, bound []core.BoundWrite) {
	t.Helper()
	var results []port.WriteResult
	write := func() {
		results = append(results, port.WriteResult{Hold: port.HoldID("h" + string(rune('0'+len(results))))})
	}
	next := 0
	for i := range ledger {
		write()
		for ; next < len(bound) && bound[next].After == i; next++ {
			switch b := bound[next]; {
			case b.Ledger != nil:
				if _, err := b.Ledger(slices.Clone(results)); err != nil {
					t.Fatalf("bound write %d: %v", next, err)
				}
				write()
			case b.Flow != nil:
				if _, err := b.Flow(slices.Clone(results)); err != nil {
					t.Fatalf("bound write %d: %v", next, err)
				}
			}
		}
	}
	if next != len(bound) {
		t.Fatalf("%d of %d bound writes applied", next, len(bound))
	}
}

func fragRelease(id string) port.LedgerWrite { return port.ReleaseHold{Hold: port.HoldID(id)} }

func fragBoundLedger(after int, into *fragSeen) core.BoundWrite {
	return core.BoundWrite{After: after, Ledger: func(r []port.WriteResult) (port.LedgerWrite, error) {
		*into = fragHolds(r)
		return fragRelease("bound"), nil
	}}
}

func fragBoundFlow(after int, into *fragSeen) core.BoundWrite {
	return core.BoundWrite{After: after, Flow: func(r []port.WriteResult) (core.FlowWrite, error) {
		*into = fragHolds(r)
		return core.PauseWrite{}, nil
	}}
}

// fragCase is a plan or step with two ledger writes and a bound ledger
// write after the first, so three results (h0, h1 of the bound write, h2)
// come before a fragment's own, and a fragment with two ledger writes, a
// bound flow write after the first and a bound ledger write after the second.
type fragCase struct {
	ledger                      []port.LedgerWrite
	bound                       []core.BoundWrite
	f                           core.Fragment
	earlier, fragFlow, fragLedg fragSeen
}

func newFragCase() *fragCase {
	c := &fragCase{ledger: []port.LedgerWrite{fragRelease("a"), fragRelease("b")}}
	c.bound = []core.BoundWrite{fragBoundLedger(0, &c.earlier)}
	c.f = core.Fragment{
		Ledger:  []port.LedgerWrite{fragRelease("c"), fragRelease("d")},
		Bound:   []core.BoundWrite{fragBoundFlow(0, &c.fragFlow), fragBoundLedger(1, &c.fragLedg)},
		Flow:    []core.FlowWrite{core.PauseWrite{Resumed: true}},
		Actions: []core.Action{core.StopRunAction("", "0190a0b2-0000-7000-8000-000000000d11", "0190a0b2-0000-7000-8000-000000000d12")},
	}
	return c
}

// check applies the writes and compares what each bound write was handed:
// the plan's own bound write, the results up to it; the fragment's, only the
// results of the fragment's own ledger writes (h3 and h4; the bound ledger
// write of the plan took h1).
func (c *fragCase) check(t *testing.T, ledger []port.LedgerWrite, bound []core.BoundWrite) {
	t.Helper()
	fragApply(t, ledger, bound)
	for _, tc := range []struct {
		name      string
		got, want fragSeen
	}{
		{"the plan's bound write", c.earlier, fragSeen{"h0"}},
		{"the fragment's first bound write", c.fragFlow, fragSeen{"h3"}},
		{"the fragment's second bound write", c.fragLedg, fragSeen{"h3", "h4"}},
	} {
		if !slices.Equal(tc.got, tc.want) {
			t.Errorf("%s was handed %v, want %v", tc.name, tc.got, tc.want)
		}
	}
}

// TestFragmentAppendTo checks that a fragment appended to a plan keeps the
// plan's writes first, shifts each bound write past the plan's ledger writes,
// hands it only the results of the fragment's own writes, and leaves a plan
// that passes Plan.Validate.
func TestFragmentAppendTo(t *testing.T) {
	c := newFragCase()
	p := core.Plan{Row: fragRow, Verdict: core.VerdictApply, Ledger: c.ledger, Bound: c.bound, Flow: []core.FlowWrite{core.PauseWrite{}}}
	c.f.AppendTo(&p)
	if err := p.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	if len(p.Ledger) != 4 || len(p.Bound) != 3 || len(p.Flow) != 2 || len(p.Actions) != 1 {
		t.Fatalf("plan has %d ledger, %d bound, %d flow writes and %d actions", len(p.Ledger), len(p.Bound), len(p.Flow), len(p.Actions))
	}
	if p.Ledger[0] != c.ledger[0] || p.Ledger[2] != c.f.Ledger[0] || p.Ledger[3] != c.f.Ledger[1] {
		t.Errorf("ledger writes out of order: %v", p.Ledger)
	}
	for i, after := range []int{0, 2, 3} {
		if p.Bound[i].After != after {
			t.Errorf("bound write %d After = %d, want %d", i, p.Bound[i].After, after)
		}
	}
	if c.f.Bound[0].After != 0 || c.f.Bound[1].After != 1 {
		t.Errorf("AppendTo changed the fragment's bound writes: %d, %d", c.f.Bound[0].After, c.f.Bound[1].After)
	}
	c.check(t, p.Ledger, p.Bound)

	var into fragSeen
	var empty core.Plan
	core.Fragment{Ledger: c.f.Ledger, Bound: []core.BoundWrite{fragBoundFlow(1, &into)}}.AppendTo(&empty)
	fragApply(t, empty.Ledger, empty.Bound)
	if !slices.Equal(into, fragSeen{"h0", "h1"}) {
		t.Errorf("onto an empty plan the bound write was handed %v", into)
	}
}

// TestFragmentAppendToNext is TestFragmentAppendTo for a step, whose actions
// go to Actions.
func TestFragmentAppendToNext(t *testing.T) {
	c := newFragCase()
	n := core.Next{
		Object: core.ObjectRef{Kind: core.ObjectUnit, ID: "u"}, Wait: "waiting", Row: fragRow,
		Ledger: c.ledger, Bound: c.bound,
	}
	c.f.AppendToNext(&n)
	if err := n.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	if len(n.Ledger) != 4 || len(n.Bound) != 3 || len(n.Flow) != 1 || len(n.Actions) != 1 || n.Action != nil {
		t.Fatalf("step has %d ledger, %d bound, %d flow writes, %d actions, action %v", len(n.Ledger), len(n.Bound), len(n.Flow), len(n.Actions), n.Action)
	}
	c.check(t, n.Ledger, n.Bound)

	if _, err := n.Bound[1].Flow([]port.WriteResult{{}}); err == nil {
		t.Error("a bound write handed fewer results than come before its fragment did not fail")
	}
}

// TestFragmentKeepsInvalidBound checks that a bound write with no function
// stays invalid, so Validate still refuses the plan.
func TestFragmentKeepsInvalidBound(t *testing.T) {
	f := core.Fragment{Ledger: []port.LedgerWrite{fragRelease("c")}, Bound: []core.BoundWrite{{After: 0}}}
	p := core.Plan{Row: fragRow, Verdict: core.VerdictApply}
	f.AppendTo(&p)
	if err := p.Validate(); err == nil {
		t.Error("Validate accepted a bound write with no function")
	}
}
