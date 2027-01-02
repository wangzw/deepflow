package modelcheck

import (
	"bytes"
	"fmt"
	"slices"
	"strings"

	"github.com/wangzw/deepflow/internal/flow/core"
)

// agree compares got, which processed an input deciding again what the
// decided set gives, with want, which processed the same input from the
// same world deciding again the whole project, every open object and the
// ended tasks still to answer (wholeObjects; design-flow "处理一条输入"):
// the two worlds must have equal keys. Both apply next steps worked out on
// one snapshot in the same order, and a step that waits applies nothing, so
// equal lists of the objects whose step does more than wait give equal
// worlds; otherwise the keys decide. A difference names the objects whose
// step does more than wait in one of the two only.
//
// The decided set reads the relations core.RelationsOf derives, which give
// Info for open work items only, so an ended work item among the changed
// items adds nothing here, while the engine's ledger port gives its unit.
// The engine decides again at least what the model does, and an agreement
// here holds for the engine too. Ended items in the decided set have no next
// step and change nothing, except the ended tasks still to answer, which the
// whole project covers too.
func agree(got, want Move) error {
	g, w := acting(got.Step), acting(want.Step)
	if slices.Equal(g, w) || bytes.Equal(got.To.AppendKey(nil), want.To.AppendKey(nil)) {
		return nil
	}
	in := got.Step.Input
	return fmt.Errorf("agreement: after input %s %s the decided set and every open object give different worlds; "+
		"next steps only over every open object: %s; only over the decided set: %s", in.Kind, in.Identity, only(w, g), only(g, w))
}

// acting returns the objects of the step's next steps that do more than
// wait, in order.
func acting(st *Step) []core.ObjectRef {
	var objs []core.ObjectRef
	for _, n := range st.Next {
		if !waits(n) {
			objs = append(objs, n.Object)
		}
	}
	return objs
}

// only lists the objects of a that b lacks.
func only(a, b []core.ObjectRef) string {
	var out []string
	for _, o := range a {
		if !slices.Contains(b, o) {
			out = append(out, string(o.Kind)+" "+o.ID)
		}
	}
	if len(out) == 0 {
		return "none"
	}
	return strings.Join(out, ", ")
}
