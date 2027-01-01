package modelcheck

import (
	"testing"

	"github.com/wangzw/deepflow/internal/flow/core"
)

// TestPairMovesForAgreement checks the pairing of the moves that process an
// input with those of the same input over every open object: matching
// counts pair in order, and a count that differs either way is an error.
func TestPairMovesForAgreement(t *testing.T) {
	in := func(label string) Move { return Move{Label: label, Step: &Step{Before: &core.Snapshot{}}} }
	for _, tc := range []struct {
		name         string
		moves, whole []Move
		want         []string
	}{
		{"equal", []Move{in("a"), {Label: "time"}, in("b")}, []Move{in("a"), in("b")}, []string{"a", "", "b"}},
		{"fewer over every open object", []Move{in("a"), in("b")}, []Move{in("a")}, nil},
		{"more over every open object", []Move{in("a")}, []Move{in("a"), in("b")}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			edges := make([]edge, len(tc.moves))
			for i, mv := range tc.moves {
				edges[i] = edge{Move: mv}
			}
			err := pair(edges, tc.whole)
			if tc.want == nil {
				if err == nil {
					t.Fatalf("paired %d moves with %d over every open object without an error", len(tc.moves), len(tc.whole))
				}
				t.Log(err)
				return
			}
			if err != nil {
				t.Fatalf("pair: %v", err)
			}
			for i, e := range edges {
				got := ""
				if e.whole != nil {
					got = e.whole.Label
				}
				if got != tc.want[i] {
					t.Errorf("move %s paired with %q, want %q", e.Label, got, tc.want[i])
				}
			}
		})
	}
}
