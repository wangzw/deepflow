package credentials_test

import (
	"slices"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/decide/credentials"
)

func at(d time.Duration) *time.Time { t := now.Add(d); return &t }

// TestHandoutNamedAndBuild checks which names a run is handed: a named
// credential when a grant in force carries it, the build credentials always,
// and withheld the rest.
func TestHandoutNamedAndBuild(t *testing.T) {
	cases := []struct {
		name           string
		named          []string
		grants         []credentials.Grant
		build          []string
		hand, withheld []string
	}{
		{"carried by a grant", []string{"A"}, []credentials.Grant{{Credentials: []string{"A"}}}, nil, []string{"A"}, nil},
		{"no grant", []string{"A"}, nil, nil, nil, []string{"A"}},
		{"revoked", []string{"A"}, []credentials.Grant{{Credentials: []string{"A"}, RevokedAt: at(-time.Second)}}, nil, nil, []string{"A"}},
		{"lapsed", []string{"A"}, []credentials.Grant{{Credentials: []string{"A"}, Until: at(-time.Second)}}, nil, nil, []string{"A"}},
		{"lapses now", []string{"A"}, []credentials.Grant{{Credentials: []string{"A"}, Until: at(0)}}, nil, nil, []string{"A"}},
		{"lapses later", []string{"A"}, []credentials.Grant{{Credentials: []string{"A"}, Until: at(time.Hour)}}, nil, []string{"A"}, nil},
		{"one of two grants", []string{"A", "B"}, []credentials.Grant{
			{Credentials: []string{"A"}, RevokedAt: at(-time.Hour)}, {Credentials: []string{"A", "B"}},
		}, nil, []string{"A", "B"}, nil},
		{"build always", nil, nil, []string{"NPM"}, []string{"NPM"}, nil},
		{"named and build", []string{"A", "NPM"}, nil, []string{"NPM"}, []string{"NPM"}, []string{"A"}},
		{"a grant does not hand what the plan does not name", []string{"A"}, []credentials.Grant{{Credentials: []string{"A", "Z"}}}, nil, []string{"A"}, nil},
		{"repeated names once", []string{"A", "A", "B", "B"}, []credentials.Grant{{Credentials: []string{"A"}}}, []string{"NPM", "NPM"}, []string{"A", "NPM"}, []string{"B"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			hand, withheld := credentials.Handout(c.named, c.grants, c.build, now)
			if !slices.Equal(hand, c.hand) || !slices.Equal(withheld, c.withheld) {
				t.Errorf("Handout = %v, %v; want %v, %v", hand, withheld, c.hand, c.withheld)
			}
		})
	}
}

// TestHandoutProperty checks property 26 on every combination of three named
// names, grants that carry, revoke or lapse them, and build names: every
// name handed is declared as a build credential, or named by the plan and
// carried by a grant in force; every named name is handed or withheld; none
// is both.
func TestHandoutProperty(t *testing.T) {
	names := []string{"A", "B", "C"}
	for named := 0; named < 8; named++ {
		for state := 0; state < 27; state++ { // each name: not carried, carried, carried by a revoked grant
			for buildMask := 0; buildMask < 8; buildMask++ {
				var in, build []string
				var grants []credentials.Grant
				carried := map[string]bool{}
				for i, n := range names {
					if named>>i&1 == 1 {
						in = append(in, n)
					}
					if buildMask>>i&1 == 1 {
						build = append(build, n)
					}
					switch s := state; (s / pow3(i)) % 3 {
					case 1:
						grants = append(grants, credentials.Grant{Credentials: []string{n}})
						carried[n] = true
					case 2:
						grants = append(grants, credentials.Grant{Credentials: []string{n}, RevokedAt: at(-time.Minute)})
					}
				}
				hand, withheld := credentials.Handout(in, grants, build, now)
				for _, h := range hand {
					if !slices.Contains(build, h) && (!slices.Contains(in, h) || !carried[h]) {
						t.Fatalf("named %v grants %d build %v: handed %s", in, state, build, h)
					}
				}
				for _, n := range in {
					if slices.Contains(hand, n) == slices.Contains(withheld, n) {
						t.Fatalf("named %v grants %d build %v: %s handed %v withheld %v", in, state, build, n, hand, withheld)
					}
				}
				for _, b := range build {
					if !slices.Contains(hand, b) {
						t.Fatalf("build %s not handed", b)
					}
				}
			}
		}
	}
}

func pow3(i int) int {
	n := 1
	for ; i > 0; i-- {
		n *= 3
	}
	return n
}

// TestWithholdOncePerVersion checks that a name is put into the mailbox once
// for one plan version, and again for another.
func TestWithholdOncePerVersion(t *testing.T) {
	rec := core.EngineRecord{HandedPlanVersion: 2}
	rec1, now1 := credentials.Withhold(rec, 3, []string{"A", "B"})
	if !slices.Equal(now1, []string{"A", "B"}) || rec1.Withheld.Version != 3 || !slices.Equal(rec1.Withheld.Names, []string{"A", "B"}) {
		t.Fatalf("first: %+v, %v", rec1.Withheld, now1)
	}
	if rec1.HandedPlanVersion != 2 {
		t.Errorf("the rest of the record changed: %+v", rec1)
	}
	rec2, now2 := credentials.Withhold(rec1, 3, []string{"A", "B"})
	if len(now2) != 0 || !slices.Equal(rec2.Withheld.Names, []string{"A", "B"}) || rec2.Withheld.Version != 3 {
		t.Errorf("same version again: %+v, %v", rec2.Withheld, now2)
	}
	rec3, now3 := credentials.Withhold(rec2, 3, []string{"B", "C"})
	if !slices.Equal(now3, []string{"C"}) || !slices.Equal(rec3.Withheld.Names, []string{"A", "B", "C"}) {
		t.Errorf("one more name: %+v, %v", rec3.Withheld, now3)
	}
	rec4, now4 := credentials.Withhold(rec3, 4, []string{"A"})
	if !slices.Equal(now4, []string{"A"}) || rec4.Withheld.Version != 4 || !slices.Equal(rec4.Withheld.Names, []string{"A"}) {
		t.Errorf("next version: %+v, %v", rec4.Withheld, now4)
	}
	if !slices.Equal(rec1.Withheld.Names, []string{"A", "B"}) || !slices.Equal(rec3.Withheld.Names, []string{"A", "B", "C"}) {
		t.Error("an earlier record was changed")
	}
	rec5, now5 := credentials.Withhold(rec4, 4, nil)
	if len(now5) != 0 || rec5.Withheld.Version != 4 {
		t.Errorf("nothing withheld: %+v, %v", rec5.Withheld, now5)
	}
	if _, n := credentials.Withhold(rec, 0, []string{"A"}); len(n) != 0 {
		t.Errorf("a record without a plan version took names: %v", n)
	}
}
