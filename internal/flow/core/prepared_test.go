package core_test

import (
	"testing"

	"github.com/wangzw/deepflow/internal/flow/core"
)

const (
	prepDigest   = "0000000000000000000000000000000000000000000000000000000000000001"
	prepCopyPath = ".workflow/versions/" + prepDigest + "/plan.md"
)

// TestPreparedValidate checks that a preparation whose copies or checks
// contradict themselves is refused and that nil is valid.
func TestPreparedValidate(t *testing.T) {
	found := core.PlanCopy{Path: ".workflow/plan.md", Found: true, Digest: prepDigest, CopyPath: prepCopyPath}
	cases := []struct {
		name string
		p    *core.Prepared
		ok   bool
	}{
		{"nil", nil, true},
		{"empty", &core.Prepared{}, true},
		{"found and unfound copies", &core.Prepared{Copies: []core.PlanCopy{found, {Path: ".workflow/gone.md"}}}, true},
		{"found without digest", &core.Prepared{Copies: []core.PlanCopy{{Path: "a", Found: true, CopyPath: prepCopyPath}}}, false},
		{"found without copy path", &core.Prepared{Copies: []core.PlanCopy{{Path: "a", Found: true, Digest: prepDigest}}}, false},
		{"unfound with digest", &core.Prepared{Copies: []core.PlanCopy{{Path: "a", Digest: prepDigest}}}, false},
		{"unfound with copy path", &core.Prepared{Copies: []core.PlanCopy{{Path: "a", CopyPath: prepCopyPath}}}, false},
		{"copy without path", &core.Prepared{Copies: []core.PlanCopy{{Found: true, Digest: prepDigest, CopyPath: prepCopyPath}}}, false},
		{"repeated copy path", &core.Prepared{Copies: []core.PlanCopy{found, found}}, false},
		{"checks with distinct keys", &core.Prepared{Checks: []core.ConstraintCheck{{Key: core.CheckResult}, {Key: core.CheckBatch(3)}}}, true},
		{"repeated check key", &core.Prepared{Checks: []core.ConstraintCheck{{Key: core.CheckResult}, {Key: core.CheckResult}}}, false},
		{"check without key", &core.Prepared{Checks: []core.ConstraintCheck{{}}}, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			err := c.p.Validate()
			if c.ok {
				if err != nil {
					t.Errorf("Validate = %v, want nil", err)
				}
				return
			}
			wantErr(t, err, core.ErrInvalid, c.name)
		})
	}
}

// TestPreparedLookups checks that Copy and Check find an entry by path and
// key, and answer false for another one and on a nil preparation.
func TestPreparedLookups(t *testing.T) {
	copy1 := core.PlanCopy{Path: "a", Found: true, Digest: prepDigest, CopyPath: prepCopyPath}
	p := &core.Prepared{
		Copies: []core.PlanCopy{copy1, {Path: "b"}},
		Checks: []core.ConstraintCheck{{Key: core.CheckControl, Cycle: true}},
	}
	if got, ok := p.Copy("a"); !ok || got.Digest != prepDigest {
		t.Errorf("Copy(a) = %+v, %v", got, ok)
	}
	if got, ok := p.Copy("b"); !ok || got.Found {
		t.Errorf("Copy(b) = %+v, %v; want the unfound copy", got, ok)
	}
	if _, ok := p.Copy("c"); ok {
		t.Error("Copy(c) found a copy that was not made")
	}
	if got, ok := p.Check(core.CheckControl); !ok || !got.Cycle {
		t.Errorf("Check(control) = %+v, %v", got, ok)
	}
	if _, ok := p.Check(core.CheckResult); ok {
		t.Error("Check(result) found a check that was not made")
	}
	var none *core.Prepared
	if _, ok := none.Copy("a"); ok {
		t.Error("nil Prepared has a copy")
	}
	if _, ok := none.Check(core.CheckResult); ok {
		t.Error("nil Prepared has a check")
	}
}

// TestCheckKeys checks the keys of the proposals are distinct.
func TestCheckKeys(t *testing.T) {
	keys := map[string]bool{core.CheckResult: true, core.CheckControl: true, core.CheckBatch(1): true, core.CheckBatch(2): true}
	if len(keys) != 4 {
		t.Errorf("keys collide: %v", keys)
	}
}
