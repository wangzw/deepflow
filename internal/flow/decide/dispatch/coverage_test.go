package dispatch_test

import (
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/tablecheck"
	"github.com/wangzw/deepflow/internal/flow/decide/dispatch"
)

const designFlow = "../../../../docs/design/modules/design-flow.md"

// TestDispatchRowsCovered checks that the rules of this package alone are
// registered without error, that every design row they name exists in
// design-flow, and that the names are in the list of inputs.
func TestDispatchRowsCovered(t *testing.T) {
	var r core.Rules
	if err := dispatch.Register(&r); err != nil {
		t.Fatalf("Register: %v", err)
	}
	if err := dispatch.Register(&r); err == nil {
		t.Error("registering twice succeeded")
	}
	data, err := os.ReadFile(designFlow)
	if err != nil {
		t.Fatal(err)
	}
	tables, err := tablecheck.Parse(data)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range tablecheck.Coverage(tables, &r, nil).Problems {
		t.Errorf("coverage: %+v", p)
	}
	names := r.Other.Cells()
	for _, want := range []core.TableInput{"平台的令牌失效", "平台的令牌恢复", "停止派发之后再试", "因登录过期、限流或额度用完而失败", "因沙箱后端连不上而没有执行的动作"} {
		if !slices.Contains(names, want) {
			t.Errorf("no rule for %s", want)
		}
		if !strings.Contains(string(data), string(want)) {
			t.Errorf("%s is not in design-flow", want)
		}
	}
}
