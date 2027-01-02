package assembly

import (
	"bytes"
	"flag"
	"os"
	"testing"

	"github.com/vislake/speed/pkg/clock/clocktest"
	speedhttp "github.com/vislake/speed/pkg/http"
	"github.com/vislake/speed/pkg/http/openapigen"

	"github.com/wangzw/deepflow/internal/base/dbtest"
	"github.com/wangzw/deepflow/internal/dashboard"
)

var update = flag.Bool("update", false, "rewrite openapi/dashboard.json from the routes' operations")

const (
	fragmentPath    = "openapi/dashboard.json"
	fragmentTitle   = "dashboard"
	fragmentVersion = "1.0.0"
)

// TestFragmentUpToDate checks that the fragment the module embeds is what
// speed's generator makes of the operations of dashboard's routes. After a
// change to a route, rewrite the file with
//
//	tools/with-tmpdir.sh go test ./internal/dashboard/assembly -run '^TestFragmentUpToDate$' -update
func TestFragmentUpToDate(t *testing.T) {
	asm, err := dashboard.Assemble(newLowerDoubles().lower().deps(dbtest.Open(t).DB(), clocktest.New(moduleNow)))
	if err != nil {
		t.Fatalf("Assemble: %v", err)
	}
	var ops speedhttp.Operations
	for _, r := range asm.Routes() {
		ops = append(ops, r.Operation)
	}
	generated, err := openapigen.Generate(fragmentTitle, fragmentVersion, ops)
	if err != nil {
		t.Fatal(err)
	}
	if *update {
		if err := os.WriteFile(fragmentPath, generated, 0o600); err != nil {
			t.Fatal(err)
		}
		t.Logf("rewrote %s; run the test again without -update", fragmentPath)
		return
	}
	if !bytes.Equal(dashboardFragment, generated) {
		t.Errorf("%s is out of step with the routes' operations; rewrite it with -update", fragmentPath)
	}
}
