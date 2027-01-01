package assembly

import (
	"bytes"
	"flag"
	"os"
	"testing"

	speedhttp "github.com/vislake/speed/pkg/http"
	"github.com/vislake/speed/pkg/http/openapigen"

	"github.com/wangzw/deepflow/internal/agent/tools"
)

var update = flag.Bool("update", false, "rewrite openapi/tools.json from the tools' operations")

const (
	fragmentPath    = "openapi/tools.json"
	fragmentTitle   = "agent tools"
	fragmentVersion = "1.0.0"
)

// TestFragmentUpToDate checks that the fragment agent embeds is what speed's
// generator makes of the tools' operations. After a change to a tool, rewrite
// the file with
//
//	tools/with-tmpdir.sh go test ./internal/agent/assembly -run '^TestFragmentUpToDate$' -update
func TestFragmentUpToDate(t *testing.T) {
	var ops speedhttp.Operations
	for _, tl := range tools.Tools(tools.Deps{}) {
		ops = append(ops, tl.Operation)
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
	if !bytes.Equal(toolsFragment, generated) {
		t.Errorf("%s is out of step with the tools' operations; rewrite it with -update", fragmentPath)
	}
}
