package assembly

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/vislake/speed/pkg/core"
	speedhttp "github.com/vislake/speed/pkg/http"
	"github.com/vislake/speed/pkg/http/openapigen"

	"github.com/wangzw/deepflow/internal/intake"
	"github.com/wangzw/deepflow/internal/intake/openapi"
)

var update = flag.Bool("update", false, "rewrite ../openapi/tools.json")

const fragmentPath = "../openapi/tools.json"

// generate returns the fragment of the tools of an assembly over the doubles.
func generate(t *testing.T) ([]byte, []intake.Tool) {
	t.Helper()
	reg, _, names := newRegistry(t, moduleOptions(make(chan struct{})))
	var doc []byte
	var tools []intake.Tool
	err := reg.Drive(t.Context(), core.Drive{
		Depth: core.StageInit, Participants: names,
		Action: func(_ context.Context, reg *core.Registry) error {
			kinds, err := core.Resolve[intake.KindCatalog](reg)
			if err != nil {
				return err
			}
			inst, ok := kinds.(*instance)
			if !ok {
				return fmt.Errorf("the instance is %T, not the module's", kinds)
			}
			tools = inst.asm.Tools()
			doc, err = openapigen.Generate("intake tools", "1.0.0", inst.asm.Operations())
			return err
		},
	})
	if err != nil {
		t.Fatalf("drive: %v", err)
	}
	return doc, tools
}

// TestToolFragmentUpToDate checks that tools.json is the fragment the tools
// generate, that it does not change between runs, that its paths are the
// tools' full paths and that every operation is exported to intake's MCP
// server. Run with -update to rewrite the file.
func TestToolFragmentUpToDate(t *testing.T) {
	got, tools := generate(t)
	if again, _ := generate(t); !bytes.Equal(got, again) {
		t.Fatal("the generated fragment differs between two runs")
	}
	if *update {
		if err := os.WriteFile(fragmentPath, got, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(fragmentPath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(want, got) {
		t.Fatalf("%s differs from the tools; review the change and rerun with -update", fragmentPath)
	}
	if !bytes.Equal(openapi.Tools, want) {
		t.Error("openapi.Tools is not the content of tools.json")
	}
	spec, ok := Module(moduleOptions(make(chan struct{}))).Resources[1].(speedhttp.Spec)
	if !ok || !bytes.Equal(spec.Document, want) {
		t.Error("the module's spec does not carry the fragment")
	}

	var doc struct {
		Paths map[string]map[string]struct {
			MCP *speedhttp.ToolExtension `json:"x-speed-mcp"`
		} `json:"paths"`
	}
	if err := json.Unmarshal(want, &doc); err != nil {
		t.Fatalf("tools.json: %v", err)
	}
	var have []string
	for path, methods := range doc.Paths {
		for method, op := range methods {
			have = append(have, method+" "+path)
			if op.MCP == nil || !slices.Equal(op.MCP.Servers, []string{intake.MCPServerName}) {
				t.Errorf("%s %s: extension = %+v, want server %q", method, path, op.MCP, intake.MCPServerName)
			}
		}
	}
	var wantOps []string
	for _, tl := range tools {
		wantOps = append(wantOps, strings.ToLower(tl.Method)+" "+tl.Path)
	}
	slices.Sort(have)
	slices.Sort(wantOps)
	if len(wantOps) != toolCount || !slices.Equal(have, wantOps) {
		t.Errorf("fragment operations = %v, want the %d tools %v", have, toolCount, wantOps)
	}
}
