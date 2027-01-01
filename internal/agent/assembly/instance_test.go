package assembly

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/brief"
	"github.com/wangzw/deepflow/internal/agent/internal/store"
	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/exec"
)

// TestInstanceKindsCoverTables checks that the query kinds the instance
// provides cover agent's tables and claim no other.
func TestInstanceKindsCoverTables(t *testing.T) {
	var source querykind.Source = &module{}
	if err := querykind.Coverage(store.Tables(), source.Kinds()); err != nil {
		t.Fatal(err)
	}
}

// TestBriefsFromAllKinds checks that every registered result kind, with its
// schema, is in the brief of the session kind its name starts with.
func TestBriefsFromAllKinds(t *testing.T) {
	b, err := newBriefs()
	if err != nil {
		t.Fatal(err)
	}
	specs := kinds.All()
	if len(specs) == 0 {
		t.Fatal("no result kind is registered")
	}
	for _, s := range specs {
		kind, _, _ := strings.Cut(string(s.Name), ".")
		rb, err := b.RoleBrief(agent.SessionKind(kind), "platform")
		if err != nil {
			t.Fatalf("RoleBrief(%s): %v", kind, err)
		}
		var schema bytes.Buffer
		if err := json.Indent(&schema, s.Schema, "", "  "); err != nil {
			t.Fatal(err)
		}
		if want := "### " + string(s.Name) + "\n\n```json\n" + schema.String() + "\n```"; !strings.Contains(rb.Text, want) {
			t.Errorf("the %s brief lacks kind %s with its schema", kind, s.Name)
		}
	}
}

// TestBriefCheckCommandPath checks that the check command the briefs name is
// the one exec bundles.
func TestBriefCheckCommandPath(t *testing.T) {
	if want := exec.ProgramBinDir + "/deepflow-check-result"; brief.CheckCommand != want {
		t.Errorf("brief.CheckCommand = %q, want %q", brief.CheckCommand, want)
	}
}
