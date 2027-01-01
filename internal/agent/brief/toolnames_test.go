package brief

import (
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/tools"
)

const (
	serverPrefix  = "mcp__" + agent.MCPServerName + "__"
	queryPrefix   = serverPrefix + "query_"
	controlPrefix = serverPrefix + "control_"
	sessionTell   = serverPrefix + "session_tell"
)

var (
	agentToolName = regexp.MustCompile(`mcp__` + agent.MCPServerName + `__agent_[a-z0-9_]+`)
	anyToolName   = regexp.MustCompile(`mcp__` + agent.MCPServerName + `__[a-z0-9_]*`)
)

// TestBriefsNameRegisteredTools checks that every tool a brief names is a
// registered one, and that each kind's brief names exactly the tools it has.
func TestBriefsNameRegisteredTools(t *testing.T) {
	b := mustNew(t, stubKinds())
	for _, k := range allKinds {
		got, err := b.RoleBrief(k, "platform")
		if err != nil {
			t.Fatal(err)
		}
		var want []string
		for _, e := range tools.Catalog() {
			if slices.Contains(e.Kinds, k) {
				want = append(want, serverPrefix+e.ID)
			}
		}
		slices.Sort(want)
		have := slices.Compact(slices.Sorted(slices.Values(agentToolName.FindAllString(got.Text, -1))))
		if !slices.Equal(have, want) {
			t.Errorf("%s brief names agent tools %v, want %v", k, have, want)
		}

		for _, name := range anyToolName.FindAllString(got.Text, -1) {
			switch {
			case strings.HasPrefix(name, serverPrefix+"agent_"):
			case name == sessionTell, name == queryPrefix, name == controlPrefix:
			default:
				t.Errorf("%s brief names %q, which is neither a registered tool nor a prefix", k, name)
			}
		}
		if n := strings.Count(got.Text, queryPrefix); n == 0 {
			t.Errorf("%s brief lacks the query prefix", k)
		}
		for _, name := range []string{sessionTell, controlPrefix} {
			if has := strings.Contains(got.Text, name); has != (k == agent.KindAssistant) {
				t.Errorf("%s brief: %s present=%v", k, name, has)
			}
		}
	}
}

// TestBriefsUseNoFunctionalToolNames checks that no brief names a tool by what
// it does.
func TestBriefsUseNoFunctionalToolNames(t *testing.T) {
	b := mustNew(t, stubKinds())
	for _, k := range allKinds {
		got, err := b.RoleBrief(k, "platform")
		if err != nil {
			t.Fatal(err)
		}
		text := strings.ToLower(got.Text)
		for _, name := range []string{"question tool", "decision tool", "correction tool", "work item tool", "session message tool"} {
			if strings.Contains(text, name) {
				t.Errorf("%s brief contains %q", k, name)
			}
		}
	}
}
