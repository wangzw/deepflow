package projects_test

import (
	"encoding/hex"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/decide/projects"
)

// TestGrantAndInstructionIDs checks that the ids a control gives are
// canonical UUID text, fixed for the control across releases, different for
// another control, and different between a grant and an instruction.
func TestGrantAndInstructionIDs(t *testing.T) {
	grant, instruction := projects.GrantID(call), projects.InstructionID(call)
	if _, err := flow.ParseGrantID(string(grant)); err != nil {
		t.Errorf("grant id %q: %v", grant, err)
	}
	if _, err := flow.ParseInstructionID(string(instruction)); err != nil {
		t.Errorf("instruction id %q: %v", instruction, err)
	}
	// The values are UUIDv5 of the call in each kind's namespace, computed
	// apart from this package; a change breaks ids already handed out.
	if want := flow.GrantID("5b6809c7-33f0-53c2-a98b-0b82b0150781"); grant != want {
		t.Errorf("GrantID(%s) = %s, want %s", call, grant, want)
	}
	if want := flow.InstructionID("41b3f86b-932f-5748-81ea-35752c2cc30a"); instruction != want {
		t.Errorf("InstructionID(%s) = %s, want %s", call, instruction, want)
	}
	if projects.GrantID(call) != grant || projects.InstructionID(call) != instruction {
		t.Error("the ids of one control change between calls")
	}
	if projects.GrantID(otherCall) == grant || projects.InstructionID(otherCall) == instruction {
		t.Error("two controls give the same id")
	}
	if string(grant) == string(instruction) {
		t.Errorf("a grant and an instruction of one control share the id %s", grant)
	}
}

// TestActionKeys checks that the keys of the project actions this package
// records are valid keys of at most 60 bytes, the kind, a slash and 32 hex
// digits; that handling an input again gives the same key; and that the kind,
// the input and the project each change it.
func TestActionKeys(t *testing.T) {
	kinds := []core.ActionKind{
		core.ActionSetObservation, core.ActionSetTrainParams, core.ActionFetchTargetBranch,
		core.ActionSuspendProjectSandbox, core.ActionRebuildProjectSandbox,
	}
	fetchAt := func(p ids.ProjectID, at time.Time) core.Input {
		return coretest.Timer(core.InputTimerFetchTargetBranch, p, at, core.FetchTimerKey, onProject)
	}
	inputs := map[string]core.Input{
		"control":                    setPolicy(`{"engineers": 4}`),
		"another control":            control(otherCall, "", flow.SetPolicy{Project: project, Parameters: []byte(`{"engineers": 4}`)}),
		"timer":                      fetchAt(project, now),
		"timer later":                fetchAt(project, now.Add(10*time.Minute)),
		"timer of another project":   fetchAt(otherProject, now),
		"another kind, same instant": coretest.Timer(core.InputTimerSandboxIdle, project, now, core.FetchTimerKey, onProject),
	}
	seen := map[ids.IdempotencyKey]string{}
	for _, kind := range kinds {
		for name, in := range inputs {
			key := projects.ActionKey(kind, in)
			what := string(kind) + " of " + name
			if _, err := ids.ParseKey(string(key)); err != nil {
				t.Errorf("%s: key %q: %v", what, key, err)
			}
			if len(key) > 60 {
				t.Errorf("%s: key %q is %d bytes, want at most 60", what, key, len(key))
			}
			digits, ok := strings.CutPrefix(string(key), string(kind)+"/")
			if _, err := hex.DecodeString(digits); !ok || len(digits) != 32 || err != nil || strings.ToLower(digits) != digits {
				t.Errorf("%s: key %q is not the kind, a slash and 32 hex digits", what, key)
			}
			if again := projects.ActionKey(kind, in); again != key {
				t.Errorf("%s: key %q then %q", what, key, again)
			}
			if earlier, dup := seen[key]; dup {
				t.Errorf("%s and %s share the key %q", earlier, what, key)
			}
			seen[key] = what
		}
	}
}
