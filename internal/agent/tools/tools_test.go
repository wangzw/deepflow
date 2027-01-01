package tools

import (
	"fmt"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/vislake/speed/pkg/core"
	speedhttp "github.com/vislake/speed/pkg/http"
	"github.com/vislake/speed/pkg/http/openapigen"
	"github.com/vislake/speed/pkg/mcp/manifest"

	"github.com/wangzw/deepflow/internal/agent"
)

// validBody returns, for the built tool id, a body that passes the tool's own
// checks in w, so that only the caller decides the answer.
func validBody(t *testing.T, w world, id string) any {
	t.Helper()
	bodies := map[string]any{
		IDAskQuestion: map[string]any{"id": "q-1", "text": "Which schema version?", "task": w.taskA},
	}
	body, ok := bodies[id]
	if !ok {
		t.Fatalf("no valid body for %s", id)
	}
	return body
}

// TestCatalogWellFormed checks the catalog's IDs, paths and kinds.
func TestCatalogWellFormed(t *testing.T) {
	entries := Catalog()
	if len(entries) != 4 {
		t.Fatalf("catalog has %d entries, want 4", len(entries))
	}
	idPattern := regexp.MustCompile(`^agent_[a-z][a-z0-9_]*$`)
	seenIDs, paths := map[string]bool{}, map[string]bool{}
	for _, e := range entries {
		if !idPattern.MatchString(e.ID) || seenIDs[e.ID] {
			t.Errorf("id %q is malformed or repeated", e.ID)
		}
		seenIDs[e.ID] = true
		if want := "/api/tools/agent/" + strings.TrimPrefix(e.ID, "agent_"); e.Path != want || paths[e.Path] {
			t.Errorf("%s path %q, want %q once", e.ID, e.Path, want)
		}
		paths[e.Path] = true
		if len(e.Kinds) == 0 {
			t.Errorf("%s has no kinds", e.ID)
		}
		for _, k := range e.Kinds {
			if !k.Valid() {
				t.Errorf("%s kind %q is not a session kind", e.ID, k)
			}
		}
	}
	if !slices.IsSortedFunc(entries, func(a, b Entry) int { return strings.Compare(a.ID, b.ID) }) {
		t.Error("catalog is not sorted by ID")
	}

	both := []agent.SessionKind{agent.KindArchitect, agent.KindEngineer}
	want := map[string][]agent.SessionKind{
		"agent_ask_question":     both,
		"agent_record_decision":  both,
		"agent_correct_decision": both,
		"agent_report_work_item": {agent.KindEngineer},
	}
	for _, e := range entries {
		if !slices.Equal(e.Kinds, want[e.ID]) {
			t.Errorf("%s kinds %v, want %v", e.ID, e.Kinds, want[e.ID])
		}
	}

	entries[0].Kinds[0] = agent.KindAssistant
	if Catalog()[0].Kinds[0] == agent.KindAssistant {
		t.Error("changing a returned entry changed the catalog")
	}
}

// TestToolsExported checks that the built operations generate a document from
// which speed's manifest builds one idempotent, writing tool per operation on
// agent.MCPServerName, named by its ID.
func TestToolsExported(t *testing.T) {
	w := newWorld()
	tools := newRig(w, w.caller(agent.KindArchitect)).tools

	var ops speedhttp.Operations
	for _, tl := range tools {
		ops = append(ops, tl.Operation)
	}
	doc, err := openapigen.Generate("agent tools", "1.0.0", ops)
	if err != nil {
		t.Fatal(err)
	}
	servers, err := manifest.Build(
		[]core.Resource[speedhttp.Spec]{{
			Module: agent.ModuleName,
			Value:  speedhttp.Spec{Endpoint: "tools", Document: doc},
		}},
		manifest.Options{DeclaredEndpoints: []string{"tools"}, Servers: []string{agent.MCPServerName}},
	)
	if err != nil {
		t.Fatal(err)
	}
	if len(servers) != 1 || servers[0].Name != agent.MCPServerName {
		t.Fatalf("servers = %+v, want only %q", servers, agent.MCPServerName)
	}

	got := map[string]manifest.Tool{}
	for _, mt := range servers[0].Tools {
		got[mt.Definition.Name] = mt
	}
	if len(got) != len(tools) {
		t.Fatalf("manifest has %d tools, want %d", len(got), len(tools))
	}
	for id, tl := range tools {
		mt, ok := got[id]
		if !ok {
			t.Fatalf("tool %s is missing from the manifest", id)
		}
		def := mt.Definition
		if def.Description == "" {
			t.Errorf("%s has no description", id)
		}
		a := def.Annotations
		if a == nil || !a.IdempotentHint || a.ReadOnlyHint || a.DestructiveHint == nil || *a.DestructiveHint {
			t.Errorf("%s annotations = %+v, want idempotent, not read-only, not destructive", id, a)
		}
		e := entryOf(id)
		if d := tl.Operation.Descriptor(); d.Method != http.MethodPost || d.Path != e.Path || !slices.Equal(tl.Kinds, e.Kinds) {
			t.Errorf("%s is %s %s for %v, want POST %s for %v", id, d.Method, d.Path, tl.Kinds, e.Path, e.Kinds)
		}
	}
}

// TestToolsRefuseOtherKinds checks that every tool refuses each session kind
// outside its list with 403 before it reaches a port.
func TestToolsRefuseOtherKinds(t *testing.T) {
	w := newWorld()
	for _, tl := range newRig(w, agent.Caller{}).tools {
		for _, k := range allKinds {
			if slices.Contains(tl.Kinds, k) {
				continue
			}
			t.Run(fmt.Sprintf("%s/%s", tl.ID, k), func(t *testing.T) {
				r := newRig(w, w.caller(k))
				rec := post(t, r.tools[tl.ID], validBody(t, w, tl.ID))
				if typ, _ := problemOf(t, rec); rec.Code != http.StatusForbidden || typ != problemKindNotAllowed {
					t.Fatalf("status %d type %q, want 403 %s", rec.Code, typ, problemKindNotAllowed)
				}
				if calls := r.portCalls(); len(calls) != 0 {
					t.Fatalf("ports called after the refusal: %v", calls)
				}
			})
		}
	}
}

// TestToolsWithoutCaller checks that every tool answers 401 when the request
// carries no caller, before it reaches a port.
func TestToolsWithoutCaller(t *testing.T) {
	w := newWorld()
	r := newRig(w, agent.Caller{})
	r.callers.err = fmt.Errorf("%w: no run-tenant layer", agent.ErrNoCaller)
	for id, tl := range r.tools {
		rec := post(t, tl, validBody(t, w, id))
		if typ, _ := problemOf(t, rec); rec.Code != http.StatusUnauthorized || typ != problemNoCaller {
			t.Errorf("%s: status %d type %q, want 401 %s", id, rec.Code, typ, problemNoCaller)
		}
	}
	if calls := r.portCalls(); len(calls) != 0 {
		t.Fatalf("ports called without a caller: %v", calls)
	}
}
