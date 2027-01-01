package intake

import (
	"encoding/json"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/vislake/speed/pkg/core"
	speedhttp "github.com/vislake/speed/pkg/http"
	"github.com/vislake/speed/pkg/http/openapigen"
	"github.com/vislake/speed/pkg/mcp/manifest"
)

// queryToolsDeps returns dependencies backed by fakes and the fakes that
// record what the tools reach.
func queryToolsDeps(t *testing.T) (queryDeps, *queryFakeKind, *queryOutputFake, *queryOverviewFake) {
	t.Helper()
	kind := &queryFakeKind{desc: queryFakeDescriptor("ledger", "items")}
	reg, err := newQueryKindRegistry(kind)
	if err != nil {
		t.Fatal(err)
	}
	out := &queryOutputFake{}
	ov := &queryOverviewFake{}
	return queryDeps{
		DB: queryTestDB(t), Kinds: reg,
		Commands: out, Runs: out, Log: out,
		Ledger: ov, Reconcile: ov, Flow: ov,
	}, kind, out, ov
}

func TestQueryToolsExported(t *testing.T) {
	d, _, _, _ := queryToolsDeps(t)
	tools := queryTools(&fakeGuard{}, d)

	var ops speedhttp.Operations
	for _, tl := range tools {
		ops = append(ops, tl.Operation)
	}
	doc, err := openapigen.Generate("intake tools", "1.0.0", ops)
	if err != nil {
		t.Fatal(err)
	}
	servers, err := manifest.Build(
		[]core.Resource[speedhttp.Spec]{{
			Module: ModuleName,
			Value:  speedhttp.Spec{Endpoint: "tools", Document: doc},
		}},
		manifest.Options{DeclaredEndpoints: []string{"tools"}, Servers: []string{mcpServer}},
	)
	if err != nil {
		t.Fatal(err)
	}
	if len(servers) != 1 || servers[0].Name != mcpServer {
		t.Fatalf("servers = %+v, want only %q", servers, mcpServer)
	}

	got := map[string]manifest.Tool{}
	for _, mt := range servers[0].Tools {
		got[mt.Definition.Name] = mt
	}
	want := []string{"query_get", "query_kinds", "query_list", "query_output", "query_overview"}
	if len(got) != len(want) {
		t.Fatalf("tools = %d, want %v", len(got), want)
	}
	for _, name := range want {
		mt, ok := got[name]
		if !ok {
			t.Fatalf("tool %s is missing", name)
		}
		def := mt.Definition
		if def.Description == "" {
			t.Errorf("%s has no description", name)
		}
		a := def.Annotations
		if a == nil || a.ReadOnlyHint != true || a.IdempotentHint != true {
			t.Errorf("%s annotations = %+v, want read-only and idempotent", name, a)
		}
	}

	for _, name := range want {
		if !strings.Contains(queryInstructions, name) {
			t.Errorf("queryInstructions does not mention %s", name)
		}
	}

	list := got["query_list"].Definition.InputSchema
	raw, err := json.Marshal(list)
	if err != nil {
		t.Fatal(err)
	}
	var schema struct {
		Properties struct {
			Body struct {
				Properties struct {
					Filter struct {
						Type string `json:"type"`
					} `json:"filter"`
				} `json:"properties"`
			} `json:"body"`
		} `json:"properties"`
	}
	if err := json.Unmarshal(raw, &schema); err != nil {
		t.Fatal(err)
	}
	if typ := schema.Properties.Body.Properties.Filter.Type; typ != "object" {
		t.Errorf("query_list body.filter type = %q, want object; schema %s", typ, raw)
	}
}

func TestQueryToolsAdmitEverySession(t *testing.T) {
	d, kind, out, ov := queryToolsDeps(t)
	g := &fakeGuard{err: ErrNoCaller}
	tools := queryTools(g, d)
	ctx := queryTestContext(t)

	bodies := map[string]any{
		"query_kinds":    nil,
		"query_list":     map[string]any{"kind": "ledger.items"},
		"query_get":      map[string]any{"kind": "ledger.items", "id": "i1"},
		"query_output":   map[string]any{"log": true},
		"query_overview": map[string]any{},
	}
	if len(tools) != len(bodies) {
		t.Fatalf("got %d tools, want %d", len(tools), len(bodies))
	}
	for _, tl := range tools {
		if tl.Audience != AudienceAll {
			t.Errorf("%s audience = %v, want AudienceAll", tl.ID, tl.Audience)
		}
		body, ok := bodies[tl.ID]
		if !ok {
			t.Fatalf("unexpected tool %s", tl.ID)
		}
		var status int
		if tl.Operation.Descriptor().Method == http.MethodGet {
			status = serveTool(tl).Code
		} else {
			status = queryPost(ctx, tl, body).Code
		}
		if status != http.StatusUnauthorized {
			t.Errorf("%s status = %d, want 401", tl.ID, status)
		}
	}
	if !slices.Equal(slices.Sorted(slices.Values(g.admitted)), []string{"query_get", "query_kinds", "query_list", "query_output", "query_overview"}) {
		t.Errorf("admitted = %v, want every tool once", g.admitted)
	}
	if n := len(kind.listCalls()) + len(kind.getCalls()) + len(out.calls) + len(ov.calls); n != 0 {
		t.Errorf("%d port or kind calls after a refusal, want none", n)
	}
}
