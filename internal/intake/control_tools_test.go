package intake

import (
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
)

func TestControlToolsRegistered(t *testing.T) {
	h := newControlHarness(ids.New[ids.ProjectID]())
	ts, err := controlTools(h.deps)
	if err != nil {
		t.Fatalf("controlTools: %v", err)
	}
	var got []string
	for _, tl := range ts {
		got = append(got, tl.ID)
		if _, ok := controlByID(tl.ID); !ok {
			t.Errorf("tool %q is not in the catalogue", tl.ID)
		}
	}
	slices.Sort(got)
	var want []string
	for _, s := range controlCatalog {
		want = append(want, s.ID)
	}
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Fatalf("control tools %v, want the %d catalogue IDs %v", got, len(want), want)
	}
	if dup := slices.Compact(slices.Clone(got)); len(dup) != len(got) {
		t.Fatalf("a control tool is registered more than once: %v", got)
	}
	var r toolRegistry
	if err := r.add(ts...); err != nil {
		t.Fatalf("registry refused the control tools: %v", err)
	}
}

func mustControlTools(t *testing.T, d controlDeps) []tool {
	t.Helper()
	ts, err := controlTools(d)
	if err != nil {
		t.Fatalf("controlTools: %v", err)
	}
	return ts
}

func TestControlToolsRequireDependencies(t *testing.T) {
	cases := []struct {
		name  string
		unset func(*controlDeps)
	}{
		{"Guard", func(d *controlDeps) { d.Guard = nil }},
		{"Runner", func(d *controlDeps) { d.Runner = nil }},
		{"Flow", func(d *controlDeps) { d.Flow = nil }},
		{"Items", func(d *controlDeps) { d.Items = nil }},
		{"Reconcile", func(d *controlDeps) { d.Reconcile = nil }},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			d := newControlHarness(ids.New[ids.ProjectID]()).deps
			c.unset(&d)
			ts, err := controlTools(d)
			if err == nil {
				t.Fatalf("controlTools with no %s returned %d tools and no error", c.name, len(ts))
			}
			if !strings.Contains(err.Error(), c.name) {
				t.Fatalf("error %q does not name %s", err, c.name)
			}
		})
	}
}

func TestControlToolsDeclared(t *testing.T) {
	h := newControlHarness(ids.New[ids.ProjectID]())
	ts := mustControlTools(t, h.deps)
	for _, tl := range ts {
		spec, ok := controlByID(tl.ID)
		if !ok {
			t.Errorf("tool %q is not in the catalogue", tl.ID)
			continue
		}
		d := tl.Operation.Descriptor()
		if tl.Audience != AudienceAssistant {
			t.Errorf("%s: audience %v, want assistant", tl.ID, tl.Audience)
		}
		if d.Method != http.MethodPost || d.Path != controlPath(tl.ID) {
			t.Errorf("%s: %s %s, want POST %s", tl.ID, d.Method, d.Path, controlPath(tl.ID))
		}
		if d.Tool == nil || !slices.Equal(d.Tool.Servers, []string{mcpServer}) {
			t.Errorf("%s: tool export %+v, want only %q", tl.ID, d.Tool, mcpServer)
			continue
		}
		if d.Tool.Destructive == nil || *d.Tool.Destructive != !spec.Undoable {
			t.Errorf("%s: Destructive %v, want %v", tl.ID, d.Tool.Destructive, !spec.Undoable)
		}
		if d.Tool.Idempotent == nil || !*d.Tool.Idempotent {
			t.Errorf("%s: not declared idempotent", tl.ID)
		}
		var statuses []int
		for _, r := range d.Responses {
			statuses = append(statuses, r.Status)
		}
		for _, s := range []int{http.StatusUnauthorized, http.StatusForbidden, http.StatusConflict, http.StatusUnprocessableEntity} {
			if !slices.Contains(statuses, s) {
				t.Errorf("%s: does not declare %d (declares %v)", tl.ID, s, statuses)
			}
		}
	}
}

func TestControlToolsRejectNonAssistant(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want int
	}{
		{"not an assistant", ErrNotAssistant, http.StatusForbidden},
		{"discarded conversation", ErrConversationDiscarded, http.StatusConflict},
	}
	for _, c := range cases {
		h := newControlHarness(ids.New[ids.ProjectID]())
		h.guard.err = c.err
		for _, tl := range mustControlTools(t, h.deps) {
			code, out := h.call(t, tl, `{}`)
			if code != c.want {
				t.Errorf("%s, %s: status %d, want %d; body %v", c.name, tl.ID, code, c.want, out)
			}
		}
		if n := len(h.runner.runCalls()); n != 0 {
			t.Errorf("%s: the runner was called %d times", c.name, n)
		}
		if n := len(h.flow.flowCalls()); n != 0 {
			t.Errorf("%s: flow was called %d times", c.name, n)
		}
		if n := len(h.items.itemCalls()); n != 0 {
			t.Errorf("%s: the item controls were called %d times", c.name, n)
		}
		if n := len(h.reconcile.markKnownCalls()); n != 0 {
			t.Errorf("%s: reconcile was called %d times", c.name, n)
		}
	}
}

func TestAssistantBriefListsControls(t *testing.T) {
	path := filepath.Join("..", "agent", "brief", "texts", "assistant.md")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read the assistant brief: %v", err)
	}
	brief := briefControlRows(t, string(raw))

	catalogue := map[string]bool{}
	for _, s := range controlCatalog {
		catalogue[s.BriefName] = s.Undoable
	}
	for name, undoable := range catalogue {
		got, ok := brief[name]
		switch {
		case !ok:
			t.Errorf("the brief lacks the control %q", name)
		case got != undoable:
			t.Errorf("control %q: the brief says can be undone %v, the catalogue %v", name, got, undoable)
		}
	}
	for name := range brief {
		if _, ok := catalogue[name]; !ok {
			t.Errorf("the brief lists %q, which the catalogue does not have", name)
		}
	}

	h := newControlHarness(ids.New[ids.ProjectID]())
	registered := map[string]bool{}
	for _, tl := range mustControlTools(t, h.deps) {
		registered[tl.ID] = true
		if _, ok := controlByID(tl.ID); !ok {
			t.Errorf("registered tool %q is not in the catalogue", tl.ID)
		}
	}
	for _, s := range controlCatalog {
		if !registered[s.ID] {
			t.Errorf("the catalogue entry %q has no registered tool", s.ID)
		}
	}
}

var briefRow = regexp.MustCompile(`^\|\s*([^|]+?)\s*\|\s*(yes|no)\s*\|`)

// briefControlRows reads the rows of the table under "## Before you call a
// control": control name to whether it can be undone.
func briefControlRows(t *testing.T, text string) map[string]bool {
	t.Helper()
	rows := map[string]bool{}
	in := false
	for _, line := range strings.Split(text, "\n") {
		if strings.HasPrefix(line, "## ") {
			in = strings.TrimSpace(strings.TrimPrefix(line, "## ")) == "Before you call a control"
			continue
		}
		if !in {
			continue
		}
		if m := briefRow.FindStringSubmatch(line); m != nil {
			rows[m[1]] = m[2] == "yes"
		}
	}
	if len(rows) == 0 {
		t.Fatal("no control rows under \"## Before you call a control\"")
	}
	return rows
}
