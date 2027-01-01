package brief

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/agent"
)

func stubKinds() []ResultKind {
	var out []ResultKind
	for _, k := range allKinds {
		for _, c := range []string{"done", "blocked"} {
			out = append(out, ResultKind{Name: string(k) + "." + c, Schema: json.RawMessage(`{"title":"` + string(k) + "." + c + `","type":"object"}`)})
		}
	}
	return out
}

func mustNew(t *testing.T, rks []ResultKind) *Briefs {
	t.Helper()
	b, err := New(Options{ResultKinds: rks})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestBriefVersionStable(t *testing.T) {
	b1 := mustNew(t, stubKinds())
	b2 := mustNew(t, stubKinds())
	a, err := b1.RoleBrief(agent.KindEngineer, "platform A")
	if err != nil {
		t.Fatal(err)
	}
	for _, b := range []*Briefs{b1, b1, b2} {
		got, err := b.RoleBrief(agent.KindEngineer, "platform A")
		if err != nil || got != a {
			t.Fatalf("brief differs: %v", err)
		}
	}
	if len(a.Version) != 64 {
		t.Fatalf("version %q is not a SHA-256 hex", a.Version)
	}
	if c, _ := b1.RoleBrief(agent.KindEngineer, "platform B"); c.Version == a.Version {
		t.Fatal("platform section change did not change the version")
	}
	changed := stubKinds()
	for i, rk := range changed {
		if rk.Name == "engineer.done" {
			changed[i].Schema = json.RawMessage(`{"type":"object","x":1}`)
		}
	}
	if c, _ := mustNew(t, changed).RoleBrief(agent.KindEngineer, "platform A"); c.Version == a.Version {
		t.Fatal("schema change did not change the version")
	}
	rev := stubKinds()
	for i, j := 0, len(rev)-1; i < j; i, j = i+1, j-1 {
		rev[i], rev[j] = rev[j], rev[i]
	}
	if c, _ := mustNew(t, rev).RoleBrief(agent.KindEngineer, "platform A"); c != a {
		t.Fatal("reordering result kinds changed the brief")
	}
}

func TestBriefPlatformSection(t *testing.T) {
	b := mustNew(t, stubKinds())
	const platform = "Use `gh pr view` to read a pull request.\nLine two."
	for _, k := range allKinds {
		got, err := b.RoleBrief(k, platform)
		if err != nil {
			t.Fatal(err)
		}
		if n := strings.Count(got.Text, platform); n != 1 {
			t.Errorf("%s: platform section appears %d times", k, n)
		}
		if !strings.Contains(got.Text, CheckCommand) {
			t.Errorf("%s: brief lacks the check command", k)
		}
		if strings.Contains(got.Text, checkCommandMarker) {
			t.Errorf("%s: check command marker left in the brief", k)
		}
	}
}

func TestBriefResultFormats(t *testing.T) {
	b := mustNew(t, stubKinds())
	for _, k := range allKinds {
		got, err := b.RoleBrief(k, "p")
		if err != nil {
			t.Fatal(err)
		}
		for _, other := range allKinds {
			for _, c := range []string{"done", "blocked"} {
				name := string(other) + "." + c
				has := strings.Contains(got.Text, "### "+name+"\n")
				if has != (other == k) {
					t.Errorf("%s brief: kind %s present=%v", k, name, has)
				}
			}
		}
		if strings.Index(got.Text, "### "+string(k)+".blocked") > strings.Index(got.Text, "### "+string(k)+".done") {
			t.Errorf("%s: result kinds not sorted by name", k)
		}
	}
}

func TestNewRejectsResultKinds(t *testing.T) {
	without := func(prefix string) []ResultKind {
		var out []ResultKind
		for _, rk := range stubKinds() {
			if !strings.HasPrefix(rk.Name, prefix) {
				out = append(out, rk)
			}
		}
		return out
	}
	with := func(rk ResultKind) []ResultKind { return append(stubKinds(), rk) }
	obj := json.RawMessage(`{}`)
	cases := map[string][]ResultKind{
		"none":             nil,
		"kind missing":     without("reviewer."),
		"empty name":       with(ResultKind{Name: "", Schema: obj}),
		"repeated":         with(ResultKind{Name: "engineer.done", Schema: obj}),
		"no dot":           with(ResultKind{Name: "engineer", Schema: obj}),
		"unknown kind":     with(ResultKind{Name: "nobody.done", Schema: obj}),
		"empty conclusion": with(ResultKind{Name: "engineer.", Schema: obj}),
		"schema array":     with(ResultKind{Name: "engineer.x", Schema: json.RawMessage(`[]`)}),
		"schema null":      with(ResultKind{Name: "engineer.x", Schema: json.RawMessage(`null`)}),
		"schema invalid":   with(ResultKind{Name: "engineer.x", Schema: json.RawMessage(`{`)}),
		"schema empty":     with(ResultKind{Name: "engineer.x"}),
	}
	for name, rks := range cases {
		if _, err := New(Options{ResultKinds: rks}); !errors.Is(err, agent.ErrInvalidRequest) {
			t.Errorf("%s: err = %v", name, err)
		}
	}
}

func TestRoleBriefRejects(t *testing.T) {
	b := mustNew(t, stubKinds())
	for name, c := range map[string]struct {
		kind     agent.SessionKind
		platform string
	}{
		"invalid kind":   {"nobody", "p"},
		"empty kind":     {"", "p"},
		"empty platform": {agent.KindEngineer, ""},
		"blank platform": {agent.KindEngineer, " \n\t"},
	} {
		if _, err := b.RoleBrief(c.kind, c.platform); !errors.Is(err, agent.ErrInvalidRequest) {
			t.Errorf("%s: err = %v", name, err)
		}
	}
}

func TestNewClonesSchemas(t *testing.T) {
	rks := stubKinds()
	b := mustNew(t, rks)
	want, err := b.RoleBrief(agent.KindEngineer, "platform A")
	if err != nil {
		t.Fatal(err)
	}
	for _, rk := range rks {
		rk.Schema[2] = 'T'
	}
	got, err := b.RoleBrief(agent.KindEngineer, "platform A")
	if err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Fatal("changing the caller's schema bytes after New changed the brief")
	}
}
