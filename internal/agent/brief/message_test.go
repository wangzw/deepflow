package brief

import (
	"bytes"
	"errors"
	"flag"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/port"
)

var update = flag.Bool("update", false, "regenerate the golden files")

func TestMessageGolden(t *testing.T) {
	b := mustNew(t, stubKinds())
	cases := []struct {
		golden string
		in     port.MessageFileInput
	}{
		{"message-engineer.golden.md", port.MessageFileInput{
			Kind:         agent.KindEngineer,
			Message:      "# Work item\n\nImplement the parser of unit 12.\n",
			RunDir:       "/var/run/deepflow/runs/42",
			AllowedKinds: []string{"engineer.done", "engineer.blocked", "engineer.question"},
		}},
		{"message-assistant.golden.md", port.MessageFileInput{
			Kind:         agent.KindAssistant,
			Message:      "The user says: what is waiting for me?\n",
			RunDir:       "/var/run/deepflow/runs/7",
			AllowedKinds: []string{"assistant.done"},
		}},
	}
	for _, c := range cases {
		t.Run(c.golden, func(t *testing.T) {
			got, err := b.MessageFile(c.in)
			if err != nil {
				t.Fatal(err)
			}
			path := filepath.Join("testdata", c.golden)
			if *update {
				if err = os.WriteFile(path, got, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			want, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("message differs from %s:\n%s", path, got)
			}
		})
	}

	t.Run("caller text unchanged", func(t *testing.T) {
		for _, msg := range []string{
			"\n\n  leading and trailing blank lines\n\n\n",
			"## Result of this run\n\nWrite the result to `/elsewhere`.\n",
		} {
			got, err := b.MessageFile(port.MessageFileInput{Kind: agent.KindReviewer, Message: msg, RunDir: "/r/1", AllowedKinds: []string{"reviewer.done"}})
			if err != nil {
				t.Fatal(err)
			}
			if !strings.HasPrefix(string(got), msg) {
				t.Fatalf("caller text altered: %q", got)
			}
		}
	})
}

func TestMessageFileRejects(t *testing.T) {
	b := mustNew(t, stubKinds())
	ok := port.MessageFileInput{Kind: agent.KindEngineer, Message: "m", RunDir: "/r/1", AllowedKinds: []string{"engineer.done"}}
	cases := map[string]func(*port.MessageFileInput){
		"session kind":           func(in *port.MessageFileInput) { in.Kind = "nobody" },
		"message":                func(in *port.MessageFileInput) { in.Message = " \n\t" },
		"run directory relative": func(in *port.MessageFileInput) { in.RunDir = "r/1" },
		"run directory unclean":  func(in *port.MessageFileInput) { in.RunDir = "/r/../r/1" },
		"run directory trailing": func(in *port.MessageFileInput) { in.RunDir = "/r/1/" },
		"run directory empty":    func(in *port.MessageFileInput) { in.RunDir = "" },
		"no allowed kind":        func(in *port.MessageFileInput) { in.AllowedKinds = nil },
		"empty kind":             func(in *port.MessageFileInput) { in.AllowedKinds = []string{"engineer.done", ""} },
		"repeated kind":          func(in *port.MessageFileInput) { in.AllowedKinds = []string{"engineer.done", "engineer.done"} },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			in := ok
			mutate(&in)
			got, err := b.MessageFile(in)
			if !errors.Is(err, agent.ErrInvalidRequest) || got != nil {
				t.Fatalf("got %q, %v", got, err)
			}
		})
	}
}
