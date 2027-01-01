package results_test

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/agent/results"
	"github.com/wangzw/deepflow/internal/agent/results/kinds"
)

func TestAssistantReplyKind(t *testing.T) {
	expect, err := results.Expect{Kinds: []string{string(kinds.KindAssistantReply)}}.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	bin := filepath.Join(t.TempDir(), "deepflow-check-result")
	build := exec.Command("go", "build", "-o", bin, "github.com/wangzw/deepflow/cmd/deepflow-check-result")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("go build: %v\n%s", err, out)
	}

	cases := []struct {
		name     string
		file     string
		exit     int
		problems []string
	}{
		{"one reply", "valid.json", results.ExitValid, nil},
		{"no replies", "no-replies.json", results.ExitInvalid, []string{"/replies: "}},
		{"reply without text", "reply-missing-text.json", results.ExitInvalid, []string{"/replies/0/text: ", "text"}},
		{"other kind", "other-kind.json", results.ExitInvalid, []string{"/kind: ", "architect.reply_only"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			result, err := os.ReadFile(filepath.Join("testdata", "assistant", c.file))
			if err != nil {
				t.Fatal(err)
			}

			checked, err := results.Check([]string{string(kinds.KindAssistantReply)}, result)
			if c.exit == results.ExitValid {
				if err != nil {
					t.Fatalf("Check: %v", err)
				}
				reply, ok := checked.Value.(*kinds.AssistantReply)
				if !ok || checked.Kind != "assistant.reply" {
					t.Fatalf("Check = kind %q value %T, want assistant.reply *kinds.AssistantReply", checked.Kind, checked.Value)
				}
				want := []results.Reply{{To: "user", Text: "The build is green."}}
				if len(checked.Replies) != 1 || checked.Replies[0] != want[0] || len(reply.Replies) != 1 {
					t.Fatalf("replies = %+v, want %+v", checked.Replies, want)
				}
			} else {
				var invalid *results.InvalidError
				if !errors.As(err, &invalid) {
					t.Fatalf("Check error = %v, want *InvalidError", err)
				}
				reasons := strings.Join(invalid.Reasons(), "\n")
				for _, want := range c.problems {
					if !strings.Contains(reasons, want) {
						t.Errorf("reasons %q lack %q", reasons, want)
					}
				}
			}

			dir := t.TempDir()
			for name, content := range map[string][]byte{results.ExpectFile: expect, results.ResultFile: result} {
				if err := os.WriteFile(filepath.Join(dir, name), content, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			cmd := exec.Command(bin)
			cmd.Env = []string{results.RunDirEnv + "=" + dir}
			var stdout, stderr bytes.Buffer
			cmd.Stdout, cmd.Stderr = &stdout, &stderr
			code := 0
			if err := cmd.Run(); err != nil {
				var exit *exec.ExitError
				if !errors.As(err, &exit) {
					t.Fatal(err)
				}
				code = exit.ExitCode()
			}
			if code != c.exit {
				t.Fatalf("exit code = %d, want %d; stderr:\n%s", code, c.exit, stderr.String())
			}
			if c.exit == results.ExitValid {
				if stdout.String() != "ok assistant.reply\n" {
					t.Errorf("stdout = %q", stdout.String())
				}
				return
			}
			for _, want := range c.problems {
				if !strings.Contains(stderr.String(), want) {
					t.Errorf("stderr %q lacks %q", stderr.String(), want)
				}
			}
		})
	}
}
