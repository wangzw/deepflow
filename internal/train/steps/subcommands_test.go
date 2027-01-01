package steps

import (
	"bytes"
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/stepkit"
)

// registered are the steps Subcommands lists; train-replay is not one of them.
var registered = []Name{BasicCheck, Drop, Fetch, Hold, Push, Restore, Sweep}

func mainWith(args ...string) stepRun {
	var stdout, stderr bytes.Buffer
	code := stepkit.Main(context.Background(), Subcommands(&stdout, &stderr), args, &stdout, &stderr)
	return stepRun{code: code, stdout: stdout.String(), stderr: stderr.String()}
}

// TestSubcommandsRegistered checks the list, that a step given nothing answers with a
// usage document, that an unknown flag gives no document, and that every step has help.
func TestSubcommandsRegistered(t *testing.T) {
	t.Run("list", func(t *testing.T) {
		run := mainWith("list")
		if run.code != int(stepkit.ExitOK) {
			t.Fatalf("list: exit %d, stderr %q", run.code, run.stderr)
		}
		var names []Name
		for _, line := range strings.Split(strings.TrimSuffix(run.stdout, "\n"), "\n") {
			name, short, ok := strings.Cut(line, "\t")
			if !ok || short == "" {
				t.Errorf("list line %q has no description", line)
			}
			names = append(names, Name(name))
		}
		if !slices.Equal(names, registered) {
			t.Errorf("list gives %v, want %v", names, registered)
		}
		if !slices.IsSorted(names) {
			t.Errorf("list %v is not sorted", names)
		}
	})

	for _, n := range registered {
		t.Run(string(n)+" without arguments", func(t *testing.T) {
			run := mainWith(string(n))
			if run.code != int(stepkit.ExitStepError) {
				t.Fatalf("exit %d, stdout %q, stderr %q, want %d", run.code, run.stdout, run.stderr, stepkit.ExitStepError)
			}
			assertError(t, run.document(t, n), ReasonUsage)
		})
		t.Run(string(n)+" unknown flag", func(t *testing.T) {
			run := mainWith(string(n), "--no-such-flag=1")
			if run.code != int(stepkit.ExitStepError) || run.stdout != "" {
				t.Errorf("exit %d, stdout %q, want %d and no document", run.code, run.stdout, stepkit.ExitStepError)
			}
			if _, err := Decode(n, run.code, []byte(run.stdout)); err == nil {
				t.Error("Decode accepted an unknown flag's output")
			}
		})
		t.Run(string(n)+" help", func(t *testing.T) {
			run := mainWith(string(n), "--help")
			if run.code != int(stepkit.ExitOK) {
				t.Errorf("exit %d, stderr %q, want 0", run.code, run.stderr)
			}
		})
	}

	t.Run("replay is not registered", func(t *testing.T) {
		run := mainWith(string(Replay))
		if run.code != int(stepkit.ExitStepError) || run.stdout != "" {
			t.Errorf("exit %d, stdout %q, want %d and no document", run.code, run.stdout, stepkit.ExitStepError)
		}
	})
}
