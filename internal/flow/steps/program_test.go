package steps

import (
	"bytes"
	"context"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/vislake/speed/pkg/config"

	"github.com/wangzw/deepflow/internal/stepkit"
)

// decodeAction returns an action that decodes its invocation into a request of step n
// through the runner's input and keeps it in *got.
func decodeAction(n Name, got *request) func(*runner) config.ClientAction {
	return func(r *runner) config.ClientAction {
		return func(_ context.Context, in config.Invocation) error {
			q := newRequest[n]()
			if err := r.input(in, q); err != nil {
				return err
			}
			*got = q
			return nil
		}
	}
}

// decoded returns the request *got points to as a value with empty lists as nil.
func decoded(got request) any {
	v := reflect.ValueOf(got).Elem()
	c := reflect.New(v.Type()).Elem()
	c.Set(v)
	for i := range c.NumField() {
		if f := c.Field(i); f.Kind() == reflect.Slice && f.Len() == 0 {
			f.Set(reflect.Zero(f.Type()))
		}
	}
	return c.Interface()
}

// TestArgsRoundTrip checks that every request goes through Args and the subcommand's own
// parsing unchanged, that a listed target with a comma, which the parsing would split, is
// refused by Validate, that a missing or invalid value gives a usage document naming the
// flag, and that an unknown flag or a value speed cannot parse gives no document.
func TestArgsRoundTrip(t *testing.T) {
	t.Parallel()

	requests := []request{VerifySubmissionRequest{Repo: repo, Worktree: worktree, Branch: "u", Start: commitA, NoCommits: true}}
	for _, c := range fullRequests() {
		requests = append(requests, c.q)
	}
	for _, q := range requests {
		n := q.step()
		t.Run(string(n), func(t *testing.T) {
			t.Parallel()
			if err := q.Validate(); err != nil {
				t.Fatalf("Validate: %v", err)
			}
			var got request
			run := runStep(t, nil, decodeAction(n, &got), q.Args()...)
			if run.code != 0 || run.stdout != "" {
				t.Fatalf("exit %d, stdout %q, stderr %q", run.code, run.stdout, run.stderr)
			}
			if !reflect.DeepEqual(decoded(got), q) {
				t.Fatalf("decoded %#v\nwant    %#v", decoded(got), q)
			}
		})
	}

	t.Run("listed target with a comma", func(t *testing.T) {
		t.Parallel()
		q := FetchRequest{Repo: repo, URL: httpsURL, Targets: []string{"main", "a,b"}}
		var got request
		runStep(t, nil, decodeAction(Fetch, &got), q.Args()...)
		if got == nil || !slices.Equal(got.(*FetchRequest).Targets, []string{"main", "a", "b"}) {
			t.Fatalf("decoded %#v, want the comma to split the value", got)
		}
		if err := q.Validate(); err == nil || !strings.Contains(err.Error(), "--target: value 2 ") {
			t.Fatalf("Validate = %v, want it to refuse the second target", err)
		}
		single := CheckTargetRequest{Repo: repo, URL: httpsURL, Target: "a,b"}
		if err := single.Validate(); err != nil {
			t.Fatalf("Validate of a single target with a comma: %v", err)
		}
	})

	t.Run("missing value", func(t *testing.T) {
		t.Parallel()
		for _, c := range fullRequests() {
			n := c.q.step()
			args := slices.DeleteFunc(c.q.Args(), func(a string) bool { return strings.HasPrefix(a, "--repo=") })
			run := runStep(t, nil, decodeAction(n, new(request)), args...)
			d := run.document(t, n)
			if run.code != int(stepkit.ExitStepError) || d.Reason != ReasonUsage || !strings.Contains(d.Detail, "--repo: missing") {
				t.Fatalf("%s without --repo: exit %d, document %+v", n, run.code, d)
			}
			if !strings.Contains(run.stderr, "--repo") {
				t.Fatalf("%s without --repo: stderr %q", n, run.stderr)
			}
		}
	})

	t.Run("invalid value", func(t *testing.T) {
		t.Parallel()
		args := append(fullRequests()[5].q.Args(), "--branch=x.lock")
		d := runStep(t, nil, decodeAction(WorktreeRemove, new(request)), args...).document(t, WorktreeRemove)
		if d.Reason != ReasonUsage || !strings.Contains(d.Detail, "--branch: ") {
			t.Fatalf("document %+v, want usage naming --branch", d)
		}
	})

	t.Run("refused command lines", func(t *testing.T) {
		t.Parallel()
		for _, args := range [][]string{
			append(fullRequests()[0].q.Args(), "--nope=1"),
			append(fullRequests()[4].q.Args()[:4], "--rebuild=maybe"),
		} {
			run := runStep(t, nil, nil, args...)
			if run.code != int(stepkit.ExitStepError) || run.stdout != "" {
				t.Fatalf("%q: exit %d, stdout %q", args, run.code, run.stdout)
			}
		}
	})
}

// TestSubcommands checks the registered list: the ten steps, each with a description and
// declaring the main clone, listed by the step program's list.
func TestSubcommands(t *testing.T) {
	t.Parallel()
	var stdout, stderr bytes.Buffer
	subs := Subcommands(&stdout, &stderr)
	var names []string
	for _, s := range subs {
		names = append(names, s.Name)
		if s.Spec.Short == "" || !Name(s.Name).DeclaresMainClone() {
			t.Errorf("%s: short %q", s.Name, s.Spec.Short)
		}
	}
	want := []string{
		"flow-check-target", "flow-fetch", "flow-checkout", "flow-worktree-create", "flow-worktree-check",
		"flow-worktree-remove", "flow-verify-submission", "flow-export-fix", "flow-change-size", "flow-ls-remote",
	}
	if !slices.Equal(names, want) {
		t.Fatalf("subcommands %q, want %q", names, want)
	}
	if code := stepkit.Main(context.Background(), subs, []string{"list"}, &stdout, &stderr); code != 0 {
		t.Fatalf("list: exit %d, stderr %q", code, stderr.String())
	}
	for _, s := range subs {
		if !strings.Contains(stdout.String(), s.Name+"\t"+s.Spec.Short+"\n") {
			t.Errorf("list output %q lacks %s", stdout.String(), s.Name)
		}
	}
}
