package steps

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/config"

	"github.com/wangzw/deepflow/internal/stepkit"
)

var (
	commitA = strings.Repeat("a1", 20)
	commitB = strings.Repeat("b2", 20)
	commitC = strings.Repeat("c3", 32)
	commitD = strings.Repeat("d4", 20)
	commitE = strings.Repeat("e5", 20)
)

// newRequests gives each step an empty request.
var newRequests = map[Name]func() request{
	Fetch:      func() request { return &FetchRequest{} },
	Replay:     func() request { return &ReplayRequest{} },
	BasicCheck: func() request { return &BasicCheckRequest{} },
	Restore:    func() request { return &RestoreRequest{} },
	Push:       func() request { return &PushRequest{} },
	Hold:       func() request { return &HoldRequest{} },
	Drop:       func() request { return &DropRequest{} },
	Sweep:      func() request { return &SweepRequest{} },
}

// fullRequests returns a valid request of every step with every field set.
func fullRequests() []request {
	return []request{
		&FetchRequest{Repo: "/srv/p/main", URL: "https://git.example.invalid/o/r.git", Target: "release/1.0", Build: "b-1"},
		&ReplayRequest{
			Repo: "/srv/p/main", Location: "/srv/p/main/worktrees/unit", Build: "3f2b8c1e-9d4a-4e6f-8b7c-1a2d3e4f5a6b",
			Base: commitA, Start: commitB, End: commitC,
			CommitterName: "Merge Train", CommitterEmail: "train@example.invalid",
			CommitterTime: time.Unix(1767225600, 0).UTC(),
			FixedBase:     commitA, FixedTip: commitD, Fixes: []string{commitE, commitD},
		},
		&BasicCheckRequest{
			Location: "/srv/p/main/worktrees/unit", Build: "b-1", Commit: commitA,
			Command: "--version; echo \"a, b\" 'c,d'\nmake check --flag=1",
		},
		&RestoreRequest{Location: "/srv/p/main/worktrees/unit", Build: "b-1"},
		&PushRequest{Repo: "/srv/p/main", URL: "git@git.example.invalid:o/r.git", Commit: commitC, Branch: SegmentBranch("b-1"), Build: "b-1"},
		&HoldRequest{Repo: "/srv/p/main", Entry: "e-1", Commit: commitD},
		&DropRequest{Repo: "/srv/p/main", Builds: []string{"b-1", "b-2"}, Entries: []string{"e-1"}},
		&SweepRequest{Repo: "/srv/p/main", KeepBuilds: []string{"b-1", "b-2"}, KeepEntries: []string{"e-1", "e-2"}},
	}
}

// fullRequest returns the full request of step n.
func fullRequest(n Name) request {
	i := slices.IndexFunc(fullRequests(), func(q request) bool { return q.step() == n })
	return fullRequests()[i]
}

// normalized returns a copy of q with empty lists as nil.
func normalized(q request) any {
	v := reflect.ValueOf(q).Elem()
	c := reflect.New(v.Type()).Elem()
	c.Set(v)
	for i := range c.NumField() {
		if f := c.Field(i); f.Kind() == reflect.Slice && f.Len() == 0 {
			f.Set(reflect.Zero(f.Type()))
		}
	}
	return c.Interface()
}

// decodeAction returns an action that decodes its invocation into a request of step n
// and keeps it in *got.
func decodeAction(n Name, got *request) func(*runner) config.ClientAction {
	return func(r *runner) config.ClientAction {
		return func(_ context.Context, in config.Invocation) error {
			q := newRequests[n]()
			if err := r.input(in, q); err != nil {
				return err
			}
			*got = q
			return nil
		}
	}
}

// withoutFlag returns args without the arguments of flag.
func withoutFlag(args []string, flag string) []string {
	return slices.DeleteFunc(slices.Clone(args), func(a string) bool { return strings.HasPrefix(a, "--"+flag+"=") })
}

// TestArgsRoundTrip checks that every request goes through Args and the subcommand's own
// parsing unchanged, that Validate names every invalid field, that a missing or invalid
// value gives a usage document, and that an unknown flag gives no document.
func TestArgsRoundTrip(t *testing.T) {
	t.Parallel()

	for _, q := range fullRequests() {
		n := q.step()
		t.Run(string(n), func(t *testing.T) {
			t.Parallel()
			if err := q.Validate(); err != nil {
				t.Fatalf("Validate: %v", err)
			}
			args := q.Args()
			if args[0] != string(n) {
				t.Fatalf("Args()[0] = %q", args[0])
			}
			for _, a := range args[1:] {
				if !strings.HasPrefix(a, "--") || !strings.Contains(a, "=") {
					t.Fatalf("argument %q is not --name=value", a)
				}
			}
			var got request
			run := runStep(t, nil, decodeAction(n, &got), args...)
			if run.code != 0 || run.stdout != "" {
				t.Fatalf("exit %d, stdout %q, stderr %q", run.code, run.stdout, run.stderr)
			}
			if !reflect.DeepEqual(normalized(got), normalized(q)) {
				t.Fatalf("decoded %#v\nwant    %#v", got, q)
			}
		})
	}

	t.Run("repeated and special values", func(t *testing.T) {
		t.Parallel()
		replay := fullRequests()[1].Args()
		for _, want := range []string{"--fix=" + commitE, "--fix=" + commitD, "--range=" + commitB + ".." + commitC, "--committer-date=1767225600"} {
			if !slices.Contains(replay, want) {
				t.Errorf("replay arguments %q lack %q", replay, want)
			}
		}
		sweep := fullRequests()[7].Args()
		if got := slices.Index(sweep, "--keep-build=b-2") - slices.Index(sweep, "--keep-build=b-1"); got != 1 {
			t.Errorf("sweep arguments %q do not keep the list order", sweep)
		}
		if empty := (FetchRequest{Repo: "/r", URL: "file:///x", Target: "main"}).Args(); slices.ContainsFunc(empty, func(a string) bool { return strings.HasPrefix(a, "--build") }) {
			t.Errorf("an unset build gives an argument: %q", empty)
		}
	})

	invalid := []struct {
		step   Name
		name   string
		mutate func(request)
		flag   string
	}{
		{Fetch, "fetch repo relative", func(q request) { q.(*FetchRequest).Repo = "srv/main" }, "repo"},
		{Fetch, "fetch repo unclean", func(q request) { q.(*FetchRequest).Repo = "/srv/../main" }, "repo"},
		{Fetch, "fetch url missing", func(q request) { q.(*FetchRequest).URL = "" }, "url"},
		{Fetch, "fetch url transport", func(q request) { q.(*FetchRequest).URL = "http://user:secret@h/r" }, "url"},
		{Fetch, "fetch url helper", func(q request) { q.(*FetchRequest).URL = "ext::sh -c secret" }, "url"},
		{Fetch, "fetch target", func(q request) { q.(*FetchRequest).Target = "a..b" }, "target"},
		{Fetch, "fetch build", func(q request) { q.(*FetchRequest).Build = "-b" }, "build"},
		{Replay, "replay location", func(q request) { q.(*ReplayRequest).Location = "" }, "location"},
		{Replay, "replay build missing", func(q request) { q.(*ReplayRequest).Build = "" }, "build"},
		{Replay, "replay base", func(q request) { q.(*ReplayRequest).Base = strings.ToUpper(commitA) }, "base"},
		{Replay, "replay start", func(q request) { q.(*ReplayRequest).Start = commitA[:39] }, "range"},
		{Replay, "replay end", func(q request) { q.(*ReplayRequest).End = "" }, "range"},
		{Replay, "replay committer name", func(q request) { q.(*ReplayRequest).CommitterName = "A <b>" }, "committer-name"},
		{Replay, "replay committer email", func(q request) { q.(*ReplayRequest).CommitterEmail = "a@b\nc" }, "committer-email"},
		{Replay, "replay committer date missing", func(q request) { q.(*ReplayRequest).CommitterTime = time.Time{} }, "committer-date"},
		{Replay, "replay committer date before the epoch", func(q request) { q.(*ReplayRequest).CommitterTime = time.Unix(-1, 0) }, "committer-date"},
		{Replay, "replay fixed tip alone", func(q request) { q.(*ReplayRequest).FixedBase = "" }, "fixed-base"},
		{Replay, "replay fixed base alone", func(q request) { q.(*ReplayRequest).FixedTip = "" }, "fixed-tip"},
		{Replay, "replay fix without fixed segment", func(q request) {
			r := q.(*ReplayRequest)
			r.FixedBase, r.FixedTip = "", ""
		}, "fix"},
		{Replay, "replay fix", func(q request) { q.(*ReplayRequest).Fixes[1] = "HEAD" }, "fix"},
		{BasicCheck, "basic check command", func(q request) { q.(*BasicCheckRequest).Command = "" }, "command"},
		{BasicCheck, "basic check commit", func(q request) { q.(*BasicCheckRequest).Commit = "" }, "commit"},
		{BasicCheck, "basic check build", func(q request) { q.(*BasicCheckRequest).Build = "b/1" }, "build"},
		{Restore, "restore location", func(q request) { q.(*RestoreRequest).Location = "/a/b/" }, "location"},
		{Restore, "restore build", func(q request) { q.(*RestoreRequest).Build = "" }, "build"},
		{Push, "push branch", func(q request) { q.(*PushRequest).Branch = "x.lock" }, "branch"},
		{Push, "push commit", func(q request) { q.(*PushRequest).Commit = commitA + "0" }, "commit"},
		{Push, "push url", func(q request) { q.(*PushRequest).URL = "-oProxyCommand=x:r" }, "url"},
		{Hold, "hold entry", func(q request) { q.(*HoldRequest).Entry = "" }, "entry"},
		{Hold, "hold commit", func(q request) { q.(*HoldRequest).Commit = "abc" }, "commit"},
		{Drop, "drop nothing", func(q request) {
			d := q.(*DropRequest)
			d.Builds, d.Entries = nil, nil
		}, "build"},
		{Drop, "drop entry", func(q request) { q.(*DropRequest).Entries = []string{"e.lock"} }, "entry"},
		{Sweep, "sweep keep build", func(q request) { q.(*SweepRequest).KeepBuilds = []string{"b-1", "a/b"} }, "keep-build"},
		{Sweep, "sweep keep entry", func(q request) { q.(*SweepRequest).KeepEntries = []string{"-e"} }, "keep-entry"},
		{Sweep, "sweep repo", func(q request) { q.(*SweepRequest).Repo = "" }, "repo"},
	}
	for _, c := range invalid {
		t.Run("invalid "+c.name, func(t *testing.T) {
			t.Parallel()
			q := fullRequest(c.step)
			c.mutate(q)
			err := q.Validate()
			if err == nil || !strings.Contains(err.Error(), "--"+c.flag+":") {
				t.Fatalf("Validate = %v, want it to name --%s", err, c.flag)
			}
			if strings.Contains(err.Error(), "secret") {
				t.Fatalf("Validate = %v, which holds a value", err)
			}
			run := runStep(t, nil, decodeAction(q.step(), new(request)), q.Args()...)
			d := run.document(t, q.step())
			if d.Reason != ReasonUsage || !strings.Contains(d.Detail, "--"+c.flag+":") || strings.Contains(run.stdout, "secret") {
				t.Fatalf("document %+v, want usage naming --%s without values", d, c.flag)
			}
		})
	}

	t.Run("every missing field named", func(t *testing.T) {
		t.Parallel()
		want := map[Name][]string{
			Fetch:      {"repo", "url", "target"},
			Replay:     {"repo", "location", "build", "base", "range", "committer-name", "committer-email", "committer-date"},
			BasicCheck: {"location", "build", "commit", "command"},
			Restore:    {"location", "build"},
			Push:       {"repo", "url", "commit", "branch"},
			Hold:       {"repo", "entry", "commit"},
			Drop:       {"repo", "build"},
			Sweep:      {"repo"},
		}
		for n, flags := range want {
			err := newRequests[n]().Validate()
			if err == nil {
				t.Fatalf("%s: an empty request validates", n)
			}
			for _, flag := range flags {
				if !strings.Contains(err.Error(), "--"+flag+": missing") && !strings.Contains(err.Error(), "--"+flag+": neither") {
					t.Errorf("%s: %v does not name --%s", n, err, flag)
				}
			}
		}
	})

	t.Run("missing value", func(t *testing.T) {
		t.Parallel()
		for _, q := range fullRequests() {
			n := q.step()
			args := q.Args()
			flag := strings.TrimPrefix(strings.SplitN(args[1], "=", 2)[0], "--")
			run := runStep(t, nil, decodeAction(n, new(request)), withoutFlag(args, flag)...)
			if run.code != int(stepkit.ExitStepError) {
				t.Fatalf("%s without --%s: exit %d", n, flag, run.code)
			}
			d := run.document(t, n)
			if d.Reason != ReasonUsage || !strings.Contains(d.Detail, "--"+flag+": missing") {
				t.Fatalf("%s without --%s: document %+v", n, flag, d)
			}
			if !strings.Contains(run.stderr, "--"+flag) {
				t.Fatalf("%s without --%s: stderr %q", n, flag, run.stderr)
			}
			if wantBuild := q.buildID(); d.Build != wantBuild {
				t.Fatalf("%s: build %q, want %q", n, d.Build, wantBuild)
			}
		}
	})

	t.Run("values that do not convert", func(t *testing.T) {
		t.Parallel()
		args := fullRequests()[1].Args()
		for flag, value := range map[string]string{"range": commitB, "committer-date": "soon"} {
			bad := append(withoutFlag(args, flag), "--"+flag+"="+value)
			d := runStep(t, nil, decodeAction(Replay, new(request)), bad...).document(t, Replay)
			if d.Reason != ReasonUsage || strings.Count(d.Detail, "--"+flag+":") != 1 {
				t.Fatalf("--%s=%s: document %+v, want usage naming it once", flag, value, d)
			}
		}
	})

	t.Run("unknown flag", func(t *testing.T) {
		t.Parallel()
		for _, q := range fullRequests() {
			run := runStep(t, nil, decodeAction(q.step(), new(request)), append(q.Args(), "--nope=1")...)
			if run.code != int(stepkit.ExitStepError) || run.stdout != "" {
				t.Fatalf("%s: exit %d, stdout %q", q.step(), run.code, run.stdout)
			}
		}
	})
}

// TestRunnerGitFailed checks the error document of a failed git call: stepkit's refusal
// of the repository's configuration gives unsafe-config with the keys, any other failure
// the given reason, with the failure on the step's standard error and not in the document.
func TestRunnerGitFailed(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.git(f.decoy, "config", "filter.x.clean", "secret-program")

	var stdout, stderr bytes.Buffer
	r := &runner{stdout: &stdout, stderr: &stderr, env: f.env}
	g, err := r.newGit("")
	if err != nil {
		t.Fatal(err)
	}
	_, err = g.Run(context.Background(), f.decoy, "rev-parse", "HEAD")
	if !errors.Is(err, stepkit.ErrUnsafeConfig) {
		t.Fatalf("rev-parse in a refused repository: %v", err)
	}
	err = r.gitFailed(Hold, "", err, ReasonObjectError, "commit not found")
	d, decodeErr := Decode(Hold, int(stepkit.ExitCodeOf(err)), stdout.Bytes())
	if decodeErr != nil || d.Reason != ReasonUnsafeConfig || !strings.Contains(d.Detail, "filter.x.clean") || strings.Contains(d.Detail, "secret") {
		t.Fatalf("document %+v (%v), want unsafe-config naming the key only", d, decodeErr)
	}

	stdout.Reset()
	_, err = g.Run(context.Background(), f.loc, "rev-parse", "--verify", "--end-of-options", "nosuch-ref")
	var gitErr *stepkit.GitError
	if !errors.As(err, &gitErr) {
		t.Fatalf("rev-parse of a missing ref: %v", err)
	}
	err = r.gitFailed(Hold, "", err, ReasonObjectError, "commit not found")
	d, decodeErr = Decode(Hold, int(stepkit.ExitCodeOf(err)), stdout.Bytes())
	if decodeErr != nil || d.Reason != ReasonObjectError || d.Detail != "commit not found" {
		t.Fatalf("document %+v (%v), want object-error with the step's detail", d, decodeErr)
	}
	if !strings.Contains(stderr.String(), "rev-parse") {
		t.Fatalf("stderr %q lacks the failed git call", stderr.String())
	}

	missing := &runner{stdout: &stdout, stderr: &stderr, env: f.env, git: f.root + "/no-git"}
	g, err = missing.newGit("")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := g.Run(context.Background(), f.loc, "status"); err == nil {
		t.Fatal("a runner with a missing git executable ran git")
	}
}
