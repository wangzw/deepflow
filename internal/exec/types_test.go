package exec_test

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
)

func validCreate() exec.CreateRequest {
	return exec.CreateRequest{
		Key:     "create-1",
		Project: ids.New[ids.ProjectID](),
		Kind:    exec.KindDedicated,
		Labels:  map[string]string{"role": "dev"},
		Declaration: exec.Declaration{
			Image:  "img:1",
			Mounts: []exec.Mount{{HostPath: "/srv/project"}, {HostPath: "/srv/cfg", ReadOnly: true}},
			Env:    map[string]string{"A_B1": "x"},
		},
	}
}

func validStart() exec.StartRequest {
	return exec.StartRequest{
		Sandbox:     exec.ByID(ids.New[ids.SandboxID]()),
		Key:         "start-1",
		Origin:      "run-1",
		Argv:        []string{"go", "test"},
		Dir:         "/srv/project",
		Env:         map[string]string{"X": "1"},
		Credentials: []string{"TOKEN_A", "TOKEN_B"},
		Timeout:     time.Minute,
		MainClone:   "/srv/project",
	}
}

type mutation[T any] struct {
	name   string
	mutate func(*T)
	want   string
}

func runMutations[T interface{ Validate() error }](t *testing.T, valid func() T, cases []mutation[T]) {
	t.Helper()
	if err := valid().Validate(); err != nil {
		t.Fatalf("valid request: %v", err)
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := valid()
			tc.mutate(&r)
			err := r.Validate()
			if !errors.Is(err, exec.ErrInvalidRequest) {
				t.Fatalf("got %v, want ErrInvalidRequest", err)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got %q, want it to name %q", err, tc.want)
			}
		})
	}
}

func TestValidateCreateRequest(t *testing.T) {
	runMutations(t, validCreate, []mutation[exec.CreateRequest]{
		{"empty key", func(r *exec.CreateRequest) { r.Key = "" }, "Key"},
		{"bad project", func(r *exec.CreateRequest) { r.Project = "p" }, "Project"},
		{"unknown kind", func(r *exec.CreateRequest) { r.Kind = "x" }, "Kind"},
		{"dedicated without project", func(r *exec.CreateRequest) { r.Project = "" }, "needs a project"},
		{"empty image", func(r *exec.CreateRequest) { r.Declaration.Image = "" }, "Image"},
		{"empty label key", func(r *exec.CreateRequest) { r.Labels[""] = "v" }, "label key"},
		{"relative mount", func(r *exec.CreateRequest) { r.Declaration.Mounts[0].HostPath = "srv" }, "absolute"},
		{"unclean mount", func(r *exec.CreateRequest) { r.Declaration.Mounts[0].HostPath = "/srv/../x" }, "clean"},
		{"duplicate mount", func(r *exec.CreateRequest) { r.Declaration.Mounts[1].HostPath = "/srv/project" }, "twice"},
		{"root mount", func(r *exec.CreateRequest) { r.Declaration.Mounts[0].HostPath = "/" }, "root directory"},
		{"program dir mount", func(r *exec.CreateRequest) { r.Declaration.Mounts[0].HostPath = exec.ProgramDir }, "overlaps"},
		{"inside program dir", func(r *exec.CreateRequest) { r.Declaration.Mounts[0].HostPath = exec.ProgramBinDir }, "overlaps"},
		{"parent of program dir", func(r *exec.CreateRequest) { r.Declaration.Mounts[0].HostPath = "/opt" }, "overlaps"},
		{"bad env key", func(r *exec.CreateRequest) { r.Declaration.Env["1A"] = "secret-value" }, "1A"},
	})

	t.Run("session without project", func(t *testing.T) {
		r := validCreate()
		r.Kind, r.Project = exec.KindSession, ""
		if err := r.Validate(); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("sibling of program dir", func(t *testing.T) {
		r := validCreate()
		r.Declaration.Mounts[0].HostPath = "/opt/deepflow2"
		if err := r.Validate(); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("all problems and no value", func(t *testing.T) {
		r := validCreate()
		r.Key, r.Declaration.Image = "", ""
		r.Declaration.Env["bad-key"] = "secret-value"
		err := r.Validate()
		for _, want := range []string{"Key", "Image", "bad-key"} {
			if err == nil || !strings.Contains(err.Error(), want) {
				t.Fatalf("got %v, want %q named", err, want)
			}
		}
		if strings.Contains(err.Error(), "secret-value") {
			t.Fatalf("message holds an environment value: %v", err)
		}
	})
}

func TestValidateStartRequest(t *testing.T) {
	runMutations(t, validStart, []mutation[exec.StartRequest]{
		{"no sandbox", func(r *exec.StartRequest) { r.Sandbox = exec.SandboxRef{} }, "Sandbox"},
		{"both refs", func(r *exec.StartRequest) { r.Sandbox.DedicatedOf = ids.New[ids.ProjectID]() }, "both"},
		{"bad sandbox id", func(r *exec.StartRequest) { r.Sandbox = exec.ByID("x") }, "Sandbox.ID"},
		{"empty key", func(r *exec.StartRequest) { r.Key = "" }, "Key"},
		{"empty origin", func(r *exec.StartRequest) { r.Origin = "" }, "Origin"},
		{"no argv", func(r *exec.StartRequest) { r.Argv = nil }, "Argv"},
		{"empty argv0", func(r *exec.StartRequest) { r.Argv = []string{"", "x"} }, "Argv"},
		{"empty dir", func(r *exec.StartRequest) { r.Dir = "" }, "Dir"},
		{"relative dir", func(r *exec.StartRequest) { r.Dir = "a/b" }, "Dir"},
		{"unclean dir", func(r *exec.StartRequest) { r.Dir = "/a//b" }, "Dir"},
		{"bad env key", func(r *exec.StartRequest) { r.Env["A=B"] = "secret-value" }, "A=B"},
		{"bad credential name", func(r *exec.StartRequest) { r.Credentials[0] = "a-b" }, "Credentials[0]"},
		{"duplicate credential", func(r *exec.StartRequest) { r.Credentials[1] = "TOKEN_A" }, "twice"},
		{"negative timeout", func(r *exec.StartRequest) { r.Timeout = -1 }, "Timeout"},
		{"relative main clone", func(r *exec.StartRequest) { r.MainClone = "x" }, "MainClone"},
		{"unclean main clone", func(r *exec.StartRequest) { r.MainClone = "/x/" }, "MainClone"},
	})

	t.Run("zero optional fields", func(t *testing.T) {
		r := validStart()
		r.Timeout, r.MainClone, r.Credentials, r.Env = 0, "", nil, nil
		r.Sandbox = exec.DedicatedOf(ids.New[ids.ProjectID]())
		if err := r.Validate(); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("message holds no env value", func(t *testing.T) {
		r := validStart()
		r.Env["A=B"] = "secret-value"
		if err := r.Validate(); err == nil || strings.Contains(err.Error(), "secret-value") {
			t.Fatalf("got %v", err)
		}
	})
}

func TestValidateFileRef(t *testing.T) {
	valid := func() exec.FileRef {
		return exec.FileRef{Project: ids.New[ids.ProjectID](), Path: "docs/a.md"}
	}
	runMutations(t, valid, []mutation[exec.FileRef]{
		{"bad project", func(r *exec.FileRef) { r.Project = "p" }, "Project"},
		{"absolute", func(r *exec.FileRef) { r.Path = "/etc/passwd" }, "relative"},
		{"unclean", func(r *exec.FileRef) { r.Path = "a//b" }, "clean"},
		{"parent element", func(r *exec.FileRef) { r.Path = ".." }, ".."},
		{"leading parent", func(r *exec.FileRef) { r.Path = "../x" }, ".."},
		{"dot", func(r *exec.FileRef) { r.Path = "." }, "empty path"},
		{"nul", func(r *exec.FileRef) { r.Path = "a\x00b" }, "NUL"},
	})
	for _, r := range []exec.FileRef{{}, {Path: "x"}, {Project: ids.New[ids.ProjectID]()}} {
		if err := r.Validate(); err != nil {
			t.Errorf("%+v: %v", r, err)
		}
	}
}

func TestValidateQueries(t *testing.T) {
	t.Run("SandboxRef", func(t *testing.T) {
		pid := ids.New[ids.ProjectID]()
		sid := ids.New[ids.SandboxID]()
		for _, r := range []exec.SandboxRef{exec.ByID(sid), exec.DedicatedOf(pid)} {
			if err := r.Validate(); err != nil {
				t.Errorf("%+v: %v", r, err)
			}
		}
		for name, r := range map[string]exec.SandboxRef{
			"unset": {}, "both": {ID: sid, DedicatedOf: pid}, "bad id": exec.ByID("x"), "bad project": exec.DedicatedOf("x"),
		} {
			if err := r.Validate(); !errors.Is(err, exec.ErrInvalidRequest) {
				t.Errorf("%s: got %v", name, err)
			}
		}
	})
	t.Run("ListQuery", func(t *testing.T) {
		runMutations(t, func() exec.ListQuery {
			return exec.ListQuery{Project: ids.New[ids.ProjectID](), Labels: map[string]string{"a": "b"}}
		}, []mutation[exec.ListQuery]{
			{"bad project", func(q *exec.ListQuery) { q.Project = "p" }, "Project"},
			{"empty label key", func(q *exec.ListQuery) { q.Labels[""] = "x" }, "label key"},
		})
		if err := (exec.ListQuery{}).Validate(); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("CommandQuery", func(t *testing.T) {
		runMutations(t, func() exec.CommandQuery {
			return exec.CommandQuery{State: exec.CommandRunning, Limit: 5, After: ids.New[ids.CommandID]()}
		}, []mutation[exec.CommandQuery]{
			{"unknown state", func(q *exec.CommandQuery) { q.State = "x" }, "State"},
			{"negative limit", func(q *exec.CommandQuery) { q.Limit = -1 }, "Limit"},
			{"bad after", func(q *exec.CommandQuery) { q.After = "x" }, "After"},
		})
		if err := (exec.CommandQuery{}).Validate(); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("UseQuery", func(t *testing.T) {
		now := time.Now()
		runMutations(t, func() exec.UseQuery {
			return exec.UseQuery{Since: now.Add(-time.Hour), Until: now, Limit: 10}
		}, []mutation[exec.UseQuery]{
			{"negative limit", func(q *exec.UseQuery) { q.Limit = -1 }, "Limit"},
			{"since after until", func(q *exec.UseQuery) { q.Since = now.Add(time.Hour) }, "Since"},
		})
		for _, q := range []exec.UseQuery{{}, {Since: now}, {Until: now}, {Since: now, Until: now}} {
			if err := q.Validate(); err != nil {
				t.Errorf("%+v: %v", q, err)
			}
		}
	})
}

func TestCheckVariableName(t *testing.T) {
	for _, n := range []string{"A", "a", "_", "_1", "PATH", "Ab_9", "x9"} {
		if err := exec.CheckVariableName(n); err != nil {
			t.Errorf("%q: %v", n, err)
		}
	}
	for _, n := range []string{"", "1A", "a-b", "a b", "a=b", "a.b", "é", "a\x00"} {
		err := exec.CheckVariableName(n)
		var bad *exec.BadNameError
		if !errors.Is(err, exec.ErrBadName) || !errors.As(err, &bad) || bad.Reason != exec.NameSyntax || bad.Name != n {
			t.Errorf("%q: got %v", n, err)
		}
	}
}

func TestConstants(t *testing.T) {
	if exec.ProgramDir != "/opt/deepflow" || exec.ProgramBinDir != "/opt/deepflow/bin" {
		t.Fatal("program paths")
	}
	strs := [][2]string{
		{string(exec.KindSession), "session"},
		{string(exec.KindDedicated), "dedicated"},
		{string(exec.SandboxRunning), "running"},
		{string(exec.SandboxSuspended), "suspended"},
		{string(exec.SandboxDestroyed), "destroyed"},
		{string(exec.RecordValid), "valid"},
		{string(exec.RecordDestroyed), "destroyed"},
		{string(exec.RecordNone), "none"},
		{string(exec.CommandQueued), "queued"},
		{string(exec.CommandStarting), "starting"},
		{string(exec.CommandRunning), "running"},
		{string(exec.CommandFinished), "finished"},
		{string(exec.EndExited), "exited"},
		{string(exec.EndTimeout), "timeout"},
		{string(exec.EndCancelled), "cancelled"},
		{string(exec.EndSandboxDestroyed), "sandbox-destroyed"},
		{string(exec.EndLost), "lost"},
		{string(exec.Stdout), "stdout"},
		{string(exec.Stderr), "stderr"},
		{string(exec.MissingAbsent), "absent"},
		{string(exec.MissingUnreadable), "unreadable"},
		{string(exec.MissingUnavailable), "unavailable"},
		{string(exec.Written), "written"},
		{string(exec.NotWritten), "not-written"},
		{string(exec.WriteUnknown), "unknown"},
		{string(exec.UseToken), "token"},
		{string(exec.UseSignature), "signature"},
		{string(exec.UseSucceeded), "success"},
		{string(exec.UseNoCredential), "no-credential"},
		{string(exec.UseFailed), "failed"},
		{string(exec.NotStartedSuspended), "sandbox-suspended"},
		{string(exec.NotStartedDestroyed), "sandbox-destroyed"},
		{string(exec.NotStartedCredentials), "credentials-missing"},
		{string(exec.StepTools), "tools"},
		{string(exec.StepDelivery), "delivery"},
		{string(exec.DirInvalid), "invalid"},
		{string(exec.DirMissing), "missing"},
		{string(exec.DirSymlink), "symlink"},
		{string(exec.DirOutside), "outside"},
		{string(exec.DirService), "service"},
		{string(exec.NameSyntax), "syntax"},
		{string(exec.NameReserved), "reserved"},
	}
	for _, p := range strs {
		if p[0] != p[1] {
			t.Errorf("constant is %q, want %q", p[0], p[1])
		}
	}
}
