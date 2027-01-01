package lifecycle

import (
	"context"
	"errors"
	"maps"
	"reflect"
	"slices"
	"testing"

	"github.com/vislake/speed/pkg/sandbox"

	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/internal/port"
)

// newServiceWith returns a Service over h's ports with extra mount sources added.
func newServiceWith(t *testing.T, h *harness, extra ...exec.MountSource) *Service {
	t.Helper()
	cfg := h.cfg
	cfg.MountSources = append(slices.Clone(cfg.MountSources), extra...)
	svc, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return svc
}

func testRecord(mounts ...exec.Mount) SandboxRecord {
	return SandboxRecord{
		ID:      "sb-1",
		Key:     "key-1",
		Project: "p1",
		Kind:    exec.KindSession,
		Labels:  map[string]string{"session": "s1"},
		Declaration: exec.Declaration{
			Image:  "registry.example/dev:1",
			Mounts: mounts,
			Env:    map[string]string{"GOCACHE": "/srv/projects/p1/.workflow/go-cache"},
		},
		State: StateCreating,
	}
}

// TestBackendDeclaration checks how a sandbox record becomes the sandbox module's declaration:
// mounts by mount source, the program mount, identity, environment, outward calls, the absent
// limits and Tools.Declare applied last.
func TestBackendDeclaration(t *testing.T) {
	programMount := sandbox.Mount{Source: "programs", Target: exec.ProgramDir, ReadOnly: true}

	t.Run("mounts by source", func(t *testing.T) {
		h := newHarness(t)
		svc := newServiceWith(t, h,
			exec.MountSource{Name: "_service", Root: "/srv/service"},
			exec.MountSource{Name: "outer", Root: "/srv/nest"},
			exec.MountSource{Name: "inner", Root: "/srv/nest/in"},
		)
		rec := testRecord(
			exec.Mount{HostPath: "/srv/projects/p1"},
			exec.Mount{HostPath: "/srv/projects/.memory/p1"},
			exec.Mount{HostPath: "/srv/service", ReadOnly: true},
			exec.Mount{HostPath: "/srv/nest/in/x"},
			exec.Mount{HostPath: "/srv/nest/in"},
			exec.Mount{HostPath: "/srv/nest/inner-not"},
		)
		d, err := svc.declaration(rec, 1, port.Prepared{})
		if err != nil {
			t.Fatalf("declaration: %v", err)
		}
		want := []sandbox.Mount{
			{Source: "projects", SubPath: "p1", Target: "/srv/projects/p1"},
			{Source: "projects", SubPath: ".memory/p1", Target: "/srv/projects/.memory/p1"},
			{Source: "_service", Target: "/srv/service", ReadOnly: true},
			{Source: "inner", SubPath: "x", Target: "/srv/nest/in/x"},
			{Source: "inner", Target: "/srv/nest/in"},
			{Source: "outer", SubPath: "inner-not", Target: "/srv/nest/inner-not"},
			programMount,
		}
		if !slices.Equal(d.Mounts, want) {
			t.Fatalf("mounts = %+v, want %+v", d.Mounts, want)
		}
	})

	t.Run("fields", func(t *testing.T) {
		h := newHarness(t)
		rec := testRecord(exec.Mount{HostPath: "/srv/projects/p1"})
		for _, calls := range []bool{false, true} {
			d, err := h.svc.declaration(rec, 3, port.Prepared{Calls: calls})
			if err != nil {
				t.Fatalf("declaration: %v", err)
			}
			if d.Calls != calls {
				t.Errorf("Calls = %v, want %v", d.Calls, calls)
			}
			if d.Image != rec.Declaration.Image || d.User != (sandbox.User{UID: 1000, GID: 1000}) {
				t.Errorf("image, user = %q, %+v", d.Image, d.User)
			}
			if d.IdempotencyKey != backendKey(rec.ID, 3) {
				t.Errorf("key = %q, want %q", d.IdempotencyKey, backendKey(rec.ID, 3))
			}
			if !maps.Equal(d.Env, rec.Declaration.Env) {
				t.Errorf("env = %v, want %v", d.Env, rec.Declaration.Env)
			}
			if _, ok := d.Env["PATH"]; ok {
				t.Errorf("env sets PATH: %v", d.Env)
			}
			if !maps.Equal(d.Labels, backendLabels(rec)) {
				t.Errorf("labels = %v, want %v", d.Labels, backendLabels(rec))
			}
			if d.Limits != (sandbox.Limits{}) || d.Ports != nil || d.Isolated || !reflect.DeepEqual(d.Preparation, sandbox.Preparation{}) {
				t.Errorf("limits, ports, isolation or preparation set: %+v", d)
			}
		}
	})

	t.Run("no caller mounts", func(t *testing.T) {
		h := newHarness(t)
		rec := testRecord()
		rec.Project, rec.Declaration.Env = "", nil
		d, err := h.svc.declaration(rec, 1, port.Prepared{})
		if err != nil {
			t.Fatalf("declaration: %v", err)
		}
		if !slices.Equal(d.Mounts, []sandbox.Mount{programMount}) || d.Env != nil {
			t.Fatalf("mounts, env = %+v, %v", d.Mounts, d.Env)
		}
	})

	t.Run("host path in no source", func(t *testing.T) {
		h := newHarness(t)
		rec := testRecord(exec.Mount{HostPath: "/srv/projects/p1"}, exec.Mount{HostPath: "/srv/projectsx/p2"})
		_, err := h.svc.declaration(rec, 1, port.Prepared{})
		var rejected *exec.MountRejectedError
		if !errors.As(err, &rejected) || rejected.Dir != "/srv/projectsx/p2" {
			t.Fatalf("err = %v, want *MountRejectedError for /srv/projectsx/p2", err)
		}
		if calls := h.tools.all(); len(calls) != 0 {
			t.Fatalf("tools calls = %v, want none", calls)
		}
		if got, _ := h.sandbox.List(h.ctx(), sandbox.ListQuery{}); len(got) != 0 {
			t.Fatalf("backend sandboxes = %v, want none", got)
		}
	})

	t.Run("tools declare last", func(t *testing.T) {
		h := newHarness(t)
		rec := testRecord(exec.Mount{HostPath: "/srv/projects/p1"})
		var seen sandbox.Declaration
		h.tools.declare = func(d *sandbox.Declaration) {
			seen = *d
			seen.Mounts = slices.Clone(d.Mounts)
			if d.Env == nil {
				d.Env = map[string]string{}
			}
			d.Env["SSL_CERT_FILE"] = exec.ProgramDir + "/ca.pem"
			d.Preparation.Links = append(d.Preparation.Links, sandbox.Link{Name: "git", Target: exec.ProgramBinDir + "/git"})
		}
		d, err := h.svc.declaration(rec, 1, port.Prepared{Calls: true})
		if err != nil {
			t.Fatalf("declaration: %v", err)
		}
		if len(seen.Mounts) != 2 || seen.Mounts[1] != programMount || seen.IdempotencyKey == "" || !seen.Calls || seen.Labels[labelSandbox] != "sb-1" {
			t.Fatalf("Declare saw %+v, want the finished declaration", seen)
		}
		if d.Env["SSL_CERT_FILE"] == "" || len(d.Preparation.Links) != 1 {
			t.Fatalf("declaration lost Declare's additions: %+v", d)
		}
		if _, ok := rec.Declaration.Env["SSL_CERT_FILE"]; ok {
			t.Fatalf("Declare changed the record's environment: %v", rec.Declaration.Env)
		}
	})

	t.Run("tools declare fails", func(t *testing.T) {
		h := newHarness(t)
		cause := errors.New("no preparation offered")
		h.tools.declareErr = cause
		_, err := h.svc.declaration(testRecord(exec.Mount{HostPath: "/srv/projects/p1"}), 1, port.Prepared{})
		var prep *exec.PrepareError
		if !errors.As(err, &prep) || prep.Step != exec.StepTools || !errors.Is(err, cause) {
			t.Fatalf("err = %v, want *PrepareError at step tools wrapping the cause", err)
		}
	})
}

// TestBackendLabelsAndKey checks exec's labels in the sandbox module, their reverse mapping and
// the backend key reaching the same backend sandbox when repeated.
func TestBackendLabelsAndKey(t *testing.T) {
	t.Run("labels", func(t *testing.T) {
		rec := testRecord()
		rec.Labels = map[string]string{"session": "s1", "role": "engineer", labelSandbox: "forged"}
		want := map[string]string{
			"deepflow.label/session":               "s1",
			"deepflow.label/role":                  "engineer",
			"deepflow.label/deepflow.exec/sandbox": "forged",
			"deepflow.exec/sandbox":                "sb-1",
			"deepflow.exec/project":                "p1",
			"deepflow.exec/kind":                   "session",
		}
		got := backendLabels(rec)
		if !maps.Equal(got, want) {
			t.Fatalf("labels = %v, want %v", got, want)
		}
		back := readLabels(got)
		if !reflect.DeepEqual(back, labelled{Sandbox: rec.ID, Project: rec.Project, Kind: rec.Kind, Labels: rec.Labels}) {
			t.Fatalf("readLabels = %+v", back)
		}
	})

	t.Run("service level without caller labels", func(t *testing.T) {
		rec := testRecord()
		rec.Project, rec.Labels = "", nil
		got := backendLabels(rec)
		want := map[string]string{"deepflow.exec/sandbox": "sb-1", "deepflow.exec/kind": "session"}
		if !maps.Equal(got, want) {
			t.Fatalf("labels = %v, want %v", got, want)
		}
		back := readLabels(got)
		if !reflect.DeepEqual(back, labelled{Sandbox: rec.ID, Kind: rec.Kind}) {
			t.Fatalf("readLabels = %+v", back)
		}
	})

	t.Run("foreign labels", func(t *testing.T) {
		back := readLabels(map[string]string{"owner": "someone", "deepflow.other/x": "y"})
		if !reflect.DeepEqual(back, labelled{}) {
			t.Fatalf("readLabels = %+v, want nothing", back)
		}
	})

	t.Run("query labels", func(t *testing.T) {
		got := queryLabels(map[string]string{"role": "engineer"}, "p1")
		want := map[string]string{"deepflow.label/role": "engineer", "deepflow.exec/project": "p1"}
		if !maps.Equal(got, want) {
			t.Fatalf("queryLabels = %v, want %v", got, want)
		}
		if got := queryLabels(nil, ""); len(got) != 0 {
			t.Fatalf("queryLabels(nil, \"\") = %v, want empty", got)
		}
	})

	t.Run("key", func(t *testing.T) {
		if got := backendKey("sb-1", 1); got != "exec-sb-1-1" {
			t.Fatalf("backendKey = %q", got)
		}
		if backendKey("sb-1", 1) == backendKey("sb-1", 2) || backendKey("sb-1", 1) == backendKey("sb-2", 1) {
			t.Fatal("backend keys of different backends are equal")
		}
	})

	t.Run("repeated create reaches the same backend", func(t *testing.T) {
		h := newHarness(t)
		ctx := context.Background()
		rec := testRecord(exec.Mount{HostPath: "/srv/projects/p1"})
		create := func(seq int) string {
			t.Helper()
			d, err := h.svc.declaration(rec, seq, port.Prepared{Calls: true})
			if err != nil {
				t.Fatalf("declaration: %v", err)
			}
			sb, err := h.sandbox.Create(ctx, d)
			if err != nil {
				t.Fatalf("Create: %v", err)
			}
			return sb.ID
		}
		first := create(1)
		if again := create(1); again != first {
			t.Fatalf("repeated create gave %q, want %q", again, first)
		}
		if next := create(2); next == first {
			t.Fatalf("next sequence reached the same backend %q", next)
		}
	})
}
