package files_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/internal/files"
)

// dirReason returns the reason of a *exec.DirNotAllowedError, or "" for nil.
func dirReason(t *testing.T, err error) exec.DirReason {
	t.Helper()
	if err == nil {
		return ""
	}
	var d *exec.DirNotAllowedError
	if !errors.As(err, &d) || !errors.Is(err, exec.ErrDirNotAllowed) {
		t.Fatalf("error %v is not a *DirNotAllowedError", err)
	}
	return d.Reason
}

// TestCheckDirectory checks each reason of CheckDirectory alone, the order
// when two rules fail, that links above the project source are not walked,
// and that a tenant is required.
func TestCheckDirectory(t *testing.T) {
	x := newFixture(t)
	projects := filepath.Join(x.base, "projects")
	// The memory root and a non-project source lie inside the project source,
	// as host declares no separate source for a service directory there.
	x.o.MemoryDir = filepath.Join(projects, "mem")
	x.o.MountSources = append(x.o.MountSources, exec.MountSource{Name: "extra", Root: filepath.Join(projects, "extra")})
	x.files = files.New(x.o, x.ext)

	mkdir(t, filepath.Join(projects, "a", "b"))
	mkdir(t, filepath.Join(projects, "mem", "deep"))
	mkdir(t, filepath.Join(projects, "extra", "deep"))
	mkdir(t, filepath.Join(projects, "real"))
	writeHost(t, filepath.Join(projects, "file"), "x")
	symlink(t, filepath.Join(projects, "real"), filepath.Join(projects, "link"))
	symlink(t, filepath.Join(projects, "a"), filepath.Join(projects, "a-link"))
	symlink(t, filepath.Join(projects, "mem"), filepath.Join(projects, "mem-link"))
	mkdir(t, filepath.Join(x.base, "program", "d"))

	cases := []struct {
		name string
		dir  string
		want exec.DirReason
	}{
		{"valid", filepath.Join(projects, "a", "b"), ""},
		{"relative", "projects/a", exec.DirInvalid},
		{"empty", "", exec.DirInvalid},
		{"unclean dotdot", projects + "/a/../a/b", exec.DirInvalid},
		{"trailing slash", projects + "/a/", exec.DirInvalid},
		{"source itself", projects, exec.DirOutside},
		{"outside every source", filepath.Join(x.base, "elsewhere"), exec.DirOutside},
		{"sibling prefix", filepath.Join(x.base, "projects-old", "p"), exec.DirOutside},
		{"inside non-project source", filepath.Join(x.base, "program", "d"), exec.DirOutside},
		{"is the memory root", filepath.Join(projects, "mem"), exec.DirService},
		{"inside the memory root", filepath.Join(projects, "mem", "deep"), exec.DirService},
		{"inside a non-project source root in a project source", filepath.Join(projects, "extra", "deep"), exec.DirService},
		{"is a non-project source root in a project source", filepath.Join(projects, "extra"), exec.DirService},
		{"link component", filepath.Join(projects, "link"), exec.DirSymlink},
		{"link in the middle", filepath.Join(projects, "a-link", "b"), exec.DirSymlink},
		{"missing", filepath.Join(projects, "a", "none"), exec.DirMissing},
		{"missing below missing", filepath.Join(projects, "none", "deeper"), exec.DirMissing},
		{"file instead of directory", filepath.Join(projects, "file"), exec.DirMissing},
		{"file as a middle component", filepath.Join(projects, "file", "x"), exec.DirMissing},
		// Two rules fail: the earlier one is reported.
		{"invalid before outside", x.base + "/elsewhere/../x", exec.DirInvalid},
		{"outside before service", x.o.ServiceDir, exec.DirOutside},
		{"service before link", filepath.Join(projects, "mem-link", "deep"), exec.DirSymlink},
		{"service before missing", filepath.Join(projects, "mem", "none"), exec.DirService},
		{"link before missing", filepath.Join(projects, "link", "none"), exec.DirSymlink},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := dirReason(t, x.files.CheckDirectory(x.ctx, c.dir)); got != c.want {
				t.Errorf("CheckDirectory(%q) reason %q, want %q", c.dir, got, c.want)
			}
		})
	}

	t.Run("containing a service directory", func(t *testing.T) {
		y := newFixture(t)
		y.o.ServiceDir = filepath.Join(y.base, "projects", "p", "svc")
		y.files = files.New(y.o, y.ext)
		if got := dirReason(t, y.files.CheckDirectory(y.ctx, y.root)); got != exec.DirService {
			t.Errorf("reason %q, want service", got)
		}
	})

	t.Run("link above the project source", func(t *testing.T) {
		y := newFixture(t)
		real := filepath.Join(y.base, "real-projects")
		if err := os.Rename(filepath.Join(y.base, "projects"), real); err != nil {
			t.Fatal(err)
		}
		symlink(t, real, filepath.Join(y.base, "projects"))
		if err := y.files.CheckDirectory(y.ctx, y.root); err != nil {
			t.Errorf("a link above the project source's root failed the check: %v", err)
		}
	})

	t.Run("no tenant", func(t *testing.T) {
		for _, ctx := range []context.Context{context.Background(), tenant.CrossTenant(context.Background())} {
			if err := x.files.CheckDirectory(ctx, filepath.Join(projects, "a")); !errors.Is(err, tenant.ErrNoTenantInContext) {
				t.Errorf("error %v, want ErrNoTenantInContext", err)
			}
		}
	})
}

// TestMountPathSymlink checks that CheckMounts refuses a link component and a
// missing directory, naming the first bad mount, and accepts good ones.
func TestMountPathSymlink(t *testing.T) {
	x := newFixture(t)
	projects := filepath.Join(x.base, "projects")
	mkdir(t, filepath.Join(projects, "a", "b"))
	mkdir(t, filepath.Join(projects, "real"))
	symlink(t, filepath.Join(projects, "real"), filepath.Join(projects, "link"))
	symlink(t, filepath.Join(projects, "a"), filepath.Join(projects, "a-link"))
	writeHost(t, filepath.Join(projects, "file"), "x")
	good := exec.Mount{HostPath: filepath.Join(projects, "a", "b")}
	link := exec.Mount{HostPath: filepath.Join(projects, "a-link", "b")}
	gone := exec.Mount{HostPath: filepath.Join(projects, "a", "gone")}

	rejected := func(err error) string {
		t.Helper()
		var m *exec.MountRejectedError
		if !errors.As(err, &m) || !errors.Is(err, exec.ErrMountRejected) {
			t.Fatalf("error %v is not a *MountRejectedError", err)
		}
		return m.Dir
	}

	if err := x.files.CheckMounts(x.ctx, []exec.Mount{good, {HostPath: filepath.Join(projects, "p"), ReadOnly: true}}); err != nil {
		t.Errorf("valid mounts: %v", err)
	}
	if err := x.files.CheckMounts(x.ctx, nil); err != nil {
		t.Errorf("no mounts: %v", err)
	}
	for _, bad := range []exec.Mount{link, gone, {HostPath: filepath.Join(projects, "link")}, {HostPath: filepath.Join(projects, "file")}} {
		if got := rejected(x.files.CheckMounts(x.ctx, []exec.Mount{good, bad, link, gone})); got != bad.HostPath {
			t.Errorf("first refused mount %q, want %q", got, bad.HostPath)
		}
	}
	// The port reads no tenant.
	if err := x.files.CheckMounts(context.Background(), []exec.Mount{good}); err != nil {
		t.Errorf("without tenant: %v", err)
	}
}

// TestCheckMountsOutsideSources checks that a mount outside every mount
// source is refused, a source root passes without a walk, and the longest
// containing source decides where the walk starts.
func TestCheckMountsOutsideSources(t *testing.T) {
	x := newFixture(t)
	projects := filepath.Join(x.base, "projects")
	program := filepath.Join(x.base, "program")
	mkdir(t, filepath.Join(program, "bin"))
	mkdir(t, filepath.Join(x.base, "elsewhere"))

	for _, p := range []string{
		filepath.Join(x.base, "elsewhere"),
		filepath.Join(x.base, "projects-old"),
		x.base,
		"projects/p",
		projects + "/../elsewhere",
		projects + "/p/",
		"",
	} {
		var m *exec.MountRejectedError
		if err := x.files.CheckMounts(x.ctx, []exec.Mount{{HostPath: p}}); !errors.As(err, &m) || m.Dir != p {
			t.Errorf("mount %q: error %v, want *MountRejectedError naming it", p, err)
		}
	}
	for _, p := range []string{projects, program, filepath.Join(program, "bin"), x.root} {
		if err := x.files.CheckMounts(x.ctx, []exec.Mount{{HostPath: p}}); err != nil {
			t.Errorf("mount %q: %v", p, err)
		}
	}

	// A source root passes even when it is reached through a link the
	// deployer owns, and a nested source starts its own walk.
	y := newFixture(t)
	real := filepath.Join(y.base, "real")
	mkdir(t, filepath.Join(real, "inner"))
	symlink(t, real, filepath.Join(y.base, "projects", "nested"))
	y.o.MountSources = append(y.o.MountSources, exec.MountSource{Name: "nested", Root: filepath.Join(y.base, "projects", "nested")})
	y.files = files.New(y.o, y.ext)
	if err := y.files.CheckMounts(y.ctx, []exec.Mount{{HostPath: filepath.Join(y.base, "projects", "nested")}}); err != nil {
		t.Errorf("source root: %v", err)
	}
	if err := y.files.CheckMounts(y.ctx, []exec.Mount{{HostPath: filepath.Join(y.base, "projects", "nested", "inner")}}); err != nil {
		t.Errorf("below a nested source: %v", err)
	}
}
