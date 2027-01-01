package files

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"

	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/internal/hostfs"
	"github.com/wangzw/deepflow/internal/exec/internal/port"
)

var (
	_ exec.Files = (*Files)(nil)
	_ port.Paths = (*Files)(nil)
)

// CheckDirectory implements exec.Files. Only the part of dir below the root of
// its project directory is walked; the path above it belongs to the deployer.
func (f *Files) CheckDirectory(ctx context.Context, dir string) error {
	if _, ok := tenant.FromContext(ctx); !ok {
		return tenant.ErrNoTenantInContext
	}
	refuse := func(r exec.DirReason) error { return &exec.DirNotAllowedError{Dir: dir, Reason: r} }
	if !filepath.IsAbs(dir) || filepath.Clean(dir) != dir {
		return refuse(exec.DirInvalid)
	}
	source, below := "", ""
	for _, s := range f.o.MountSources {
		if r, ok := inside(s.Root, dir); ok && s.Projects && len(s.Root) > len(source) {
			source, below = s.Root, r
		}
	}
	if source == "" {
		return refuse(exec.DirOutside)
	}
	service := []string{f.o.ProgramDir, f.o.ClaudeConfigDir, f.o.MemoryDir, f.o.ServiceDir}
	for _, s := range f.o.MountSources {
		if !s.Projects {
			service = append(service, s.Root)
		}
	}
	for _, s := range service {
		if related(s, dir) {
			return refuse(exec.DirService)
		}
	}
	d, err := openBelow(source, below)
	switch {
	case err == nil:
		_ = d.Close()
		return nil
	case errors.Is(err, hostfs.ErrSymlink):
		return refuse(exec.DirSymlink)
	case errors.Is(err, hostfs.ErrNotFound), errors.Is(err, hostfs.ErrNotDir):
		return refuse(exec.DirMissing)
	}
	return fmt.Errorf("exec: check directory %s: %w", dir, err)
}

// CheckMounts implements port.Paths. It reads no tenant: exec calls it on
// behalf of its own sandbox lifecycle.
func (f *Files) CheckMounts(_ context.Context, mounts []exec.Mount) error {
	for _, m := range mounts {
		if err := f.checkMount(m.HostPath); err != nil {
			return err
		}
	}
	return nil
}

func (f *Files) checkMount(path string) error {
	rejected := &exec.MountRejectedError{Dir: path}
	if !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return rejected
	}
	source, below := "", ""
	for _, s := range f.o.MountSources {
		if s.Root == path && len(s.Root) >= len(source) {
			source, below = s.Root, "."
		} else if r, ok := inside(s.Root, path); ok && len(s.Root) > len(source) {
			source, below = s.Root, r
		}
	}
	if source == "" {
		return rejected
	}
	if below == "." {
		return nil
	}
	d, err := openBelow(source, below)
	switch {
	case err == nil:
		_ = d.Close()
		return nil
	case errors.Is(err, hostfs.ErrSymlink), errors.Is(err, hostfs.ErrNotFound), errors.Is(err, hostfs.ErrNotDir):
		return rejected
	}
	return fmt.Errorf("exec: check mount %s: %w", path, err)
}

// related reports whether a and b are equal or one lies inside the other.
func related(a, b string) bool {
	if a == b {
		return true
	}
	_, in := inside(a, b)
	_, out := inside(b, a)
	return in || out
}
