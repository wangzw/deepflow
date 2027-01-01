// Package files implements exec's file operations on host directories and
// its checks of host directories.
package files

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"path/filepath"
	"strings"

	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/internal/hostfs"
	"github.com/wangzw/deepflow/internal/exec/internal/port"
)

// Files reads and writes files below project roots, the service-level fixed
// directory and the session-record directory without following a symbolic
// link. Safe for concurrent use when its External is.
type Files struct {
	o   exec.Options
	ext port.External
}

// New returns the file operations over the directories of o, taking project
// roots from ext. It does not validate o.
func New(o exec.Options, ext port.External) *Files {
	return &Files{o: o, ext: ext}
}

// WriteFile implements exec.Files. A missing service-level fixed directory
// is created; a missing project root is exec.ErrFileNotFound.
func (f *Files) WriteFile(ctx context.Context, ref exec.FileRef, data []byte) error {
	if err := check(ctx, ref, true); err != nil {
		return err
	}
	root, err := f.root(ctx, ref.Project, true)
	if err != nil {
		return err
	}
	defer func() { _ = root.Close() }()
	return opErr(root.WriteFile(ref.Path, data))
}

// ReadFile implements exec.Files. A directory is exec.ErrInvalidRequest and
// any other file that is not regular exec.ErrPathNotAllowed; the open never
// blocks.
func (f *Files) ReadFile(ctx context.Context, ref exec.FileRef) ([]byte, error) {
	if err := check(ctx, ref, true); err != nil {
		return nil, err
	}
	root, err := f.root(ctx, ref.Project, false)
	if err != nil {
		return nil, err
	}
	defer func() { _ = root.Close() }()
	file, err := root.OpenFile(ref.Path)
	if err != nil {
		return nil, opErr(err)
	}
	defer func() { _ = file.Close() }()
	data, err := io.ReadAll(file)
	if err != nil {
		return nil, fmt.Errorf("exec: %w", err)
	}
	return data, nil
}

// ListDir implements exec.Files. Symbolic links are marked and not followed;
// a path that is not a directory is exec.ErrInvalidRequest.
func (f *Files) ListDir(ctx context.Context, ref exec.FileRef) ([]exec.DirEntry, error) {
	if err := check(ctx, ref, false); err != nil {
		return nil, err
	}
	root, err := f.root(ctx, ref.Project, false)
	if err != nil {
		return nil, err
	}
	defer func() { _ = root.Close() }()
	entries, err := root.ReadDir(ref.Path)
	if err != nil {
		return nil, opErr(err)
	}
	return entries, nil
}

// ReadSessionRecord implements exec.Files with Options.SessionRecordDir as
// the directory rel is relative to. rel is checked like FileRef.Path and
// must not be empty; a file that is not regular is exec.ErrPathNotAllowed.
func (f *Files) ReadSessionRecord(ctx context.Context, rel string) (io.ReadCloser, error) {
	if err := check(ctx, exec.FileRef{Path: rel}, true); err != nil {
		return nil, err
	}
	root, err := f.sessionRoot()
	if err != nil {
		return nil, err
	}
	defer func() { _ = root.Close() }()
	file, err := root.OpenFile(rel)
	if err != nil {
		return nil, opErr(err)
	}
	return file, nil
}

// ListSessionRecords implements exec.Files with Options.SessionRecordDir as
// the directory rel is relative to. rel is checked like FileRef.Path, and an
// empty rel lists that directory. Symbolic links are marked and not
// followed; a path that is not a directory is exec.ErrInvalidRequest.
func (f *Files) ListSessionRecords(ctx context.Context, rel string) ([]exec.DirEntry, error) {
	if err := check(ctx, exec.FileRef{Path: rel}, false); err != nil {
		return nil, err
	}
	root, err := f.sessionRoot()
	if err != nil {
		return nil, err
	}
	defer func() { _ = root.Close() }()
	entries, err := root.ReadDir(rel)
	if err != nil {
		return nil, opErr(err)
	}
	return entries, nil
}

// sessionRoot opens Options.SessionRecordDir without following a link in the
// part of its path below Options.ClaudeConfigDir.
func (f *Files) sessionRoot() (*hostfs.Dir, error) {
	base, below := f.o.SessionRecordDir, "."
	// Sandboxes mount the configuration directory writable, so a link below it must not be followed.
	if r, ok := inside(f.o.ClaudeConfigDir, f.o.SessionRecordDir); ok {
		base, below = f.o.ClaudeConfigDir, r
	}
	root, err := openBelow(base, below)
	if err != nil {
		return nil, rootErr(err, "session record directory")
	}
	return root, nil
}

func check(ctx context.Context, ref exec.FileRef, needPath bool) error {
	if _, ok := tenant.FromContext(ctx); !ok {
		return tenant.ErrNoTenantInContext
	}
	if err := ref.Validate(); err != nil {
		return err
	}
	if needPath && ref.Path == "" {
		return fmt.Errorf("%w: the path is empty", exec.ErrInvalidRequest)
	}
	return nil
}

// root opens the root of a project, or the service-level fixed directory
// when project is empty, which create makes when it is missing.
func (f *Files) root(ctx context.Context, project ids.ProjectID, create bool) (*hostfs.Dir, error) {
	if project == "" {
		open := hostfs.OpenRoot
		if create {
			open = hostfs.CreateRoot
		}
		d, err := open(f.o.ServiceDir)
		if err != nil {
			return nil, rootErr(err, "service directory")
		}
		return d, nil
	}
	p, err := f.ext.Project(ctx, project)
	if err != nil {
		return nil, err
	}
	var source, below string
	for _, s := range f.o.MountSources {
		if r, ok := inside(s.Root, p.Root); ok && s.Projects && len(s.Root) > len(source) {
			source, below = s.Root, r
		}
	}
	if source == "" {
		return nil, fmt.Errorf("%w: the project root is not inside a project directory", exec.ErrPathNotAllowed)
	}
	d, err := openBelow(source, below)
	if err != nil {
		return nil, rootErr(err, "project root")
	}
	return d, nil
}

// openBelow opens base, following links in its own path, and walks rel
// below it without following any, so only base's own path may hold a link.
func openBelow(base, rel string) (*hostfs.Dir, error) {
	b, err := hostfs.OpenRoot(base)
	if err != nil {
		return nil, err
	}
	defer func() { _ = b.Close() }()
	return b.OpenDir(rel)
}

// inside returns the path of p relative to dir when p lies strictly inside
// dir.
func inside(dir, p string) (string, bool) {
	rel, err := filepath.Rel(dir, p)
	if err != nil || !filepath.IsAbs(p) || rel == "." || rel == ".." || strings.HasPrefix(rel, "../") {
		return "", false
	}
	return rel, true
}

// rootErr maps an error opening the root named by what: a root that is
// missing or not a directory is exec.ErrFileNotFound. An absolute path in
// err, a configured directory or one above it, is left out because the text
// may reach a session.
func rootErr(err error, what string) error {
	var pe *fs.PathError
	if errors.As(err, &pe) && filepath.IsAbs(pe.Path) {
		err = fmt.Errorf("%s: %w", pe.Op, pe.Err)
	}
	switch {
	case errors.Is(err, hostfs.ErrNotFound), errors.Is(err, hostfs.ErrNotDir):
		return fmt.Errorf("%w: %s: %w", exec.ErrFileNotFound, what, err)
	case errors.Is(err, hostfs.ErrSymlink):
		return fmt.Errorf("%w: %s: %w", exec.ErrSymlink, what, err)
	}
	return fmt.Errorf("exec: %s: %w", what, err)
}

// opErr maps an error of an operation below a root to the sentinel of its
// class; an error without a class means the operation failed.
func opErr(err error) error {
	var sentinel error
	switch {
	case err == nil:
		return nil
	case errors.Is(err, hostfs.ErrSymlink):
		sentinel = exec.ErrSymlink
	case errors.Is(err, hostfs.ErrNotFound):
		sentinel = exec.ErrFileNotFound
	case errors.Is(err, hostfs.ErrNotRegular):
		sentinel = exec.ErrPathNotAllowed
	case errors.Is(err, hostfs.ErrIsDir), errors.Is(err, hostfs.ErrNotDir), errors.Is(err, hostfs.ErrInvalidPath):
		sentinel = exec.ErrInvalidRequest
	default:
		return fmt.Errorf("exec: %w", err)
	}
	return fmt.Errorf("%w: %w", sentinel, err)
}
