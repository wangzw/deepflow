package exectest

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
)

type fileRec struct {
	data    []byte
	modTime time.Time
}

func fileKey(project, p string) string { return string(project) + "\x00" + p }

func refKey(r exec.FileRef) string { return fileKey(string(r.Project), r.Path) }

// covered reports whether a mark on the path of r or on one of its parents applies.
func covered(marks map[string]bool, r exec.FileRef) bool {
	for p := r.Path; p != "" && p != "."; p = path.Dir(p) {
		if marks[fileKey(string(r.Project), p)] {
			return true
		}
	}
	return false
}

// validate checks a request like the host implementation, where needPath refuses the empty path
// that names the root. An invalid request is logged as a call of m and leaves the injected failures
// of m queued. The caller holds f.mu.
func (f *Fake) validate(m Method, r exec.FileRef, needPath bool) error {
	err := r.Validate()
	if err == nil && needPath && r.Path == "" {
		err = fmt.Errorf("%w: %s needs a path", exec.ErrInvalidRequest, m)
	}
	if err != nil {
		f.calls = append(f.calls, m)
	}
	return err
}

// checkRef checks the project and the path marks of a valid reference; the caller holds f.mu.
func (f *Fake) checkRef(r exec.FileRef) error {
	if r.Project != "" && !f.projects[r.Project] {
		return fmt.Errorf("%w: %s", exec.ErrNoSuchProject, r.Project)
	}
	if r.Project != "" && f.rootsMissing[r.Project] {
		return fmt.Errorf("%w: the root of project %s is missing", exec.ErrFileNotFound, r.Project)
	}
	if covered(f.notAllowed, r) {
		return fmt.Errorf("%w: %s", exec.ErrPathNotAllowed, r.Path)
	}
	if covered(f.symlinks, r) {
		return fmt.Errorf("%w: %s", exec.ErrSymlink, r.Path)
	}
	return nil
}

// SeedFile stores a file, and the directories above it exist from then on. The project must be registered
// for the file to be reachable.
func (f *Fake) SeedFile(r exec.FileRef, data []byte) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.files[refKey(r)] = &fileRec{data: bytes.Clone(data), modTime: f.now()}
}

// SeedSessionRecord stores a session record under its path relative to the session record directory,
// and the directories above it exist from then on. ListSessionRecords gives such a directory the
// modification time of the newest record below it.
func (f *Fake) SeedSessionRecord(rel string, data []byte) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sessionRecords[rel] = &fileRec{data: bytes.Clone(data), modTime: f.now()}
}

// SetSessionRecordDirMissing sets whether the session record directory itself is missing. While it
// is, ReadSessionRecord and ListSessionRecords of a valid rel, the empty rel included, report
// exec.ErrFileNotFound; the seeded records are kept and come back when it is set to false.
func (f *Fake) SetSessionRecordDirMissing(v bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sessionDirMissing = v
}

// SetProjectRootMissing sets whether the root directory of a project is missing; a project's root
// exists until it is set. While it is missing, every file operation on the project reports
// exec.ErrFileNotFound, WriteFile included, because a write never creates a project's root; the
// seeded files are kept and come back when it is set to false.
func (f *Fake) SetProjectRootMissing(id ids.ProjectID, v bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if v {
		f.rootsMissing[id] = true
	} else {
		delete(f.rootsMissing, id)
	}
}

// SetSymlink marks the path, and everything below it, as a symbolic link or not.
func (f *Fake) SetSymlink(r exec.FileRef, v bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if v {
		f.symlinks[refKey(r)] = true
	} else {
		delete(f.symlinks, refKey(r))
	}
}

// SetNotAllowed marks the path, and everything below it, as outside the allowed directories or not.
func (f *Fake) SetNotAllowed(r exec.FileRef, v bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if v {
		f.notAllowed[refKey(r)] = true
	} else {
		delete(f.notAllowed, refKey(r))
	}
}

// SetDirectoryVerdict makes CheckDirectory return err for dir; a nil err makes it return nil. A dir
// that is not a clean absolute path is refused with exec.DirInvalid whatever its verdict.
func (f *Fake) SetDirectoryVerdict(dir string, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.dirVerdicts[dir] = err
}

// FileContent returns the content of a stored file.
func (f *Fake) FileContent(r exec.FileRef) ([]byte, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	rec, ok := f.files[refKey(r)]
	if !ok {
		return nil, false
	}
	return bytes.Clone(rec.data), true
}

type filesView struct{ f *Fake }

func (v filesView) WriteFile(_ context.Context, r exec.FileRef, data []byte) error {
	f := v.f
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.validate(MethodWriteFile, r, true); err != nil {
		return err
	}
	if err := f.enter(MethodWriteFile); err != nil {
		return err
	}
	if err := f.checkRef(r); err != nil {
		return err
	}
	f.files[refKey(r)] = &fileRec{data: bytes.Clone(data), modTime: f.now()}
	return nil
}

func (v filesView) ReadFile(_ context.Context, r exec.FileRef) ([]byte, error) {
	f := v.f
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.validate(MethodReadFile, r, true); err != nil {
		return nil, err
	}
	if err := f.enter(MethodReadFile); err != nil {
		return nil, err
	}
	if err := f.checkRef(r); err != nil {
		return nil, err
	}
	rec, ok := f.files[refKey(r)]
	if !ok {
		for k := range f.files {
			if strings.HasPrefix(k, refKey(r)+"/") {
				return nil, fmt.Errorf("%w: %s is a directory", exec.ErrInvalidRequest, r.Path)
			}
		}
		return nil, fmt.Errorf("%w: %s", exec.ErrFileNotFound, r.Path)
	}
	return bytes.Clone(rec.data), nil
}

func (v filesView) ListDir(_ context.Context, r exec.FileRef) ([]exec.DirEntry, error) {
	f := v.f
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.validate(MethodListDir, r, false); err != nil {
		return nil, err
	}
	if err := f.enter(MethodListDir); err != nil {
		return nil, err
	}
	if err := f.checkRef(r); err != nil {
		return nil, err
	}
	prefix := ""
	if r.Path != "" {
		prefix = r.Path + "/"
	}
	entries := map[string]exec.DirEntry{}
	for k, rec := range f.files {
		proj, p, _ := strings.Cut(k, "\x00")
		if proj != string(r.Project) || !strings.HasPrefix(p, prefix) {
			continue
		}
		name, _, deeper := strings.Cut(strings.TrimPrefix(p, prefix), "/")
		if deeper {
			entries[name] = exec.DirEntry{Name: name, Dir: true, ModTime: rec.modTime}
		} else {
			entries[name] = exec.DirEntry{Name: name, Size: int64(len(rec.data)), ModTime: rec.modTime}
		}
	}
	if len(entries) == 0 && r.Path != "" {
		if _, ok := f.files[refKey(r)]; ok {
			return nil, fmt.Errorf("%w: %s is not a directory", exec.ErrInvalidRequest, r.Path)
		}
		return nil, fmt.Errorf("%w: %s", exec.ErrFileNotFound, r.Path)
	}
	if len(entries) == 0 && r.Project == "" {
		return nil, fmt.Errorf("%w: the service-level fixed directory is missing", exec.ErrFileNotFound)
	}
	out := make([]exec.DirEntry, 0, len(entries))
	for name, e := range entries {
		e.Symlink = f.symlinks[fileKey(string(r.Project), prefix+name)]
		out = append(out, e)
	}
	slices.SortFunc(out, func(a, b exec.DirEntry) int { return strings.Compare(a.Name, b.Name) })
	return out, nil
}

func (v filesView) ReadSessionRecord(_ context.Context, rel string) (io.ReadCloser, error) {
	f := v.f
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.validate(MethodReadSessionRecord, exec.FileRef{Path: rel}, true); err != nil {
		return nil, err
	}
	if err := f.enter(MethodReadSessionRecord); err != nil {
		return nil, err
	}
	if f.sessionDirMissing {
		return nil, fmt.Errorf("%w: the session record directory is missing", exec.ErrFileNotFound)
	}
	rec, ok := f.sessionRecords[rel]
	if !ok {
		for p := range f.sessionRecords {
			if strings.HasPrefix(p, rel+"/") {
				return nil, fmt.Errorf("%w: session record %s is a directory", exec.ErrInvalidRequest, rel)
			}
		}
		return nil, fmt.Errorf("%w: %s", exec.ErrFileNotFound, rel)
	}
	return io.NopCloser(bytes.NewReader(bytes.Clone(rec.data))), nil
}

func (v filesView) ListSessionRecords(_ context.Context, rel string) ([]exec.DirEntry, error) {
	f := v.f
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.validate(MethodListSessionRecords, exec.FileRef{Path: rel}, false); err != nil {
		return nil, err
	}
	if err := f.enter(MethodListSessionRecords); err != nil {
		return nil, err
	}
	if f.sessionDirMissing {
		return nil, fmt.Errorf("%w: the session record directory is missing", exec.ErrFileNotFound)
	}
	prefix := ""
	if rel != "" {
		prefix = rel + "/"
	}
	entries := map[string]exec.DirEntry{}
	for p, rec := range f.sessionRecords {
		rest, ok := strings.CutPrefix(p, prefix)
		if !ok {
			continue
		}
		name, _, deeper := strings.Cut(rest, "/")
		e, seen := entries[name]
		switch {
		case deeper && (!e.Dir || rec.modTime.After(e.ModTime)):
			entries[name] = exec.DirEntry{Name: name, Dir: true, ModTime: rec.modTime}
		case !deeper && !seen:
			entries[name] = exec.DirEntry{Name: name, Size: int64(len(rec.data)), ModTime: rec.modTime}
		}
	}
	if len(entries) == 0 && rel != "" {
		if _, ok := f.sessionRecords[rel]; ok {
			return nil, fmt.Errorf("%w: session record %s is not a directory", exec.ErrInvalidRequest, rel)
		}
		return nil, fmt.Errorf("%w: %s", exec.ErrFileNotFound, rel)
	}
	out := make([]exec.DirEntry, 0, len(entries))
	for _, e := range entries {
		out = append(out, e)
	}
	slices.SortFunc(out, func(a, b exec.DirEntry) int { return strings.Compare(a.Name, b.Name) })
	return out, nil
}

func (v filesView) CheckDirectory(_ context.Context, dir string) error {
	f := v.f
	f.mu.Lock()
	defer f.mu.Unlock()
	if !path.IsAbs(dir) || path.Clean(dir) != dir {
		f.calls = append(f.calls, MethodCheckDirectory)
		return &exec.DirNotAllowedError{Dir: dir, Reason: exec.DirInvalid}
	}
	if err := f.enter(MethodCheckDirectory); err != nil {
		return err
	}
	return f.dirVerdicts[dir]
}
