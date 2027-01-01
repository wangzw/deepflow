// Package hostfs opens, creates, lists and replaces files below host
// directories without following a symbolic link at any level below the root.
package hostfs

import (
	"errors"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"golang.org/x/sys/unix"

	"github.com/wangzw/deepflow/internal/exec"
)

// Error classes. An error of this package that has a class is an
// *fs.PathError wrapping the class; any other error is an *fs.PathError
// wrapping the system error.
var (
	// ErrInvalidPath reports a relative path that is not a clean, unrooted,
	// slash-separated path without "." or ".." elements, or a root that is
	// not a clean absolute path.
	ErrInvalidPath = errors.New("invalid path")
	// ErrSymlink reports a symbolic link met on the path.
	ErrSymlink = errors.New("symbolic link in path")
	// ErrNotFound reports a missing component, or an intermediate component
	// that is not a directory.
	ErrNotFound = errors.New("no such file or directory")
	// ErrNotDir reports a last component that is not a directory where a
	// directory is needed.
	ErrNotDir = errors.New("not a directory")
	// ErrIsDir reports a directory where a file is needed.
	ErrIsDir = errors.New("is a directory")
	// ErrNotRegular reports a file that is neither a regular file nor a
	// directory, such as a named pipe or a device.
	ErrNotRegular = errors.New("not a regular file")
)

// Dir is an open host directory. A relative path given to its methods is
// walked one component at a time, and no component is followed when it is a
// symbolic link. Errors name the path relative to the Dir. A Dir is safe for
// concurrent use; the caller closes it.
type Dir struct {
	fd int
}

const dirFlags = unix.O_RDONLY | unix.O_DIRECTORY | unix.O_NOFOLLOW

// OpenRoot opens the directory at the clean absolute path, following
// symbolic links in the path itself. A missing path is ErrNotFound and one
// that is not a directory ErrNotDir.
func OpenRoot(root string) (*Dir, error) {
	if !filepath.IsAbs(root) || filepath.Clean(root) != root {
		return nil, &fs.PathError{Op: "open", Path: root, Err: ErrInvalidPath}
	}
	fd, err := openat(unix.AT_FDCWD, root, unix.O_RDONLY|unix.O_DIRECTORY, 0)
	switch {
	case errors.Is(err, unix.ENOENT):
		err = ErrNotFound
	case errors.Is(err, unix.ENOTDIR):
		err = ErrNotDir
	}
	if err != nil {
		return nil, &fs.PathError{Op: "open", Path: root, Err: err}
	}
	return &Dir{fd: fd}, nil
}

// CreateRoot opens the directory at the clean absolute path like OpenRoot,
// first creating it and its missing ancestors with mode 0755 before umask.
func CreateRoot(root string) (*Dir, error) {
	d, err := OpenRoot(root)
	parent := filepath.Dir(root)
	if !errors.Is(err, ErrNotFound) || parent == root {
		return d, err
	}
	p, err := CreateRoot(parent)
	if err != nil {
		return nil, err
	}
	defer func() { _ = p.Close() }()
	return p.MkdirAll(filepath.Base(root))
}

// Close closes the directory.
func (d *Dir) Close() error {
	return unix.Close(d.fd)
}

// OpenDir opens the directory rel below d; an empty rel or "." opens d
// again.
func (d *Dir) OpenDir(rel string) (*Dir, error) {
	names, err := split("open", rel)
	if err != nil {
		return nil, err
	}
	fd, err := d.walk("open", names, false, false)
	if err != nil {
		return nil, err
	}
	return &Dir{fd: fd}, nil
}

// MkdirAll opens the directory rel below d like OpenDir, first creating each
// missing component with mode 0755 before umask.
func (d *Dir) MkdirAll(rel string) (*Dir, error) {
	names, err := split("mkdir", rel)
	if err != nil {
		return nil, err
	}
	fd, err := d.walk("mkdir", names, true, false)
	if err != nil {
		return nil, err
	}
	return &Dir{fd: fd}, nil
}

// OpenFile opens the regular file rel below d for reading; the caller closes
// it. The open never blocks: a directory is ErrIsDir and any other file that
// is not regular ErrNotRegular.
func (d *Dir) OpenFile(rel string) (*os.File, error) {
	names, err := split("open", rel)
	if err != nil {
		return nil, err
	}
	if len(names) == 0 {
		return nil, &fs.PathError{Op: "open", Path: rel, Err: ErrIsDir}
	}
	parent, err := d.walk("open", names[:len(names)-1], false, true)
	if err != nil {
		return nil, err
	}
	defer func() { _ = unix.Close(parent) }()
	last := names[len(names)-1]
	fd, err := openat(parent, last, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_NOCTTY, 0)
	if err != nil {
		return nil, classify(parent, "open", rel, last, err, false)
	}
	var st unix.Stat_t
	err = ignoringEINTR(func() error { return unix.Fstat(fd, &st) })
	if err == nil {
		switch st.Mode & unix.S_IFMT {
		case unix.S_IFREG:
			err = unix.SetNonblock(fd, false)
		case unix.S_IFDIR:
			err = ErrIsDir
		default:
			err = ErrNotRegular
		}
	}
	if err != nil {
		_ = unix.Close(fd)
		return nil, &fs.PathError{Op: "open", Path: rel, Err: err}
	}
	return os.NewFile(uintptr(fd), rel), nil
}

// ReadDir lists the directory rel below d sorted by name. Each entry is
// taken from lstat, so a symbolic link is marked and not followed; an entry
// removed while the directory is listed is left out.
func (d *Dir) ReadDir(rel string) ([]exec.DirEntry, error) {
	sub, err := d.OpenDir(rel)
	if err != nil {
		return nil, err
	}
	defer func() { _ = sub.Close() }()
	names, err := sub.names()
	if err != nil {
		return nil, &fs.PathError{Op: "readdir", Path: rel, Err: err}
	}
	slices.Sort(names)
	entries := make([]exec.DirEntry, 0, len(names))
	for _, name := range names {
		var st unix.Stat_t
		switch err := fstatat(sub.fd, name, &st); {
		case errors.Is(err, unix.ENOENT):
			continue
		case err != nil:
			return nil, &fs.PathError{Op: "readdir", Path: path.Join(rel, name), Err: err}
		}
		typ := st.Mode & unix.S_IFMT
		entries = append(entries, exec.DirEntry{
			Name:    name,
			Dir:     typ == unix.S_IFDIR,
			Symlink: typ == unix.S_IFLNK,
			Size:    st.Size,
			ModTime: time.Unix(st.Mtim.Unix()),
		})
	}
	return entries, nil
}

func (d *Dir) names() ([]string, error) {
	var names []string
	buf := make([]byte, 8192)
	for {
		var n int
		err := ignoringEINTR(func() (err error) {
			n, err = unix.ReadDirent(d.fd, buf)
			return err
		})
		if err != nil || n <= 0 {
			return names, err
		}
		_, _, names = unix.ParseDirent(buf[:n], -1, names)
	}
}

// walk opens the directory reached by names below d, one component at a
// time, and returns its descriptor. With create, a missing component is
// created and then opened like an existing one. With inner, the directory is
// the parent of a longer path, so a component that is not a directory counts
// as missing.
func (d *Dir) walk(op string, names []string, create, inner bool) (int, error) {
	cur, err := openat(d.fd, ".", unix.O_RDONLY|unix.O_DIRECTORY, 0)
	if err != nil {
		return -1, &fs.PathError{Op: op, Path: ".", Err: err}
	}
	for i, name := range names {
		next, err := openat(cur, name, dirFlags, 0)
		if create && errors.Is(err, unix.ENOENT) {
			err = ignoringEINTR(func() error { return unix.Mkdirat(cur, name, 0o755) })
			if err == nil || errors.Is(err, unix.EEXIST) {
				next, err = openat(cur, name, dirFlags, 0)
			}
		}
		if err != nil {
			err = classify(cur, op, strings.Join(names[:i+1], "/"), name, err, inner || i < len(names)-1)
		}
		_ = unix.Close(cur)
		if err != nil {
			return -1, err
		}
		cur = next
	}
	return cur, nil
}

// classify turns the error of opening the entry name of dirfd into an error
// class. The open reports a symbolic link as ELOOP, or as ENOTDIR when a
// directory was asked for, so lstat tells a link from a file that is not a
// directory.
func classify(dirfd int, op, rel, name string, err error, inner bool) error {
	if errors.Is(err, unix.ELOOP) || errors.Is(err, unix.ENOTDIR) {
		var st unix.Stat_t
		switch serr := fstatat(dirfd, name, &st); {
		case serr != nil:
			err = serr
		case st.Mode&unix.S_IFMT == unix.S_IFLNK:
			err = ErrSymlink
		case errors.Is(err, unix.ENOTDIR) && inner:
			err = ErrNotFound
		case errors.Is(err, unix.ENOTDIR):
			err = ErrNotDir
		}
	}
	if errors.Is(err, unix.ENOENT) {
		err = ErrNotFound
	}
	return &fs.PathError{Op: op, Path: rel, Err: err}
}

// split checks rel and returns its components; "" and "." have none.
func split(op, rel string) ([]string, error) {
	if rel == "" || rel == "." {
		return nil, nil
	}
	if !fs.ValidPath(rel) || strings.ContainsRune(rel, 0) {
		return nil, &fs.PathError{Op: op, Path: rel, Err: ErrInvalidPath}
	}
	return strings.Split(rel, "/"), nil
}

func openat(dirfd int, name string, flags int, mode uint32) (int, error) {
	var fd int
	err := ignoringEINTR(func() (err error) {
		fd, err = unix.Openat(dirfd, name, flags|unix.O_CLOEXEC, mode)
		return err
	})
	return fd, err
}

func fstatat(dirfd int, name string, st *unix.Stat_t) error {
	return ignoringEINTR(func() error { return unix.Fstatat(dirfd, name, st, unix.AT_SYMLINK_NOFOLLOW) })
}

func ignoringEINTR(fn func() error) error {
	for {
		if err := fn(); !errors.Is(err, unix.EINTR) {
			return err
		}
	}
}
