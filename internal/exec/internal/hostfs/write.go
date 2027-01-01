package hostfs

import (
	"crypto/rand"
	"errors"
	"io/fs"
	"os"

	"golang.org/x/sys/unix"
)

// WriteFile replaces the file rel below d with data, first creating missing
// parent directories like MkdirAll. A reader sees the old content or the new
// content, never part of either: data goes to a new temporary file in the
// same directory with mode 0644 before umask, the file is synced and renamed
// over the target, and the directory is synced before WriteFile returns. An
// existing target that is a symbolic link is ErrSymlink and one that is a
// directory ErrIsDir. The temporary file is removed on every failure.
func (d *Dir) WriteFile(rel string, data []byte) error {
	names, err := split("write", rel)
	if err != nil {
		return err
	}
	if len(names) == 0 {
		return &fs.PathError{Op: "write", Path: rel, Err: ErrIsDir}
	}
	parent, err := d.walk("mkdir", names[:len(names)-1], true, true)
	if err != nil {
		return err
	}
	defer func() { _ = unix.Close(parent) }()
	if err := replace(parent, names[len(names)-1], data); err != nil {
		return &fs.PathError{Op: "write", Path: rel, Err: err}
	}
	return nil
}

// replace writes data to a temporary file in dirfd and renames it over name.
// A directory at name is refused by the rename, after the temporary file is
// written.
func replace(dirfd int, name string, data []byte) error {
	var st unix.Stat_t
	switch err := fstatat(dirfd, name, &st); {
	case err == nil && st.Mode&unix.S_IFMT == unix.S_IFLNK:
		return ErrSymlink
	case err != nil && !errors.Is(err, unix.ENOENT):
		return err
	}
	tmp := ".tmp-" + rand.Text()
	fd, err := openat(dirfd, tmp, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW, 0o644)
	if err != nil {
		return err
	}
	f := os.NewFile(uintptr(fd), tmp)
	_, err = f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = ignoringEINTR(func() error { return unix.Renameat(dirfd, tmp, dirfd, name) })
	}
	if err != nil {
		_ = unix.Unlinkat(dirfd, tmp, 0)
		if errors.Is(err, unix.EISDIR) {
			err = ErrIsDir
		}
		return err
	}
	return ignoringEINTR(func() error { return unix.Fsync(dirfd) })
}
