package hostfs_test

import (
	"bytes"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/wangzw/deepflow/internal/exec/internal/hostfs"
)

// tree builds entries below a new temporary directory: "name/" is a
// directory, "name -> target" a symbolic link, any other entry a file
// holding its own name.
func tree(t *testing.T, entries ...string) string {
	t.Helper()
	dir := t.TempDir()
	for _, e := range entries {
		var err error
		switch name, target, link := strings.Cut(e, " -> "); {
		case link:
			err = os.Symlink(target, filepath.Join(dir, name))
		case strings.HasSuffix(e, "/"):
			err = os.Mkdir(filepath.Join(dir, e), 0o755)
		default:
			err = os.WriteFile(filepath.Join(dir, e), []byte(e), 0o644)
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

func openRoot(t *testing.T, root string) *hostfs.Dir {
	t.Helper()
	d, err := hostfs.OpenRoot(root)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { d.Close() })
	return d
}

// ops runs each operation of d on a path, closing what it opens.
func ops(d *hostfs.Dir) map[string]func(string) error {
	return map[string]func(string) error{
		"OpenFile": func(p string) error {
			f, err := d.OpenFile(p)
			if err == nil {
				f.Close()
			}
			return err
		},
		"OpenDir": func(p string) error {
			sub, err := d.OpenDir(p)
			if err == nil {
				sub.Close()
			}
			return err
		},
		"MkdirAll": func(p string) error {
			sub, err := d.MkdirAll(p)
			if err == nil {
				sub.Close()
			}
			return err
		},
		"ReadDir": func(p string) error {
			_, err := d.ReadDir(p)
			return err
		},
		"WriteFile": func(p string) error { return d.WriteFile(p, []byte("new")) },
	}
}

func checkErr(t *testing.T, err, want error, path string) {
	t.Helper()
	var pe *fs.PathError
	if !errors.Is(err, want) || !errors.As(err, &pe) || pe.Path != path {
		t.Errorf("error %v, want %v naming %q", err, want, path)
	}
}

func listNames(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return names
}

// TestOpenRejectsSymlinkComponent checks that every operation refuses a
// symbolic link as the first, a middle or the last component, whether it
// points inside or outside the root, and changes nothing through it.
func TestOpenRejectsSymlinkComponent(t *testing.T) {
	outside := tree(t, "f")
	dir := tree(t, "a/", "a/b/", "a/b/f", "top -> a", "a/mid -> b", "a/b/last -> f", "a/b/up -> ..", "out -> "+outside)
	d := openRoot(t, dir)
	cases := []struct{ path, link string }{
		{"top/b/f", "top"},
		{"a/mid/f", "a/mid"},
		{"a/b/last", "a/b/last"},
		{"a/b/up", "a/b/up"},
		{"out/f", "out"},
	}
	for op, run := range ops(d) {
		for _, c := range cases {
			t.Run(op+"/"+c.path, func(t *testing.T) {
				checkErr(t, run(c.path), hostfs.ErrSymlink, c.link)
			})
		}
	}
	if got := listNames(t, filepath.Join(dir, "a/b")); !slices.Equal(got, []string{"f", "last", "up"}) {
		t.Errorf("a/b holds %q", got)
	}
	if got, _ := os.ReadFile(filepath.Join(dir, "a/b/f")); string(got) != "a/b/f" {
		t.Errorf("a/b/f holds %q", got)
	}
	if got := listNames(t, outside); !slices.Equal(got, []string{"f"}) {
		t.Errorf("outside holds %q", got)
	}
	if got, _ := os.ReadFile(filepath.Join(outside, "f")); string(got) != "f" {
		t.Errorf("outside f holds %q", got)
	}
}

// TestReadRefusesNonRegular checks that opening a named pipe, a device or a
// directory for reading is refused without blocking.
func TestReadRefusesNonRegular(t *testing.T) {
	dir := tree(t, "d/")
	if err := unix.Mkfifo(filepath.Join(dir, "fifo"), 0o600); err != nil {
		t.Fatal(err)
	}
	d := openRoot(t, dir)
	dev := openRoot(t, "/dev")
	for _, c := range []struct {
		name string
		d    *hostfs.Dir
		path string
		want error
	}{
		{"fifo", d, "fifo", hostfs.ErrNotRegular},
		{"device", dev, "null", hostfs.ErrNotRegular},
		{"directory", d, "d", hostfs.ErrIsDir},
		{"root", d, "", hostfs.ErrIsDir},
	} {
		t.Run(c.name, func(t *testing.T) {
			done := make(chan error, 1)
			go func() {
				f, err := c.d.OpenFile(c.path)
				if err == nil {
					f.Close()
				}
				done <- err
			}()
			select {
			case err := <-done:
				checkErr(t, err, c.want, c.path)
			case <-time.After(10 * time.Second):
				t.Fatal("open blocked")
			}
		})
	}
}

// TestAtomicReplace checks that concurrent readers only ever see a whole
// version of a file being replaced, that the file gets mode 0644 before
// umask, and that a failed replacement leaves no temporary file.
func TestAtomicReplace(t *testing.T) {
	dir := tree(t, "d/", "d/sub/")
	d := openRoot(t, dir)
	const size, versions = 1 << 16, 100
	if err := d.WriteFile("d/f", bytes.Repeat([]byte{0}, size)); err != nil {
		t.Fatal(err)
	}
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				f, err := d.OpenFile("d/f")
				if err != nil {
					t.Error(err)
					return
				}
				b, err := io.ReadAll(f)
				f.Close()
				if err != nil || len(b) != size || bytes.Count(b, b[:1]) != size {
					t.Errorf("read %d bytes, error %v, not one whole version", len(b), err)
					return
				}
			}
		})
	}
	for v := 1; v <= versions; v++ {
		if err := d.WriteFile("d/f", bytes.Repeat([]byte{byte(v)}, size)); err != nil {
			t.Error(err)
			break
		}
	}
	close(stop)
	wg.Wait()
	if got, _ := os.ReadFile(filepath.Join(dir, "d/f")); !bytes.Equal(got, bytes.Repeat([]byte{versions}, size)) {
		t.Errorf("final content is not the last version")
	}
	if fi, err := os.Lstat(filepath.Join(dir, "d/f")); err != nil || !fi.Mode().IsRegular() || fi.Mode().Perm()&^0o644 != 0 {
		t.Errorf("file info %v, error %v", fi.Mode(), err)
	}

	checkErr(t, d.WriteFile("d/sub", []byte("x")), hostfs.ErrIsDir, "d/sub")
	if got := listNames(t, filepath.Join(dir, "d")); !slices.Equal(got, []string{"f", "sub"}) {
		t.Errorf("d holds %q", got)
	}
}

// TestMkdirParentsNoFollow checks that missing directories are created with
// mode 0755 before umask, below a root and for a root itself, and that
// creating through a symbolic link is refused and creates nothing beyond it.
func TestMkdirParentsNoFollow(t *testing.T) {
	outside := t.TempDir()
	dir := tree(t, "a/", "in -> a", "out -> "+outside)
	d := openRoot(t, dir)
	for range 2 {
		sub, err := d.MkdirAll("x/y/z")
		if err != nil {
			t.Fatal(err)
		}
		sub.Close()
	}
	if err := d.WriteFile("p/q/f", []byte("f")); err != nil {
		t.Fatal(err)
	}
	r, err := hostfs.CreateRoot(filepath.Join(dir, "s/t"))
	if err != nil {
		t.Fatal(err)
	}
	r.Close()
	for _, p := range []string{"x", "x/y", "x/y/z", "p", "p/q", "s", "s/t"} {
		if fi, err := os.Lstat(filepath.Join(dir, p)); err != nil || !fi.IsDir() || fi.Mode().Perm()&^0o755 != 0 {
			t.Errorf("%s: mode %v, error %v", p, fi.Mode(), err)
		}
	}

	if err := os.Symlink("../a", filepath.Join(dir, "x/l")); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct{ path, link string }{{"in/q/r", "in"}, {"out/q", "out"}, {"x/l/q", "x/l"}} {
		sub, err := d.MkdirAll(c.path)
		if err == nil {
			sub.Close()
		}
		checkErr(t, err, hostfs.ErrSymlink, c.link)
		checkErr(t, d.WriteFile(c.path+"/f", []byte("f")), hostfs.ErrSymlink, c.link)
	}
	if got := listNames(t, filepath.Join(dir, "a")); len(got) != 0 {
		t.Errorf("a holds %q", got)
	}
	if got := listNames(t, outside); len(got) != 0 {
		t.Errorf("outside holds %q", got)
	}
}

// TestListMarksSymlinks checks that a listing is sorted by name, marks
// symbolic links without following them, and reports sizes and modification
// times.
func TestListMarksSymlinks(t *testing.T) {
	dir := tree(t, "d/", "d/inner", "f", "l -> d", "m -> f", "dangling -> nowhere")
	d := openRoot(t, dir)
	got, err := d.ReadDir("")
	if err != nil {
		t.Fatal(err)
	}
	want := []struct {
		name      string
		dir, link bool
	}{{"d", true, false}, {"dangling", false, true}, {"f", false, false}, {"l", false, true}, {"m", false, true}}
	if len(got) != len(want) {
		t.Fatalf("got %+v", got)
	}
	for i, w := range want {
		e := got[i]
		fi, lerr := os.Lstat(filepath.Join(dir, w.name))
		if lerr != nil {
			t.Fatal(lerr)
		}
		if e.Name != w.name || e.Dir != w.dir || e.Symlink != w.link || e.Size != fi.Size() || !e.ModTime.Equal(fi.ModTime()) {
			t.Errorf("entry %d: %+v, want %s dir=%v link=%v size=%d mtime=%v", i, e, w.name, w.dir, w.link, fi.Size(), fi.ModTime())
		}
	}
	inner, err := d.ReadDir("d")
	if err != nil || len(inner) != 1 || inner[0].Name != "inner" || inner[0].Size != int64(len("d/inner")) {
		t.Errorf("listing d: %+v, %v", inner, err)
	}
	_, err = d.ReadDir("l")
	checkErr(t, err, hostfs.ErrSymlink, "l")
}

// TestMissingComponent checks that a missing component, or an intermediate
// one that is not a directory, is ErrNotFound, and that a last component
// that is not a directory where one is needed is ErrNotDir.
func TestMissingComponent(t *testing.T) {
	dir := tree(t, "a/", "f")
	d := openRoot(t, dir)
	run := ops(d)
	for _, c := range []struct {
		op, path, at string
		want         error
	}{
		{"OpenFile", "nope", "nope", hostfs.ErrNotFound},
		{"OpenFile", "a/nope/f", "a/nope", hostfs.ErrNotFound},
		{"OpenFile", "f/x", "f", hostfs.ErrNotFound},
		{"OpenDir", "a/nope", "a/nope", hostfs.ErrNotFound},
		{"OpenDir", "f/x", "f", hostfs.ErrNotFound},
		{"OpenDir", "f", "f", hostfs.ErrNotDir},
		{"ReadDir", "f", "f", hostfs.ErrNotDir},
		{"MkdirAll", "f", "f", hostfs.ErrNotDir},
		{"MkdirAll", "f/x", "f", hostfs.ErrNotFound},
		{"WriteFile", "f/x", "f", hostfs.ErrNotFound},
	} {
		t.Run(c.op+"/"+c.path, func(t *testing.T) {
			checkErr(t, run[c.op](c.path), c.want, c.at)
		})
	}
	for _, c := range []struct {
		root string
		want error
	}{{filepath.Join(dir, "nope"), hostfs.ErrNotFound}, {filepath.Join(dir, "f"), hostfs.ErrNotDir}} {
		_, err := hostfs.OpenRoot(c.root)
		checkErr(t, err, c.want, c.root)
	}
}

// TestInvalidPath checks that a relative path that could leave the root or is
// not clean, and a root that is not a clean absolute path, are refused.
func TestInvalidPath(t *testing.T) {
	dir := tree(t, "a/")
	d := openRoot(t, filepath.Join(dir, "a"))
	for op, run := range ops(d) {
		t.Run(op, func(t *testing.T) {
			for _, p := range []string{"..", "../a", "/etc", "x/../..", "x//y", "x/./y", "x/", "x\x00y"} {
				checkErr(t, run(p), hostfs.ErrInvalidPath, p)
			}
		})
	}
	for _, root := range []string{"a", dir + "/a/..", dir + "/"} {
		_, err := hostfs.OpenRoot(root)
		checkErr(t, err, hostfs.ErrInvalidPath, root)
	}
}
