package files_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"golang.org/x/sys/unix"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/internal/files"
	"github.com/wangzw/deepflow/internal/exec/internal/port"
)

type stubExternal struct {
	projects map[ids.ProjectID]port.Project
	calls    int
}

func (s *stubExternal) Project(_ context.Context, id ids.ProjectID) (port.Project, error) {
	s.calls++
	p, ok := s.projects[id]
	if !ok {
		return port.Project{}, fmt.Errorf("%w: %s", exec.ErrNoSuchProject, id)
	}
	return p, nil
}

func (s *stubExternal) Platforms(context.Context) ([]port.Platform, error) { return nil, nil }

// fixture is a host layout below a temporary directory: the project source
// "projects" with the registered project root "projects/p", the program
// directory as a source without projects, a service-level fixed directory
// "service/fixed" that does not exist yet, and the configuration directory
// "claude" whose "projects" directory holds session records.
type fixture struct {
	base, root, service, config string
	o                           exec.Options
	ctx                         context.Context
	ext                         *stubExternal
	files                       *files.Files
	project                     ids.ProjectID
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	base := t.TempDir()
	x := &fixture{
		base:    base,
		root:    filepath.Join(base, "projects", "p"),
		service: filepath.Join(base, "service", "fixed"),
		config:  filepath.Join(base, "claude"),
		ctx:     tenanttest.Enter(t, context.Background(), "tenant-a"),
		project: ids.New[ids.ProjectID](),
	}
	mkdir(t, x.root)
	mkdir(t, filepath.Join(x.config, "projects"))
	mkdir(t, filepath.Join(base, "program"))
	x.ext = &stubExternal{projects: map[ids.ProjectID]port.Project{x.project: {Root: x.root}}}
	x.o = exec.Options{
		DataDir:          filepath.Join(base, "data"),
		ProgramDir:       filepath.Join(base, "program"),
		ServiceDir:       x.service,
		ClaudeConfigDir:  x.config,
		MemoryDir:        filepath.Join(base, "memory"),
		SessionRecordDir: filepath.Join(x.config, "projects"),
		CredentialDir:    filepath.Join(base, "credentials"),
		MountSources: []exec.MountSource{
			{Name: "projects", Root: filepath.Join(base, "projects"), Projects: true},
			{Name: "program", Root: filepath.Join(base, "program")},
		},
	}
	if err := x.o.Validate(); err != nil {
		t.Fatal(err)
	}
	x.files = files.New(x.o, x.ext)
	return x
}

func (x *fixture) ref(p string) exec.FileRef { return exec.FileRef{Project: x.project, Path: p} }

// register adds a project with the given root and returns its id.
func (x *fixture) register(root string) ids.ProjectID {
	id := ids.New[ids.ProjectID]()
	x.ext.projects[id] = port.Project{Root: root}
	return id
}

// ops returns the file operations of x on a reference, discarding results;
// with session, ReadSessionRecord and ListSessionRecords of the reference's
// path are among them.
func (x *fixture) ops(session bool) map[string]func(exec.FileRef) error {
	m := map[string]func(exec.FileRef) error{
		"WriteFile": func(r exec.FileRef) error { return x.files.WriteFile(x.ctx, r, []byte("new")) },
		"ReadFile":  func(r exec.FileRef) error { _, err := x.files.ReadFile(x.ctx, r); return err },
		"ListDir":   func(r exec.FileRef) error { _, err := x.files.ListDir(x.ctx, r); return err },
	}
	if session {
		m["ReadSessionRecord"] = func(r exec.FileRef) error {
			rc, err := x.files.ReadSessionRecord(x.ctx, r.Path)
			if err == nil {
				rc.Close()
			}
			return err
		}
		m["ListSessionRecords"] = func(r exec.FileRef) error {
			_, err := x.files.ListSessionRecords(x.ctx, r.Path)
			return err
		}
	}
	return m
}

func (x *fixture) readRecord(t *testing.T, rel string) (string, error) {
	t.Helper()
	rc, err := x.files.ReadSessionRecord(x.ctx, rel)
	if err != nil {
		return "", err
	}
	defer rc.Close()
	data, err := io.ReadAll(rc)
	if err != nil {
		t.Fatal(err)
	}
	return string(data), nil
}

func mkdir(t *testing.T, dir string) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
}

func writeHost(t *testing.T, p, data string) {
	t.Helper()
	mkdir(t, filepath.Dir(p))
	if err := os.WriteFile(p, []byte(data), 0o644); err != nil {
		t.Fatal(err)
	}
}

func symlink(t *testing.T, target, link string) {
	t.Helper()
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}
}

func missing(t *testing.T, p string) {
	t.Helper()
	if _, err := os.Lstat(p); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("%s exists (%v)", p, err)
	}
}

func names(entries []exec.DirEntry) []string {
	var out []string
	for _, e := range entries {
		out = append(out, e.Name)
	}
	return out
}

// TestFilesProjectRoundTrip checks writing, replacing, reading and listing
// files in a project, and how each operation treats an empty path, a
// directory, a file, a missing path and a missing project root.
func TestFilesProjectRoundTrip(t *testing.T) {
	x := newFixture(t)
	f, ctx := x.files, x.ctx
	for _, data := range []string{"first", "second version"} {
		if err := f.WriteFile(ctx, x.ref("a/b/msg.txt"), []byte(data)); err != nil {
			t.Fatal(err)
		}
		got, err := f.ReadFile(ctx, x.ref("a/b/msg.txt"))
		if err != nil || string(got) != data {
			t.Fatalf("ReadFile = %q, %v; want %q", got, err, data)
		}
	}
	if host, err := os.ReadFile(filepath.Join(x.root, "a", "b", "msg.txt")); string(host) != "second version" {
		t.Errorf("host file = %q, %v", host, err)
	}
	if err := f.WriteFile(ctx, x.ref("z.txt"), nil); err != nil {
		t.Fatal(err)
	}
	entries, err := f.ListDir(ctx, x.ref(""))
	if err != nil || !slices.Equal(names(entries), []string{"a", "z.txt"}) || !entries[0].Dir || entries[1].Dir {
		t.Errorf("ListDir(root) = %+v, %v", entries, err)
	}
	entries, err = f.ListDir(ctx, x.ref("a/b"))
	if err != nil || len(entries) != 1 || entries[0].Name != "msg.txt" || entries[0].Size != 14 || entries[0].ModTime.IsZero() {
		t.Errorf("ListDir(a/b) = %+v, %v", entries, err)
	}

	read := func(p string) error { _, err := f.ReadFile(ctx, x.ref(p)); return err }
	list := func(p string) error { _, err := f.ListDir(ctx, x.ref(p)); return err }
	for _, c := range []struct {
		name      string
		err, want error
	}{
		{"write empty path", f.WriteFile(ctx, x.ref(""), []byte("x")), exec.ErrInvalidRequest},
		{"read empty path", read(""), exec.ErrInvalidRequest},
		{"read directory", read("a"), exec.ErrInvalidRequest},
		{"write over directory", f.WriteFile(ctx, x.ref("a/b"), []byte("x")), exec.ErrInvalidRequest},
		{"list file", list("z.txt"), exec.ErrInvalidRequest},
		{"read missing", read("a/none"), exec.ErrFileNotFound},
		{"read below file", read("z.txt/x"), exec.ErrFileNotFound},
		{"list missing", list("none"), exec.ErrFileNotFound},
	} {
		if !errors.Is(c.err, c.want) {
			t.Errorf("%s: error %v, want %v", c.name, c.err, c.want)
		}
	}

	writeHost(t, filepath.Join(x.base, "projects", "plain"), "file")
	for _, root := range []string{"gone", "plain"} {
		id := x.register(filepath.Join(x.base, "projects", root))
		for name, op := range x.ops(false) {
			if err := op(exec.FileRef{Project: id, Path: "f"}); !errors.Is(err, exec.ErrFileNotFound) {
				t.Errorf("%s with project root %s: error %v, want ErrFileNotFound", name, root, err)
			}
		}
	}
	missing(t, filepath.Join(x.base, "projects", "gone"))
}

// TestFilesServiceDirCreated checks that the first write creates the missing
// service-level fixed directory and that reading or listing before it is
// ErrFileNotFound.
func TestFilesServiceDirCreated(t *testing.T) {
	x := newFixture(t)
	plan := exec.FileRef{Path: "plans/p.json"}
	if _, err := x.files.ReadFile(x.ctx, plan); !errors.Is(err, exec.ErrFileNotFound) {
		t.Errorf("ReadFile before the first write: error %v, want ErrFileNotFound", err)
	}
	if _, err := x.files.ListDir(x.ctx, exec.FileRef{}); !errors.Is(err, exec.ErrFileNotFound) {
		t.Errorf("ListDir before the first write: error %v, want ErrFileNotFound", err)
	}
	missing(t, filepath.Join(x.base, "service"))

	if err := x.files.WriteFile(x.ctx, plan, []byte("plan")); err != nil {
		t.Fatal(err)
	}
	if host, err := os.ReadFile(filepath.Join(x.service, "plans", "p.json")); string(host) != "plan" {
		t.Errorf("host file = %q, %v", host, err)
	}
	if got, err := x.files.ReadFile(x.ctx, plan); string(got) != "plan" || err != nil {
		t.Errorf("ReadFile = %q, %v", got, err)
	}
	if entries, err := x.files.ListDir(x.ctx, exec.FileRef{}); err != nil || len(entries) != 1 || entries[0].Name != "plans" || !entries[0].Dir {
		t.Errorf("ListDir = %+v, %v", entries, err)
	}
}

// TestRootErrorsHideHostPaths checks that the error of a root that cannot be
// used keeps its sentinel and names the root by its role, never by a
// configured directory or a project root, since the text may reach a
// session.
func TestRootErrorsHideHostPaths(t *testing.T) {
	x := newFixture(t)
	gone := x.register(filepath.Join(x.base, "projects", "gone"))
	outside := x.register(filepath.Join(x.base, "elsewhere"))
	if err := os.RemoveAll(x.o.SessionRecordDir); err != nil {
		t.Fatal(err)
	}
	o := x.o
	o.SessionRecordDir = filepath.Join(x.base, "records")
	apart := files.New(o, x.ext)
	ops := x.ops(true)
	onProject := func(id ids.ProjectID) []error {
		var errs []error
		for _, op := range x.ops(false) {
			errs = append(errs, op(exec.FileRef{Project: id, Path: "f"}))
		}
		return errs
	}
	type rootCase struct {
		name, role string
		want       error
		errs       []error
	}
	cases := []rootCase{
		{"service directory missing", "service directory", exec.ErrFileNotFound, []error{ops["ReadFile"](exec.FileRef{Path: "f"}), ops["ListDir"](exec.FileRef{})}},
		{"project root missing", "project root", exec.ErrFileNotFound, onProject(gone)},
		{"project root outside every project directory", "project root", exec.ErrPathNotAllowed, onProject(outside)},
		{"session record directory missing", "session record directory", exec.ErrFileNotFound, []error{ops["ReadSessionRecord"](exec.FileRef{Path: "r.jsonl"}), ops["ListSessionRecords"](exec.FileRef{})}},
		{"session record directory outside the configuration directory missing", "session record directory", exec.ErrFileNotFound, func() []error {
			_, rerr := apart.ReadSessionRecord(x.ctx, "r.jsonl")
			_, lerr := apart.ListSessionRecords(x.ctx, "")
			return []error{rerr, lerr}
		}()},
	}
	writeHost(t, filepath.Join(x.base, "service"), "file")
	cases = append(cases, rootCase{"service directory below a file", "service directory", exec.ErrFileNotFound, append(onProject(""), ops["ListDir"](exec.FileRef{}))})

	for _, c := range cases {
		for _, err := range c.errs {
			if !errors.Is(err, c.want) || !strings.Contains(fmt.Sprint(err), c.role) || strings.Contains(fmt.Sprint(err), x.base) {
				t.Errorf("%s: error %v, want %v naming the %s and no path below %s", c.name, err, c.want, c.role, x.base)
			}
		}
	}
}

// TestPathOutsideRootRejected checks that a path that is not clean and
// relative, or has a NUL, is ErrInvalidRequest for every operation, a
// session record included, before the host is touched.
func TestPathOutsideRootRejected(t *testing.T) {
	x := newFixture(t)
	secret := filepath.Join(x.base, "projects", "secret")
	writeHost(t, secret, "secret")
	paths := []string{"..", "../secret", "a/../../secret", secret, "/etc/passwd", "a\x00b", ".", "./a", "a//b", "a/"}
	for name, op := range x.ops(true) {
		for _, p := range paths {
			for _, r := range []exec.FileRef{x.ref(p), {Path: p}} {
				if err := op(r); !errors.Is(err, exec.ErrInvalidRequest) {
					t.Errorf("%s(%+v): error %v, want ErrInvalidRequest", name, r, err)
				}
			}
		}
	}
	for name, op := range x.ops(false) {
		if err := op(exec.FileRef{Project: "p", Path: "f"}); !errors.Is(err, exec.ErrInvalidRequest) {
			t.Errorf("%s with a malformed project id: error %v, want ErrInvalidRequest", name, err)
		}
	}
	if x.ext.calls != 0 {
		t.Errorf("external asked %d times", x.ext.calls)
	}
	missing(t, filepath.Join(x.base, "service"))
	if host, err := os.ReadFile(secret); string(host) != "secret" {
		t.Errorf("secret = %q, %v", host, err)
	}
}

// TestFilesSymlinkRejected checks that a symbolic link anywhere on the path
// from the project source down is ErrSymlink for reading, writing and
// listing, changes nothing it points to, and is marked in listings.
func TestFilesSymlinkRejected(t *testing.T) {
	x := newFixture(t)
	outside := filepath.Join(x.base, "outside")
	writeHost(t, filepath.Join(outside, "f"), "outside")
	writeHost(t, filepath.Join(x.root, "real", "f"), "inside")
	symlink(t, "real", filepath.Join(x.root, "lin"))
	symlink(t, outside, filepath.Join(x.root, "out"))
	symlink(t, "../real", filepath.Join(x.root, "real", "ld"))
	symlink(t, "f", filepath.Join(x.root, "real", "lf"))
	symlink(t, "p", filepath.Join(x.base, "projects", "alias"))
	alias := x.register(filepath.Join(x.base, "projects", "alias"))

	for _, c := range []struct {
		ref exec.FileRef
		at  string
	}{
		{x.ref("lin/f"), "lin"},
		{x.ref("lin"), "lin"},
		{x.ref("out/f"), "out"},
		{x.ref("out/new"), "out"},
		{x.ref("real/ld/f"), "real/ld"},
		{x.ref("real/lf"), "real/lf"},
		{exec.FileRef{Project: alias, Path: "real/f"}, "alias"},
		{exec.FileRef{Project: alias}, "alias"},
	} {
		for name, op := range x.ops(false) {
			if name != "ListDir" && c.ref.Path == "" {
				continue
			}
			err := op(c.ref)
			if !errors.Is(err, exec.ErrSymlink) || !strings.Contains(err.Error(), c.at) {
				t.Errorf("%s(%q): error %v, want ErrSymlink naming %s", name, c.ref.Path, err, c.at)
			}
		}
	}
	missing(t, filepath.Join(outside, "new"))
	for p, want := range map[string]string{filepath.Join(outside, "f"): "outside", filepath.Join(x.root, "real", "f"): "inside"} {
		if host, err := os.ReadFile(p); string(host) != want {
			t.Errorf("%s = %q, %v", p, host, err)
		}
	}

	entries, err := x.files.ListDir(x.ctx, x.ref("real"))
	if err != nil || !slices.Equal(names(entries), []string{"f", "ld", "lf"}) {
		t.Fatalf("ListDir(real) = %+v, %v", entries, err)
	}
	for _, e := range entries {
		if e.Symlink != (e.Name != "f") || e.Dir {
			t.Errorf("entry %+v", e)
		}
	}
}

func within(t *testing.T, fn func() error) error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- fn() }()
	select {
	case err := <-done:
		return err
	case <-time.After(10 * time.Second):
		t.Fatal("the open blocked")
		return nil
	}
}

// TestFilesNonRegularRefused checks that reading a named pipe, in a project
// or among session records, is ErrPathNotAllowed without blocking.
func TestFilesNonRegularRefused(t *testing.T) {
	x := newFixture(t)
	mkdir(t, filepath.Join(x.config, "projects", "enc"))
	for _, p := range []string{filepath.Join(x.root, "pipe"), filepath.Join(x.config, "projects", "enc", "pipe.jsonl")} {
		if err := unix.Mkfifo(p, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	ops := x.ops(true)
	for name, r := range map[string]exec.FileRef{"ReadFile": x.ref("pipe"), "ReadSessionRecord": {Path: "enc/pipe.jsonl"}} {
		if err := within(t, func() error { return ops[name](r) }); !errors.Is(err, exec.ErrPathNotAllowed) {
			t.Errorf("%s: error %v, want ErrPathNotAllowed", name, err)
		}
	}
}

// TestSessionRecordScope checks that session records, subagent records
// included, are read below the session-record directory and that nothing
// else in the configuration directory can be reached.
func TestSessionRecordScope(t *testing.T) {
	x := newFixture(t)
	records := filepath.Join(x.config, "projects")
	writeHost(t, filepath.Join(x.config, ".credentials.json"), "secret")
	writeHost(t, filepath.Join(records, "-work-p", "s1.jsonl"), "record")
	writeHost(t, filepath.Join(records, "-work-p", "s1", "subagents", "a1.jsonl"), "subagent")
	symlink(t, "../../.credentials.json", filepath.Join(records, "-work-p", "leak.jsonl"))

	for _, c := range []struct {
		rel, want string
		err       error
	}{
		{"-work-p/s1.jsonl", "record", nil},
		{"-work-p/s1/subagents/a1.jsonl", "subagent", nil},
		{"../.credentials.json", "", exec.ErrInvalidRequest},
		{"-work-p/leak.jsonl", "", exec.ErrSymlink},
		{"", "", exec.ErrInvalidRequest},
		{"-work-p/none.jsonl", "", exec.ErrFileNotFound},
		{"-work-p/s1", "", exec.ErrInvalidRequest},
	} {
		got, err := x.readRecord(t, c.rel)
		if got != c.want || !errors.Is(err, c.err) {
			t.Errorf("ReadSessionRecord(%q) = %q, %v; want %q, %v", c.rel, got, err, c.want, c.err)
		}
	}

	if err := os.RemoveAll(records); err != nil {
		t.Fatal(err)
	}
	if _, err := x.readRecord(t, "-work-p/s1.jsonl"); !errors.Is(err, exec.ErrFileNotFound) {
		t.Errorf("without the directory: error %v, want ErrFileNotFound", err)
	}
	symlink(t, ".", records)
	if _, err := x.readRecord(t, ".credentials.json"); !errors.Is(err, exec.ErrSymlink) {
		t.Errorf("directory replaced by a link: error %v, want ErrSymlink", err)
	}

	o := x.o
	o.SessionRecordDir = filepath.Join(x.base, "records")
	writeHost(t, filepath.Join(o.SessionRecordDir, "r.jsonl"), "elsewhere")
	x.files = files.New(o, x.ext)
	if got, err := x.readRecord(t, "r.jsonl"); got != "elsewhere" || err != nil {
		t.Errorf("directory outside the configuration directory: %q, %v", got, err)
	}
}

// TestListSessionRecords checks listing the session-record directory and the
// directories below it, that links below the configuration directory are
// never followed, and the sentinel of each bad rel.
func TestListSessionRecords(t *testing.T) {
	x := newFixture(t)
	records := filepath.Join(x.config, "projects")
	writeHost(t, filepath.Join(x.config, ".credentials.json"), "secret")
	writeHost(t, filepath.Join(records, "-work-p", "s1.jsonl"), "record")
	writeHost(t, filepath.Join(records, "-work-p", "s1", "subagents", "a1.jsonl"), "subagent")
	writeHost(t, filepath.Join(records, "-work-q", "s2.jsonl"), "r2")
	symlink(t, "../../.credentials.json", filepath.Join(records, "-work-p", "leak.jsonl"))
	symlink(t, "..", filepath.Join(records, "up"))

	for _, c := range []struct {
		rel                string
		names, dirs, links []string
	}{
		{"", []string{"-work-p", "-work-q", "up"}, []string{"-work-p", "-work-q"}, []string{"up"}},
		{"-work-p", []string{"leak.jsonl", "s1", "s1.jsonl"}, []string{"s1"}, []string{"leak.jsonl"}},
		{"-work-p/s1/subagents", []string{"a1.jsonl"}, nil, nil},
	} {
		entries, err := x.files.ListSessionRecords(x.ctx, c.rel)
		if err != nil || !slices.Equal(names(entries), c.names) {
			t.Errorf("ListSessionRecords(%q) = %+v, %v; want %v", c.rel, entries, err, c.names)
			continue
		}
		for _, e := range entries {
			if e.Dir != slices.Contains(c.dirs, e.Name) || e.Symlink != slices.Contains(c.links, e.Name) || e.ModTime.IsZero() {
				t.Errorf("ListSessionRecords(%q): entry %+v", c.rel, e)
			}
		}
	}
	if entries, err := x.files.ListSessionRecords(x.ctx, "-work-p/s1/subagents"); err != nil || len(entries) != 1 || entries[0].Size != 8 {
		t.Errorf("ListSessionRecords(subagents) = %+v, %v; want a1.jsonl of 8 bytes", entries, err)
	}

	for _, c := range []struct {
		rel, at string
		err     error
	}{
		{"none", "none", exec.ErrFileNotFound},
		{"-work-p/none", "-work-p/none", exec.ErrFileNotFound},
		{"-work-p/s1.jsonl/x", "-work-p/s1.jsonl", exec.ErrFileNotFound},
		{"-work-p/s1.jsonl", "-work-p/s1.jsonl", exec.ErrInvalidRequest},
		{"up", "up", exec.ErrSymlink},
		{"up/projects", "up", exec.ErrSymlink},
		{"-work-p/leak.jsonl", "-work-p/leak.jsonl", exec.ErrSymlink},
		{"..", "", exec.ErrInvalidRequest},
		{"../projects", "", exec.ErrInvalidRequest},
		{"-work-p/../..", "", exec.ErrInvalidRequest},
		{records, "", exec.ErrInvalidRequest},
		{"/etc", "", exec.ErrInvalidRequest},
		{".", "", exec.ErrInvalidRequest},
		{"-work-p/", "", exec.ErrInvalidRequest},
	} {
		entries, err := x.files.ListSessionRecords(x.ctx, c.rel)
		if entries != nil || !errors.Is(err, c.err) || !strings.Contains(fmt.Sprint(err), c.at) {
			t.Errorf("ListSessionRecords(%q) = %+v, %v; want %v naming %q", c.rel, entries, err, c.err, c.at)
		}
	}

	if err := os.RemoveAll(records); err != nil {
		t.Fatal(err)
	}
	if _, err := x.files.ListSessionRecords(x.ctx, ""); !errors.Is(err, exec.ErrFileNotFound) {
		t.Errorf("without the directory: error %v, want ErrFileNotFound", err)
	}
	symlink(t, ".", records)
	if entries, err := x.files.ListSessionRecords(x.ctx, ""); !errors.Is(err, exec.ErrSymlink) {
		t.Errorf("directory replaced by a link: %+v, %v; want ErrSymlink", entries, err)
	}

	if err := os.Remove(records); err != nil {
		t.Fatal(err)
	}
	writeHost(t, filepath.Join(records, "r.jsonl"), "record")
	symlink(t, "claude", filepath.Join(x.base, "claude-link"))
	writeHost(t, filepath.Join(x.base, "records", "r2.jsonl"), "elsewhere")
	symlink(t, "records", filepath.Join(x.base, "records-link"))
	for _, c := range []struct{ config, dir, want string }{
		{filepath.Join(x.base, "claude-link"), filepath.Join(x.base, "claude-link", "projects"), "r.jsonl"},
		{x.config, filepath.Join(x.base, "records-link"), "r2.jsonl"},
	} {
		o := x.o
		o.ClaudeConfigDir, o.SessionRecordDir = c.config, c.dir
		entries, err := files.New(o, x.ext).ListSessionRecords(x.ctx, "")
		if err != nil || !slices.Equal(names(entries), []string{c.want}) {
			t.Errorf("records in %s with configuration %s: %+v, %v; want %s", c.dir, c.config, entries, err, c.want)
		}
	}
}

// TestFilesNeedTenant checks that every file operation without a tenant in
// ctx returns tenant.ErrNoTenantInContext unchanged before checking its
// arguments or touching anything.
func TestFilesNeedTenant(t *testing.T) {
	x := newFixture(t)
	for _, ctx := range []context.Context{context.Background(), tenant.CrossTenant(x.ctx)} {
		x.ctx = ctx
		for name, op := range x.ops(true) {
			for _, r := range []exec.FileRef{x.ref("f"), {Path: "f"}, {Project: "p", Path: ".."}} {
				if err := op(r); !errors.Is(err, tenant.ErrNoTenantInContext) || errors.Unwrap(err) != nil {
					t.Errorf("%s(%+v): error %v, want tenant.ErrNoTenantInContext", name, r, err)
				}
			}
		}
	}
	if x.ext.calls != 0 {
		t.Errorf("external asked %d times", x.ext.calls)
	}
	missing(t, filepath.Join(x.base, "service"))
	missing(t, filepath.Join(x.root, "f"))
}

// TestFilesNoSuchProject checks that a project external does not know is
// ErrNoSuchProject for every operation.
func TestFilesNoSuchProject(t *testing.T) {
	x := newFixture(t)
	unknown := ids.New[ids.ProjectID]()
	for name, op := range x.ops(false) {
		if err := op(exec.FileRef{Project: unknown, Path: "f"}); !errors.Is(err, exec.ErrNoSuchProject) {
			t.Errorf("%s: error %v, want ErrNoSuchProject", name, err)
		}
	}
}

// TestFilesProjectOutsideSources checks that a project whose root is not
// strictly inside a project source is ErrPathNotAllowed for every operation
// and nothing is written there.
func TestFilesProjectOutsideSources(t *testing.T) {
	x := newFixture(t)
	roots := []string{
		filepath.Join(x.base, "projects"),
		filepath.Join(x.base, "program", "p"),
		filepath.Join(x.base, "elsewhere"),
		filepath.Join(x.base, "projects-old", "p"),
		x.base + "/projects/../elsewhere",
		"projects/p",
	}
	for _, root := range roots[:4] {
		mkdir(t, root)
	}
	for _, root := range roots {
		id := x.register(root)
		for name, op := range x.ops(false) {
			if err := op(exec.FileRef{Project: id, Path: "f"}); !errors.Is(err, exec.ErrPathNotAllowed) {
				t.Errorf("%s with project root %s: error %v, want ErrPathNotAllowed", name, root, err)
			}
		}
	}
	for _, root := range roots[:4] {
		missing(t, filepath.Join(root, "f"))
	}
}
