package assembly

import (
	"context"
	"errors"
	"io/fs"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/exectest"
	"github.com/wangzw/deepflow/internal/intake"
)

// countingCommands counts the readers it opens and closes, records whether a
// read asked to follow, gives the next reader opened a failing Next when
// nextErr is set, and runs beforeGet before Get.
type countingCommands struct {
	exec.Commands
	mu             sync.Mutex
	opened, closed int
	followed       bool
	nextErr        error
	beforeGet      func()
}

func (c *countingCommands) ReadOutput(ctx context.Context, id ids.CommandID, s exec.Stream, offset int64, follow bool) (exec.OutputReader, error) {
	r, err := c.Commands.ReadOutput(ctx, id, s, offset, follow)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.followed = c.followed || follow
	if err != nil {
		return nil, err
	}
	c.opened++
	rd := &countingReader{OutputReader: r, c: c, err: c.nextErr}
	c.nextErr = nil
	return rd, nil
}

func (c *countingCommands) Get(ctx context.Context, id ids.CommandID) (exec.CommandInfo, error) {
	if c.beforeGet != nil {
		c.beforeGet()
	}
	return c.Commands.Get(ctx, id)
}

type countingReader struct {
	exec.OutputReader
	c    *countingCommands
	err  error
	once sync.Once
}

func (r *countingReader) Next(ctx context.Context) (exec.OutputItem, error) {
	if r.err != nil {
		return exec.OutputItem{}, r.err
	}
	return r.OutputReader.Next(ctx)
}

func (r *countingReader) Close() error {
	r.once.Do(func() {
		r.c.mu.Lock()
		r.c.closed++
		r.c.mu.Unlock()
	})
	return r.OutputReader.Close()
}

func chunkOf(next int64, ended bool, items ...intake.QueryOutputItem) intake.QueryOutputChunk {
	return intake.QueryOutputChunk{Items: items, Next: next, Ended: ended}
}

func data(offset int64, s string) intake.QueryOutputItem {
	return intake.QueryOutputItem{Offset: offset, Data: []byte(s)}
}

// TestCommandOutputAdapter checks reads up to the limit with gaps in order,
// the end only once the command finished and its whole output was read, the
// reader closed on every path, and the mapping of exec's errors.
func TestCommandOutputAdapter(t *testing.T) {
	ctx := context.Background()
	f := exectest.New()
	sb, err := f.Sandboxes().Create(ctx, exec.CreateRequest{Key: "sb", Kind: exec.KindSession, Declaration: exec.Declaration{Image: "img"}})
	must(t, err)
	res, err := f.Commands().Start(ctx, exec.StartRequest{Sandbox: exec.ByID(sb), Key: "c", Origin: "run-1", Argv: []string{"make"}, Dir: "/work"})
	must(t, err)
	id := res.ID
	must(t, f.AppendOutput(id, exec.Stdout, []byte("hello")))
	must(t, f.AddGap(id, exec.Stdout, 3))
	must(t, f.AppendOutput(id, exec.Stdout, []byte("world")))
	must(t, f.AppendOutput(id, exec.Stderr, []byte("oops")))
	cmds := &countingCommands{Commands: f.Commands()}
	a := newQueryCommandOutputs(cmds)

	check := func(stream intake.QueryStream, from int64, limit int, want intake.QueryOutputChunk) {
		t.Helper()
		got, err := a.ReadCommand(ctx, id, stream, from, limit)
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("ReadCommand(%s, %d, %d) = %+v, %v; want %+v", stream, from, limit, got, err, want)
		}
	}
	gap := intake.QueryOutputItem{Offset: 5, Gap: &intake.QueryGap{From: 5, To: 8}}
	check(intake.QueryStdout, 0, 7, chunkOf(10, false, data(0, "hello"), gap, data(8, "wo")))
	check(intake.QueryStdout, 10, 100, chunkOf(13, false, data(10, "rld")))
	check(intake.QueryStderr, 0, 100, chunkOf(4, false, data(0, "oops")))
	cmds.beforeGet = func() {
		cmds.beforeGet = nil
		must(t, f.AppendOutput(id, exec.Stdout, []byte("!")))
		must(t, f.Finish(id, 0))
	}
	check(intake.QueryStdout, 13, 100, chunkOf(13, false))
	check(intake.QueryStdout, 13, 100, chunkOf(14, true, data(13, "!")))
	check(intake.QueryStdout, 0, 5, chunkOf(5, false, data(0, "hello")))
	check(intake.QueryStdout, 14, 100, chunkOf(14, true))

	other := &fs.PathError{Op: "read", Path: "/srv/exec/output", Err: fs.ErrClosed}
	for _, tc := range []struct {
		name  string
		id    ids.CommandID
		from  int64
		setup func()
		want  error
		text  string
	}{
		{"unknown command", ids.New[ids.CommandID](), 0, nil, intake.ErrQueryNoSuchTarget, intake.ErrQueryNoSuchTarget.Error()},
		{"negative offset", id, -1, nil, intake.ErrQueryBadOffset, intake.ErrQueryBadOffset.Error()},
		{"beyond the saved end", id, 15, nil, intake.ErrQueryBadOffset, intake.ErrQueryBadOffset.Error()},
		{"open fails", id, 0, func() { f.FailNext(exectest.MethodReadOutput, other) }, other, "intake: exec: read output"},
		{"next fails", id, 0, func() { cmds.nextErr = other }, other, "intake: exec: read output"},
		{"get fails", id, 14, func() { f.FailNext(exectest.MethodGet, other) }, other, "intake: exec: get command"},
		{"gone at get", id, 14, func() { f.FailNext(exectest.MethodGet, exec.ErrNoSuchCommand) }, intake.ErrQueryNoSuchTarget, intake.ErrQueryNoSuchTarget.Error()},
	} {
		if tc.setup != nil {
			tc.setup()
		}
		_, err := a.ReadCommand(ctx, tc.id, intake.QueryStdout, tc.from, 100)
		if !errors.Is(err, tc.want) || err.Error() != tc.text {
			t.Errorf("%s: error = %v, want %q matching %v", tc.name, err, tc.text, tc.want)
		}
	}
	if cmds.opened == 0 || cmds.opened != cmds.closed || cmds.followed {
		t.Errorf("readers opened %d, closed %d, followed %v; want all closed and none following", cmds.opened, cmds.closed, cmds.followed)
	}
}

// TestProjectFilesAdapter checks listing and reading a project's files
// through exec, the refusal of the empty project and the mapping of exec's
// errors.
func TestProjectFilesAdapter(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2027, 1, 1, 8, 0, 0, 0, time.UTC)
	f := exectest.New(exectest.WithClock(func() time.Time { return t0 }))
	p := ids.New[ids.ProjectID]()
	f.AddProject(p)
	f.SeedFile(exec.FileRef{Project: p, Path: "README"}, []byte("hi"))
	f.SeedFile(exec.FileRef{Project: p, Path: "docs/plan.md"}, []byte("plan"))
	f.SeedFile(exec.FileRef{Project: p, Path: "link/x"}, []byte("x"))
	f.SetSymlink(exec.FileRef{Project: p, Path: "link"}, true)
	f.SetNotAllowed(exec.FileRef{Project: p, Path: "secret"}, true)
	a := newQueryProjectFiles(f.Files())

	entries, err := a.ListDir(ctx, p, "")
	want := []intake.QueryFileEntry{
		{Name: "README", Kind: intake.QueryFileRegular, ModTime: t0},
		{Name: "docs", Kind: intake.QueryFileDir, ModTime: t0},
		{Name: "link", Kind: intake.QueryFileSymlink, ModTime: t0},
	}
	if err != nil || !reflect.DeepEqual(entries, want) {
		t.Errorf("ListDir = %+v, %v; want %+v", entries, err, want)
	}
	if got, err := a.ReadFile(ctx, p, "docs/plan.md"); err != nil || string(got) != "plan" {
		t.Errorf("ReadFile = %q, %v; want the content", got, err)
	}

	calls := len(f.Calls())
	other := &fs.PathError{Op: "stat", Path: "/srv/projects/p", Err: fs.ErrInvalid}
	refused, notFound := intake.ErrQueryPathRefused, intake.ErrQueryFileNotFound
	for _, tc := range []struct {
		name    string
		project ids.ProjectID
		path    string
		fail    bool
		want    error
	}{
		{"empty project", "", "README", false, refused},
		{"unknown project", ids.New[ids.ProjectID](), "README", false, notFound},
		{"missing", p, "nothing", false, notFound},
		{"not allowed", p, "secret", false, refused},
		{"symbolic link", p, "link/x", false, refused},
		{"invalid path", p, "../up", false, refused},
		{"failure", p, "README", true, other},
	} {
		for _, op := range []struct {
			m    exectest.Method
			call func() error
			text string
		}{
			{exectest.MethodListDir, func() error { _, err := a.ListDir(ctx, tc.project, tc.path); return err }, "intake: exec: list directory"},
			{exectest.MethodReadFile, func() error { _, err := a.ReadFile(ctx, tc.project, tc.path); return err }, "intake: exec: read file"},
		} {
			if tc.fail {
				f.FailNext(op.m, other)
			}
			err := op.call()
			text := tc.want.Error()
			if tc.fail {
				text = op.text
			}
			if !errors.Is(err, tc.want) || err.Error() != text {
				t.Errorf("%s %s: error = %v, want %q matching %v", op.m, tc.name, err, text, tc.want)
			}
		}
		if tc.project == "" && len(f.Calls()) != calls {
			t.Errorf("the empty project reached exec: %v", f.Calls()[calls:])
		}
	}
}
