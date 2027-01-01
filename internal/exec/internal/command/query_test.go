package command

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/clock/clocktest"
	"github.com/vislake/speed/pkg/sandbox"
	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/internal/sandboxfake"
)

// renderItem shows a chunk as "offset:bytes" and a gap as "gap from-to".
func renderItem(it exec.OutputItem) string {
	if it.Gap != nil {
		return fmt.Sprintf("gap %d-%d", it.Gap.From, it.Gap.To)
	}
	return fmt.Sprintf("%d:%s", it.Chunk.Offset, it.Chunk.Data)
}

// joinItems joins items and the text of the error that ended them, "EOF" for io.EOF.
func joinItems(items []string, err error) string {
	if errors.Is(err, io.EOF) {
		return strings.Join(append(items, "EOF"), " ")
	}
	return strings.Join(append(items, err.Error()), " ")
}

func withTouchInterval(d time.Duration) func(*Options) {
	return func(o *Options) { o.TouchInterval = d }
}

// TestGetCommandInfo checks what Get reports: the record, its fetch records, the saved end and gaps
// of each stream, the later of the recorded and the in-memory last output time, and reachability.
func TestGetCommandInfo(t *testing.T) {
	clock := clocktest.New(time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC))
	r := newRig(t, withTouchInterval(time.Hour), func(o *Options) { o.Now = clock.Now })
	req := r.req("k")
	req.Env = map[string]string{"A": "1"}
	req.Timeout = time.Minute
	res := r.start(req)
	id, bc := res.ID, r.record(res.ID).BackendCommandID
	fetchAt := clock.Now()
	r.records.SeedFetch(r.ctx, id, Fetch{At: fetchAt, Names: []string{"tok"}, OK: true})

	info, err := r.svc.Get(r.ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if info.ID != id || info.Key != "k" || info.Sandbox != r.sandbox || info.State != exec.CommandRunning ||
		!slices.Equal(info.Argv, []string{"make", "check"}) || info.Env["A"] != "1" || info.Timeout != time.Minute ||
		!info.ConfirmedStarted || !info.BackendReachable || info.LastOutputAt != nil {
		t.Fatalf("Get: %+v", info)
	}
	if info.Stdout.End != 0 || info.Stdout.Gaps != nil || info.Stderr.End != 0 {
		t.Fatalf("streams without a file: %+v %+v", info.Stdout, info.Stderr)
	}
	if len(info.Fetches) != 1 || !info.Fetches[0].At.Equal(fetchAt) || !info.Fetches[0].OK || !slices.Equal(info.Fetches[0].Names, []string{"tok"}) {
		t.Fatalf("fetches: %+v", info.Fetches)
	}

	r.write(bc, sandbox.Stdout, "abcd")
	eventually(t, "the output is recorded", func() bool { return r.record(id).LastOutputAt != nil })
	persisted := *r.record(id).LastOutputAt
	clock.Advance(time.Second)
	if derr := r.fake.DropOutput(bc, sandbox.Stdout, 4); derr != nil {
		t.Fatal(derr)
	}
	r.write(bc, sandbox.Stdout, "efgh")
	r.write(bc, sandbox.Stderr, "xy")
	eventually(t, "both streams are saved", func() bool {
		return r.saved(id, sandbox.Stdout) == "0:abcd | gap 4-8 | 8:efgh" && r.saved(id, sandbox.Stderr) == "0:xy"
	})
	info, err = r.svc.Get(r.ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if info.Stdout.End != 12 || !slices.Equal(info.Stdout.Gaps, []exec.Gap{{From: 4, To: 8}}) || info.Stderr.End != 2 || info.Stderr.Gaps != nil {
		t.Fatalf("streams: %+v %+v", info.Stdout, info.Stderr)
	}
	if !r.record(id).LastOutputAt.Equal(persisted) {
		t.Fatal("the test needs the recorded last output time to stay behind")
	}
	if at := info.LastOutputAt; at == nil || !at.After(persisted) || !at.Equal(r.lastOutput(id)) {
		t.Fatalf("LastOutputAt %v, want the in-memory %v, later than the recorded %v", at, r.lastOutput(id), persisted)
	}

	r.fake.SetUnreachable(true)
	eventually(t, "Get reports the backend unreachable", func() bool {
		i, err := r.svc.Get(r.ctx, id)
		return err == nil && !i.BackendReachable && i.State == exec.CommandRunning
	})
	r.fake.SetUnreachable(false)
	eventually(t, "Get reports the backend reachable again", func() bool {
		i, err := r.svc.Get(r.ctx, id)
		return err == nil && i.BackendReachable
	})

	if _, err := r.svc.Get(r.ctx, ids.New[ids.CommandID]()); !errors.Is(err, exec.ErrNoSuchCommand) {
		t.Fatalf("unknown command: %v", err)
	}
	if _, err := r.svc.Get(context.Background(), id); !errors.Is(err, tenant.ErrNoTenantInContext) {
		t.Fatalf("no tenant: %v", err)
	}
}

// TestReachabilityWithoutReadingTasks checks that for a command whose output is not being read, a
// finished one or one starting without a backend command id, Get and List ask the sandbox module's
// Pinger whether the backend is reachable, reachable and unreachable, and that a command whose output
// is being read is answered from its reads without asking.
func TestReachabilityWithoutReadingTasks(t *testing.T) {
	r := newRig(t)
	done, bc := r.running("done")
	if err := r.fake.Exit(bc, 0); err != nil {
		t.Fatal(err)
	}
	r.finished(done)
	eventually(t, "the output of the finished command is no longer read", func() bool {
		return r.svc.trackers.get(trackKey{tenant: "tenant-a", id: done}) == nil
	})
	waiting := r.interrupted(r.req("waiting"), time.Now()).ID
	unread := []ids.CommandID{done, waiting}

	reachable := func(id ids.CommandID) bool {
		t.Helper()
		info, err := r.svc.Get(r.ctx, id)
		if err != nil {
			t.Fatalf("Get %s: %v", id, err)
		}
		return info.BackendReachable
	}
	listed := func() map[ids.CommandID]bool {
		t.Helper()
		infos, err := r.svc.List(r.ctx, exec.ByID(r.sandbox), exec.CommandQuery{})
		if err != nil {
			t.Fatal(err)
		}
		out := map[ids.CommandID]bool{}
		for _, i := range infos {
			out[i.ID] = i.BackendReachable
		}
		return out
	}
	check := func(backend string, want bool) {
		t.Helper()
		got := listed()
		for _, id := range unread {
			if reachable(id) != want || got[id] != want {
				t.Errorf("command %s with the backend %s: BackendReachable from Get %v, from List %v, want %v",
					id, backend, reachable(id), got[id], want)
			}
		}
	}

	check("reachable", true)
	r.fake.SetUnreachable(true)
	check("unreachable", false)
	r.fake.SetUnreachable(false)
	check("reachable again", true)

	read, _ := r.running("read")
	pings := r.fake.Calls(sandboxfake.MethodPing)
	if !reachable(read) {
		t.Error("a command whose output is read: BackendReachable false")
	}
	if n := r.fake.Calls(sandboxfake.MethodPing); n != pings {
		t.Errorf("Get of a command whose output is read asked the Pinger %d times", n-pings)
	}
}

// TestListCommands checks order, state filter, limit, after, an unknown after, a dedicated reference
// and that a command the sandbox module holds without an exec record does not appear.
func TestListCommands(t *testing.T) {
	r := newRig(t)
	a, _ := r.running("a")
	b, bb := r.running("b")
	c, _ := r.running("c")
	r.records.SeedFetch(r.ctx, a, Fetch{At: time.Now(), Names: []string{"n"}})
	// A command exec does not know, as the signing helper is.
	if _, err := r.fake.Run(r.ctx, r.backend, sandbox.CommandSpec{IdempotencyKey: "helper", NoTimeout: true, Argv: []string{"helper"}}); err != nil {
		t.Fatal(err)
	}
	if err := r.fake.Exit(bb, 0); err != nil {
		t.Fatal(err)
	}
	r.finished(b)

	list := func(ref exec.SandboxRef, q exec.CommandQuery) []ids.CommandID {
		t.Helper()
		infos, err := r.svc.List(r.ctx, ref, q)
		if err != nil {
			t.Fatalf("List %+v: %v", q, err)
		}
		var got []ids.CommandID
		for _, i := range infos {
			got = append(got, i.ID)
		}
		return got
	}
	ref := exec.ByID(r.sandbox)
	for _, c := range []struct {
		name string
		q    exec.CommandQuery
		want []ids.CommandID
	}{
		{"all", exec.CommandQuery{}, []ids.CommandID{a, b, c}},
		{"running", exec.CommandQuery{State: exec.CommandRunning}, []ids.CommandID{a, c}},
		{"finished", exec.CommandQuery{State: exec.CommandFinished}, []ids.CommandID{b}},
		{"limit", exec.CommandQuery{Limit: 2}, []ids.CommandID{a, b}},
		{"after", exec.CommandQuery{After: a}, []ids.CommandID{b, c}},
		{"after and limit", exec.CommandQuery{After: a, Limit: 1}, []ids.CommandID{b}},
		{"after the last", exec.CommandQuery{After: c}, nil},
	} {
		if got := list(ref, c.q); !slices.Equal(got, c.want) {
			t.Errorf("%s: got %v, want %v", c.name, got, c.want)
		}
	}
	infos, err := r.svc.List(r.ctx, ref, exec.CommandQuery{Limit: 1})
	if err != nil || len(infos) != 1 || len(infos[0].Fetches) != 1 || infos[0].Fetches[0].Names[0] != "n" {
		t.Fatalf("fetches of the page: %+v, %v", infos, err)
	}

	if _, err := r.svc.List(r.ctx, ref, exec.CommandQuery{After: ids.New[ids.CommandID]()}); !errors.Is(err, exec.ErrInvalidRequest) {
		t.Errorf("unknown after: %v", err)
	}
	if _, err := r.svc.List(r.ctx, ref, exec.CommandQuery{State: "bogus"}); !errors.Is(err, exec.ErrInvalidRequest) {
		t.Errorf("unknown state: %v", err)
	}
	if _, err := r.svc.List(r.ctx, exec.ByID(ids.New[ids.SandboxID]()), exec.CommandQuery{}); !errors.Is(err, exec.ErrNoSuchSandbox) {
		t.Errorf("unknown sandbox: %v", err)
	}
	if _, err := r.svc.List(context.Background(), ref, exec.CommandQuery{}); !errors.Is(err, tenant.ErrNoTenantInContext) {
		t.Errorf("no tenant: %v", err)
	}

	project := ids.New[ids.ProjectID]()
	dedicated := ids.New[ids.SandboxID]()
	r.records.SeedSandbox(r.ctx, Sandbox{ID: dedicated, Project: project, Kind: exec.KindDedicated, State: SandboxRunning, BackendID: r.backend})
	req := r.req("d")
	req.Sandbox = exec.ByID(dedicated)
	d := r.start(req).ID
	if got := list(exec.DedicatedOf(project), exec.CommandQuery{}); !slices.Equal(got, []ids.CommandID{d}) {
		t.Errorf("dedicated reference: got %v, want %v", got, []ids.CommandID{d})
	}
	if got := list(ref, exec.CommandQuery{}); len(got) != 3 {
		t.Errorf("the session sandbox lists %v", got)
	}
}

// chunks reads a reader to its end and renders each item as "offset:bytes" or "gap from-to".
func chunks(t *testing.T, rd exec.OutputReader) []string {
	t.Helper()
	var got []string
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		it, err := rd.Next(ctx)
		cancel()
		if errors.Is(err, io.EOF) {
			return got
		}
		if err != nil {
			t.Fatalf("Next: %v", err)
		}
		got = append(got, renderItem(it))
	}
}

// TestReadOutputOffsets checks reads from offsets with chunks and gaps in order, a gap that never
// starts below the requested offset, an empty stream, and the offsets and names that are refused.
func TestReadOutputOffsets(t *testing.T) {
	r := newRig(t)
	id, bc := r.running("k")
	r.write(bc, sandbox.Stdout, "abcd")
	eventually(t, "the first output is saved", func() bool { return r.saved(id, sandbox.Stdout) == "0:abcd" })
	if err := r.fake.DropOutput(bc, sandbox.Stdout, 4); err != nil {
		t.Fatal(err)
	}
	r.write(bc, sandbox.Stdout, "efgh")
	eventually(t, "the second output is saved", func() bool { return r.saved(id, sandbox.Stdout) == "0:abcd | gap 4-8 | 8:efgh" })

	for _, c := range []struct {
		offset int64
		want   []string
	}{
		{0, []string{"0:abcd", "gap 4-8", "8:efgh"}},
		{2, []string{"2:cd", "gap 4-8", "8:efgh"}},
		{4, []string{"gap 4-8", "8:efgh"}},
		{6, []string{"gap 6-8", "8:efgh"}},
		{10, []string{"10:gh"}},
		{12, nil},
	} {
		rd, err := r.svc.ReadOutput(r.ctx, id, exec.Stdout, c.offset, false)
		if err != nil {
			t.Fatalf("offset %d: %v", c.offset, err)
		}
		if got := chunks(t, rd); !slices.Equal(got, c.want) {
			t.Errorf("offset %d: got %v, want %v", c.offset, got, c.want)
		}
		if err := rd.Close(); err != nil {
			t.Error(err)
		}
		if err := rd.Close(); err != nil {
			t.Errorf("second Close: %v", err)
		}
	}

	// A stream without a file is empty at offset 0.
	rd, err := r.svc.ReadOutput(r.ctx, id, exec.Stderr, 0, false)
	if err != nil {
		t.Fatal(err)
	}
	if got := chunks(t, rd); got != nil {
		t.Errorf("empty stream: %v", got)
	}
	_ = rd.Close()

	for _, c := range []struct {
		name   string
		id     ids.CommandID
		stream exec.Stream
		offset int64
		want   error
	}{
		{"beyond the saved end", id, exec.Stdout, 13, exec.ErrInvalidRequest},
		{"beyond an empty stream", id, exec.Stderr, 1, exec.ErrInvalidRequest},
		{"negative", id, exec.Stdout, -1, exec.ErrInvalidRequest},
		{"unknown stream", id, "stdin", 0, exec.ErrInvalidRequest},
		{"unknown command", ids.New[ids.CommandID](), exec.Stdout, 0, exec.ErrNoSuchCommand},
	} {
		if rd, err := r.svc.ReadOutput(r.ctx, c.id, c.stream, c.offset, true); !errors.Is(err, c.want) {
			t.Errorf("%s: got %v, want %v", c.name, err, c.want)
			if rd != nil {
				_ = rd.Close()
			}
		}
	}
	if _, err := r.svc.ReadOutput(context.Background(), id, exec.Stdout, 0, false); !errors.Is(err, tenant.ErrNoTenantInContext) {
		t.Errorf("no tenant: %v", err)
	}
}

// next reads one item within a time limit.
func next(t *testing.T, rd exec.OutputReader) (exec.OutputItem, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return rd.Next(ctx)
}

// TestReadOutputFollow checks that two readers follow appends, get io.EOF only once the command is
// finished and its output saved, and that a wait ends with the caller's context, Close of the reader
// and Close of the service.
func TestReadOutputFollow(t *testing.T) {
	r := newRig(t)
	id, bc := r.running("k")
	r.write(bc, sandbox.Stdout, "one")
	eventually(t, "the first output is saved", func() bool { return r.saved(id, sandbox.Stdout) == "0:one" })

	open := func() exec.OutputReader {
		rd, err := r.svc.ReadOutput(r.ctx, id, exec.Stdout, 0, true)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = rd.Close() })
		return rd
	}
	rd1, rd2 := open(), open()
	for _, rd := range []exec.OutputReader{rd1, rd2} {
		if it, err := next(t, rd); err != nil || renderItem(it) != "0:one" {
			t.Fatalf("first item: %v, %v", renderItem(it), err)
		}
	}

	// Nothing more is saved: the wait ends with the caller's context.
	short, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	if _, err := rd1.Next(short); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("a wait with no output: %v", err)
	}
	cancel()

	got := make(chan string, 2)
	for _, rd := range []exec.OutputReader{rd1, rd2} {
		go func() {
			var all []string
			for {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				it, err := rd.Next(ctx)
				cancel()
				if err != nil {
					got <- joinItems(all, err)
					return
				}
				all = append(all, renderItem(it))
			}
		}()
	}
	r.write(bc, sandbox.Stdout, "two")
	eventually(t, "the second output is saved", func() bool { return r.saved(id, sandbox.Stdout) == "0:onetwo" })
	select {
	case s := <-got:
		t.Fatalf("a follower ended before the command did: %s", s)
	case <-time.After(30 * time.Millisecond):
	}
	if err := r.fake.Exit(bc, 0); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if s := <-got; s != "3:two EOF" {
			t.Fatalf("follower: %q", s)
		}
	}
	// A reader opened after the end reads it all and ends.
	late, err := r.svc.ReadOutput(r.ctx, id, exec.Stdout, 0, true)
	if err != nil {
		t.Fatal(err)
	}
	if got := chunks(t, late); !slices.Equal(got, []string{"0:one", "3:two"}) {
		t.Fatalf("late follower: %v", got)
	}

	// Close of a reader and of the service end a wait.
	id2, _ := r.running("k2")
	closing, err := r.svc.ReadOutput(r.ctx, id2, exec.Stdout, 0, true)
	if err != nil {
		t.Fatal(err)
	}
	waiting := make(chan error, 1)
	waits := r.followWaits()
	go func() {
		_, nerr := next(t, closing)
		waiting <- nerr
	}()
	await(t, "Next of the reader waits", waits)
	_ = closing.Close()
	if werr := <-waiting; !errors.Is(werr, errReaderClosed) {
		t.Fatalf("Next during Close of the reader: %v", werr)
	}
	if _, nerr := next(t, closing); !errors.Is(nerr, errReaderClosed) {
		t.Fatalf("Next after Close of the reader: %v", nerr)
	}

	open2, err := r.svc.ReadOutput(r.ctx, id2, exec.Stderr, 0, true)
	if err != nil {
		t.Fatal(err)
	}
	waits = r.followWaits()
	go func() {
		_, err := next(t, open2)
		waiting <- err
	}()
	await(t, "Next of the reader waits", waits)
	if err := r.svc.Close(); err != nil {
		t.Fatal(err)
	}
	if err := <-waiting; !errors.Is(err, errClosed) {
		t.Fatalf("Next during Close of the service: %v", err)
	}
	if _, err := next(t, open2); !errors.Is(err, errClosed) {
		t.Fatalf("Next after Close of the service: %v", err)
	}
	if _, err := r.svc.ReadOutput(r.ctx, id2, exec.Stdout, 0, true); !errors.Is(err, errClosed) {
		t.Fatalf("ReadOutput after Close of the service: %v", err)
	}
}

// TestReadOutputWaitsForWriter checks that a follower of a command whose stream has no live writer,
// or whose writer closed without finishing, waits while the record is not finished, goes on once the
// writer is there, and ends only with the record's end.
func TestReadOutputWaitsForWriter(t *testing.T) {
	// The wait between looks is an hour: only a change wakes the follower.
	r := newRig(t, func(o *Options) { o.RetryInterval = time.Hour })
	rec := r.interrupted(r.req("k"), time.Now())
	rd, err := r.svc.ReadOutput(r.ctx, rec.ID, exec.Stdout, 0, true)
	if err != nil {
		t.Fatal(err)
	}
	defer rd.Close()

	short, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	if _, nerr := rd.Next(short); !errors.Is(nerr, context.DeadlineExceeded) {
		t.Fatalf("a follower of a stream with no file: %v, want a wait", nerr)
	}
	cancel()

	type result struct {
		item string
		err  error
	}
	results := make(chan result, 8)
	go func() {
		for {
			it, nerr := next(t, rd)
			results <- result{renderItem(it), nerr}
			if nerr != nil {
				return
			}
		}
	}()
	select {
	case res := <-results:
		t.Fatalf("a follower before any writer: %+v", res)
	case <-time.After(30 * time.Millisecond):
	}

	// Taking the command over opens the writers; the first output reaches the follower.
	if _, rerr := r.svc.Relaunch(r.ctx, rec.ID); rerr != nil {
		t.Fatal(rerr)
	}
	bc := r.record(rec.ID).BackendCommandID
	r.write(bc, sandbox.Stdout, "late")
	if res := <-results; res.err != nil || res.item != "0:late" {
		t.Fatalf("after the writer opened: %+v", res)
	}
	if eerr := r.fake.Exit(bc, 0); eerr != nil {
		t.Fatal(eerr)
	}
	if res := <-results; !errors.Is(res.err, io.EOF) {
		t.Fatalf("after the end: %+v", res)
	}

	// A writer closed without finishing, for a record that is not finished.
	other := r.interrupted(r.req("k2"), time.Now())
	key := r.key(other.ID, sandbox.Stdout)
	w, err := r.svc.output.Writer(key)
	if err != nil {
		t.Fatal(err)
	}
	if aerr := w.Append(0, []byte("x")); aerr != nil {
		t.Fatal(aerr)
	}
	rd2, err := r.svc.ReadOutput(r.ctx, other.ID, exec.Stdout, 0, true)
	if err != nil {
		t.Fatal(err)
	}
	defer rd2.Close()
	if it, err := next(t, rd2); err != nil || renderItem(it) != "0:x" {
		t.Fatalf("saved before the writer closed: %v, %v", renderItem(it), err)
	}
	_ = w.Close()
	short, cancel = context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if _, err := rd2.Next(short); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("a writer closed without finishing: %v, want a wait", err)
	}
}

// corruptStream saves two records to the stream of id in tenant "tenant-a" and breaks the first: its
// header, which every open of the file finds, or else one of its data bytes, which only a read that
// reaches it finds. It returns the file's contents.
func (r *rig) corruptStream(id ids.CommandID, name sandbox.Stream, header bool) []byte {
	r.t.Helper()
	w, err := r.svc.output.Writer(r.key(id, name))
	if err != nil {
		r.t.Fatal(err)
	}
	if err = w.Append(0, []byte("aaaa")); err != nil {
		r.t.Fatal(err)
	}
	if err = w.Append(4, []byte("bbbb")); err != nil {
		r.t.Fatal(err)
	}
	if err = w.Close(); err != nil {
		r.t.Fatal(err)
	}
	path := filepath.Join(r.outDir, "tenant-a", string(id), string(name))
	file, err := os.ReadFile(path)
	if err != nil {
		r.t.Fatal(err)
	}
	if header {
		file[0] ^= 0xff // the offset of the first record
	} else {
		file[17] ^= 0xff // a data byte of the first record
	}
	if err = os.WriteFile(path, file, 0o600); err != nil {
		r.t.Fatal(err)
	}
	return file
}

// TestQueryErrorsNameNoPath checks that Get, List and ReadOutput, opening or reading a stream file that
// is corrupt in the middle, fail with deepflow's own text naming the command and the stream, and with
// no part of the output directory's path.
func TestQueryErrorsNameNoPath(t *testing.T) {
	r := newRig(t)
	opened := r.interrupted(r.req("header"), time.Now())
	r.corruptStream(opened.ID, sandbox.Stdout, true)
	read := r.interrupted(r.req("data"), time.Now())
	r.corruptStream(read.ID, sandbox.Stderr, false)

	check := func(what string, err error, id ids.CommandID, name exec.Stream) {
		t.Helper()
		switch {
		case err == nil:
			t.Errorf("%s: no error for a corrupt stream file", what)
		case strings.Contains(err.Error(), r.outDir) || strings.ContainsRune(err.Error(), filepath.Separator):
			t.Errorf("%s: the error names a path: %v", what, err)
		case !strings.Contains(err.Error(), string(id)) || !strings.Contains(err.Error(), string(name)):
			t.Errorf("%s: the error does not name the %s of %s: %v", what, name, id, err)
		}
	}
	_, err := r.svc.Get(r.ctx, opened.ID)
	check("Get", err, opened.ID, exec.Stdout)
	_, err = r.svc.List(r.ctx, exec.ByID(r.sandbox), exec.CommandQuery{})
	check("List", err, opened.ID, exec.Stdout)
	rd, err := r.svc.ReadOutput(r.ctx, opened.ID, exec.Stdout, 0, false)
	if rd != nil {
		_ = rd.Close()
	}
	check("ReadOutput", err, opened.ID, exec.Stdout)

	rd, err = r.svc.ReadOutput(r.ctx, read.ID, exec.Stderr, 0, false)
	if err != nil {
		t.Fatal(err)
	}
	defer rd.Close()
	_, err = next(t, rd)
	check("Next", err, read.ID, exec.Stderr)
}

// TestTenantsAreSeparate checks that records, the main clone queue and output files of two tenants do
// not mix, although their keys and main clone paths are the same.
func TestTenantsAreSeparate(t *testing.T) {
	r := newRig(t)
	ctxB := tenantCtx(t, "tenant-b")
	sandboxB := ids.New[ids.SandboxID]()
	r.records.SeedSandbox(ctxB, Sandbox{ID: sandboxB, Project: ids.New[ids.ProjectID](), Kind: exec.KindSession, State: SandboxRunning, BackendID: r.backend})

	reqA := r.step("k", "/clone")
	reqB := reqA
	reqB.Sandbox = exec.ByID(sandboxB)
	a := r.start(reqA)
	b, err := r.svc.Start(ctxB, reqB)
	if err != nil {
		t.Fatal(err)
	}
	if a.ID == b.ID {
		t.Fatal("two tenants got one command for one key")
	}
	if a.State != exec.CommandRunning || b.State != exec.CommandRunning {
		t.Fatalf("one tenant's main clone queue held the other's command: %v, %v", a.State, b.State)
	}
	bcA, bcB := r.record(a.ID).BackendCommandID, ""
	recB, err := r.records.Command(ctxB, b.ID)
	if err != nil {
		t.Fatal(err)
	}
	bcB = recB.BackendCommandID
	r.write(bcA, sandbox.Stdout, "from a")
	r.write(bcB, sandbox.Stdout, "from b")

	read := func(ctx context.Context, id ids.CommandID) string {
		t.Helper()
		var out string
		eventually(t, "the output of "+string(id)+" is saved", func() bool {
			rd, rerr := r.svc.ReadOutput(ctx, id, exec.Stdout, 0, false)
			if rerr != nil {
				t.Fatal(rerr)
			}
			defer rd.Close()
			out = ""
			for _, c := range chunks(t, rd) {
				out += c
			}
			return len(out) >= len("0:from a")
		})
		return out
	}
	if got := read(r.ctx, a.ID); got != "0:from a" {
		t.Errorf("tenant a reads %q", got)
	}
	if got := read(ctxB, b.ID); got != "0:from b" {
		t.Errorf("tenant b reads %q", got)
	}

	if _, gerr := r.svc.Get(r.ctx, b.ID); !errors.Is(gerr, exec.ErrNoSuchCommand) {
		t.Errorf("Get of b's command in tenant a: %v", gerr)
	}
	if _, gerr := r.svc.ReadOutput(ctxB, a.ID, exec.Stdout, 0, false); !errors.Is(gerr, exec.ErrNoSuchCommand) {
		t.Errorf("ReadOutput of a's command in tenant b: %v", gerr)
	}
	if _, lerr := r.svc.List(r.ctx, exec.ByID(sandboxB), exec.CommandQuery{}); !errors.Is(lerr, exec.ErrNoSuchSandbox) {
		t.Errorf("List of b's sandbox in tenant a: %v", lerr)
	}
	infoA, err := r.svc.List(r.ctx, exec.ByID(r.sandbox), exec.CommandQuery{})
	if err != nil || len(infoA) != 1 || infoA[0].ID != a.ID {
		t.Errorf("tenant a lists %+v, %v", infoA, err)
	}
	infoB, err := r.svc.List(ctxB, exec.ByID(sandboxB), exec.CommandQuery{})
	if err != nil || len(infoB) != 1 || infoB[0].ID != b.ID {
		t.Errorf("tenant b lists %+v, %v", infoB, err)
	}
	if infoA[0].Stdout.End != 6 || infoB[0].Stdout.End != 6 {
		t.Errorf("saved ends: %d, %d", infoA[0].Stdout.End, infoB[0].Stdout.End)
	}
}
