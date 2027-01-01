package command

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/sandbox"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/internal/sandboxfake"
	"github.com/wangzw/deepflow/internal/exec/output"
)

// logSink keeps the message, the class and the whole text of every log record.
type logSink struct {
	mu      sync.Mutex
	entries []logEntry
}

type logEntry struct {
	msg, class string
	// text is the message followed by every attribute as key=value.
	text string
}

func (l *logSink) Enabled(context.Context, slog.Level) bool { return true }

func (l *logSink) Handle(_ context.Context, rec slog.Record) error {
	e := logEntry{msg: rec.Message}
	var text strings.Builder
	text.WriteString(rec.Message)
	rec.Attrs(func(a slog.Attr) bool {
		if a.Key == "class" {
			e.class = a.Value.String()
		}
		fmt.Fprintf(&text, " %s=%s", a.Key, a.Value)
		return true
	})
	e.text = text.String()
	l.mu.Lock()
	defer l.mu.Unlock()
	l.entries = append(l.entries, e)
	return nil
}

// all returns the text of every record, one per line.
func (l *logSink) all() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out strings.Builder
	for _, e := range l.entries {
		out.WriteString(e.text + "\n")
	}
	return out.String()
}

func (l *logSink) WithAttrs([]slog.Attr) slog.Handler { return l }
func (l *logSink) WithGroup(string) slog.Handler      { return l }

// count returns the number of records with the message and, when class is not empty, the class.
func (l *logSink) count(msg, class string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := 0
	for _, e := range l.entries {
		if e.msg == msg && (class == "" || e.class == class) {
			n++
		}
	}
	return n
}

func withLogger(sink *logSink) func(*Options) {
	return func(o *Options) { o.Logger = slog.New(sink) }
}

// writeFaults makes the service's stream writers fail: Append fails with err while it is set.
type writeFaults struct {
	mu       sync.Mutex
	err      error
	opens    int
	failures int
}

// install wraps every writer the service opens from now on.
func (f *writeFaults) install(svc *Service) {
	open := svc.openWriter
	svc.openWriter = func(k output.Key) (streamWriter, error) {
		w, err := open(k)
		if err != nil {
			return nil, err
		}
		f.mu.Lock()
		f.opens++
		f.mu.Unlock()
		return &faultyWriter{streamWriter: w, f: f}, nil
	}
}

func (f *writeFaults) set(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.err = err
}

func (f *writeFaults) counts() (opens, failures int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.opens, f.failures
}

type faultyWriter struct {
	streamWriter
	f *writeFaults
}

func (w *faultyWriter) Append(offset int64, data []byte) error {
	w.f.mu.Lock()
	err := w.f.err
	if err != nil {
		w.f.failures++
	}
	w.f.mu.Unlock()
	if err != nil {
		return err
	}
	return w.streamWriter.Append(offset, data)
}

func (r *rig) key(id ids.CommandID, name sandbox.Stream) output.Key {
	return output.Key{Tenant: "tenant-a", Command: string(id), Stream: string(name)}
}

// saved renders the saved output of a stream: runs of contiguous bytes as "offset:bytes" and gaps as
// "gap from-to", in order, joined by " | ".
func (r *rig) saved(id ids.CommandID, name sandbox.Stream) string {
	r.t.Helper()
	rd, err := r.svc.output.Reader(r.key(id, name), 0, false)
	if errors.Is(err, output.ErrNotExist) {
		return ""
	}
	if err != nil {
		r.t.Fatal(err)
	}
	defer rd.Close()
	var parts []string
	end := int64(-1)
	for {
		it, err := rd.Next(context.Background())
		if errors.Is(err, io.EOF) {
			return strings.Join(parts, " | ")
		}
		if err != nil {
			r.t.Fatal(err)
		}
		switch {
		case it.Gap != nil:
			parts = append(parts, fmt.Sprintf("gap %d-%d", it.Gap.From, it.Gap.To))
			end = -1
		case it.Chunk.Offset == end:
			parts[len(parts)-1] += string(it.Chunk.Data)
			end += int64(len(it.Chunk.Data))
		default:
			parts = append(parts, fmt.Sprintf("%d:%s", it.Chunk.Offset, it.Chunk.Data))
			end = it.Chunk.Offset + int64(len(it.Chunk.Data))
		}
	}
}

func (r *rig) tracker(id ids.CommandID) *tracker {
	r.t.Helper()
	t := r.svc.trackers.get(trackKey{tenant: "tenant-a", id: id})
	if t == nil {
		r.t.Fatalf("command %s is not tracked", id)
	}
	return t
}

func (r *rig) reachable(id ids.CommandID) bool {
	t := r.tracker(id)
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.reachable
}

func (r *rig) streamEnd(id ids.CommandID, name sandbox.Stream) streamEnd {
	t := r.tracker(id)
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.ended[name]
}

func (r *rig) lastOutput(id ids.CommandID) time.Time {
	t := r.tracker(id)
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.lastOutput
}

func (r *rig) write(backendCommand string, name sandbox.Stream, data string) {
	r.t.Helper()
	if err := r.fake.AppendOutput(backendCommand, name, []byte(data)); err != nil {
		r.t.Fatal(err)
	}
}

func (r *rig) held(backendCommand string, name sandbox.Stream) string {
	r.t.Helper()
	b, _, err := r.fake.Retained(backendCommand, name)
	if err != nil {
		r.t.Fatal(err)
	}
	return string(b)
}

// running starts a command that the sandbox module accepts and returns its id and backend id.
func (r *rig) running(key string) (ids.CommandID, string) {
	r.t.Helper()
	res := r.start(r.req(key))
	if res.State != exec.CommandRunning {
		r.t.Fatalf("Start %s: %+v", key, res)
	}
	return res.ID, r.record(res.ID).BackendCommandID
}

// TestReaderSavesOutput checks that both streams of a running command are saved in order and that
// the last output time reaches the record.
func TestReaderSavesOutput(t *testing.T) {
	r := newRig(t)
	id, bc := r.running("k")
	r.write(bc, sandbox.Stdout, "hello ")
	r.write(bc, sandbox.Stderr, "oops\n")
	r.write(bc, sandbox.Stdout, "world\n")
	eventually(t, "both streams are saved", func() bool {
		return r.saved(id, sandbox.Stdout) == "0:hello world\n" && r.saved(id, sandbox.Stderr) == "0:oops\n"
	})
	eventually(t, "the last output time is recorded", func() bool { return r.record(id).LastOutputAt != nil })
	if r.held(bc, sandbox.Stdout) != "" || r.held(bc, sandbox.Stderr) != "" {
		t.Fatal("the sandbox module still holds output that was saved")
	}

	last := r.lastOutput(id)
	if err := r.fake.Exit(bc, 0); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the command is finished", func() bool { return r.record(id).State == exec.CommandFinished })
	if at := r.record(id).LastOutputAt; at == nil || !at.Equal(last) {
		t.Fatalf("the record holds the last output time %v, want %v", at, last)
	}
}

// TestReaderRecordsGaps checks that output the sandbox module dropped or deleted is saved as gaps at
// the offsets where it was, and that a deleted end leaves the saved end before it.
func TestReaderRecordsGaps(t *testing.T) {
	sink := &logSink{}
	r := newRig(t, withLogger(sink))
	id, bc := r.running("k")
	r.write(bc, sandbox.Stdout, "aaaa")
	eventually(t, "the first output is saved", func() bool { return r.saved(id, sandbox.Stdout) == "0:aaaa" })

	// No room: new output dropped while the reader follows.
	if err := r.fake.DropOutput(bc, sandbox.Stdout, 4); err != nil {
		t.Fatal(err)
	}
	r.write(bc, sandbox.Stdout, "cccc")
	eventually(t, "a gap for the dropped output", func() bool {
		return r.saved(id, sandbox.Stdout) == "0:aaaa | gap 4-8 | 8:cccc"
	})

	// Over the limit while nobody reads: the earliest output held is deleted.
	r.fake.SetUnreachable(true)
	eventually(t, "the command counts as unreachable", func() bool { return !r.reachable(id) })
	r.write(bc, sandbox.Stdout, "dddd")
	r.write(bc, sandbox.Stdout, "eeee")
	if err := r.fake.DeleteOutput(bc, sandbox.Stdout, 16); err != nil {
		t.Fatal(err)
	}
	r.fake.SetUnreachable(false)
	eventually(t, "a gap for the deleted output", func() bool {
		return r.saved(id, sandbox.Stdout) == "0:aaaa | gap 4-8 | 8:cccc | gap 12-16 | 16:eeee"
	})

	// The end dropped up to the command's end.
	_ = r.fake.DropOutput(bc, sandbox.Stdout, 5)
	_ = r.fake.Exit(bc, 0)
	eventually(t, "the command is finished", func() bool { return r.record(id).State == exec.CommandFinished })
	info, err := r.svc.output.Info(r.key(id, sandbox.Stdout))
	if err != nil {
		t.Fatal(err)
	}
	if want := []output.Gap{{From: 4, To: 8}, {From: 12, To: 16}}; info.End != 20 || !slices.Equal(info.Gaps, want) {
		t.Fatalf("saved end %d, gaps %v; want 20 and %v", info.End, info.Gaps, want)
	}
	if n := sink.count("command: the end of a stream was deleted before it was read", ""); n != 1 {
		t.Fatalf("the deleted end was logged %d times, want once", n)
	}
}

// TestReaderResumesAfterBreak checks that a read broken while the backend is unreachable marks the
// command unreachable, leaves its state, and reads again from the saved end without a byte twice.
func TestReaderResumesAfterBreak(t *testing.T) {
	r := newRig(t)
	id, bc := r.running("k")
	r.write(bc, sandbox.Stdout, "one ")
	eventually(t, "the first output is saved", func() bool { return r.saved(id, sandbox.Stdout) == "0:one " })

	r.fake.SetUnreachable(true)
	eventually(t, "the command counts as unreachable", func() bool { return !r.reachable(id) })
	r.write(bc, sandbox.Stdout, "two ")
	tries := len(r.sb.outputCalls(bc))
	eventually(t, "reading is tried again", func() bool { return len(r.sb.outputCalls(bc)) >= tries+4 })
	if rec := r.record(id); rec.State != exec.CommandRunning {
		t.Fatalf("state changed while unreachable: %s", rec.State)
	}
	if r.saved(id, sandbox.Stdout) != "0:one " {
		t.Fatal("saved while unreachable")
	}

	r.fake.SetUnreachable(false)
	eventually(t, "reading resumes", func() bool { return r.saved(id, sandbox.Stdout) == "0:one two " })
	eventually(t, "the command counts as reachable", func() bool { return r.reachable(id) })
	var from []int64
	for _, c := range r.sb.outputCalls(bc) {
		if c.opened && c.query.Stream == sandbox.Stdout {
			if !c.query.Follow {
				t.Fatalf("read without follow: %+v", c.query)
			}
			from = append(from, c.query.Offset)
		}
	}
	if !slices.Equal(from, []int64{0, 4}) {
		t.Fatalf("stdout opened from %v, want from 0 and then from the saved end 4", from)
	}
}

// TestReaderRetriesFailedWrite checks that a piece whose write fails is kept and written again, that
// nothing more is read meanwhile, and that a broken writer is opened again.
func TestReaderRetriesFailedWrite(t *testing.T) {
	r := newRig(t)
	faults := &writeFaults{}
	faults.install(r.svc)
	id, bc := r.running("k")

	faults.set(errors.New("disk full"))
	r.write(bc, sandbox.Stdout, "first ")
	eventually(t, "the failed write is tried again", func() bool {
		_, failures := faults.counts()
		return failures >= 3
	})
	if held := r.held(bc, sandbox.Stdout); held != "" {
		t.Fatalf("the sandbox module holds %q; the piece read should be in the service", held)
	}
	r.write(bc, sandbox.Stdout, "second")
	_, failures := faults.counts()
	eventually(t, "more tries", func() bool {
		_, n := faults.counts()
		return n >= failures+3
	})
	if held := r.held(bc, sandbox.Stdout); held != "second" {
		t.Fatalf("read while the write was failing: the sandbox module holds %q", held)
	}

	opens, _ := faults.counts()
	faults.set(fmt.Errorf("rollback failed: %w", output.ErrWriterBroken))
	eventually(t, "the broken writer is opened again", func() bool {
		n, _ := faults.counts()
		return n >= opens+2
	})
	if got := r.saved(id, sandbox.Stdout); got != "" {
		t.Fatalf("saved while writes fail: %q", got)
	}

	faults.set(nil)
	eventually(t, "the output is saved once, in order", func() bool {
		return r.saved(id, sandbox.Stdout) == "0:first second"
	})
}

// TestReaderCorruptStream checks that a stream file with a corrupt record in the middle is retried
// and logged, never changed, and not read into, while the other stream is saved.
func TestReaderCorruptStream(t *testing.T) {
	sink := &logSink{}
	r := newRig(t, withLogger(sink))
	req := r.req("k")
	rec := r.interrupted(req, time.Now())
	cmd, err := r.fake.Run(r.ctx, r.backend, sandbox.CommandSpec{IdempotencyKey: string(rec.ID), Argv: req.Argv, Dir: req.Dir, NoTimeout: true})
	if err != nil {
		t.Fatal(err)
	}
	rec, err = r.records.UpdateCommand(r.ctx, rec.ID, []exec.CommandState{exec.CommandStarting}, Update{
		State: ptr(exec.CommandRunning), ConfirmedStarted: ptr(true), BackendCommandID: ptr(cmd.ID),
	})
	if err != nil {
		t.Fatal(err)
	}

	w, err := r.svc.output.Writer(r.key(rec.ID, sandbox.Stdout))
	if err != nil {
		t.Fatal(err)
	}
	if err = w.Append(0, []byte("aaaa")); err != nil {
		t.Fatal(err)
	}
	if err = w.Append(4, []byte("bbbb")); err != nil {
		t.Fatal(err)
	}
	if err = w.Close(); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(r.outDir, "tenant-a", string(rec.ID), string(sandbox.Stdout))
	file, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	file[17] ^= 0xff // a data byte of the first record
	if err = os.WriteFile(path, file, 0o600); err != nil {
		t.Fatal(err)
	}

	r.write(cmd.ID, sandbox.Stdout, "new")
	r.write(cmd.ID, sandbox.Stderr, "err")
	r.svc.track(r.ctx, rec)
	eventually(t, "opening the corrupt stream is retried and logged", func() bool {
		return sink.count("command: opening the output file", "corrupt output file") >= 3
	})
	eventually(t, "the other stream is saved", func() bool { return r.saved(rec.ID, sandbox.Stderr) == "0:err" })
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(after, file) {
		t.Fatal("the corrupt stream file changed")
	}
	if held := r.held(cmd.ID, sandbox.Stdout); held != "new" {
		t.Fatalf("the sandbox module holds %q, want the output not read", held)
	}
}

// TestLogsCarryNoErrorText checks that the service log records a failure by its class and the ids
// only, never the failure's own text: neither the sandbox module's words for a refused start request
// nor the host path of a stream file that is corrupt in the middle.
func TestLogsCarryNoErrorText(t *testing.T) {
	sink := &logSink{}
	r := newRig(t, withLogger(sink))
	const raw = "sandbox module detail /var/lib/sandboxes"
	r.fake.FailNext(sandboxfake.MethodRun, fmt.Errorf("%s: %w", raw, sandbox.ErrInvalidRequest))
	if _, err := r.svc.Start(r.ctx, r.req("refused")); err == nil {
		t.Fatal("Start with a refused request: no error")
	}

	rec := r.interrupted(r.req("corrupt"), time.Now())
	cmd, err := r.fake.Run(r.ctx, r.backend, sandbox.CommandSpec{IdempotencyKey: string(rec.ID), Argv: rec.Argv, Dir: rec.Dir, NoTimeout: true})
	if err != nil {
		t.Fatal(err)
	}
	rec, err = r.records.UpdateCommand(r.ctx, rec.ID, []exec.CommandState{exec.CommandStarting}, Update{
		State: ptr(exec.CommandRunning), ConfirmedStarted: ptr(true), BackendCommandID: ptr(cmd.ID),
	})
	if err != nil {
		t.Fatal(err)
	}
	r.corruptStream(rec.ID, sandbox.Stdout, false)
	r.svc.track(r.ctx, rec)
	eventually(t, "opening the corrupt stream is logged", func() bool {
		return sink.count("command: opening the output file", "corrupt output file") >= 1
	})

	if n := sink.count("command: start request refused", "invalid request"); n != 1 {
		t.Errorf("the refused start request is logged with its class %d times, want 1", n)
	}
	logs := sink.all()
	if strings.Contains(logs, raw) {
		t.Errorf("the log carries the sandbox module's text:\n%s", logs)
	}
	if strings.Contains(logs, r.outDir) {
		t.Errorf("the log carries the output directory's path:\n%s", logs)
	}
}

// TestReaderUnknownBecomesRunning checks that a start with an unknown outcome stays starting while the
// sandbox module answers running, and becomes running and confirmed started with its first output.
func TestReaderUnknownBecomesRunning(t *testing.T) {
	r := newRig(t)
	r.fake.SetUnreachable(true)
	res := r.start(r.req("k"))
	if !res.Unknown || res.State != exec.CommandStarting {
		t.Fatalf("Start: %+v", res)
	}
	rec := r.record(res.ID)
	bc := rec.BackendCommandID
	r.fake.SetUnreachable(false)
	eventually(t, "both streams are read", func() bool {
		var open []sandbox.Stream
		for _, c := range r.sb.outputCalls(bc) {
			if c.opened {
				open = append(open, c.query.Stream)
			}
		}
		return slices.Contains(open, sandbox.Stdout) && slices.Contains(open, sandbox.Stderr)
	})
	if cmd, err := r.fake.Command(r.ctx, bc); err != nil || cmd.State != sandbox.CommandRunning {
		t.Fatalf("the sandbox module answers %+v, %v; want running", cmd, err)
	}
	if rec = r.record(res.ID); rec.State != exec.CommandStarting || rec.ConfirmedStarted {
		t.Fatalf("before any output: %s, confirmed %v; want starting and not confirmed", rec.State, rec.ConfirmedStarted)
	}

	r.write(bc, sandbox.Stderr, "x")
	eventually(t, "the record is running", func() bool { return r.record(res.ID).State == exec.CommandRunning })
	rec = r.record(res.ID)
	if !rec.ConfirmedStarted || rec.BackendCommandID != bc || rec.BackendSandboxID != r.backend {
		t.Fatalf("after the first output: %+v", rec)
	}
	if got := r.saved(res.ID, sandbox.Stderr); got != "0:x" {
		t.Fatalf("saved %q", got)
	}
}

// TestLastOutputThrottled checks that the last output time is written to the record at most once per
// TouchInterval and again when a stream ends, while the value in memory follows every piece.
func TestLastOutputThrottled(t *testing.T) {
	var (
		mu  sync.Mutex
		now = time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	)
	clock := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		mu.Lock()
		defer mu.Unlock()
		now = now.Add(d)
	}
	r := newRig(t, func(o *Options) {
		o.Now = clock
		o.TouchInterval = time.Minute
	})
	id, bc := r.running("k")
	recorded := func() time.Time {
		if at := r.record(id).LastOutputAt; at != nil {
			return *at
		}
		return time.Time{}
	}
	// piece writes one piece at the clock's time and waits until the service has taken note of it.
	piece := func(data string) time.Time {
		at := clock()
		r.write(bc, sandbox.Stdout, data)
		eventually(t, "the piece is taken note of", func() bool { return r.lastOutput(id).Equal(at) })
		return at
	}

	first := piece("a")
	eventually(t, "the first output time is written", func() bool { return recorded().Equal(first) })
	advance(10 * time.Second)
	piece("b")
	if got := recorded(); !got.Equal(first) {
		t.Fatalf("written within the interval: %v", got)
	}
	advance(50 * time.Second)
	third := piece("c")
	eventually(t, "written once the interval has passed", func() bool { return recorded().Equal(third) })
	advance(5 * time.Second)
	fourth := piece("d")
	if got := recorded(); !got.Equal(third) {
		t.Fatalf("written within the interval: %v", got)
	}

	_ = r.fake.Exit(bc, 0)
	eventually(t, "written when the stream ends", func() bool { return recorded().Equal(fourth) })
}
