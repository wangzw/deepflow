package command

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"time"

	"github.com/vislake/speed/pkg/sandbox"
	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/output"
)

// readSize is the most bytes one read from the sandbox module takes.
const readSize = 64 << 10

// streams are the output streams of every command: exec starts none with a terminal.
var streams = [...]sandbox.Stream{sandbox.Stdout, sandbox.Stderr}

// streamWriter is the part of *output.Writer the reading tasks use.
type streamWriter interface {
	End() int64
	Append(offset int64, data []byte) error
	Finish() error
	Close() error
}

func storeWriter(store *output.Store) func(output.Key) (streamWriter, error) {
	return func(k output.Key) (streamWriter, error) {
		w, err := store.Writer(k)
		if err != nil {
			return nil, err
		}
		return w, nil
	}
}

// trackKey is a command within one tenant.
type trackKey struct {
	tenant tenant.ID
	id     ids.CommandID
}

// streamEnd says why a reading task stopped reading its stream.
type streamEnd int

const (
	// streamEnded is the end of the stream: the command has finished and its output is read.
	streamEnded streamEnd = iota + 1
	// streamUnreadable is a stream the sandbox module cannot give further: the sandbox is not
	// running or the command is not there.
	streamUnreadable
)

// tracker is what the service holds about a command whose streams it reads.
type tracker struct {
	key            trackKey
	sandbox        ids.SandboxID
	mainClone      string
	backendSandbox string
	backendCommand string

	// changed wakes the watcher when a stream stops; again lets a stopped stream be read again.
	changed chan struct{}
	again   map[sandbox.Stream]chan struct{}
	// over ends once the command's end is recorded, which finishes its streams.
	over    context.Context
	setOver context.CancelFunc
	// tasks counts the reading tasks that have not returned.
	tasks sync.WaitGroup

	mu sync.Mutex
	// confirmed says the record is known to be confirmed started, or the move to running is made.
	confirmed bool
	// reachable says the last read of either stream worked.
	reachable bool
	// lastOutput is when output was last saved; touched is the last value written to the record.
	lastOutput time.Time
	touched    time.Time
	ended      map[sandbox.Stream]streamEnd
}

func (t *tracker) setReachable(v bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.reachable = v
}

// stopped takes note that a stream stopped and wakes the watcher.
func (t *tracker) stopped(name sandbox.Stream, how streamEnd) {
	t.mu.Lock()
	t.ended[name] = how
	t.mu.Unlock()
	select {
	case t.changed <- struct{}{}:
	default:
	}
}

func (t *tracker) isConfirmed() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.confirmed
}

// trackers holds the commands the service reads, per tenant.
type trackers struct {
	mu sync.Mutex
	m  map[trackKey]*tracker
}

// add registers t and reports true, or reports false when its command is tracked already.
func (ts *trackers) add(t *tracker) bool {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	if ts.m == nil {
		ts.m = map[trackKey]*tracker{}
	}
	if _, ok := ts.m[t.key]; ok {
		return false
	}
	ts.m[t.key] = t
	return true
}

func (ts *trackers) get(k trackKey) *tracker {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	return ts.m[k]
}

func (ts *trackers) remove(k trackKey) {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	delete(ts.m, k)
}

// track starts following a command the sandbox module holds, with the backend ids in r: one reading
// task per stream, whether or not anyone reads, and a watcher that records its end. A command tracked
// already is left as it is.
func (s *Service) track(ctx context.Context, r Record) {
	tid, _ := tenant.FromContext(ctx)
	t := &tracker{
		key:            trackKey{tenant: tid, id: r.ID},
		sandbox:        r.Sandbox,
		mainClone:      r.MainClone,
		backendSandbox: r.BackendSandboxID,
		backendCommand: r.BackendCommandID,
		changed:        make(chan struct{}, 1),
		again:          map[sandbox.Stream]chan struct{}{},
		confirmed:      r.ConfirmedStarted,
		reachable:      true,
		ended:          map[sandbox.Stream]streamEnd{},
	}
	t.over, t.setOver = context.WithCancel(context.Background())
	for _, name := range streams {
		t.again[name] = make(chan struct{}, 1)
	}
	if r.LastOutputAt != nil {
		t.lastOutput, t.touched = *r.LastOutputAt, *r.LastOutputAt
	}
	if !s.trackers.add(t) {
		return
	}
	t.tasks.Add(len(streams))
	for _, name := range streams {
		s.spawn(ctx, func(bg context.Context) {
			defer t.tasks.Done()
			k := &streamTask{s: s, t: t, name: name, key: output.Key{Tenant: string(tid), Command: string(r.ID), Stream: string(name)}}
			k.run(bg)
		})
	}
	s.spawn(ctx, func(bg context.Context) { s.watch(bg, t) })
}

// streamTask is the reading task of one stream. Only its own goroutine uses its fields.
type streamTask struct {
	s    *Service
	t    *tracker
	name sandbox.Stream
	key  output.Key
	w    streamWriter
	// held is a piece read whose append failed, to be written again at heldAt before anything more
	// is read.
	held   []byte
	heldAt int64
}

// run reads the stream until it ends or cannot be read further, then waits for the watcher: it reads
// again when the watcher asks, and finishes the stream once the command's end is recorded. When the
// service closes first, the writer is closed without finishing.
func (k *streamTask) run(ctx context.Context) {
	defer k.closeWriter(ctx)
	rctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(k.t.over, cancel)
	defer stop()
	for rctx.Err() == nil {
		if k.ready(ctx) {
			how, err := k.follow(ctx)
			switch {
			case rctx.Err() != nil:
			case how != 0:
				k.s.touchLast(ctx, k.t)
				k.t.stopped(k.name, how)
				select {
				case <-k.t.again[k.name]:
				case <-rctx.Done():
				}
			case err != nil:
				k.s.logStream(ctx, "reading output", k, err)
			}
		}
		k.s.pause(rctx)
	}
	if ctx.Err() == nil {
		k.finish(ctx)
	}
}

// finish marks the stream complete, after one more try to save a held piece.
func (k *streamTask) finish(ctx context.Context) {
	k.ready(ctx)
	if k.w == nil {
		return
	}
	if err := k.w.Finish(); err != nil {
		k.s.logStream(ctx, "finishing the output file", k, err)
	}
}

// ready opens the writer when it is not open and saves the held piece; it reports whether both are
// done.
func (k *streamTask) ready(ctx context.Context) bool {
	if k.w == nil {
		w, err := k.s.openWriter(k.key)
		if err != nil {
			k.s.logStream(ctx, "opening the output file", k, err)
			return false
		}
		k.w = w
		k.s.changed.notify()
	}
	return k.held == nil || k.save(ctx, k.held, k.heldAt)
}

// save appends data, which starts at start, and reports whether it is saved. Bytes below the saved
// end are saved already and skipped. A failed append holds the piece for the next try and closes a
// broken writer, to be opened again first.
func (k *streamTask) save(ctx context.Context, data []byte, start int64) bool {
	if end := k.w.End(); start < end {
		if int64(len(data)) <= end-start {
			k.held = nil
			return true
		}
		data, start = data[end-start:], end
	}
	if err := k.w.Append(start, data); err != nil {
		k.held, k.heldAt = bytes.Clone(data), start
		k.s.logStream(ctx, "saving output", k, err)
		if errors.Is(err, output.ErrWriterBroken) {
			k.closeWriter(ctx)
		}
		return false
	}
	k.held = nil
	k.s.saved(ctx, k.t)
	return true
}

// follow reads the stream with follow from the saved end and saves each piece where it starts. It
// returns how the stream stopped, or zero with the failure of a read; a failed append returns zero
// and nil. The read is broken off when ctx ends or the command's end is recorded.
func (k *streamTask) follow(ctx context.Context) (streamEnd, error) {
	rd, err := k.s.sandboxes.Output(ctx, k.t.backendCommand, sandbox.OutputQuery{Stream: k.name, Offset: k.w.End(), Follow: true})
	if err != nil {
		return k.broken(err)
	}
	k.t.setReachable(true)
	closeReader := func() { _ = rd.Close() }
	stop := context.AfterFunc(ctx, closeReader)
	stopOver := context.AfterFunc(k.t.over, closeReader)
	defer func() {
		stop()
		stopOver()
		_ = rd.Close()
	}()
	buf := make([]byte, readSize)
	for {
		n, rerr := rd.Read(buf)
		// The n bytes start at Offset() - n; Offset taken before the Read may be behind a gap.
		off := rd.Offset()
		if n > 0 {
			k.t.setReachable(true)
			if !k.save(ctx, buf[:n], off-int64(n)) {
				return 0, nil
			}
		}
		switch {
		case rerr == nil:
		case errors.Is(rerr, io.EOF):
			k.t.setReachable(true)
			if end := k.w.End(); off > end {
				k.s.log.InfoContext(ctx, "command: the end of a stream was deleted before it was read",
					slog.String("tenant", k.key.Tenant), slog.String("command", k.key.Command),
					slog.String("stream", k.key.Stream), slog.Int64("from", end), slog.Int64("to", off))
			}
			return streamEnded, nil
		default:
			return k.broken(rerr)
		}
	}
}

// broken classifies a failure of the sandbox module to give the stream.
func (k *streamTask) broken(err error) (streamEnd, error) {
	switch {
	case errors.Is(err, sandbox.ErrStateConflict), errors.Is(err, sandbox.ErrCommandNotFound):
		return streamUnreadable, nil
	case errors.Is(err, sandbox.ErrRuntimeUnavailable):
		k.t.setReachable(false)
	}
	return 0, err
}

func (k *streamTask) closeWriter(ctx context.Context) {
	if k.w == nil {
		return
	}
	if err := k.w.Close(); err != nil {
		k.s.logStream(ctx, "closing the output file", k, err)
	}
	k.w = nil
}

// logStream logs a failure of a stream's reading task as logFailure does: its class and the ids,
// never err's text.
func (s *Service) logStream(ctx context.Context, what string, k *streamTask, err error) {
	s.log.WarnContext(ctx, "command: "+what,
		slog.String("tenant", k.key.Tenant), slog.String("command", k.key.Command), slog.String("stream", k.key.Stream),
		slog.String("class", className(err)))
}

// saved takes note of output saved for t's command: the last output time, written to the record at
// most once per TouchInterval, and for a command not confirmed started, the move to running.
func (s *Service) saved(ctx context.Context, t *tracker) {
	now := s.now()
	t.mu.Lock()
	t.lastOutput = now
	touch := t.touched.IsZero() || now.Sub(t.touched) >= s.touchWait
	if touch {
		t.touched = now
	}
	confirm := !t.confirmed
	t.confirmed = true
	t.mu.Unlock()
	if touch {
		s.touch(ctx, t, now)
	}
	if confirm {
		s.spawn(ctx, func(bg context.Context) { s.confirm(bg, t) })
	}
}

// touchLast writes t's last output time to the record when it is later than the value written.
func (s *Service) touchLast(ctx context.Context, t *tracker) {
	t.mu.Lock()
	at := t.lastOutput
	due := at.After(t.touched)
	if due {
		t.touched = at
	}
	t.mu.Unlock()
	if due {
		s.touch(ctx, t, at)
	}
}

func (s *Service) touch(ctx context.Context, t *tracker, at time.Time) {
	if err := s.records.TouchOutput(ctx, t.key.id, at); err != nil && ctx.Err() == nil {
		s.logFailure(ctx, "writing the last output time", t.key.id, err)
	}
}

// confirm moves a starting record whose output is saved to running, confirmed started, with the
// backend ids held in memory. A record someone else has moved on is left as it is.
func (s *Service) confirm(ctx context.Context, t *tracker) {
	_ = s.retry(ctx, "recording that a command started", t.key.id, func(c context.Context) error {
		_, err := s.records.UpdateCommand(c, t.key.id, []exec.CommandState{exec.CommandStarting}, Update{
			State:            ptr(exec.CommandRunning),
			ConfirmedStarted: ptr(true),
			BackendSandboxID: ptr(t.backendSandbox),
			BackendCommandID: ptr(t.backendCommand),
		})
		return err
	})
}
