package runner

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/vislake/speed/pkg/clock"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/claudecode"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// stopMessage is the text of the message that asks a run to stop.
const stopMessage = "Stop the current work now: start nothing new, let running subagents stop, " +
	"do not write a result, and end this run."

// lineSpec is what a processing line follows.
type lineSpec struct {
	Run     ids.RunID
	Session ids.SessionID
	Kind    agent.SessionKind
	Command ids.CommandID
	// First is the first input, written before anything else unless
	// Resumed.
	First port.Message
	// Follower nil means a new one.
	Follower *claudecode.Follower
	// Resumed marks a line taken up after a service restart: Follower was
	// fed the saved output before offset From, where reading goes on, the
	// first input is not written, and Stopped and Interrupted say that the
	// stop message is registered and an interrupt recorded.
	Resumed              bool
	From                 int64
	Stopped, Interrupted bool
	// End is called once, after the command's output ended.
	End func(ctx context.Context, f *claudecode.Follower)
}

var errLineEnded = errors.New("runner: the processing line has ended")

// line is the processing line of one run and the only writer of its stdin.
// Every field but r, spec, reqs and done belongs to the goroutine in work.
type line struct {
	r    *Runner
	spec lineSpec
	f    *claudecode.Follower
	reqs chan func(context.Context)
	// done is closed when the line takes no more requests.
	done chan struct{}

	// queue holds writes that wait for the first input.
	queue []func(context.Context)
	known map[agent.MessageID]agent.Delivery
	retry clock.Timer
	// evidence runs from a gap to the gap evidence; output stops it.
	evidence clock.Timer
	// firstPending: the first input was not written and is retried.
	// closePending: the close was not made and is retried.
	// stdinDone: stdin is closed or being closed; nothing more is written.
	// stopped: the stop message is registered.
	firstPending, closePending, stdinDone bool
	mcpChecked, interrupted, stopped      bool
}

// followRun starts the processing line of spec.Run in the tenant of ctx. It
// reports false when the run already has a line or the runner is closed.
func (r *Runner) followRun(ctx context.Context, spec lineSpec) bool {
	f := spec.Follower
	if f == nil {
		f = claudecode.NewFollower()
	}
	return r.startLine(ctx, spec.Run, &line{
		r: r, spec: spec, f: f,
		reqs: make(chan func(context.Context)), done: make(chan struct{}),
		known:   map[agent.MessageID]agent.Delivery{},
		stopped: spec.Stopped, interrupted: spec.Interrupted,
	})
}

// liveLine returns the processing line of run in the tenant of ctx, nil when
// there is none.
func (r *Runner) liveLine(ctx context.Context, run ids.RunID) *line {
	w, ok := r.lineOf(ctx, run)
	if !ok {
		return nil
	}
	l, _ := w.(*line)
	return l
}

// do runs fn on the line's goroutine between two steps of the line. It
// returns errLineEnded when the line takes no more requests.
func (l *line) do(ctx context.Context, fn func(ctx context.Context)) error {
	finished := make(chan struct{})
	select {
	case l.reqs <- func(lctx context.Context) { defer close(finished); fn(lctx) }:
	case <-l.done:
		return errLineEnded
	case <-ctx.Done():
		return ctx.Err()
	}
	<-finished
	return nil
}

func (l *line) work(ctx context.Context) {
	l.r.log.DebugContext(ctx, "runner: following run", "run", l.spec.Run, "session", l.spec.Session, "kind", l.spec.Kind)
	rctx, stopReading := context.WithCancel(ctx)
	events := make(chan outputEvent)
	read := make(chan struct{})
	go func() {
		defer close(read)
		l.r.readOutput(rctx, l.spec.Run, l.spec.Command, l.spec.From, events)
	}()
	ended := l.follow(ctx, events)
	close(l.done)
	stopReading()
	<-read
	l.waitEvidence(false)
	if l.retry != nil {
		l.retry.Stop()
	}
	if ended && l.spec.End != nil {
		l.spec.End(ctx, l.f)
	}
}

// follow runs the line until the output ends (true) or ctx ends (false). A
// resumed line checks the replay's first init instead of writing the first
// input.
func (l *line) follow(ctx context.Context, events <-chan outputEvent) bool {
	if l.spec.Resumed {
		l.checkMCP(ctx)
	} else {
		l.writeFirst(ctx)
	}
	l.settle(ctx)
	for {
		var retry, evidence <-chan time.Time
		if l.retry != nil {
			retry = l.retry.C()
		}
		if l.evidence != nil {
			evidence = l.evidence.C()
		}
		select {
		case ev := <-events:
			if ev.end {
				return true
			}
			l.apply(ctx, ev)
		case fn := <-l.reqs:
			fn(ctx)
		case <-retry:
			l.retry = nil
			l.retryNow(ctx)
		case <-evidence:
			l.evidence = nil
			l.takeEvidence(ctx)
		case <-ctx.Done():
			return false
		}
		l.settle(ctx)
	}
}

// settle writes what waits while stdin may be written, then closes stdin
// when the Follower says so.
func (l *line) settle(ctx context.Context) {
	for len(l.queue) > 0 && l.writable() {
		w := l.queue[0]
		l.queue = l.queue[1:]
		w(ctx)
	}
	if !l.stdinDone && l.f.ShouldClose() {
		l.closeStdin(ctx)
	}
}

// writable reports whether a message or an interrupt request may be written
// now.
func (l *line) writable() bool {
	return !l.stdinDone && !l.firstPending && l.f.CanWrite()
}

func (l *line) apply(ctx context.Context, ev outputEvent) {
	l.waitEvidence(ev.gap)
	switch {
	case ev.gap:
		l.f.Gap()
		return
	case ev.tooLong:
		l.r.log.WarnContext(ctx, "runner: undecodable output line: too long", "run", l.spec.Run, "offset", ev.offset)
		return
	}
	step, err := l.f.Line(ev.line)
	if err != nil {
		l.r.log.WarnContext(ctx, "runner: undecodable output line", "run", l.spec.Run, "offset", ev.offset)
		return
	}
	for _, id := range step.Confirmed {
		l.known[id] = agent.DeliveryConfirmed
		if err := l.r.cfg.Store.RecordMessageConfirmed(ctx, l.spec.Run, id, l.r.cfg.Clock.Now()); err != nil {
			l.logError(ctx, "record a confirmation", err)
		}
	}
	l.checkMCP(ctx)
}

// waitEvidence starts the wait for the gap evidence after a gap and drops it
// at any other output.
func (l *line) waitEvidence(gap bool) {
	if l.evidence != nil {
		l.evidence.Stop()
		l.evidence = nil
	}
	if gap {
		l.evidence = l.r.cfg.Clock.NewTimer(l.r.cfg.Settings.RetryInterval)
	}
}

// takeEvidence takes the gap evidence of the line's run.
func (l *line) takeEvidence(ctx context.Context) {
	rs, err := l.r.cfg.Store.RunState(ctx, l.spec.Run)
	if err != nil {
		l.logError(ctx, "read the run's state", err)
		return
	}
	for _, id := range l.r.gapEvidence(ctx, rs, l.f) {
		l.known[id] = agent.DeliveryConfirmed
	}
}

// checkMCP stops a run whose first init event shows deepflow's MCP server
// not connected: an interrupt request when stdin may be written, then the
// close. It records no stop.
func (l *line) checkMCP(ctx context.Context) {
	if l.mcpChecked {
		return
	}
	s := l.f.Summary()
	if s.Inits == 0 {
		return
	}
	l.mcpChecked = true
	if claudecode.MCPStartFailure(s) == "" {
		return
	}
	l.r.log.WarnContext(ctx, "runner: deepflow's MCP server is not connected; stopping the run", "run", l.spec.Run)
	if l.writable() {
		l.writeInterrupt(ctx)
	}
	if !l.stdinDone {
		l.closeStdin(ctx)
	}
}

func (l *line) writeFirst(ctx context.Context) {
	res, err := l.writeMessage(ctx, l.spec.First)
	switch {
	case err != nil:
		l.closeStdin(ctx)
	case res == port.InputNotWritten:
		l.firstPending = true
		l.armRetry()
	}
}

// retryNow retries the first input or the close unless exec reports the
// command ended.
func (l *line) retryNow(ctx context.Context) {
	if !l.firstPending && !l.closePending {
		return
	}
	st, err := l.r.cfg.Exec.Command(ctx, l.spec.Command)
	switch {
	case err != nil:
		l.logError(ctx, "read the command's state", err)
	case st.State == port.CommandEnded:
		l.firstPending, l.closePending, l.stdinDone = false, false, true
		return
	}
	if l.closePending {
		l.closePending = false
		l.tryClose(ctx)
		return
	}
	l.firstPending = false
	l.writeFirst(ctx)
}

func (l *line) armRetry() {
	if l.retry != nil {
		l.retry.Stop()
	}
	l.retry = l.r.cfg.Clock.NewTimer(l.r.cfg.Settings.RetryInterval)
}

// write writes data to stdin. An error without a valid result counts as an
// unknown result, since part of data may have been written.
func (l *line) write(ctx context.Context, data []byte) port.InputResult {
	res, err := l.r.cfg.Exec.WriteInput(ctx, l.spec.Command, data)
	if err != nil {
		l.logError(ctx, "write to stdin", err)
	}
	if !res.Valid() {
		return port.InputUnknown
	}
	return res
}

// writeMessage writes m as a user line and registers it with the Follower
// unless it was not written.
func (l *line) writeMessage(ctx context.Context, m port.Message) (port.InputResult, error) {
	uuid := claudecode.MessageUUID(l.spec.Run, m.ID)
	data, err := claudecode.UserLine(m.Text, uuid)
	if err != nil {
		l.logError(ctx, "encode a message", err)
		return port.InputNotWritten, err
	}
	res := l.write(ctx, data)
	switch res {
	case port.InputWritten:
		l.known[m.ID] = agent.DeliveryWritten
		if err := l.r.cfg.Store.RecordMessageWritten(ctx, l.spec.Run, m.ID, l.r.cfg.Clock.Now()); err != nil {
			l.logError(ctx, "record a write", err)
		}
	case port.InputUnknown:
		l.known[m.ID] = agent.DeliveryUnknown
	default:
		return res, nil
	}
	l.f.Wrote(claudecode.Pending{ID: m.ID, UUID: uuid, Purpose: m.Purpose, Uncertain: res == port.InputUnknown})
	return res, nil
}

// writeInterrupt writes an interrupt request; an unknown result closes stdin
// at once.
func (l *line) writeInterrupt(ctx context.Context) port.InputResult {
	data, err := claudecode.InterruptLine(newAgentID("interrupt"))
	if err != nil {
		l.logError(ctx, "encode an interrupt request", err)
		return port.InputNotWritten
	}
	res := l.write(ctx, data)
	if res == port.InputUnknown {
		l.closeStdin(ctx)
	}
	return res
}

// closeStdin closes stdin and drops every write still waiting.
func (l *line) closeStdin(ctx context.Context) {
	if n := len(l.queue); n > 0 {
		l.r.log.InfoContext(ctx, "runner: stdin closed before waiting writes", "run", l.spec.Run, "dropped", n)
	}
	l.stdinDone, l.firstPending, l.queue = true, false, nil
	l.tryClose(ctx)
}

func (l *line) tryClose(ctx context.Context) {
	res, err := l.r.cfg.Exec.CloseInput(ctx, l.spec.Command)
	if err != nil {
		l.logError(ctx, "close stdin", err)
	}
	if res == port.InputNotWritten {
		l.closePending = true
		l.armRetry()
	}
}

// send writes a user message when stdin may be written.
func (l *line) send(ctx context.Context, m port.Message) (agent.Delivery, error) {
	if !l.writable() {
		return agent.DeliveryNotDelivered, nil
	}
	res, err := l.writeMessage(ctx, m)
	switch {
	case err != nil:
		return "", err
	case res == port.InputWritten:
		return agent.DeliveryWritten, nil
	case res == port.InputUnknown:
		return agent.DeliveryUnknown, nil
	}
	return agent.DeliveryNotDelivered, nil
}

// stop registers the stop message and queues it after the first input, once
// per line. With stdin closed or an uncertain write unconfirmed it does
// nothing.
func (l *line) stop(ctx context.Context) {
	if l.stopped || l.stdinDone || !l.f.CanWrite() {
		return
	}
	m := port.Message{ID: agent.MessageID(newAgentID("stop")), Purpose: agent.PurposeStop, Text: stopMessage}
	if _, _, err := l.r.cfg.Store.RecordMessage(ctx, l.spec.Run, m); err != nil {
		l.logError(ctx, "register the stop message", err)
		return
	}
	l.stopped = true
	l.queue = append(l.queue, func(ctx context.Context) {
		if res, err := l.writeMessage(ctx, m); err == nil && res == port.InputNotWritten {
			l.r.log.WarnContext(ctx, "runner: the stop message was not written",
				"run", l.spec.Run, "message", m.ID, "result", string(res))
		}
	})
}

// interrupt records an interrupt and writes its request, queued after the
// first input while that waits for its retry. With stdin closed or an
// uncertain write unconfirmed it returns agent.ErrNotDelivered and records
// nothing. When exec did not write the request it returns
// agent.ErrNotDelivered with the interrupt recorded, and a later call writes
// the request again, as it does after a queued request exec did not write.
func (l *line) interrupt(ctx context.Context) error {
	if l.stdinDone || !l.f.CanWrite() {
		return agent.ErrNotDelivered
	}
	if _, err := l.r.cfg.Store.RecordStop(ctx, l.spec.Run, port.StopLevelInterrupt, l.r.cfg.Clock.Now()); err != nil {
		return fmt.Errorf("runner: record the interrupt of run %s: %w", l.spec.Run, err)
	}
	switch {
	case l.interrupted:
		return nil
	case l.firstPending:
		l.interrupted = true
		l.queue = append(l.queue, func(ctx context.Context) {
			if res := l.writeInterrupt(ctx); res == port.InputNotWritten {
				l.interrupted = false
				l.r.log.WarnContext(ctx, "runner: the queued interrupt request was not written",
					"run", l.spec.Run, "result", string(res))
			}
		})
		return nil
	}
	if l.writeInterrupt(ctx) == port.InputNotWritten {
		return agent.ErrNotDelivered
	}
	l.interrupted = true
	return nil
}

func (l *line) logError(ctx context.Context, what string, err error) {
	l.r.log.WarnContext(ctx, "runner: failed to "+what, "run", l.spec.Run, "error", errorClass(err))
}

// errorClass names the class of err for a log line; the text itself may
// carry host paths or values.
func errorClass(err error) string {
	for _, c := range []struct {
		err  error
		name string
	}{
		{context.Canceled, "canceled"},
		{context.DeadlineExceeded, "deadline exceeded"},
		{port.ErrUnknownCommand, "unknown command"},
		{port.ErrBackendUnreachable, "backend unreachable"},
		{agent.ErrUnknownRun, "unknown run"},
		{agent.ErrInvalidRequest, "invalid request"},
		{agent.ErrNotDelivered, "not delivered"},
	} {
		if errors.Is(err, c.err) {
			return c.name
		}
	}
	return fmt.Sprintf("%T", err)
}

// newAgentID returns a new identifier agent generates, such as the id of a
// stop message or of an interrupt request.
func newAgentID(prefix string) string {
	return prefix + "-" + string(ids.New[ids.EventID]())
}
