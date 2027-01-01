package runner

import (
	"bytes"
	"context"
	"errors"
	"io"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// maxLineSize is the longest stdout line that is decoded.
const maxLineSize = 64 << 20

// outputEvent is one step of a command's stdout: a complete line with the
// offset it starts at, a line dropped for its size, a gap, or the end.
type outputEvent struct {
	line              []byte
	offset            int64
	gap, tooLong, end bool
}

// splitter turns output items into lines, joining lines across items.
type splitter struct {
	max      int
	partial  []byte
	start    int64
	skipping bool
}

func (s *splitter) push(it agent.OutputItem) []outputEvent {
	if it.Gap != nil {
		s.partial, s.skipping = nil, false
		return []outputEvent{{gap: true, offset: it.Gap.From}}
	}
	var evs []outputEvent
	data, off := it.Data, it.Offset
	for len(data) > 0 {
		if len(s.partial) == 0 && !s.skipping {
			s.start = off
		}
		i := bytes.IndexByte(data, '\n')
		if i < 0 {
			s.add(data)
			break
		}
		s.add(data[:i])
		evs = append(evs, s.take())
		data, off = data[i+1:], off+int64(i+1)
	}
	return evs
}

// end returns the events at the end of the output: the last line when it
// has no newline, and the end.
func (s *splitter) end() []outputEvent {
	var evs []outputEvent
	if len(s.partial) > 0 || s.skipping {
		evs = append(evs, s.take())
	}
	return append(evs, outputEvent{end: true})
}

func (s *splitter) add(b []byte) {
	switch {
	case s.skipping:
	case len(s.partial)+len(b) > s.max:
		s.partial, s.skipping = nil, true
	default:
		s.partial = append(s.partial, b...)
	}
}

func (s *splitter) take() outputEvent {
	ev := outputEvent{line: s.partial, offset: s.start, tooLong: s.skipping}
	s.partial, s.skipping = nil, false
	return ev
}

// unfinished returns the offset of the line that no newline has ended yet;
// false when there is none.
func (s *splitter) unfinished() (int64, bool) {
	return s.start, len(s.partial) > 0 || s.skipping
}

// itemEnd is the offset after it.
func itemEnd(it agent.OutputItem) int64 {
	if it.Gap != nil {
		return it.Gap.To
	}
	return it.Offset + int64(len(it.Data))
}

// readOutput sends the events of cmd's stdout from offset from to out until
// the output ends or ctx ends. exec no longer knowing cmd ends the output
// there, without a partial line. Another read error reopens the stream where
// it stopped after the retry interval.
func (r *Runner) readOutput(ctx context.Context, run ids.RunID, cmd ids.CommandID, from int64, out chan<- outputEvent) {
	s := splitter{max: maxLineSize}
	pos := from
	for {
		err := r.readFrom(ctx, cmd, &pos, &s, out)
		switch {
		case err == nil || ctx.Err() != nil:
			return
		case errors.Is(err, port.ErrUnknownCommand):
			r.log.WarnContext(ctx, "runner: exec does not know the command; its output ends here", "run", run, "offset", pos)
			_ = sendEvents(ctx, out, []outputEvent{{end: true}})
			return
		}
		r.log.WarnContext(ctx, "runner: reading output failed; reopening", "run", run, "offset", pos, "error", errorClass(err))
		if !r.sleep(ctx) {
			return
		}
	}
}

// readFrom reads cmd's stdout from *pos; it returns nil once the end was
// sent.
func (r *Runner) readFrom(ctx context.Context, cmd ids.CommandID, pos *int64, s *splitter, out chan<- outputEvent) error {
	rd, err := r.cfg.Exec.OpenOutput(ctx, cmd, agent.OutputStdout, *pos, true)
	if err != nil {
		return err
	}
	defer func() { _ = rd.Close() }()
	for {
		it, err := rd.Next(ctx)
		switch {
		case errors.Is(err, io.EOF):
			return sendEvents(ctx, out, s.end())
		case err != nil:
			return err
		}
		*pos = itemEnd(it)
		if err := sendEvents(ctx, out, s.push(it)); err != nil {
			return err
		}
	}
}

func sendEvents(ctx context.Context, out chan<- outputEvent, evs []outputEvent) error {
	for _, ev := range evs {
		select {
		case out <- ev:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

// sleep waits for the retry interval; false means ctx ended first.
func (r *Runner) sleep(ctx context.Context) bool {
	t := r.cfg.Clock.NewTimer(r.cfg.Settings.RetryInterval)
	defer t.Stop()
	select {
	case <-t.C():
		return true
	case <-ctx.Done():
		return false
	}
}
