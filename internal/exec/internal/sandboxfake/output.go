package sandboxfake

import (
	"context"
	"fmt"
	"io"
	"slices"
	"sync"

	"github.com/vislake/speed/pkg/sandbox"
)

// stream holds the retained bytes of one output stream as spans in offset
// order with gaps between them; everything else up to total has been
// delivered, deleted or dropped. floor is the offset below which bytes are
// dropped as they arrive.
type stream struct {
	spans   []span
	total   int64
	floor   int64
	discard bool
	reading bool
}

// span is held bytes that are contiguous in the stream, starting at at.
type span struct {
	at   int64
	data []byte
}

func (sp span) end() int64 { return sp.at + int64(len(sp.data)) }

func (s *stream) append(p []byte) {
	off := s.total
	s.total += int64(len(p))
	if s.discard {
		s.floor = s.total
		return
	}
	skip := max(s.floor-off, 0)
	if skip >= int64(len(p)) {
		return
	}
	off, p = off+skip, p[skip:]
	if n := len(s.spans); n > 0 && s.spans[n-1].end() == off {
		s.spans[n-1].data = append(s.spans[n-1].data, p...)
		return
	}
	s.spans = append(s.spans, span{at: off, data: slices.Clone(p)})
}

// trim deletes the bytes below upTo and drops later arrivals below it.
func (s *stream) trim(upTo int64) {
	s.floor = max(s.floor, upTo)
	for len(s.spans) > 0 && s.spans[0].end() <= s.floor {
		s.spans = s.spans[1:]
	}
	if len(s.spans) > 0 && s.spans[0].at < s.floor {
		s.spans[0].data = s.spans[0].data[s.floor-s.spans[0].at:]
		s.spans[0].at = s.floor
	}
}

// AppendOutput adds bytes to one of the command's output streams. A command
// with a terminal has one stream, Stdout. A command that is finished takes no
// more output.
func (f *Fake) AppendOutput(commandID string, st sandbox.Stream, p []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	c := f.visible(commandID)
	if c == nil {
		return sandbox.ErrCommandNotFound
	}
	if c.cmd.State == sandbox.CommandFinished {
		return nil
	}
	if c.hasTTY() {
		st = sandbox.Stdout
	}
	s, ok := c.streams[st]
	if !ok {
		return sandbox.ErrInvalidRequest
	}
	s.append(p)
	f.broadcast()
	return nil
}

// Output opens a reader on one stream of the command, from the offset. The
// bytes below the offset are deleted, and what the reader delivers is deleted
// after it. Only one reader is open on a stream: a second Output waits until
// the first is closed or ctx ends. The reader keeps speed's offset contract:
// its Offset changes only in Read, and the n bytes a Read returns start at
// Offset() - n.
func (f *Fake) Output(ctx context.Context, commandID string, q sandbox.OutputQuery) (sandbox.OutputReader, error) {
	if q.Stream == "" {
		q.Stream = sandbox.Stdout
	}
	f.mu.Lock()
	err := f.enter(MethodOutput)
	f.mu.Unlock()
	if err != nil {
		return nil, err
	}
	for {
		f.mu.Lock()
		c := f.visible(commandID)
		if c == nil {
			f.mu.Unlock()
			return nil, sandbox.ErrCommandNotFound
		}
		if err := f.backendErr(); err != nil {
			f.mu.Unlock()
			return nil, err
		}
		if c.sandbox.sb.State != sandbox.StateRunning {
			f.mu.Unlock()
			return nil, wrapConflict(c.sandbox.sb.ID)
		}
		s, ok := c.streams[q.Stream]
		if !ok || q.Offset < 0 {
			f.mu.Unlock()
			return nil, sandbox.ErrInvalidRequest
		}
		if !s.reading {
			s.reading = true
			s.trim(min(q.Offset, s.total))
			r := &reader{f: f, c: c, s: s, pos: q.Offset, follow: q.Follow, closed: make(chan struct{})}
			f.mu.Unlock()
			return r, nil
		}
		ch := f.changed
		f.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-ch:
		}
	}
}

// DiscardOutput deletes the command's saved output and keeps none of what it
// writes later.
func (f *Fake) DiscardOutput(_ context.Context, commandID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(MethodDiscardOutput); err != nil {
		return err
	}
	c := f.visible(commandID)
	if c == nil {
		return sandbox.ErrCommandNotFound
	}
	if err := f.backendErr(); err != nil {
		return err
	}
	for _, s := range c.streams {
		s.discard = true
		s.trim(s.total)
	}
	return nil
}

// DeleteOutput deletes the held bytes of the stream below upTo, as the
// backend deletes the earliest output over its limit.
func (f *Fake) DeleteOutput(commandID string, st sandbox.Stream, upTo int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	c := f.visible(commandID)
	if c == nil {
		return sandbox.ErrCommandNotFound
	}
	s, ok := c.streams[st]
	if !ok {
		return sandbox.ErrInvalidRequest
	}
	s.trim(upTo)
	f.broadcast()
	return nil
}

// DropOutput makes the command write n bytes to the stream that the backend
// has no room for: their offsets are taken and nothing is held, so the next
// bytes held follow a gap, and a command that ends meanwhile ends with its
// tail deleted. A command that is finished writes nothing more.
func (f *Fake) DropOutput(commandID string, st sandbox.Stream, n int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	c := f.visible(commandID)
	if c == nil {
		return sandbox.ErrCommandNotFound
	}
	s, ok := c.streams[st]
	if !ok || n < 0 {
		return sandbox.ErrInvalidRequest
	}
	if c.cmd.State != sandbox.CommandFinished {
		s.total += n
	}
	return nil
}

// Retained returns the bytes of the stream that are still held, gaps between
// them closed up, and the offset of the first of them; with none held, the
// offset is the end of the stream.
func (f *Fake) Retained(commandID string, st sandbox.Stream) ([]byte, int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	c := f.visible(commandID)
	if c == nil {
		return nil, 0, sandbox.ErrCommandNotFound
	}
	s, ok := c.streams[st]
	if !ok {
		return nil, 0, sandbox.ErrInvalidRequest
	}
	var held []byte
	for _, sp := range s.spans {
		held = append(held, sp.data...)
	}
	first := s.total
	if len(s.spans) > 0 {
		first = s.spans[0].at
	}
	return held, first, nil
}

type reader struct {
	f      *Fake
	c      *command
	s      *stream
	pos    int64
	follow bool
	once   sync.Once
	closed chan struct{}
}

// Offset is the position reading has reached: the requested offset at first,
// then just past the last byte a Read returned or past deleted output a Read
// skipped. It changes only in Read and never looks at what is held.
func (r *reader) Offset() int64 {
	r.f.mu.Lock()
	defer r.f.mu.Unlock()
	return r.pos
}

// Read returns the bytes of the first span held at or after the position,
// skipping deleted bytes before it; the bytes of one Read never span a gap.
// Without Follow it ends with io.EOF at the end of what is held; with Follow
// it waits for new output until the command has finished. At io.EOF the
// position moves past a deleted end of the stream. While the backend is
// unreachable a Read, blocked ones included, fails with an error wrapping
// ErrRuntimeUnavailable, which tells a broken read from a normal end. It also
// returns when the reader is closed.
func (r *reader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	for {
		r.f.mu.Lock()
		select {
		case <-r.closed:
			r.f.mu.Unlock()
			return 0, io.ErrClosedPipe
		default:
		}
		if err := r.f.backendErr(); err != nil {
			r.f.mu.Unlock()
			return 0, err
		}
		s := r.s
		if i := slices.IndexFunc(s.spans, func(sp span) bool { return sp.end() > r.pos }); i >= 0 {
			sp := s.spans[i]
			r.pos = max(r.pos, sp.at)
			n := copy(p, sp.data[r.pos-sp.at:])
			r.pos += int64(n)
			s.trim(r.pos)
			r.f.mu.Unlock()
			return n, nil
		}
		if !r.follow || r.c.cmd.State == sandbox.CommandFinished || r.c.sandbox.destroyed {
			r.pos = max(r.pos, s.total)
			r.f.mu.Unlock()
			return 0, io.EOF
		}
		ch := r.f.changed
		r.f.mu.Unlock()
		select {
		case <-ch:
		case <-r.closed:
			return 0, io.ErrClosedPipe
		}
	}
}

// Close releases the stream for the next reader and wakes a blocked Read.
func (r *reader) Close() error {
	r.once.Do(func() {
		close(r.closed)
		r.f.mu.Lock()
		r.s.reading = false
		r.f.broadcast()
		r.f.mu.Unlock()
	})
	return nil
}

func wrapConflict(id string) error {
	return fmt.Errorf("sandboxfake: sandbox %s is not running: %w", id, sandbox.ErrStateConflict)
}
