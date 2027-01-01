package sandboxfake

import (
	"context"
	"fmt"
	"io"
	"sync"

	"github.com/vislake/speed/pkg/sandbox"
)

// stream holds the retained bytes of one output stream. data holds the bytes
// at offsets [start, start+len(data)); everything else up to total has been
// delivered or deleted. floor is the offset below which bytes are dropped as
// they arrive.
type stream struct {
	data    []byte
	start   int64
	total   int64
	floor   int64
	discard bool
	reading bool
}

func (s *stream) append(p []byte) {
	off := s.total
	s.total += int64(len(p))
	if s.discard {
		s.floor = s.total
		return
	}
	if off+int64(len(p)) <= s.floor {
		return
	}
	if len(s.data) == 0 {
		skip := max(s.floor-off, 0)
		s.start = off + skip
		s.data = append(s.data[:0], p[skip:]...)
		return
	}
	s.data = append(s.data, p...)
}

// trim deletes the bytes below upTo and drops later arrivals below it.
func (s *stream) trim(upTo int64) {
	s.floor = max(s.floor, upTo)
	if len(s.data) == 0 {
		return
	}
	n := min(max(s.floor-s.start, 0), int64(len(s.data)))
	s.data = s.data[n:]
	s.start += n
}

// first is the offset of the first byte still held.
func (s *stream) first() int64 {
	if len(s.data) == 0 {
		return s.total
	}
	return s.start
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
// the first is closed or ctx ends.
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

// Retained returns the bytes of the stream that are still held, and the
// offset of the first of them.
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
	return append([]byte(nil), s.data...), s.first(), nil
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

// Offset is the offset of the first byte the next Read returns.
func (r *reader) Offset() int64 {
	r.f.mu.Lock()
	defer r.f.mu.Unlock()
	return max(r.pos, r.s.first())
}

// Read returns the bytes held at the position, jumping ahead over bytes that
// were deleted. Without Follow it ends with io.EOF at the end of what is
// saved; with Follow it waits for new output until the command has finished.
// While the backend is unreachable a Read, blocked ones included, fails with
// an error wrapping ErrRuntimeUnavailable, which tells a broken read from a
// normal end. It also returns when the reader is closed.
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
		if first := s.first(); r.pos < first {
			r.pos = first
		}
		if r.pos < s.total && len(s.data) > 0 {
			n := copy(p, s.data[r.pos-s.start:])
			r.pos += int64(n)
			s.trim(r.pos)
			r.f.mu.Unlock()
			return n, nil
		}
		if !r.follow || r.c.cmd.State == sandbox.CommandFinished || r.c.sandbox.destroyed {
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
