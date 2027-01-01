package command

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/output"
)

// errReaderClosed is returned by Next of a reader that was closed.
var errReaderClosed = errors.New("command: output reader closed")

// changes wakes the followers that wait for something that is not in a stream file yet: a writer
// that opens, or the end of a command.
type changes struct {
	mu sync.Mutex
	ch chan struct{}
}

// wait returns a channel that is closed by the next notify.
func (c *changes) wait() <-chan struct{} {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ch == nil {
		c.ch = make(chan struct{})
	}
	return c.ch
}

func (c *changes) notify() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ch != nil {
		close(c.ch)
		c.ch = nil
	}
}

// ReadOutput reads the saved output of a stream from offset, as exec.Commands.ReadOutput. A stream
// without a file is empty. The reader's Next follows the saved file; while following it gives
// io.EOF only once the command's record is finished, and waits when the stream stops before that.
func (s *Service) ReadOutput(ctx context.Context, id ids.CommandID, name exec.Stream, offset int64, follow bool) (exec.OutputReader, error) {
	tid, ok := tenant.FromContext(ctx)
	if !ok {
		return nil, fmt.Errorf("command: read output: %w", tenant.ErrNoTenantInContext)
	}
	if name != exec.Stdout && name != exec.Stderr {
		return nil, fmt.Errorf("%w: unknown stream %q", exec.ErrInvalidRequest, name)
	}
	if offset < 0 {
		return nil, fmt.Errorf("%w: negative offset %d", exec.ErrInvalidRequest, offset)
	}
	if s.isClosed() {
		return nil, errClosed
	}
	if _, err := s.records.Command(ctx, id); err != nil {
		return nil, err
	}
	r := &outputReader{
		s:      s,
		id:     id,
		key:    output.Key{Tenant: string(tid), Command: string(id), Stream: string(name)},
		follow: follow,
		pos:    offset,
		base:   context.WithoutCancel(ctx),
	}
	r.closed, r.close = context.WithCancel(context.Background())
	if err := r.open(); err != nil {
		r.close()
		return nil, err
	}
	return r, nil
}

// outputReader reads one stream for a caller.
type outputReader struct {
	s      *Service
	id     ids.CommandID
	key    output.Key
	follow bool
	// base carries the caller's tenant for the record reads of Next.
	base context.Context
	// closed ends when Close is called.
	closed context.Context
	close  context.CancelFunc

	// mu is held by Next and by Close's release of rd.
	mu  sync.Mutex
	rd  *output.Reader
	pos int64
	// final says the record was seen finished before rd was opened, so the end of rd is the end.
	final bool
}

// open opens the file reader at pos. A stream without a file is left as no reader.
func (r *outputReader) open() error {
	rd, err := r.s.output.Reader(r.key, r.pos, r.follow)
	switch {
	case err == nil:
		r.rd = rd
	case errors.Is(err, output.ErrNotExist):
		if r.pos > 0 {
			return fmt.Errorf("%w: offset %d of a stream with no output", exec.ErrInvalidRequest, r.pos)
		}
		r.rd = nil
	case errors.Is(err, output.ErrInvalidOffset), errors.Is(err, output.ErrOffsetBeyondEnd):
		return fmt.Errorf("%w: offset %d is outside the saved output of the %s of %s", exec.ErrInvalidRequest, r.pos, r.key.Stream, r.id)
	default:
		return outputFailure("opening", r.id, r.key.Stream, err)
	}
	return nil
}

func (r *outputReader) release() {
	if r.rd != nil {
		_ = r.rd.Close()
		r.rd = nil
	}
}

// Next returns the next chunk or gap, as exec.OutputReader.
func (r *outputReader) Next(ctx context.Context) (exec.OutputItem, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	work, cancel := context.WithCancel(r.base)
	defer cancel()
	for _, c := range []context.Context{ctx, r.closed, r.s.life} {
		defer context.AfterFunc(c, cancel)()
	}
	for {
		if err := r.interrupted(ctx); err != nil {
			return exec.OutputItem{}, err
		}
		if r.rd != nil {
			if r.follow {
				r.s.followWaits()
			}
			it, err := r.rd.Next(work)
			if err == nil {
				return r.advance(it), nil
			}
			stopped := errors.Is(err, io.EOF) || errors.Is(err, output.ErrWriterClosed)
			switch {
			case !r.follow && errors.Is(err, io.EOF):
				return exec.OutputItem{}, io.EOF
			case !r.follow || !stopped:
				if ierr := r.interrupted(ctx); ierr != nil {
					return exec.OutputItem{}, ierr
				}
				return exec.OutputItem{}, outputFailure("reading", r.id, r.key.Stream, err)
			}
			r.release()
		} else if !r.follow {
			return exec.OutputItem{}, io.EOF
		}
		if r.final {
			return exec.OutputItem{}, io.EOF
		}
		// The stream stopped while following: wait for a change unless the record is finished.
		wake := r.s.changed.wait()
		rec, err := r.s.records.Command(work, r.id)
		if err != nil {
			if ierr := r.interrupted(ctx); ierr != nil {
				return exec.OutputItem{}, ierr
			}
			return exec.OutputItem{}, err
		}
		if rec.State != exec.CommandFinished {
			r.s.followWaits()
			t := time.NewTimer(r.s.retryWait)
			select {
			case <-wake:
			case <-t.C:
			case <-work.Done():
			}
			t.Stop()
		} else {
			r.final = true
		}
		if err := r.interrupted(ctx); err != nil {
			return exec.OutputItem{}, err
		}
		if err := r.open(); err != nil {
			return exec.OutputItem{}, err
		}
	}
}

func (s *Service) followWaits() {
	if s.followWait != nil {
		s.followWait()
	}
}

// interrupted reports why Next must stop: the caller's context, a closed reader or a closed service.
func (r *outputReader) interrupted(ctx context.Context) error {
	switch {
	case ctx.Err() != nil:
		return ctx.Err()
	case r.closed.Err() != nil:
		return errReaderClosed
	case r.s.life.Err() != nil:
		return errClosed
	}
	return nil
}

func (r *outputReader) advance(it output.Item) exec.OutputItem {
	if it.Gap != nil {
		r.pos = it.Gap.To
		return exec.OutputItem{Gap: &exec.Gap{From: it.Gap.From, To: it.Gap.To}}
	}
	r.pos = it.Chunk.Offset + int64(len(it.Chunk.Data))
	return exec.OutputItem{Chunk: exec.Chunk{Offset: it.Chunk.Offset, Data: it.Chunk.Data}}
}

// Close releases the reader and ends a Next that waits; it is safe to call more than once.
func (r *outputReader) Close() error {
	r.close()
	r.mu.Lock()
	defer r.mu.Unlock()
	r.release()
	return nil
}
