package exectest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
)

// ErrReaderClosed is returned by Next when the reader was closed while it waited.
var ErrReaderClosed = errors.New("exectest: output reader closed")

// stream is the saved output of one stream of a command.
type stream struct {
	items []exec.OutputItem
	end   int64
	gaps  []exec.Gap
}

func (s *stream) info() exec.StreamInfo {
	return exec.StreamInfo{End: s.end, Gaps: slices.Clone(s.gaps)}
}

// at returns the item that holds position pos, cut to start there.
func (s *stream) at(pos int64) (exec.OutputItem, bool) {
	for _, it := range s.items {
		if it.Gap != nil {
			if it.Gap.To > pos {
				g := *it.Gap
				g.From = max(g.From, pos)
				return exec.OutputItem{Gap: &g}, true
			}
			continue
		}
		if end := it.Chunk.Offset + int64(len(it.Chunk.Data)); end > pos {
			skip := max(pos-it.Chunk.Offset, 0)
			return exec.OutputItem{Chunk: exec.Chunk{Offset: it.Chunk.Offset + skip, Data: bytes.Clone(it.Chunk.Data[skip:])}}, true
		}
	}
	return exec.OutputItem{}, false
}

func (f *Fake) activeStream(id ids.CommandID, s exec.Stream) (*commandRec, *stream, error) {
	c := f.commandByID(id)
	if c == nil {
		return nil, nil, fmt.Errorf("%w: %s", errUnknownID, id)
	}
	st, ok := c.streams[s]
	if !ok {
		return nil, nil, fmt.Errorf("exectest: unknown stream %q", s)
	}
	if c.info.State != exec.CommandStarting && c.info.State != exec.CommandRunning {
		return nil, nil, fmt.Errorf("exectest: command %s is %s", id, c.info.State)
	}
	return c, st, nil
}

// AppendOutput appends bytes to a stream of a starting or running command.
func (f *Fake) AppendOutput(id ids.CommandID, s exec.Stream, data []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	c, st, err := f.activeStream(id, s)
	if err != nil {
		return err
	}
	if len(data) == 0 {
		return nil
	}
	st.items = append(st.items, exec.OutputItem{Chunk: exec.Chunk{Offset: st.end, Data: bytes.Clone(data)}})
	st.end += int64(len(data))
	now := f.now()
	c.info.LastOutputAt = &now
	f.notify()
	return nil
}

// AddGap appends a gap of n bytes, which were never saved, to a stream of a starting or running command.
func (f *Fake) AddGap(id ids.CommandID, s exec.Stream, n int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	_, st, err := f.activeStream(id, s)
	if err != nil {
		return err
	}
	if n <= 0 {
		return fmt.Errorf("exectest: gap length %d is not positive", n)
	}
	g := exec.Gap{From: st.end, To: st.end + n}
	st.items = append(st.items, exec.OutputItem{Gap: &g})
	st.gaps = append(st.gaps, g)
	st.end += n
	f.notify()
	return nil
}

func (v commandsView) ReadOutput(_ context.Context, id ids.CommandID, s exec.Stream, offset int64, follow bool) (exec.OutputReader, error) {
	f := v.f
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(MethodReadOutput); err != nil {
		return nil, err
	}
	c := f.commandByID(id)
	if c == nil {
		return nil, fmt.Errorf("%w: %s", exec.ErrNoSuchCommand, id)
	}
	st, ok := c.streams[s]
	switch {
	case !ok:
		return nil, fmt.Errorf("%w: unknown stream %q", exec.ErrInvalidRequest, s)
	case offset < 0:
		return nil, fmt.Errorf("%w: negative offset %d", exec.ErrInvalidRequest, offset)
	case offset > st.end:
		return nil, fmt.Errorf("%w: offset %d is beyond the saved end %d", exec.ErrInvalidRequest, offset, st.end)
	}
	return &reader{f: f, c: c, st: st, pos: offset, follow: follow, done: make(chan struct{})}, nil
}

type reader struct {
	f      *Fake
	c      *commandRec
	st     *stream
	pos    int64
	follow bool
	once   sync.Once
	done   chan struct{}
}

func (r *reader) Next(ctx context.Context) (exec.OutputItem, error) {
	for {
		select {
		case <-r.done:
			return exec.OutputItem{}, ErrReaderClosed
		default:
		}
		r.f.mu.Lock()
		it, ok := r.st.at(r.pos)
		finished := r.c.info.State == exec.CommandFinished
		wake := r.f.changed
		r.f.mu.Unlock()
		if ok {
			if it.Gap != nil {
				r.pos = it.Gap.To
			} else {
				r.pos = it.Chunk.Offset + int64(len(it.Chunk.Data))
			}
			return it, nil
		}
		if !r.follow || finished {
			return exec.OutputItem{}, io.EOF
		}
		select {
		case <-ctx.Done():
			return exec.OutputItem{}, ctx.Err()
		case <-r.done:
			return exec.OutputItem{}, ErrReaderClosed
		case <-wake:
		}
	}
}

func (r *reader) Close() error {
	r.once.Do(func() { close(r.done) })
	return nil
}
