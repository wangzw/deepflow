package output

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
)

// Errors of the reader side.
var (
	// ErrInvalidOffset reports a negative read offset.
	ErrInvalidOffset = errors.New("output: invalid offset")
	// ErrOffsetBeyondEnd reports a read offset above the saved end.
	ErrOffsetBeyondEnd = errors.New("output: offset beyond the saved end")
)

// Item is one step of a read: a Chunk of data, or, when Gap is not nil, a
// range with no saved bytes.
type Item struct {
	Chunk Chunk
	Gap   *Gap
}

// Reader reads a stream in order from an offset. It never writes to the file
// and verifies the checksum of every record it reads. A Reader is not safe for
// concurrent use.
type Reader struct {
	f       *os.File
	path    string
	entries []entry
	end     int64
	pos     int64

	// st is set only when following a stream that has a live Writer.
	st *stream
}

// afterSnapshot is set only by tests; it runs between the snapshot and the
// open of the file in Store.Reader.
var afterSnapshot func()

// Reader opens the stream of key for reading from offset. It returns
// ErrNotExist when the stream has no file, ErrInvalidOffset for a negative
// offset and ErrOffsetBeyondEnd for an offset above the saved end.
func (s *Store) Reader(key Key, offset int64, follow bool) (*Reader, error) {
	if offset < 0 {
		return nil, fmt.Errorf("%w: %d", ErrInvalidOffset, offset)
	}
	v, err := s.snapshot(key)
	if err != nil {
		return nil, err
	}
	if offset > v.end {
		return nil, fmt.Errorf("%w: offset %d, end %d", ErrOffsetBeyondEnd, offset, v.end)
	}
	if afterSnapshot != nil {
		afterSnapshot()
	}
	f, err := s.dir.Open(v.name)
	if errors.Is(err, os.ErrNotExist) {
		return nil, ErrNotExist
	}
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", v.path, err)
	}
	rd := &Reader{f: f, path: v.path, entries: v.entries, end: v.end, pos: offset}
	if follow {
		rd.st = v.st
		if rd.st == nil {
			rd.st = s.liveStream(v.path)
		}
	}
	return rd, nil
}

// Next returns the next chunk or gap. Without follow it returns io.EOF at the
// saved end when the Reader was opened. When following a live stream it blocks
// at the end until more is saved, and then returns io.EOF after Finish,
// ErrWriterClosed after Close without Finish, or ctx.Err() when ctx ends.
// Following a stream with no live writer ends at the saved end. A torn tail
// is not part of the saved data; a record elsewhere that fails its checksum
// is ErrCorrupt when the read reaches it.
func (r *Reader) Next(ctx context.Context) (Item, error) {
	for {
		if err := ctx.Err(); err != nil {
			return Item{}, err
		}
		var wait <-chan struct{}
		if r.st != nil {
			r.st.mu.RLock()
			r.entries = r.st.entries[:len(r.st.entries):len(r.st.entries)]
			r.end = r.st.end
			finished, closed, signal := r.st.finished, r.st.closed, r.st.signal
			r.st.mu.RUnlock()
			if r.pos >= r.end {
				switch {
				case finished:
					return Item{}, io.EOF
				case closed:
					return Item{}, ErrWriterClosed
				}
				wait = signal
			}
		}
		if wait == nil {
			return r.step()
		}
		select {
		case <-wait:
		case <-ctx.Done():
			return Item{}, ctx.Err()
		}
	}
}

// step returns the item at r.pos from the current snapshot.
func (r *Reader) step() (Item, error) {
	if r.pos >= r.end {
		return Item{}, io.EOF
	}
	i := sort.Search(len(r.entries), func(i int) bool { return r.entries[i].end() > r.pos })
	if i == len(r.entries) {
		return Item{}, io.EOF
	}
	e := r.entries[i]
	if e.offset > r.pos {
		gap := Gap{From: r.pos, To: e.offset}
		r.pos = e.offset
		return Item{Gap: &gap}, nil
	}
	buf := make([]byte, headerSize+e.length)
	if _, err := r.f.ReadAt(buf, e.pos); err != nil {
		return Item{}, fmt.Errorf("read %s: %w", r.path, err)
	}
	offset, data, _, err := decodeRecord(buf)
	if err != nil || offset != e.offset || len(data) != e.length {
		return Item{}, fmt.Errorf("%w: invalid record at position %d of %s", ErrCorrupt, e.pos, r.path)
	}
	item := Item{Chunk: Chunk{Offset: r.pos, Data: data[r.pos-e.offset:]}}
	r.pos = e.end()
	return item, nil
}

// Close releases the file handle.
func (r *Reader) Close() error {
	if err := r.f.Close(); err != nil {
		return fmt.Errorf("close %s: %w", r.path, err)
	}
	return nil
}
