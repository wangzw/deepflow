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

// Reader reads a stream in order from an offset. It never writes to the file.
// A Reader is not safe for concurrent use.
type Reader struct {
	f       *os.File
	path    string
	entries []entry
	end     int64
	pos     int64
}

// Reader opens the stream of key for reading from offset. It returns
// ErrNotExist when the stream has no file, ErrInvalidOffset for a negative
// offset and ErrOffsetBeyondEnd for an offset above the saved end.
func (s *Store) Reader(key Key, offset int64, follow bool) (*Reader, error) {
	_ = follow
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
	f, err := os.Open(v.path) //nolint:gosec // path comes from a validated Key
	if errors.Is(err, os.ErrNotExist) {
		return nil, ErrNotExist
	}
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", v.path, err)
	}
	return &Reader{f: f, path: v.path, entries: v.entries, end: v.end, pos: offset}, nil
}

// Next returns the next chunk or gap, and io.EOF after the saved end.
func (r *Reader) Next(ctx context.Context) (Item, error) {
	if err := ctx.Err(); err != nil {
		return Item{}, err
	}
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
	skip := r.pos - e.offset
	data := make([]byte, int64(e.length)-skip)
	if _, err := r.f.ReadAt(data, e.pos+headerSize+skip); err != nil {
		return Item{}, fmt.Errorf("read %s: %w", r.path, err)
	}
	item := Item{Chunk: Chunk{Offset: r.pos, Data: data}}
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
