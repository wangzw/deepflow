package output

import (
	"fmt"
	"math"
	"sync"
)

// Writer appends to one stream. Its methods are safe for concurrent use.
type Writer struct {
	store    *Store
	st       *stream
	recovery Recovery

	mu     sync.Mutex
	f      file
	size   int64
	broken bool
	closed bool
}

// Recovery reports what opening the stream did to its file.
func (w *Writer) Recovery() Recovery { return w.recovery }

// End returns the saved end of the stream: the offset after the last saved
// byte, 0 for an empty stream.
func (w *Writer) End() int64 {
	w.st.mu.RLock()
	defer w.st.mu.RUnlock()
	return w.st.end
}

// Append stores data as the bytes of the stream starting at offset and
// returns once they are synced to disk. An offset above End leaves a gap; one
// below it is ErrOutOfOrder and writes nothing. After Finish or Close it is
// ErrWriterClosed and writes nothing. After any other error the file is back
// at its previous end and Append may be called again; if that rollback fails
// the Writer answers ErrWriterBroken until it is closed.
func (w *Writer) Append(offset int64, data []byte) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	switch {
	case w.closed:
		return ErrWriterClosed
	case w.broken:
		return ErrWriterBroken
	}
	w.st.mu.RLock()
	finished, end := w.st.finished, w.st.end
	w.st.mu.RUnlock()
	if finished {
		return fmt.Errorf("%w: the stream is finished", ErrWriterClosed)
	}
	if offset < end {
		return fmt.Errorf("%w: offset %d, end %d", ErrOutOfOrder, offset, end)
	}
	if len(data) == 0 {
		return nil
	}
	if offset > math.MaxInt64-int64(len(data)) {
		return fmt.Errorf("output: offset %d with %d bytes overflows", offset, len(data))
	}

	// Each record is synced before the next is written, so a power loss can
	// tear only the last record written.
	var added []entry
	pos := w.size
	for rest, at := data, offset; len(rest) > 0; {
		n := min(len(rest), MaxSegment)
		rec := encodeRecord(at, rest[:n])
		if _, err := w.f.WriteAt(rec, pos); err != nil {
			return w.rollback(fmt.Errorf("write %s: %w", w.st.path, err))
		}
		if err := w.f.Sync(); err != nil {
			return w.rollback(fmt.Errorf("sync %s: %w", w.st.path, err))
		}
		added = append(added, entry{offset: at, length: n, pos: pos})
		pos += int64(len(rec))
		at += int64(n)
		rest = rest[n:]
	}

	w.size = pos
	w.st.mu.Lock()
	w.st.entries = append(w.st.entries, added...)
	w.st.end = offset + int64(len(data))
	w.st.notify()
	w.st.mu.Unlock()
	return nil
}

// rollback cuts the file back to the last saved size and returns cause, or
// ErrWriterBroken when the file cannot be restored.
func (w *Writer) rollback(cause error) error {
	if err := w.f.Truncate(w.size); err != nil {
		w.broken = true
		return fmt.Errorf("%w: truncate %s: %w (after %w)", ErrWriterBroken, w.st.path, err, cause)
	}
	if err := w.f.Sync(); err != nil {
		w.broken = true
		return fmt.Errorf("%w: sync %s: %w (after %w)", ErrWriterBroken, w.st.path, err, cause)
	}
	return cause
}

// Finish marks the stream complete and wakes the followers, who return
// io.EOF after they have read everything saved. An Append in progress
// completes first; later calls of Append return ErrWriterClosed. Finish is
// idempotent; on a closed Writer that never finished it is ErrWriterClosed.
func (w *Writer) Finish() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.st.mu.Lock()
	defer w.st.mu.Unlock()
	if w.st.finished {
		return nil
	}
	if w.closed {
		return ErrWriterClosed
	}
	w.st.finished = true
	w.st.notify()
	return nil
}

// Close releases the file and the key. Followers that have not seen Finish get
// ErrWriterClosed after they have read everything saved. It is idempotent.
func (w *Writer) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil
	}
	w.closed = true
	w.st.mu.Lock()
	w.st.closed = true
	w.st.notify()
	w.st.mu.Unlock()
	w.store.release(w.st)
	if err := w.f.Close(); err != nil {
		return fmt.Errorf("close %s: %w", w.st.path, err)
	}
	return nil
}
