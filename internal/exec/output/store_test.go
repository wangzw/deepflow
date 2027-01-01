package output

import (
	"errors"
	"os"
	"testing"
)

// TestStoreClose checks that Close releases the root: opening a Writer, a
// Reader or the Info of a stream without a live Writer fails afterwards with
// an error matching os.ErrClosed, a Writer opened before keeps its file, and a
// second Close succeeds.
func TestStoreClose(t *testing.T) {
	s := newTestStore(t)
	w := openWriter(t, s)
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := w.Append(0, []byte("after the store closed")); err != nil {
		t.Errorf("Append of a Writer opened before the store closed: %v", err)
	}
	if err := w.Finish(); err != nil {
		t.Errorf("Finish of a Writer opened before the store closed: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Errorf("Close of a Writer opened before the store closed: %v", err)
	}

	if w, err := s.Writer(Key{Tenant: "acme", Command: "cmd-2", Stream: "stdout"}); !errors.Is(err, os.ErrClosed) {
		if w != nil {
			_ = w.Close()
		}
		t.Errorf("Writer after Close: %v, want os.ErrClosed", err)
	}
	if r, err := s.Reader(testKey, 0, false); !errors.Is(err, os.ErrClosed) {
		if r != nil {
			_ = r.Close()
		}
		t.Errorf("Reader after Close: %v, want os.ErrClosed", err)
	}
	if _, err := s.Info(testKey); !errors.Is(err, os.ErrClosed) {
		t.Errorf("Info after Close: %v, want os.ErrClosed", err)
	}
	if err := s.Close(); err != nil {
		t.Errorf("second Close: %v", err)
	}
}
