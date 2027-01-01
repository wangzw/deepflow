package output

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
)

// Errors of the writer side.
var (
	// ErrWriterBusy reports that the stream already has a live Writer.
	ErrWriterBusy = errors.New("output: stream already has a writer")
	// ErrOutOfOrder reports an Append below the saved end of the stream.
	ErrOutOfOrder = errors.New("output: offset below the saved end")
	// ErrWriterBroken reports a writer whose file could not be restored to
	// its previous end after a failed Append.
	ErrWriterBroken = errors.New("output: writer is broken")
	// ErrWriterClosed reports a use of a closed Writer, or an Append to a
	// stream whose Writer has called Finish.
	ErrWriterClosed = errors.New("output: writer is closed")
)

// file is the set of file operations the writer uses, a seam for tests.
type file interface {
	io.WriterAt
	io.Closer
	Sync() error
	Truncate(size int64) error
}

// Store keeps the output streams under one root directory.
type Store struct {
	root string
	// wrap lets tests replace the file operations of a newly opened stream.
	wrap func(*os.File) file

	mu   sync.Mutex
	live map[string]*stream
}

// stream is the state of a stream that has a live Writer. The fields after mu
// are guarded by it.
type stream struct {
	path string

	mu       sync.RWMutex
	entries  []entry
	end      int64
	finished bool
	closed   bool
	// signal is closed and replaced on every synced Append, on Finish and on
	// Close.
	signal chan struct{}
}

// notify wakes the followers. The caller holds st.mu for writing.
func (st *stream) notify() {
	close(st.signal)
	st.signal = make(chan struct{})
}

// NewStore returns a Store over root, creating root when it is missing.
func NewStore(root string) (*Store, error) {
	if err := os.MkdirAll(root, 0o700); err != nil {
		return nil, fmt.Errorf("create %s: %w", root, err)
	}
	info, err := os.Stat(root)
	if err != nil {
		return nil, fmt.Errorf("stat %s: %w", root, err)
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("output: %s is not a directory", root)
	}
	return &Store{
		root: root,
		wrap: func(f *os.File) file { return f },
		live: make(map[string]*stream),
	}, nil
}

// Writer opens the stream of key for appending. It creates the file and its
// directories when missing, cuts off a torn tail and returns ErrWriterBusy
// while another Writer of the key is open.
func (s *Store) Writer(key Key) (*Writer, error) {
	path, err := key.path(s.root)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.live[path]; ok {
		return nil, ErrWriterBusy
	}
	f, err := s.openFile(key, path)
	if err != nil {
		return nil, err
	}
	res, rec, err := recoverFile(f)
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	st := &stream{path: path, entries: res.entries, end: res.end, signal: make(chan struct{})}
	s.live[path] = st
	return &Writer{store: s, st: st, f: s.wrap(f), size: res.validSize, recovery: rec}, nil
}

// openFile creates the directories and the file as needed with modes 0700 and
// 0600 and syncs the parent directory of whatever it created.
func (s *Store) openFile(key Key, path string) (*os.File, error) {
	dirs := []string{filepath.Join(s.root, key.Tenant), filepath.Dir(path)}
	parent := s.root
	for _, dir := range dirs {
		mkErr := os.Mkdir(dir, 0o700)
		switch {
		case mkErr == nil:
			if err := syncDir(parent); err != nil {
				return nil, err
			}
		case !errors.Is(mkErr, os.ErrExist):
			return nil, fmt.Errorf("create %s: %w", dir, mkErr)
		}
		parent = dir
	}
	f, createErr := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600) //nolint:gosec // path comes from a validated Key
	switch {
	case createErr == nil:
		if err := syncDir(parent); err != nil {
			_ = f.Close()
			return nil, err
		}
		return f, nil
	case errors.Is(createErr, os.ErrExist):
		f, err := os.OpenFile(path, os.O_RDWR, 0o600) //nolint:gosec // path comes from a validated Key
		if err != nil {
			return nil, fmt.Errorf("open %s: %w", path, err)
		}
		return f, nil
	default:
		return nil, fmt.Errorf("create %s: %w", path, createErr)
	}
}

func syncDir(dir string) error {
	d, err := os.Open(dir) //nolint:gosec // dir is under the store root
	if err != nil {
		return fmt.Errorf("open %s: %w", dir, err)
	}
	defer func() { _ = d.Close() }()
	if err := d.Sync(); err != nil {
		return fmt.Errorf("sync %s: %w", dir, err)
	}
	return nil
}

func (s *Store) release(st *stream) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.live[st.path] == st {
		delete(s.live, st.path)
	}
}

// view is a consistent picture of a stream: the records saved so far and the
// end they reach. Records are only ever appended, so the slice stays valid
// while the writer goes on.
type view struct {
	path     string
	entries  []entry
	end      int64
	finished bool
	st       *stream
}

// snapshot returns the saved state of the stream of key: the live writer's
// index when there is one, otherwise a read-only scan of the file. A missing
// stream is ErrNotExist.
func (s *Store) snapshot(key Key) (view, error) {
	path, err := key.path(s.root)
	if err != nil {
		return view{}, err
	}
	s.mu.Lock()
	st := s.live[path]
	s.mu.Unlock()
	if st != nil {
		st.mu.RLock()
		defer st.mu.RUnlock()
		return view{path: path, entries: st.entries[:len(st.entries):len(st.entries)], end: st.end, finished: st.finished, st: st}, nil
	}
	res, err := scanPath(path)
	if err != nil {
		return view{}, err
	}
	return view{path: path, entries: res.entries, end: res.end}, nil
}
