package agenttest

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"path"
	"slices"
	"strings"
	"sync"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/port"
)

var _ port.SessionRecords = (*SessionRecords)(nil)

// RecordCall is one call made to SessionRecords. Method is
// "ReadSessionRecord" or "ListSessionRecords".
type RecordCall struct {
	Method string
	Rel    string
}

// SessionRecords implements port.SessionRecords over an fs.FS, for example
// os.DirFS of a sample directory or an fstest.MapFS. It rejects an invalid
// rel (absolute, unclean, containing "..", a NUL byte, or empty for a read)
// with an error wrapping agent.ErrInvalidRequest, and maps a missing path to
// an error wrapping port.ErrFileNotFound. It is safe for concurrent use.
//
// FailRead, FailList and FailReadAfter make a path fail on demand. Calls
// returns the calls in order.
type SessionRecords struct {
	fsys fs.FS

	mu         sync.Mutex
	calls      []RecordCall
	readErrs   map[string]error
	listErrs   map[string]error
	cutOffAt   map[string]int
	cutOffErrs map[string]error
}

// NewSessionRecords returns a double reading from fsys.
func NewSessionRecords(fsys fs.FS) *SessionRecords {
	return &SessionRecords{
		fsys:       fsys,
		readErrs:   map[string]error{},
		listErrs:   map[string]error{},
		cutOffAt:   map[string]int{},
		cutOffErrs: map[string]error{},
	}
}

// FailRead makes ReadSessionRecord of rel return err.
func (s *SessionRecords) FailRead(rel string, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.readErrs[rel] = err
}

// FailList makes ListSessionRecords of rel return err.
func (s *SessionRecords) FailList(rel string, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.listErrs[rel] = err
}

// FailReadAfter makes the reader of rel return err after n bytes.
func (s *SessionRecords) FailReadAfter(rel string, n int, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cutOffAt[rel] = n
	s.cutOffErrs[rel] = err
}

// Calls returns the calls made so far, in order.
func (s *SessionRecords) Calls() []RecordCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.calls)
}

// ReadSessionRecord implements port.SessionRecords.
func (s *SessionRecords) ReadSessionRecord(ctx context.Context, rel string) (io.ReadCloser, error) {
	s.mu.Lock()
	s.calls = append(s.calls, RecordCall{Method: "ReadSessionRecord", Rel: rel})
	failure := s.readErrs[rel]
	cutAt, cut := s.cutOffAt[rel]
	cutErr := s.cutOffErrs[rel]
	s.mu.Unlock()

	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if rel == "" {
		return nil, invalidRel(rel)
	}
	if err := checkRel(rel); err != nil {
		return nil, err
	}
	if failure != nil {
		return nil, failure
	}
	f, err := s.fsys.Open(rel)
	if err != nil {
		return nil, mapFSError(rel, err)
	}
	if st, err := f.Stat(); err != nil || st.IsDir() {
		_ = f.Close()
		return nil, fmt.Errorf("%w: %q is a directory", agent.ErrInvalidRequest, rel)
	}
	if cut {
		return &cutOffReader{ReadCloser: f, left: cutAt, err: cutErr}, nil
	}
	return f, nil
}

// ListSessionRecords implements port.SessionRecords.
func (s *SessionRecords) ListSessionRecords(ctx context.Context, rel string) ([]port.DirEntry, error) {
	s.mu.Lock()
	s.calls = append(s.calls, RecordCall{Method: "ListSessionRecords", Rel: rel})
	failure := s.listErrs[rel]
	s.mu.Unlock()

	if err := ctx.Err(); err != nil {
		return nil, err
	}
	dir := "."
	if rel != "" {
		if err := checkRel(rel); err != nil {
			return nil, err
		}
		dir = rel
	}
	if failure != nil {
		return nil, failure
	}
	entries, err := fs.ReadDir(s.fsys, dir)
	if err != nil {
		return nil, mapFSError(rel, err)
	}
	out := make([]port.DirEntry, 0, len(entries))
	for _, e := range entries {
		de := port.DirEntry{Name: e.Name(), Dir: e.IsDir()}
		if info, err := e.Info(); err == nil {
			de.Size = info.Size()
			de.ModTime = info.ModTime()
		}
		out = append(out, de)
	}
	slices.SortFunc(out, func(a, b port.DirEntry) int { return strings.Compare(a.Name, b.Name) })
	return out, nil
}

func invalidRel(rel string) error {
	return fmt.Errorf("%w: session record path %q", agent.ErrInvalidRequest, rel)
}

func checkRel(rel string) error {
	if strings.ContainsRune(rel, 0) || strings.HasPrefix(rel, "/") || path.Clean(rel) != rel ||
		rel == "." || rel == ".." || strings.HasPrefix(rel, "../") {
		return invalidRel(rel)
	}
	return nil
}

func mapFSError(rel string, err error) error {
	if errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("%w: %q", port.ErrFileNotFound, rel)
	}
	return err
}

type cutOffReader struct {
	io.ReadCloser
	left int
	err  error
}

func (r *cutOffReader) Read(p []byte) (int, error) {
	if r.left <= 0 {
		return 0, r.err
	}
	if len(p) > r.left {
		p = p[:r.left]
	}
	n, err := r.ReadCloser.Read(p)
	r.left -= n
	if err == io.EOF && r.left > 0 {
		return n, err
	}
	if r.left <= 0 && err == io.EOF {
		err = nil
	}
	return n, err
}
