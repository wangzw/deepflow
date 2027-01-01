package output

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

var testKey = Key{Tenant: "acme", Command: "cmd-1", Stream: "stdout"}

func newTestStore(t *testing.T) *Store {
	t.Helper()
	s, err := NewStore(filepath.Join(t.TempDir(), "output"))
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func openWriter(t *testing.T, s *Store) *Writer {
	t.Helper()
	w, err := s.Writer(testKey)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Close() })
	return w
}

// faultFile wraps a file, records the operations in ops and fails chosen
// ones: while failWrite is set every write fails, after skipWrites more
// successful writes; when failSync is set one sync fails, after skipSyncs
// more successful syncs; a truncate fails until failTrunc is cleared.
// onSync, when set, runs before every sync.
type faultFile struct {
	file
	ops                            []string
	syncs                          int
	skipWrites, skipSyncs          int
	failWrite, failSync, failTrunc bool
	onSync                         func()
}

func (f *faultFile) WriteAt(p []byte, off int64) (int, error) {
	f.ops = append(f.ops, "write")
	if f.failWrite {
		if f.skipWrites == 0 {
			n, _ := f.file.WriteAt(p[:len(p)/2], off)
			return n, errors.New("injected write failure")
		}
		f.skipWrites--
	}
	return f.file.WriteAt(p, off)
}

func (f *faultFile) Sync() error {
	f.ops = append(f.ops, "sync")
	f.syncs++
	if f.onSync != nil {
		f.onSync()
	}
	if f.failSync {
		if f.skipSyncs == 0 {
			f.failSync = false
			return errors.New("injected sync failure")
		}
		f.skipSyncs--
	}
	return f.file.Sync()
}

func (f *faultFile) Truncate(n int64) error {
	f.ops = append(f.ops, "truncate")
	if f.failTrunc {
		return errors.New("injected truncate failure")
	}
	return f.file.Truncate(n)
}

func instrument(s *Store) **faultFile {
	var ff *faultFile
	s.wrap = func(f *os.File) file {
		ff = &faultFile{file: f}
		return ff
	}
	return &ff
}

func fileSize(t *testing.T, s *Store) int64 {
	t.Helper()
	p, err := testKey.path(s.root)
	if err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(p)
	if err != nil {
		t.Fatal(err)
	}
	return info.Size()
}

func TestAppendSync(t *testing.T) {
	s := newTestStore(t)
	ffp := instrument(s)
	w := openWriter(t, s)
	ff := *ffp
	if err := w.Append(0, []byte("hello")); err != nil {
		t.Fatal(err)
	}
	if err := w.Append(5, []byte(" world")); err != nil {
		t.Fatal(err)
	}
	if ff.syncs != 2 {
		t.Fatalf("syncs = %d, want 2", ff.syncs)
	}
	if w.End() != 11 {
		t.Fatalf("End = %d, want 11", w.End())
	}
	if err := w.Append(20, nil); err != nil || w.End() != 11 {
		t.Fatalf("empty append: err %v, End %d", err, w.End())
	}

	s2, err := NewStore(s.root)
	if err != nil {
		t.Fatal(err)
	}
	w2, err := s2.Writer(testKey)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w2.Close() }()
	if w2.End() != 11 || w2.Recovery().TruncatedBytes != 0 {
		t.Fatalf("reopened End %d, recovery %+v", w2.End(), w2.Recovery())
	}
	if len(w2.st.entries) != 2 {
		t.Fatalf("reopened entries = %d, want 2", len(w2.st.entries))
	}
	p, _ := testKey.path(s.root)
	raw, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	want := append(encodeRecord(0, []byte("hello")), encodeRecord(5, []byte(" world"))...)
	if !bytes.Equal(raw, want) {
		t.Fatal("file bytes differ from the encoded records")
	}
}

func TestAppendFailureRollsBack(t *testing.T) {
	// skip operations of the failing kind succeed first; with n above
	// MaxSegment the Append writes two records and skip 1 fails the second.
	cases := []struct {
		name  string
		write bool
		skip  int
		n     int
	}{
		{"write", true, 0, 4},
		{"sync", false, 0, 4},
		{"second record write", true, 1, MaxSegment + 1},
		{"second record sync", false, 1, MaxSegment + 1},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s := newTestStore(t)
			ffp := instrument(s)
			w := openWriter(t, s)
			ff := *ffp
			if err := w.Append(0, []byte("abc")); err != nil {
				t.Fatal(err)
			}
			good := fileSize(t, s)
			data := bytes.Repeat([]byte{'d'}, c.n)
			if c.write {
				ff.failWrite, ff.skipWrites = true, c.skip
			} else {
				ff.failSync, ff.skipSyncs = true, c.skip
			}
			if err := w.Append(3, data); err == nil || errors.Is(err, ErrWriterBroken) {
				t.Fatalf("err = %v, want plain failure", err)
			}
			if w.End() != 3 || fileSize(t, s) != good {
				t.Fatalf("End %d, size %d, want 3 and %d", w.End(), fileSize(t, s), good)
			}
			ff.failWrite, ff.failSync = false, false
			if err := w.Append(3, data); err != nil {
				t.Fatal(err)
			}
			if want := 3 + int64(c.n); w.End() != want {
				t.Fatalf("End = %d, want %d", w.End(), want)
			}
		})
	}

	t.Run("broken", func(t *testing.T) {
		s := newTestStore(t)
		ffp := instrument(s)
		w := openWriter(t, s)
		ff := *ffp
		ff.failSync, ff.failTrunc = true, true
		if err := w.Append(0, []byte("abc")); !errors.Is(err, ErrWriterBroken) {
			t.Fatalf("err = %v, want ErrWriterBroken", err)
		}
		ff.failTrunc = false
		for range 2 {
			if err := w.Append(0, []byte("abc")); !errors.Is(err, ErrWriterBroken) {
				t.Fatalf("err = %v, want ErrWriterBroken", err)
			}
		}
		if w.End() != 0 {
			t.Fatalf("End = %d, want 0", w.End())
		}
	})
}

func TestWriterExclusive(t *testing.T) {
	s := newTestStore(t)
	w, err := s.Writer(testKey)
	if err != nil {
		t.Fatal(err)
	}
	if _, busyErr := s.Writer(testKey); !errors.Is(busyErr, ErrWriterBusy) {
		t.Fatalf("err = %v, want ErrWriterBusy", busyErr)
	}
	other := testKey
	other.Stream = "stderr"
	w3, err := s.Writer(other)
	if err != nil {
		t.Fatal(err)
	}
	_ = w3.Close()
	for range 2 {
		if closeErr := w.Close(); closeErr != nil {
			t.Fatal(closeErr)
		}
	}
	if appendErr := w.Append(0, []byte("x")); !errors.Is(appendErr, ErrWriterClosed) {
		t.Fatalf("err = %v, want ErrWriterClosed", appendErr)
	}
	w2, err := s.Writer(testKey)
	if err != nil {
		t.Fatal(err)
	}
	_ = w2.Close()
	if _, err := s.Writer(Key{Tenant: "a/b", Command: "c", Stream: "s"}); !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("err = %v, want ErrInvalidKey", err)
	}
}

func TestAppendOutOfOrder(t *testing.T) {
	s := newTestStore(t)
	w := openWriter(t, s)
	if err := w.Append(10, []byte("0123456789")); err != nil {
		t.Fatal(err)
	}
	size := fileSize(t, s)
	for _, off := range []int64{19, 0, -1} {
		if err := w.Append(off, []byte("x")); !errors.Is(err, ErrOutOfOrder) {
			t.Fatalf("offset %d: err = %v, want ErrOutOfOrder", off, err)
		}
	}
	if w.End() != 20 || fileSize(t, s) != size {
		t.Fatalf("End %d, size %d, want 20 and %d", w.End(), fileSize(t, s), size)
	}
	if err := w.Append(30, []byte("gap")); err != nil || w.End() != 33 {
		t.Fatalf("append above end: err %v, End %d", err, w.End())
	}
}

func TestAppendSplitsLargeData(t *testing.T) {
	s := newTestStore(t)
	ffp := instrument(s)
	w := openWriter(t, s)
	data := bytes.Repeat([]byte{7}, 2*MaxSegment+5)
	if err := w.Append(100, data); err != nil {
		t.Fatal(err)
	}
	// Each record is synced before the next is written, so a power loss
	// can tear only the last record written.
	if ops, want := (*ffp).ops, []string{"write", "sync", "write", "sync", "write", "sync"}; !slices.Equal(ops, want) {
		t.Fatalf("operations = %v, want %v", ops, want)
	}
	if w.End() != 100+int64(len(data)) {
		t.Fatalf("End = %d", w.End())
	}
	want := []entry{
		{offset: 100, length: MaxSegment, pos: 0},
		{offset: 100 + MaxSegment, length: MaxSegment, pos: headerSize + MaxSegment},
		{offset: 100 + 2*MaxSegment, length: 5, pos: 2 * (headerSize + MaxSegment)},
	}
	if len(w.st.entries) != 3 {
		t.Fatalf("entries = %v", w.st.entries)
	}
	for i, e := range want {
		if w.st.entries[i] != e {
			t.Fatalf("entry %d = %+v, want %+v", i, w.st.entries[i], e)
		}
	}
	if got := fileSize(t, s); got != 3*headerSize+int64(len(data)) {
		t.Fatalf("file size = %d", got)
	}
}

func TestCreatedModes(t *testing.T) {
	s := newTestStore(t)
	w := openWriter(t, s)
	p, _ := testKey.path(s.root)
	for path, want := range map[string]os.FileMode{
		s.root:                        0o700,
		filepath.Join(s.root, "acme"): 0o700,
		filepath.Dir(p):               0o700,
		p:                             0o600,
	} {
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		if info.Mode().Perm() != want {
			t.Errorf("%s mode = %o, want %o", path, info.Mode().Perm(), want)
		}
	}
	_ = w
}

// TestStoreStaysInsideRoot links the tenant directory to a directory outside
// the root: the Store must neither create nor read a stream through the link.
func TestStoreStaysInsideRoot(t *testing.T) {
	s := newTestStore(t)
	outside := t.TempDir()
	if err := os.Symlink(outside, filepath.Join(s.root, testKey.Tenant)); err != nil {
		t.Fatal(err)
	}
	if w, err := s.Writer(testKey); err == nil {
		_ = w.Close()
		t.Error("Writer opened a stream outside the root")
	}
	if entries, _ := os.ReadDir(outside); len(entries) != 0 {
		t.Fatalf("Writer created %v outside the root", entries)
	}

	dir := filepath.Join(outside, testKey.Command)
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, testKey.Stream), encodeRecord(0, []byte("abc")), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Info(testKey); err == nil {
		t.Error("Info read a stream outside the root")
	}
	if r, err := s.Reader(testKey, 0, false); err == nil {
		_ = r.Close()
		t.Error("Reader opened a stream outside the root")
	}
}

func TestWriterRecoversTornTail(t *testing.T) {
	s := newTestStore(t)
	w, err := s.Writer(testKey)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range threeRecords[:2] {
		if err = w.Append(r.offset, r.data); err != nil {
			t.Fatal(err)
		}
	}
	if err = w.Close(); err != nil {
		t.Fatal(err)
	}
	p, _ := testKey.path(s.root)
	saved := readAll(t, p)
	// The last record reached the disk without its header page.
	torn := encodeRecord(threeRecords[2].offset, threeRecords[2].data)
	clear(torn[:headerSize])
	if err = os.WriteFile(p, append(bytes.Clone(saved), torn...), 0o600); err != nil {
		t.Fatal(err)
	}

	w, err = s.Writer(testKey)
	if err != nil {
		t.Fatalf("reopen with a torn tail: %v", err)
	}
	if got := w.Recovery().TruncatedBytes; got != int64(len(torn)) {
		t.Fatalf("TruncatedBytes = %d, want %d", got, len(torn))
	}
	if w.End() != 20 {
		t.Fatalf("End = %d, want 20", w.End())
	}
	if err = w.Append(threeRecords[2].offset, threeRecords[2].data); err != nil {
		t.Fatal(err)
	}
	if err = w.Close(); err != nil {
		t.Fatal(err)
	}

	s2, err := NewStore(s.root)
	if err != nil {
		t.Fatal(err)
	}
	w2, err := s2.Writer(testKey)
	if err != nil {
		t.Fatalf("second reopen: %v", err)
	}
	defer func() { _ = w2.Close() }()
	if w2.End() != 30 || w2.Recovery().TruncatedBytes != 0 {
		t.Fatalf("second reopen: End %d, recovery %+v", w2.End(), w2.Recovery())
	}
	if got := readAll(t, p); !bytes.Equal(got, buildFile(threeRecords)) {
		t.Fatal("file bytes differ from the three records")
	}
}

func TestWriterCorruptKeepsKeyFree(t *testing.T) {
	s := newTestStore(t)
	w, err := s.Writer(testKey)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range threeRecords {
		if err = w.Append(r.offset, r.data); err != nil {
			t.Fatal(err)
		}
	}
	if err = w.Close(); err != nil {
		t.Fatal(err)
	}
	p, _ := testKey.path(s.root)
	good := readAll(t, p)
	bad := bytes.Clone(good)
	bad[len(buildFile(threeRecords[:1]))+headerSize] ^= 0x01
	if err = os.WriteFile(p, bad, 0o600); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if _, err = s.Writer(testKey); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("err = %v, want ErrCorrupt", err)
		}
	}
	if got := readAll(t, p); !bytes.Equal(got, bad) {
		t.Fatal("file changed")
	}
	if err = os.WriteFile(p, good, 0o600); err != nil {
		t.Fatal(err)
	}
	w, err = s.Writer(testKey)
	if err != nil {
		t.Fatalf("after repair: %v", err)
	}
	_ = w.Close()
}
