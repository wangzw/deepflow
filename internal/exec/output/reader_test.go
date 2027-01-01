package output

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"reflect"
	"testing"
)

// gappedStream saves records at [0,10), [10,20), [30,35) and [50,60) and
// closes the writer, so readers scan the file.
func gappedStream(t *testing.T, s *Store, key Key) {
	t.Helper()
	w, err := s.Writer(key)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range [][2]int64{{0, 10}, {10, 20}, {30, 35}, {50, 60}} {
		at := r[0]
		if err := w.Append(at, patterned(at, int(r[1]-r[0]))); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
}

// patterned returns n bytes whose value at stream offset o is byte(o).
func patterned(offset int64, n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(offset + int64(i))
	}
	return b
}

func readItems(t *testing.T, s *Store, key Key, offset int64) []Item {
	t.Helper()
	r, err := s.Reader(key, offset, false)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = r.Close() }()
	var items []Item
	for {
		it, err := r.Next(context.Background())
		if errors.Is(err, io.EOF) {
			return items
		}
		if err != nil {
			t.Fatal(err)
		}
		items = append(items, it)
	}
}

func chunk(o, n int64) Item { return Item{Chunk: Chunk{Offset: o, Data: patterned(o, int(n))}} }
func gap(from, to int64) Item {
	return Item{Gap: &Gap{From: from, To: to}}
}

func TestReadFromOffsetWithGaps(t *testing.T) {
	s := newTestStore(t)
	gappedStream(t, s, testKey)
	cases := []struct {
		from int64
		want []Item
	}{
		{0, []Item{chunk(0, 10), chunk(10, 10), gap(20, 30), chunk(30, 5), gap(35, 50), chunk(50, 10)}},
		{5, []Item{chunk(5, 5), chunk(10, 10), gap(20, 30), chunk(30, 5), gap(35, 50), chunk(50, 10)}},
		{25, []Item{gap(25, 30), chunk(30, 5), gap(35, 50), chunk(50, 10)}},
		{20, []Item{gap(20, 30), chunk(30, 5), gap(35, 50), chunk(50, 10)}},
		{35, []Item{gap(35, 50), chunk(50, 10)}},
		{60, nil},
	}
	for _, c := range cases {
		if got := readItems(t, s, testKey, c.from); !reflect.DeepEqual(got, c.want) {
			t.Errorf("from %d: got %+v, want %+v", c.from, got, c.want)
		}
	}
	if a, b := readItems(t, s, testKey, 5), readItems(t, s, testKey, 5); !reflect.DeepEqual(a, b) {
		t.Errorf("two readers differ: %+v vs %+v", a, b)
	}

	lead := Key{Tenant: "acme", Command: "cmd-2", Stream: "stdout"}
	w, err := s.Writer(lead)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Append(1000, []byte("x")); err != nil {
		t.Fatal(err)
	}
	got := readItems(t, s, lead, 0)
	want := []Item{gap(0, 1000), {Chunk: Chunk{Offset: 1000, Data: []byte("x")}}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("live leading gap: got %+v, want %+v", got, want)
	}
	_ = w.Close()
	if got := readItems(t, s, lead, 0); !reflect.DeepEqual(got, want) {
		t.Errorf("scanned leading gap: got %+v, want %+v", got, want)
	}
}

func TestReadLiveWriterSeesOnlySyncedData(t *testing.T) {
	s := newTestStore(t)
	w := openWriter(t, s)
	if err := w.Append(0, []byte("abc")); err != nil {
		t.Fatal(err)
	}
	r, err := s.Reader(testKey, 0, false)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = r.Close() }()
	if err = w.Append(3, []byte("def")); err != nil {
		t.Fatal(err)
	}
	it, err := r.Next(context.Background())
	if err != nil || !bytes.Equal(it.Chunk.Data, []byte("abc")) {
		t.Fatalf("got %+v, %v", it, err)
	}
	if _, err := r.Next(context.Background()); !errors.Is(err, io.EOF) {
		t.Fatalf("got %v, want EOF at the end seen when opened", err)
	}
}

func TestReadInvalidOffsets(t *testing.T) {
	s := newTestStore(t)
	gappedStream(t, s, testKey)
	if _, err := s.Reader(testKey, -1, false); !errors.Is(err, ErrInvalidOffset) {
		t.Errorf("-1: got %v", err)
	}
	if _, err := s.Reader(testKey, 61, false); !errors.Is(err, ErrOffsetBeyondEnd) {
		t.Errorf("61: got %v", err)
	}
	r, err := s.Reader(testKey, 60, false)
	if err != nil {
		t.Fatal(err)
	}
	_ = r.Close()
}

func TestReadMissingStream(t *testing.T) {
	s := newTestStore(t)
	if _, err := s.Reader(testKey, 0, false); !errors.Is(err, ErrNotExist) {
		t.Errorf("Reader: got %v", err)
	}
	if _, err := s.Info(testKey); !errors.Is(err, ErrNotExist) {
		t.Errorf("Info: got %v", err)
	}
}

func TestReadIgnoresTornTail(t *testing.T) {
	s := newTestStore(t)
	gappedStream(t, s, testKey)
	path, err := testKey.path(s.root)
	if err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(path) //nolint:gosec // test path
	if err != nil {
		t.Fatal(err)
	}
	torn := append(encodeRecord(60, []byte("lost")), 0)[:headerSize+2]
	if err = os.WriteFile(path, append(bytes.Clone(before), torn...), 0o600); err != nil {
		t.Fatal(err)
	}
	got := readItems(t, s, testKey, 50)
	if want := []Item{chunk(50, 10)}; !reflect.DeepEqual(got, want) {
		t.Errorf("got %+v, want %+v", got, want)
	}
	info, err := s.Info(testKey)
	if err != nil || info.End != 60 {
		t.Errorf("Info: %+v, %v", info, err)
	}
	if _, err := s.Reader(testKey, 61, false); !errors.Is(err, ErrOffsetBeyondEnd) {
		t.Errorf("got %v", err)
	}
	after, _ := os.ReadFile(path) //nolint:gosec // test path
	if len(after) != len(before)+len(torn) {
		t.Errorf("reader changed the file: %d bytes, want %d", len(after), len(before)+len(torn))
	}
}
