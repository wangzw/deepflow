package output

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

type testRecord struct {
	offset int64
	data   []byte
}

func buildFile(recs []testRecord) []byte {
	var out []byte
	for _, r := range recs {
		out = append(out, encodeRecord(r.offset, r.data)...)
	}
	return out
}

func writeTemp(t *testing.T, content []byte) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "stream")
	if err := os.WriteFile(path, content, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func recoverPath(t *testing.T, path string) (scanResult, Recovery, error) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	return recoverFile(f)
}

func readAll(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

var threeRecords = []testRecord{
	{0, []byte("0123456789")},
	{10, []byte("abcdefghij")},
	{20, []byte("klmnopqrst")},
}

func TestTruncateTornTail(t *testing.T) {
	whole := buildFile(threeRecords)
	prefix := len(buildFile(threeRecords[:2]))

	t.Run("whole records", func(t *testing.T) {
		path := writeTemp(t, whole)
		res, rec, err := recoverPath(t, path)
		if err != nil {
			t.Fatal(err)
		}
		if len(res.entries) != 3 || res.end != 30 || rec.TruncatedBytes != 0 {
			t.Fatalf("entries=%d end=%d truncated=%d", len(res.entries), res.end, rec.TruncatedBytes)
		}
		if res.entries[1].pos != int64(len(buildFile(threeRecords[:1]))) {
			t.Fatalf("entry position %d", res.entries[1].pos)
		}
	})

	for cut := 0; cut < len(whole)-prefix; cut++ {
		content := whole[:prefix+cut]
		path := writeTemp(t, content)
		res, rec, err := recoverPath(t, path)
		if err != nil {
			t.Fatalf("cut %d: %v", cut, err)
		}
		if len(res.entries) != 2 || res.end != 20 {
			t.Fatalf("cut %d: entries=%d end=%d", cut, len(res.entries), res.end)
		}
		if rec.TruncatedBytes != int64(cut) {
			t.Fatalf("cut %d: truncated %d", cut, rec.TruncatedBytes)
		}
		if got := readAll(t, path); !bytes.Equal(got, whole[:prefix]) {
			t.Fatalf("cut %d: file has %d bytes, want %d", cut, len(got), prefix)
		}
		_, rec, err = recoverPath(t, path)
		if err != nil || rec.TruncatedBytes != 0 {
			t.Fatalf("cut %d: second recovery truncated %d, err %v", cut, rec.TruncatedBytes, err)
		}
	}

	t.Run("flipped last record", func(t *testing.T) {
		content := bytes.Clone(whole)
		content[len(content)-1] ^= 0x01
		path := writeTemp(t, content)
		res, rec, err := recoverPath(t, path)
		if err != nil {
			t.Fatal(err)
		}
		if res.end != 20 || rec.TruncatedBytes != int64(len(whole)-prefix) {
			t.Fatalf("end=%d truncated=%d", res.end, rec.TruncatedBytes)
		}
		if got := readAll(t, path); len(got) != prefix {
			t.Fatalf("file has %d bytes, want %d", len(got), prefix)
		}
	})

	t.Run("empty file", func(t *testing.T) {
		res, rec, err := recoverPath(t, writeTemp(t, nil))
		if err != nil || res.end != 0 || len(res.entries) != 0 || rec.TruncatedBytes != 0 {
			t.Fatalf("res=%+v rec=%+v err=%v", res, rec, err)
		}
	})

	t.Run("leading gap", func(t *testing.T) {
		path := writeTemp(t, buildFile([]testRecord{{1000, []byte("x")}}))
		res, _, err := recoverPath(t, path)
		if err != nil || res.end != 1001 || len(res.entries) != 1 {
			t.Fatalf("res=%+v err=%v", res, err)
		}
	})
}

func TestMidFileCorruption(t *testing.T) {
	whole := buildFile(threeRecords)
	firstSize := len(buildFile(threeRecords[:1]))

	t.Run("flipped data", func(t *testing.T) {
		content := bytes.Clone(whole)
		content[firstSize+headerSize] ^= 0x01
		path := writeTemp(t, content)
		if _, _, err := recoverPath(t, path); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("err = %v, want ErrCorrupt", err)
		}
		if got := readAll(t, path); !bytes.Equal(got, content) {
			t.Fatal("file changed")
		}
	})

	t.Run("invalid header", func(t *testing.T) {
		content := bytes.Clone(whole)
		for i := lengthAt; i < lengthAt+4; i++ {
			content[firstSize+i] = 0
		}
		path := writeTemp(t, content)
		if _, _, err := recoverPath(t, path); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("err = %v, want ErrCorrupt", err)
		}
		if got := readAll(t, path); !bytes.Equal(got, content) {
			t.Fatal("file changed")
		}
	})

	t.Run("offset below previous end", func(t *testing.T) {
		content := buildFile([]testRecord{{0, []byte("0123456789")}, {5, []byte("abc")}})
		path := writeTemp(t, content)
		_, _, err := recoverPath(t, path)
		if !errors.Is(err, ErrCorrupt) {
			t.Fatalf("err = %v, want ErrCorrupt", err)
		}
		if got := readAll(t, path); !bytes.Equal(got, content) {
			t.Fatal("file changed")
		}
	})
}

func TestScanReadOnlyDoesNotTruncate(t *testing.T) {
	whole := buildFile(threeRecords)
	prefix := len(buildFile(threeRecords[:2]))
	content := whole[:len(whole)-3]
	path := writeTemp(t, content)

	res, err := scanPath(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.entries) != 2 || res.end != 20 || res.validSize != int64(prefix) {
		t.Fatalf("res = %+v", res)
	}
	if got := readAll(t, path); !bytes.Equal(got, content) {
		t.Fatal("read-only scan changed the file")
	}

	flipped := bytes.Clone(whole)
	flipped[len(flipped)-1] ^= 0x01
	res, err = scanPath(writeTemp(t, flipped))
	if err != nil || res.end != 20 {
		t.Fatalf("res=%+v err=%v", res, err)
	}

	if _, err := scanPath(filepath.Join(t.TempDir(), "missing")); !errors.Is(err, ErrNotExist) {
		t.Fatalf("err = %v, want ErrNotExist", err)
	}
}
