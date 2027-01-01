package output

import (
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
)

// ErrNotExist reports that a stream has no file.
var ErrNotExist = errors.New("output: stream does not exist")

// Recovery reports what opening a stream for writing did to its file.
type Recovery struct {
	// TruncatedBytes is the length of the torn tail that was cut off.
	TruncatedBytes int64
}

// entry locates one record: the stream offset of its data, the data length
// and the file position of the record start.
type entry struct {
	offset int64
	length int
	pos    int64
}

func (e entry) end() int64 { return e.offset + int64(e.length) }

// scanResult is the index of the valid records of a file.
type scanResult struct {
	entries []entry
	// end is the stream offset after the last valid record, 0 when there is none.
	end int64
	// validSize is the file size up to the end of the last valid record.
	validSize int64
}

// Reasons a record is invalid.
const (
	flawIncomplete = "incomplete record"
	flawHeader     = "invalid header"
	flawChecksum   = "checksum mismatch"
)

// tailStart returns the first file position at which a record of a file of
// the given size can start and still be its torn tail: a record occupies at
// most headerSize+MaxSegment bytes.
func tailStart(size int64) int64 { return max(0, size-(headerSize+MaxSegment)) }

// scan reads the records of a file of the given size from the start.
//
// The writer syncs each record before it writes the next, so a power loss
// leaves at most one torn record, the last in the file, and any part of it
// may be missing or zero. The first invalid record (incomplete, with an
// invalid header, or failing its checksum) is therefore a torn tail when it
// starts at or after tailStart and no complete valid record starts after it:
// the result stops before it and validSize is below size. Any other invalid
// record, and a valid record starting below the previous end, is ErrCorrupt
// naming the file position.
//
// Scanning reads headers and seeks over data. It verifies the checksum of
// every record starting at or after tailStart; verifyAll also verifies every
// earlier record, which reads the whole file once. Without verifyAll the scan
// serves readers, which verify each record they read: a record that fails
// its checksum and is not the torn tail stays in the result for the read
// that reaches it to report, and a file that now ends before size, because
// a Writer cut its torn tail off after size was read, ends there.
func scan(r io.ReaderAt, name string, size int64, verifyAll bool) (scanResult, error) {
	var res scanResult
	corrupt := func(pos int64, what string) error {
		return fmt.Errorf("%w: %s at position %d of %s", ErrCorrupt, what, pos, name)
	}
	tail := tailStart(size)
	header := make([]byte, headerSize)
	var prevEnd, pos int64
	for pos < size {
		e, flaw, err := readRecord(r, header, pos, size, verifyAll || pos >= tail)
		if err == nil && flaw != "" && pos >= tail {
			var torn bool
			if torn, err = nothingValidAfter(r, pos, size); err == nil && torn {
				break
			}
		}
		if err != nil {
			if !verifyAll && errors.Is(err, io.EOF) {
				break
			}
			return scanResult{}, fmt.Errorf("read %s: %w", name, err)
		}
		if flaw != "" && (verifyAll || flaw != flawChecksum) {
			return scanResult{}, corrupt(pos, flaw)
		}
		if e.offset < prevEnd || e.offset > math.MaxInt64-int64(e.length) {
			return scanResult{}, corrupt(pos, "offset out of order")
		}
		res.entries = append(res.entries, e)
		prevEnd = e.end()
		pos += headerSize + int64(e.length)
	}
	res.end = prevEnd
	res.validSize = pos
	return res, nil
}

// readRecord reads the record at file position pos of a file of the given
// size and returns its entry and, when it is invalid, the reason. It verifies
// the checksum only when verify is set.
func readRecord(r io.ReaderAt, header []byte, pos, size int64, verify bool) (entry, string, error) {
	if size-pos < headerSize {
		return entry{}, flawIncomplete, nil
	}
	if _, err := r.ReadAt(header, pos); err != nil {
		return entry{}, "", err
	}
	offset, length, _, err := decodeHeader(header)
	if err != nil {
		return entry{}, flawHeader, nil
	}
	e := entry{offset: offset, length: length, pos: pos}
	if pos+headerSize+int64(length) > size {
		return e, flawIncomplete, nil
	}
	if verify {
		rec := make([]byte, headerSize+length)
		if _, err := r.ReadAt(rec, pos); err != nil {
			return entry{}, "", err
		}
		if _, _, _, err := decodeRecord(rec); err != nil {
			return e, flawChecksum, nil
		}
	}
	return e, "", nil
}

// nothingValidAfter reports whether no complete valid record starts after
// file position p of a file of the given size. The caller keeps p at or
// after tailStart(size), so it reads at most headerSize+MaxSegment bytes.
func nothingValidAfter(r io.ReaderAt, p, size int64) (bool, error) {
	if size-p <= headerSize {
		return true, nil
	}
	buf := make([]byte, size-p-1)
	if _, err := r.ReadAt(buf, p+1); err != nil {
		return false, err
	}
	for q := range len(buf) - headerSize + 1 {
		if _, _, _, err := decodeRecord(buf[q:]); err == nil {
			return false, nil
		}
	}
	return true, nil
}

// recoverFile scans an open stream file for the writer side: it verifies
// every record, cuts off a torn tail, syncs the file and returns the index.
// Any other invalid record leaves the file unchanged and gives ErrCorrupt.
func recoverFile(f *os.File) (scanResult, Recovery, error) {
	info, err := f.Stat()
	if err != nil {
		return scanResult{}, Recovery{}, fmt.Errorf("stat %s: %w", f.Name(), err)
	}
	res, err := scan(f, f.Name(), info.Size(), true)
	if err != nil {
		return scanResult{}, Recovery{}, err
	}
	var rec Recovery
	if res.validSize < info.Size() {
		if err := f.Truncate(res.validSize); err != nil {
			return scanResult{}, Recovery{}, fmt.Errorf("truncate %s: %w", f.Name(), err)
		}
		if err := f.Sync(); err != nil {
			return scanResult{}, Recovery{}, fmt.Errorf("sync %s: %w", f.Name(), err)
		}
		rec.TruncatedBytes = info.Size() - res.validSize
	}
	return res, rec, nil
}

// scanPath scans the file name, relative to root, for a reader. It never
// writes: a torn tail is left out of the result. A missing file is
// ErrNotExist.
func scanPath(root *os.Root, name string) (scanResult, error) {
	path := filepath.Join(root.Name(), name)
	f, err := root.Open(name)
	if errors.Is(err, os.ErrNotExist) {
		return scanResult{}, ErrNotExist
	}
	if err != nil {
		return scanResult{}, fmt.Errorf("open %s: %w", path, err)
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil {
		return scanResult{}, fmt.Errorf("stat %s: %w", path, err)
	}
	return scan(f, path, info.Size(), false)
}
