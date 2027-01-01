package output

import (
	"errors"
	"fmt"
	"io"
	"math"
	"os"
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

// scan reads the records of a file of the given size from the start.
//
// A file ending inside a record, or whose last record (the one ending exactly
// at the end of the file) fails its checksum, has a torn tail: the result
// stops before it and validSize is below size. Anything else invalid, such as
// a bad header or a record starting below the previous end, is ErrCorrupt
// naming the file position.
//
// Scanning reads headers and seeks over data. The checksum is verified for
// the last record; verifyAll also verifies every earlier record, which reads
// the whole file once.
func scan(r io.ReaderAt, name string, size int64, verifyAll bool) (scanResult, error) {
	var res scanResult
	corrupt := func(pos int64, what string) error {
		return fmt.Errorf("%w: %s at position %d of %s", ErrCorrupt, what, pos, name)
	}
	header := make([]byte, headerSize)
	var prevEnd, pos int64
	for pos < size {
		if size-pos < headerSize {
			break
		}
		if _, err := r.ReadAt(header, pos); err != nil {
			return scanResult{}, fmt.Errorf("read %s: %w", name, err)
		}
		offset, length, crc, err := decodeHeader(header)
		if err != nil {
			return scanResult{}, corrupt(pos, "invalid header")
		}
		recEnd := pos + headerSize + int64(length)
		if recEnd > size {
			break
		}
		if offset < prevEnd || offset > math.MaxInt64-int64(length) {
			return scanResult{}, corrupt(pos, "offset out of order")
		}
		last := recEnd == size
		if last || verifyAll {
			rec := make([]byte, recEnd-pos)
			if _, err := r.ReadAt(rec, pos); err != nil {
				return scanResult{}, fmt.Errorf("read %s: %w", name, err)
			}
			if recordChecksum(rec) != crc {
				if last {
					break
				}
				return scanResult{}, corrupt(pos, "checksum mismatch")
			}
		}
		e := entry{offset: offset, length: length, pos: pos}
		res.entries = append(res.entries, e)
		prevEnd = e.end()
		pos = recEnd
	}
	res.end = prevEnd
	res.validSize = pos
	return res, nil
}

// recoverFile scans an open stream file for the writer side: it verifies
// every record, cuts off a torn tail, syncs the file and returns the index.
// A file with mid-file corruption is left unchanged and gives ErrCorrupt.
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

// scanPath scans the file at path for a reader. It never writes: a torn
// tail is ignored. A missing file is ErrNotExist.
func scanPath(path string) (scanResult, error) {
	f, err := os.Open(path) //nolint:gosec // path comes from a validated Key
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
