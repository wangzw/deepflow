package output

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math"
)

// MaxSegment is the most data one record carries.
const MaxSegment = 1 << 20

// ErrCorrupt reports a complete record that is invalid.
var ErrCorrupt = errors.New("output: corrupt record")

// Chunk is the bytes of a stream starting at Offset.
type Chunk struct {
	Offset int64
	Data   []byte
}

// Gap is a range [From, To) of a stream with no saved bytes.
type Gap struct {
	From, To int64
}

const (
	headerSize = 8 + 4 + 4
	lengthAt   = 8
	crcAt      = 12
)

// errIncomplete reports that the input ends inside a record.
var errIncomplete = errors.New("output: incomplete record")

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// encodeRecord returns the record for data at offset as one contiguous buffer.
// The caller keeps 0 <= offset and 1 <= len(data) <= MaxSegment.
func encodeRecord(offset int64, data []byte) []byte {
	if offset < 0 || len(data) < 1 || len(data) > MaxSegment {
		panic("output: record out of range")
	}
	length := uint32(min(len(data), MaxSegment))
	buf := make([]byte, headerSize+len(data))
	binary.BigEndian.PutUint64(buf, uint64(offset))
	binary.BigEndian.PutUint32(buf[lengthAt:], length)
	copy(buf[headerSize:], data)
	binary.BigEndian.PutUint32(buf[crcAt:], recordChecksum(buf))
	return buf
}

// recordChecksum covers the offset, the length and the data of the record in buf.
func recordChecksum(buf []byte) uint32 {
	sum := crc32.Update(0, castagnoli, buf[:crcAt])
	return crc32.Update(sum, castagnoli, buf[headerSize:])
}

// decodeHeader parses a complete header. It returns ErrCorrupt when the
// offset is negative or the length is outside 1 to MaxSegment.
func decodeHeader(header []byte) (offset int64, length int, crc uint32, err error) {
	raw := binary.BigEndian.Uint64(header)
	n := binary.BigEndian.Uint32(header[lengthAt:])
	if raw > math.MaxInt64 || n < 1 || n > MaxSegment {
		return 0, 0, 0, ErrCorrupt
	}
	offset = int64(raw)
	return offset, int(n), binary.BigEndian.Uint32(header[crcAt:]), nil
}

// decodeRecord decodes the record at the start of buf and returns its offset,
// its data (aliasing buf) and the number of bytes it occupies. It returns an
// error that is errIncomplete when buf ends inside the record and ErrCorrupt
// when the record is complete but invalid.
func decodeRecord(buf []byte) (offset int64, data []byte, size int, err error) {
	if len(buf) < headerSize {
		return 0, nil, 0, errIncomplete
	}
	offset, length, crc, err := decodeHeader(buf)
	if err != nil {
		return 0, nil, 0, err
	}
	size = headerSize + length
	if len(buf) < size {
		return 0, nil, 0, errIncomplete
	}
	rec := buf[:size]
	if recordChecksum(rec) != crc {
		return 0, nil, 0, ErrCorrupt
	}
	return offset, rec[headerSize:], size, nil
}
