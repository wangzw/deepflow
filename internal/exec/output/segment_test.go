package output

import (
	"bytes"
	"errors"
	"testing"
)

func TestSegmentRoundTrip(t *testing.T) {
	for _, length := range []int{1, 2, MaxSegment} {
		for _, offset := range []int64{0, 1, 1 << 40} {
			data := bytes.Repeat([]byte{0xA5}, length)
			data[0], data[length-1] = 1, 2
			rec := encodeRecord(offset, data)
			if len(rec) != headerSize+length {
				t.Fatalf("length %d: record is %d bytes", length, len(rec))
			}
			gotOff, gotData, size, err := decodeRecord(rec)
			if err != nil || gotOff != offset || !bytes.Equal(gotData, data) || size != len(rec) {
				t.Fatalf("length %d offset %d: got %d, %d bytes, size %d, %v", length, offset, gotOff, len(gotData), size, err)
			}
		}
	}

	t.Run("trailing bytes are left alone", func(t *testing.T) {
		rec := encodeRecord(7, []byte("abc"))
		_, _, size, err := decodeRecord(append(rec, 9, 9, 9))
		if err != nil || size != len(rec) {
			t.Fatalf("size %d, err %v", size, err)
		}
	})

	t.Run("bit flip is corrupt", func(t *testing.T) {
		rec := encodeRecord(5, []byte("hello world"))
		// Padding keeps a flip that grows the length from reading as a cut record.
		padded := make([]byte, len(rec)+MaxSegment)
		for i := range rec {
			for bit := range 8 {
				copy(padded, rec)
				padded[i] ^= 1 << bit
				if _, _, _, err := decodeRecord(padded); !errors.Is(err, ErrCorrupt) {
					t.Fatalf("flip byte %d bit %d: err %v", i, bit, err)
				}
			}
		}
	})

	t.Run("cut inside a record is incomplete", func(t *testing.T) {
		rec := encodeRecord(5, []byte("hello world"))
		for n := range len(rec) {
			_, _, _, err := decodeRecord(rec[:n])
			if !errors.Is(err, errIncomplete) || errors.Is(err, ErrCorrupt) {
				t.Fatalf("cut at %d: err %v", n, err)
			}
		}
	})

	t.Run("length out of range is corrupt", func(t *testing.T) {
		for _, length := range []uint32{0, MaxSegment + 1, 1<<32 - 1} {
			rec := encodeRecord(0, []byte("x"))
			rec[lengthAt], rec[lengthAt+1], rec[lengthAt+2], rec[lengthAt+3] = byte(length>>24), byte(length>>16), byte(length>>8), byte(length)
			if _, _, _, err := decodeRecord(rec); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("length %d: err %v", length, err)
			}
		}
	})

	t.Run("negative offset is corrupt", func(t *testing.T) {
		rec := encodeRecord(0, []byte("x"))
		rec[0] = 0x80
		if _, _, _, err := decodeRecord(rec); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("err %v", err)
		}
	})
}
