package store

import (
	"strconv"

	"github.com/wangzw/deepflow/internal/train"
)

// SegmentIDOf returns the id of the segment with the given project-wide
// number: the number's decimal text. A number below 1 names no segment and
// gives the empty id.
func SegmentIDOf(number int64) train.SegmentID {
	if number < 1 {
		return ""
	}
	return train.SegmentID(strconv.FormatInt(number, 10))
}

// SegmentNumberOf returns the segment number id names. It returns false for
// any text SegmentIDOf does not give for a number of at least 1, such as a
// sign, a leading zero, spaces or the empty id.
func SegmentNumberOf(id train.SegmentID) (int64, bool) {
	n, err := strconv.ParseInt(string(id), 10, 64)
	if err != nil || SegmentIDOf(n) != id {
		return 0, false
	}
	return n, true
}
