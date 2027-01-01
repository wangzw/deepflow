package store

import (
	"strconv"

	"github.com/wangzw/deepflow/internal/train"
)

// EntryIDOf returns the id of the boarding entry with the given sequence
// number: the number's decimal text. A number below 1 names no entry and
// gives the empty id.
func EntryIDOf(seq int64) train.EntryID {
	if seq < 1 {
		return ""
	}
	return train.EntryID(strconv.FormatInt(seq, 10))
}

// EntrySeqOf returns the sequence number id names. It returns false for any
// text EntryIDOf does not give for a number of at least 1, such as a sign, a
// leading zero, spaces or the empty id.
func EntrySeqOf(id train.EntryID) (int64, bool) {
	n, err := strconv.ParseInt(string(id), 10, 64)
	if err != nil || EntryIDOf(n) != id {
		return 0, false
	}
	return n, true
}
