package core

import (
	"strconv"
	"strings"
)

// ActionSubject returns the boarding entry and the segment that a concerns, where a was emitted by a decision on
// s; a script step's segment is the one its build allocated. Both are zero when a concerns none, or when it acts
// on a segment, build or check request that s does not hold.
func ActionSubject(s State, a Action) (SequenceNumber, SegmentID) {
	switch a := a.(type) {
	case Fetch, Replay, RunBasicCheck, Push:
		return stepSubject(a.Key())
	case StartCheck, ReadConclusion, FastForward, ReadTip, CancelCheck:
		return s.segmentSubject(a.Key())
	case Cleanup:
		return s.cleanupSubject(a)
	}
	return 0, 0
}

// stepSubject reads a key that stepKey wrote.
func stepSubject(key ActionKey) (SequenceNumber, SegmentID) {
	fields := strings.Split(string(key), "/")
	if len(fields) != 3 {
		return 0, 0
	}
	seq, errSeq := strconv.ParseInt(fields[1], 10, 64)
	id, errID := strconv.ParseInt(fields[2], 10, 64)
	if errSeq != nil || errID != nil {
		return 0, 0
	}
	return SequenceNumber(seq), SegmentID(id)
}

// segmentSubject reads a key of the form <kind>/<segment>.
func (s *State) segmentSubject(key ActionKey) (SequenceNumber, SegmentID) {
	_, field, _ := strings.Cut(string(key), "/")
	id, err := strconv.ParseInt(field, 10, 64)
	if err != nil {
		return 0, 0
	}
	for _, g := range s.Segments {
		if g.ID == SegmentID(id) {
			return g.Entry, g.ID
		}
	}
	return 0, 0
}

func (s *State) cleanupSubject(c Cleanup) (SequenceNumber, SegmentID) {
	for _, g := range s.Segments {
		if c.Branch != "" && g.Branch == c.Branch || c.CheckRequest != "" && g.CheckRequest == c.CheckRequest {
			return g.Entry, g.ID
		}
	}
	for _, e := range s.Entries {
		if b := e.Build; b != nil && c.Branch != "" && b.Branch == c.Branch {
			return e.Sequence, b.Segment
		}
	}
	return 0, 0
}
