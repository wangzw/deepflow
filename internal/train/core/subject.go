package core

import (
	"strconv"
	"strings"
)

// ActionSubject returns the boarding entry and the segment that a concerns, where a was emitted by a decision on
// s. An action of a build, its script steps and its checks of the build credentials and of voided tips on the
// target branch, concerns the build's entry and the segment the build allocated; a preparation to yield concerns
// the priority entry it is for and no segment, as the held segment it would void from is checked as usual. Both
// are zero when a concerns none, as an observation of the target branch, a RetryTipCheck and a CheckLandedPage,
// which concern the branch alone, or when it acts on a segment, build or check request that s does not hold.
func ActionSubject(s State, a Action) (SequenceNumber, SegmentID) {
	switch a := a.(type) {
	case Fetch, Replay, RunBasicCheck, Push, Restore, CheckCredentials, CheckContains, ResumeSandbox:
		return buildSubject(a.Key())
	case StartCheck, ReadConclusion, RetryCheck, FastForward, CancelCheck:
		return s.segmentSubject(a.Key())
	case Cleanup:
		return s.cleanupSubject(a)
	}
	return 0, 0
}

// ActionKeyForms returns the first /-separated field of every action key the core writes, in a new slice.
func ActionKeyForms() []string {
	return []string{
		"fetch", "replay", "credentials", "basic_check", "base_check", "push", "restore", "contains", "yield_resume",
		"yield_credentials", "check", "conclude", "retry", "ff", "cancel", "cleanup", "tip", "retry-tip", "page",
	}
}

// buildSubject reads a key of the form <kind>/<entry>/<segment>, as a build's actions and a preparation to yield
// write it; the segment of a preparation's key is the held segment, which it does not concern.
func buildSubject(key ActionKey) (SequenceNumber, SegmentID) {
	fields := strings.Split(string(key), "/")
	if len(fields) != 3 {
		return 0, 0
	}
	seq, errSeq := strconv.ParseInt(fields[1], 10, 64)
	id, errID := strconv.ParseInt(fields[2], 10, 64)
	if errSeq != nil || errID != nil {
		return 0, 0
	}
	if strings.HasPrefix(fields[0], "yield_") {
		return SequenceNumber(seq), 0
	}
	return SequenceNumber(seq), SegmentID(id)
}

// segmentSubject reads a key whose last field is a segment, of the form <kind>/<segment> or, for a retry of
// checks, <kind>/<retry>/<segment>.
func (s *State) segmentSubject(key ActionKey) (SequenceNumber, SegmentID) {
	field := string(key[strings.LastIndexByte(string(key), '/')+1:])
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
