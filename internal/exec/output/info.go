package output

// Info describes the saved part of a stream.
type Info struct {
	// End is the offset after the last saved byte, 0 for an empty stream.
	End int64
	// Gaps lists the ranges below End with no saved bytes, from offset 0.
	Gaps []Gap
	// Finished is true while a live Writer has called Finish. It is not
	// persisted.
	Finished bool
}

// Info returns the saved end and the gaps of the stream of key. A missing
// stream is ErrNotExist.
func (s *Store) Info(key Key) (Info, error) {
	v, err := s.snapshot(key)
	if err != nil {
		return Info{}, err
	}
	info := Info{End: v.end, Finished: v.finished}
	var prev int64
	for _, e := range v.entries {
		if e.offset > prev {
			info.Gaps = append(info.Gaps, Gap{From: prev, To: e.offset})
		}
		prev = e.end()
	}
	return info, nil
}
