package brief

// Snapshot decides how a run treats the system-prompt snapshot. When record is
// true the caller stores current as the session's brief version; when off is
// true it passes --system-prompt-snapshot off so the session takes the current
// brief instead of the one its transcript holds. A run without a transcript
// never passes off.
func Snapshot(transcriptExists bool, recorded, current string) (off, record bool) {
	if !transcriptExists {
		return false, true
	}
	return recorded == "" || recorded != current, false
}
