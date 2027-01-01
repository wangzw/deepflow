package line

import "slices"

// Names returns the names of the lines' loops, sorted.
func (l *Lines) Names() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []string
	for k := range l.lines {
		out = append(out, lineName(k))
	}
	slices.Sort(out)
	return out
}
