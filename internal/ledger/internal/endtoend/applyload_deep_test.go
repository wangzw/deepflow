//go:build ledgerdeep

package endtoend

import "testing"

// TestApplyMatchesLoadDeep runs the checks of TestApplyMatchesLoad over the
// whole script, the writes the gate leaves out included.
func TestApplyMatchesLoadDeep(t *testing.T) {
	applyRunScript(t, true)
}
