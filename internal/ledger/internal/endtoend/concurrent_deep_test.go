//go:build ledgerdeep

package endtoend

import "testing"

// TestConcurrentWritersReadersMissNothingDeep runs the checks of
// TestConcurrentWritersReadersMissNothing with each writer committing 26
// transactions.
func TestConcurrentWritersReadersMissNothingDeep(t *testing.T) {
	concCheck(t, 26)
}
