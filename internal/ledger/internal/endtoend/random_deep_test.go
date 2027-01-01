//go:build ledgerdeep

package endtoend

import "testing"

// TestRandomWritesDeep runs the checks of TestRandomWritesMatchDerivation
// over seeds 1 to 50, each with the fixed prefix and 40 random writes.
func TestRandomWritesDeep(t *testing.T) {
	rndCheck(t, 50, 40)
}
