//go:build ledgerdeep

package endtoend

import "testing"

// TestTwoProjectsCycleOneRefusedDeep runs the checks of
// TestTwoProjectsCycleOneRefused over 20 closing rounds and 10 controls.
func TestTwoProjectsCycleOneRefusedDeep(t *testing.T) {
	cycCheck(t, 20, 10)
}
