//go:build deepcheck

package modelcheck_test

import "testing"

// TestModelToyDeep explores the full toy flow of two units with a restart
// and the order check, 40,820 worlds, too large for the gate.
func TestModelToyDeep(t *testing.T) {
	runTier(t, []tierFlow{{toyFlow{n: 2}, 1, 48_984, counts{40_820, 130_766, 39}}})
}
