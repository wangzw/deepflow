//go:build deepcheck

package decide_test

import "testing"

// TestModelTaskDeep explores the task's cases of the deep tier: the gate's
// cases with the units ending at any time and in every case, a restart of
// the service in each case and stops of the architect's run.
func TestModelTaskDeep(t *testing.T) {
	runTier(t, taskCases(true))
}
