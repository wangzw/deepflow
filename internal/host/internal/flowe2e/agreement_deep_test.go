//go:build flowagree

package flowe2e_test

import "testing"

// TestLedgerAdapterAgreesWithModelEveryWrite runs the sequences that
// TestLedgerAdapterAgreesWithModel compares only after selected writes, and
// compares them after every write.
func TestLedgerAdapterAgreesWithModelEveryWrite(t *testing.T) {
	for _, seq := range agreementSequences {
		if seq.gate == nil {
			continue
		}
		t.Run(seq.name, func(t *testing.T) {
			t.Parallel()
			runSequence(t, seq.steps, nil)
		})
	}
}
