package reads_test

import (
	"testing"

	"github.com/wangzw/deepflow/internal/ledger/internal/reads/readstest"
)

// TestConformanceCycle checks that the reader over Mem gives the answers
// CheckCycle asserts.
func TestConformanceCycle(t *testing.T) {
	r, _ := newMemReader(t)
	readstest.CheckCycle(t, tenantContext(t), r)
}
