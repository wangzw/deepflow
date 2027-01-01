package reads_test

import (
	"testing"

	"github.com/wangzw/deepflow/internal/ledger/internal/reads/readstest"
)

// TestConformanceRecords checks that the reader over Mem gives the answers
// CheckRecords asserts.
func TestConformanceRecords(t *testing.T) {
	r, _ := newMemReader(t)
	readstest.CheckRecords(t, tenantContext(t), r)
}
