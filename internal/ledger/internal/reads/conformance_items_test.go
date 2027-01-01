package reads_test

import (
	"testing"

	"github.com/wangzw/deepflow/internal/ledger/internal/reads/readstest"
)

// TestConformanceItems checks that the reader over Mem gives the answers
// CheckItems asserts.
func TestConformanceItems(t *testing.T) {
	r, _ := newMemReader(t)
	readstest.CheckItems(t, tenantContext(t), r)
}
