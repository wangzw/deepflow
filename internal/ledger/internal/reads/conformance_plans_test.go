package reads_test

import (
	"testing"

	"github.com/wangzw/deepflow/internal/ledger/internal/reads/readstest"
)

// TestConformancePlans checks that the reader over Mem gives the answers
// CheckPlans asserts.
func TestConformancePlans(t *testing.T) {
	r, _ := newMemReader(t)
	readstest.CheckPlans(t, tenantContext(t), r)
}
