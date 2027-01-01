package reads_test

import (
	"testing"

	"github.com/wangzw/deepflow/internal/ledger/internal/reads/readstest"
)

// TestConformanceConstraints checks that the reader over Mem gives the
// answers CheckConstraints asserts.
func TestConformanceConstraints(t *testing.T) {
	r, _ := newMemReader(t)
	readstest.CheckConstraints(t, tenantContext(t), r)
}
