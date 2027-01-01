package dashboard

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode"

	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtx"
)

var errNoReadHandle = errors.New("dashboard: read: neither a database handle nor a transaction")

// checkTenant returns tenant.ErrNoTenantInContext itself, not wrapped, when ctx
// carries no tenant, and nil otherwise.
func checkTenant(ctx context.Context) error {
	if _, ok := tenant.FromContext(ctx); !ok {
		return tenant.ErrNoTenantInContext
	}
	return nil
}

// readIn runs fn as dbtx.ReadOnly does: in tx, the caller's transaction, or,
// when tx is nil, in a new read-only transaction on db. It returns an error
// without running fn when both db and tx are nil.
func readIn(ctx context.Context, db, tx *gorm.DB, fn func(tx *gorm.DB) error) error {
	if db == nil && tx == nil {
		return errNoReadHandle
	}
	return dbtx.ReadOnly(ctx, db, tx, fn)
}

func utc(t time.Time) time.Time { return t.UTC() }

// utcPtr returns a new pointer to *t in UTC, or nil when t is nil.
func utcPtr(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	u := utc(*t)
	return &u
}

// cutText flattens s to one line and cuts it to at most n characters: every
// run of white space and control characters becomes one space, the ends are
// trimmed, and a text longer than n keeps its first n-1 characters followed by
// "…". It returns "" when n is not positive.
func cutText(s string, n int) string {
	if n <= 0 {
		return ""
	}
	out := make([]rune, 0, min(len(s), n+1))
	gap := false
	for _, r := range s {
		if unicode.IsSpace(r) || unicode.IsControl(r) {
			gap = len(out) > 0
			continue
		}
		if gap {
			out = append(out, ' ')
			gap = false
		}
		out = append(out, r)
		if len(out) > n {
			return strings.TrimRight(string(out[:n-1]), " ") + "…"
		}
	}
	return string(out)
}

// blockError wraps err, a failure of a lower module while reading block name,
// with the block name; errors.Is and errors.As still find err. A nil err gives
// nil.
func blockError(name BlockName, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("dashboard: read block %s: %w", name, err)
}
