package store

import (
	"context"
	"fmt"
	"slices"

	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// Store implements model.Lookup. Each method reads in a fixed number of
// statements for each group of groupSize identifiers of each list of its
// query, and for a query with several lists for each combination of their
// groups; a batch method reads nothing for no items.
var _ model.Lookup = (*Store)(nil)

// lookup checks the tenant of ctx and runs fn in tx, or in a read-only
// transaction of its own when tx is nil. what names the method in errors.
func (s *Store) lookup(ctx context.Context, tx *gorm.DB, what string, fn func(tx *gorm.DB) error) error {
	if _, ok := tenant.FromContext(ctx); !ok {
		return fmt.Errorf("ledger store: %s: %w", what, tenant.ErrNoTenantInContext)
	}
	if err := dbtx.ReadOnly(ctx, s.db, tx, fn); err != nil {
		return fmt.Errorf("ledger store: %s: %w", what, err)
	}
	return nil
}

// inList is the condition that column is one of keys; without keys it does
// not filter.
type inList struct {
	column string
	keys   []string
}

// in returns the inList of column over keys without repeats.
func in[K ~string](column string, keys []K) inList {
	return inList{column: column, keys: distinct(keys)}
}

// distinct returns keys as strings, in order and without repeats.
func distinct[K ~string](keys []K) []string {
	out := make([]string, 0, len(keys))
	seen := map[K]bool{}
	for _, k := range keys {
		if !seen[k] {
			seen[k] = true
			out = append(out, string(k))
		}
	}
	return out
}

// eachGroup calls fn with query() narrowed to a group of at most groupSize
// keys of each list that has keys, once for each combination of groups.
// query must return a new statement on each call.
func eachGroup(query func() *gorm.DB, lists []inList, fn func(*gorm.DB) error) error {
	if len(lists) == 0 {
		return fn(query())
	}
	l, rest := lists[0], lists[1:]
	if len(l.keys) == 0 {
		return eachGroup(query, rest, fn)
	}
	return inGroups(l.keys, func(group []string) error {
		return eachGroup(func() *gorm.DB { return query().Where(l.column+" IN ?", group) }, rest, fn)
	})
}

// findRows reads the rows of R that query and lists select.
func findRows[R any](query func() *gorm.DB, lists ...inList) ([]R, error) {
	var out []R
	err := eachGroup(query, lists, func(q *gorm.DB) error {
		var rows []R
		if err := q.Find(&rows).Error; err != nil {
			return fmt.Errorf("read %T: %w", *new(R), err)
		}
		out = append(out, rows...)
		return nil
	})
	return out, err
}

// pluckIDs reads the identifiers in column id of the rows query and lists
// select, in ascending order and each once. They are sorted here: with an
// ORDER BY, SQLite searches the primary key instead of the condition's index.
func pluckIDs[K ~string](query func() *gorm.DB, lists ...inList) ([]K, error) {
	var out []K
	err := eachGroup(query, lists, func(q *gorm.DB) error {
		var values []K
		if err := q.Pluck("id", &values).Error; err != nil {
			return fmt.Errorf("read identifiers: %w", err)
		}
		out = append(out, values...)
		return nil
	})
	if err != nil {
		return nil, err
	}
	slices.Sort(out)
	return slices.Compact(out), nil
}
