package querykinds

import (
	"fmt"
	"maps"
	"slices"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
)

// filterRule returns tx with the condition of one filter's value. Values are
// bound as parameters of the condition, never written into its SQL.
type filterRule func(tx *gorm.DB, value any) (*gorm.DB, error)

// applyFilter returns tx with the condition of every key of filter, which
// querykind.CheckFilter has accepted, in key order. A key without a rule, or a
// value its rule refuses, is an error wrapping querykind.ErrInvalidFilter that
// names the key.
func applyFilter(tx *gorm.DB, filter map[string]any, rules map[string]filterRule) (*gorm.DB, error) {
	for _, key := range slices.Sorted(maps.Keys(filter)) {
		rule, ok := rules[key]
		if !ok {
			return nil, fmt.Errorf("%w: unknown key %q", querykind.ErrInvalidFilter, key)
		}
		var err error
		if tx, err = rule(tx, filter[key]); err != nil {
			return nil, fmt.Errorf("%w: key %q: %w", querykind.ErrInvalidFilter, key, err)
		}
	}
	return tx, nil
}

// filterStrings returns the value of a string filter as a list: the one
// value, or every element of an array.
func filterStrings(value any) ([]string, error) {
	switch v := value.(type) {
	case string:
		return []string{v}, nil
	case []any:
		list := make([]string, len(v))
		for i, e := range v {
			s, ok := e.(string)
			if !ok {
				return nil, fmt.Errorf("want a string, got %T", e)
			}
			list[i] = s
		}
		return list, nil
	}
	return nil, fmt.Errorf("want a string or an array of strings, got %T", value)
}

// anyOf returns the rule of a string filter, enumerated or not, with one
// value or several: cond holds one placeholder, which takes the list of
// values, as in "kind IN ?". A row matches when it matches any of the values;
// an empty array matches no row.
func anyOf(cond string) filterRule {
	return func(tx *gorm.DB, value any) (*gorm.DB, error) {
		list, err := filterStrings(value)
		if err != nil {
			return nil, err
		}
		return tx.Where(cond, list), nil
	}
}

// anyID is anyOf for an identifier filter of type T; a value that is not
// canonical identifier text is refused.
func anyID[T ids.ID](cond string) filterRule {
	return func(tx *gorm.DB, value any) (*gorm.DB, error) {
		list, err := filterStrings(value)
		if err != nil {
			return nil, err
		}
		for _, s := range list {
			if _, err := ids.Parse[T](s); err != nil {
				return nil, fmt.Errorf("%q is not an identifier", s)
			}
		}
		return tx.Where(cond, list), nil
	}
}

// whether returns the rule of a boolean filter: the condition ifTrue for true
// and ifFalse for false, neither with a placeholder.
func whether(ifTrue, ifFalse string) filterRule {
	return func(tx *gorm.DB, value any) (*gorm.DB, error) {
		b, ok := value.(bool)
		if !ok {
			return nil, fmt.Errorf("want a boolean, got %T", value)
		}
		if b {
			return tx.Where(ifTrue), nil
		}
		return tx.Where(ifFalse), nil
	}
}

// timeBound returns the rule of a time filter: cond holds one placeholder,
// which takes the instant in UTC. A half-open range [from, to) is two such
// filters, as in "end_at > ?" for from and "start_at < ?" for to.
func timeBound(cond string) filterRule {
	return func(tx *gorm.DB, value any) (*gorm.DB, error) {
		s, ok := value.(string)
		if !ok {
			return nil, fmt.Errorf("want RFC 3339 text, got %T", value)
		}
		t, err := time.Parse(time.RFC3339, s)
		if err != nil {
			return nil, fmt.Errorf("%q is not RFC 3339 text", s)
		}
		return tx.Where(cond, t.UTC()), nil
	}
}

// enum is an enumeration of reconcile whose valid values run from one
// upwards without a gap.
type enum interface {
	~int
	Valid() bool
	String() string
}

// enumValues returns the stable texts of the valid values of E, in order, for
// the values of an enumerated filter.
func enumValues[E enum]() []string {
	var texts []string
	for e := E(1); e.Valid(); e++ {
		texts = append(texts, e.String())
	}
	return texts
}
