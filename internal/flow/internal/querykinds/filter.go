package querykinds

import (
	"fmt"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/querykind"
)

// filter is a filter a kind declares, with the condition it puts on a listing.
type filter struct {
	querykind.Filter
	// where keeps the rows that match value, the caller's value under the
	// filter's name once querykind.CheckFilter has accepted it.
	where func(q *gorm.DB, value any) (*gorm.DB, error)
}

// idFilter selects the rows whose column holds one of the identifiers given;
// an empty array selects nothing.
func idFilter(name, column, description string) filter {
	return filter{
		Filter: querykind.Filter{Name: name, Type: querykind.FieldID, Description: description, Multiple: true},
		where:  whereIn(name, column),
	}
}

// textFilter selects the rows whose column holds one of the texts given, each
// one of values; an empty array selects nothing.
func textFilter(name, column, description string, values []string) filter {
	return filter{
		Filter: querykind.Filter{
			Name: name, Type: querykind.FieldString, Description: description, Values: values, Multiple: true,
		},
		where: whereIn(name, column),
	}
}

// boolFilter selects the rows whose boolean column holds the value given.
func boolFilter(name, column, description string) filter {
	return filter{
		Filter: querykind.Filter{Name: name, Type: querykind.FieldBoolean, Description: description},
		where: func(q *gorm.DB, value any) (*gorm.DB, error) {
			b, ok := value.(bool)
			if !ok {
				return nil, invalidValue(name)
			}
			return q.Where(column+" = ?", b), nil
		},
	}
}

// setFilter selects the rows whose column is not NULL for true, and those
// where it is NULL for false.
func setFilter(name, column, description string) filter {
	return nullFilter(name, column, description, false)
}

// unsetFilter selects the rows whose column is NULL for true, and those where
// it is not NULL for false.
func unsetFilter(name, column, description string) filter {
	return nullFilter(name, column, description, true)
}

func nullFilter(name, column, description string, nullWhenTrue bool) filter {
	return filter{
		Filter: querykind.Filter{Name: name, Type: querykind.FieldBoolean, Description: description},
		where: func(q *gorm.DB, value any) (*gorm.DB, error) {
			b, ok := value.(bool)
			if !ok {
				return nil, invalidValue(name)
			}
			if b == nullWhenTrue {
				return q.Where(column + " IS NULL"), nil
			}
			return q.Where(column + " IS NOT NULL"), nil
		},
	}
}

// sinceFilter selects the rows whose time column is at or after the time
// given.
func sinceFilter(name, column, description string) filter {
	return timeFilter(name, column+" >= ?", description)
}

// beforeFilter selects the rows whose time column is before the time given.
func beforeFilter(name, column, description string) filter {
	return timeFilter(name, column+" < ?", description)
}

func timeFilter(name, cond, description string) filter {
	return filter{
		Filter: querykind.Filter{Name: name, Type: querykind.FieldTime, Description: description},
		where: func(q *gorm.DB, value any) (*gorm.DB, error) {
			s, ok := value.(string)
			at, err := time.Parse(time.RFC3339, s)
			if !ok || err != nil {
				return nil, invalidValue(name)
			}
			return q.Where(cond, at.UTC()), nil
		},
	}
}

func whereIn(name, column string) func(q *gorm.DB, value any) (*gorm.DB, error) {
	return func(q *gorm.DB, value any) (*gorm.DB, error) {
		values, isArray := value.([]any)
		if !isArray {
			values = []any{value}
		}
		texts := make([]string, len(values))
		for i, v := range values {
			s, ok := v.(string)
			if !ok {
				return nil, invalidValue(name)
			}
			texts[i] = s
		}
		return q.Where(column+" IN ?", texts), nil
	}
}

func invalidValue(name string) error {
	return fmt.Errorf("%w: key %q", querykind.ErrInvalidFilter, name)
}
