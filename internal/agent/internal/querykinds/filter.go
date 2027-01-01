package querykinds

import (
	"fmt"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/base/querykind"
)

// The condition helpers take a filter that querykind.CheckFilter has accepted
// against the kind's descriptor; a key of another type is not applied.

// scalars returns the values under key, one for a scalar and all for an
// array, and whether the key is present.
func scalars(filter map[string]any, key string) ([]any, bool) {
	v, ok := filter[key]
	if !ok {
		return nil, false
	}
	if arr, isArray := v.([]any); isArray {
		return arr, true
	}
	return []any{v}, true
}

// whereIn keeps the rows whose column holds one of the strings under key.
// An empty array keeps no row.
func whereIn(q *gorm.DB, filter map[string]any, key, column string) *gorm.DB {
	values, ok := scalars(filter, key)
	if !ok {
		return q
	}
	texts := make([]string, 0, len(values))
	for _, v := range values {
		if s, isString := v.(string); isString {
			texts = append(texts, s)
		}
	}
	return q.Where(column+" IN ?", texts)
}

// whereBool keeps the rows whose boolean column equals the boolean under key.
func whereBool(q *gorm.DB, filter map[string]any, key, column string) *gorm.DB {
	if v, ok := filter[key].(bool); ok {
		return q.Where(column+" = ?", v)
	}
	return q
}

// whereAfter keeps the rows whose integer column is greater than the integer
// under key.
func whereAfter(q *gorm.DB, filter map[string]any, key, column string) *gorm.DB {
	if v, ok := filter[key].(float64); ok {
		return q.Where(column+" > ?", int64(v))
	}
	return q
}

// whereTimeRange keeps the rows whose time column lies in the half-open range
// from fromKey (inclusive) to toKey (exclusive); either bound may be absent.
// Times are compared as UTC text, as the store writes them.
func whereTimeRange(q *gorm.DB, filter map[string]any, fromKey, toKey, column string) (*gorm.DB, error) {
	from, hasFrom, err := timeValue(filter, fromKey)
	if err != nil {
		return nil, err
	}
	to, hasTo, err := timeValue(filter, toKey)
	if err != nil {
		return nil, err
	}
	if hasFrom {
		q = q.Where(column+" >= ?", from)
	}
	if hasTo {
		q = q.Where(column+" < ?", to)
	}
	return q, nil
}

func timeValue(filter map[string]any, key string) (time.Time, bool, error) {
	s, ok := filter[key].(string)
	if !ok {
		return time.Time{}, false, nil
	}
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		return time.Time{}, false, fmt.Errorf("%w: key %q: want RFC 3339 text", querykind.ErrInvalidFilter, key)
	}
	return t.UTC(), true, nil
}

// timeText writes t as RFC 3339 text in UTC.
func timeText(t time.Time) string {
	return t.UTC().Format(time.RFC3339Nano)
}

// optionalTimeText writes t as RFC 3339 text in UTC, or nil for no time.
func optionalTimeText(t *time.Time) any {
	if t == nil {
		return nil
	}
	return timeText(*t)
}

// ownerObject writes the fields of o that are set as an object.
func ownerObject(o agent.Owner) map[string]any {
	out := make(map[string]any, 5)
	for key, v := range map[string]string{
		"project":      string(o.Project),
		"item":         string(o.Item),
		"submission":   string(o.Submission),
		"report":       string(o.Report),
		"conversation": string(o.Conversation),
	} {
		if v != "" {
			out[key] = v
		}
	}
	return out
}

// texts returns the text of each value of an enumeration.
func texts[T ~string](values []T) []string {
	out := make([]string, len(values))
	for i, v := range values {
		out[i] = string(v)
	}
	return out
}
