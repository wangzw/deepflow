package querykinds

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"sort"
	"time"

	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/ledger"
)

// maxLimit is the largest page the Reader serves.
const maxLimit = 1000

// The readers of a filter take one that querykind.CheckFilter has accepted
// against the kind's descriptor, and still report a value of the wrong type,
// naming the key, as querykind.ErrInvalidFilter. A key that is absent reads
// as the zero value.

func invalidKey(key, format string, args ...any) error {
	return fmt.Errorf("%w: key %q: %s", querykind.ErrInvalidFilter, key, fmt.Sprintf(format, args...))
}

// clampLimit keeps a page limit within 1 and the Reader's maximum.
func clampLimit(limit int) int {
	return min(max(limit, 1), maxLimit)
}

// stringsUnder returns the texts under key: one for a scalar, all for an
// array, nil when the key is absent.
func stringsUnder(filter map[string]any, key string) ([]string, error) {
	v, ok := filter[key]
	if !ok {
		return nil, nil
	}
	values := []any{v}
	if arr, isArray := v.([]any); isArray {
		values = arr
	}
	out := make([]string, len(values))
	for i, e := range values {
		s, isString := e.(string)
		if !isString {
			return nil, invalidKey(key, "want text, got %T", e)
		}
		out[i] = s
	}
	return out, nil
}

// idValue returns the identifier under key, empty when absent.
func idValue[T ~string](filter map[string]any, key string) (T, error) {
	v, ok := filter[key]
	if !ok {
		return "", nil
	}
	s, isString := v.(string)
	if !isString {
		return "", invalidKey(key, "want text, got %T", v)
	}
	return T(s), nil
}

// idValues returns the identifiers under key, nil when absent.
func idValues[T ~string](filter map[string]any, key string) ([]T, error) {
	values, err := stringsUnder(filter, key)
	if err != nil || values == nil {
		return nil, err
	}
	out := make([]T, len(values))
	for i, s := range values {
		out[i] = T(s)
	}
	return out, nil
}

// enumValues returns the values under key, each checked against valid.
func enumValues[T ~string](filter map[string]any, key string, valid []T) ([]T, error) {
	values, err := idValues[T](filter, key)
	for _, v := range values {
		if !slices.Contains(valid, v) {
			return nil, invalidKey(key, "value %q is not one of %v", v, valid)
		}
	}
	return values, err
}

// boolValue returns the boolean under key, nil when absent.
func boolValue(filter map[string]any, key string) (*bool, error) {
	v, ok := filter[key]
	if !ok {
		return nil, nil
	}
	b, isBool := v.(bool)
	if !isBool {
		return nil, invalidKey(key, "want a boolean, got %T", v)
	}
	return &b, nil
}

// timeValue returns the RFC 3339 time under key in UTC, the zero time when
// absent.
func timeValue(filter map[string]any, key string) (time.Time, error) {
	v, ok := filter[key]
	if !ok {
		return time.Time{}, nil
	}
	s, isString := v.(string)
	if !isString {
		return time.Time{}, invalidKey(key, "want RFC 3339 text, got %T", v)
	}
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		return time.Time{}, invalidKey(key, "want RFC 3339 text, got %q", s)
	}
	return t.UTC(), nil
}

// intValue returns the integer under key and whether the key is present. JSON
// numbers arrive as float64.
func intValue(filter map[string]any, key string) (int64, bool, error) {
	v, ok := filter[key]
	if !ok {
		return 0, false, nil
	}
	n, isNumber := v.(float64)
	if !isNumber || n != math.Trunc(n) || math.IsInf(n, 0) {
		return 0, false, invalidKey(key, "want an integer, got %v", v)
	}
	return int64(n), true, nil
}

// window returns the page of limit elements of all that follows the cursor,
// the number of elements in all and the cursor of the next page, empty on the
// last one. all is ascending: key gives the parts of an element's position and
// after tells whether an element lies after a position, so a cursor still
// works when its element is gone. A cursor that another kind issued, or with
// a key of other than parts parts, wraps querykind.ErrInvalidFilter.
func window[T any](kind string, all []T, parts int, cursor string, limit int,
	key func(T) []string, after func(T, []string) bool,
) ([]T, int, string, error) {
	pos, err := decodeCursor(kind, cursor, parts)
	if err != nil {
		return nil, 0, "", err
	}
	start := 0
	if pos != nil {
		start = sort.Search(len(all), func(i int) bool { return after(all[i], pos) })
	}
	end := min(start+clampLimit(limit), len(all))
	page := all[start:end]
	next := ""
	if end < len(all) {
		next = encodeCursor(kind, key(page[len(page)-1])...)
	}
	return page, len(all), next, nil
}

// readError wraps an invalid query of the Reader with
// querykind.ErrInvalidFilter; any other error is returned as it is.
func readError(err error) error {
	if errors.Is(err, ledger.ErrInvalidQuery) {
		return fmt.Errorf("%w: %w", querykind.ErrInvalidFilter, err)
	}
	return err
}

// getError maps a record the Reader does not have to querykind.ErrNotFound
// and any other error as readError does.
func getError(err error) error {
	if errors.Is(err, ledger.ErrNotFound) {
		return querykind.ErrNotFound
	}
	return readError(err)
}

// texts returns the text of each value of an enumeration.
func texts[T ~string](values []T) []string {
	out := make([]string, len(values))
	for i, v := range values {
		out[i] = string(v)
	}
	return out
}
