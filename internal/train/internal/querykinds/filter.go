package querykinds

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/train/internal/store"
)

// The readers of a filter take one that querykind.CheckFilter has accepted
// against the kind's descriptor. An absent key gives the zero value, which
// the store's filters read as no condition; every error wraps
// querykind.ErrInvalidFilter and names the key.

// checkLimit refuses a limit below 1, which no page can hold.
func checkLimit(limit int) error {
	if limit < 1 {
		return fmt.Errorf("%w: limit %d is below 1", querykind.ErrInvalidFilter, limit)
	}
	return nil
}

func invalidKey(key, format string, args ...any) error {
	return fmt.Errorf("%w: key %q: %s", querykind.ErrInvalidFilter, key, fmt.Sprintf(format, args...))
}

// filterStrings returns the strings under key, the one value or every
// element of an array, as values of T. An absent key gives nil and an empty
// array an empty list, which matches nothing.
func filterStrings[T ~string](filter map[string]any, key string) ([]T, error) {
	value, ok := filter[key]
	if !ok {
		return nil, nil
	}
	values, isArray := value.([]any)
	if !isArray {
		values = []any{value}
	}
	list := make([]T, len(values))
	for i, v := range values {
		s, isString := v.(string)
		if !isString {
			return nil, invalidKey(key, "want a string, got %T", v)
		}
		list[i] = T(s)
	}
	return list, nil
}

// filterIDs is filterStrings for identifiers: a value that is not canonical
// identifier text is an error.
func filterIDs[T ids.ID](filter map[string]any, key string) ([]T, error) {
	list, err := filterStrings[T](filter, key)
	if err != nil {
		return nil, err
	}
	for _, id := range list {
		if _, err := ids.Parse[T](string(id)); err != nil {
			return nil, invalidKey(key, "%q is not an identifier", id)
		}
	}
	return list, nil
}

// filterBool returns the boolean under key, nil when key is absent.
func filterBool(filter map[string]any, key string) (*bool, error) {
	value, ok := filter[key]
	if !ok {
		return nil, nil
	}
	b, isBool := value.(bool)
	if !isBool {
		return nil, invalidKey(key, "want a boolean, got %T", value)
	}
	return &b, nil
}

// filterTime returns the RFC 3339 instant under key in UTC, the zero time
// when key is absent.
func filterTime(filter map[string]any, key string) (time.Time, error) {
	value, ok := filter[key]
	if !ok {
		return time.Time{}, nil
	}
	s, isString := value.(string)
	if !isString {
		return time.Time{}, invalidKey(key, "want RFC 3339 text, got %T", value)
	}
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		return time.Time{}, invalidKey(key, "%q is not RFC 3339 text", s)
	}
	return t.UTC(), nil
}

// projectIDOf returns the project the id of a train.project or train.view
// record names. An id that is not canonical project id text is an error
// wrapping querykind.ErrNotFound.
func projectIDOf(id string) (ids.ProjectID, error) {
	project, err := ids.Parse[ids.ProjectID](id)
	if err != nil {
		return "", fmt.Errorf("%w: %q is not a project id", querykind.ErrNotFound, id)
	}
	return project, nil
}

// recordID returns the id of a record of project: the project id and parts,
// each after a slash.
func recordID(project ids.ProjectID, parts ...string) string {
	return string(project) + "/" + strings.Join(parts, "/")
}

// splitRecordID returns the project and the rest of an id recordID gives:
// the canonical project id before the first slash and the text after it,
// kept whole. An id without a canonical project id, a slash or a rest is an
// error wrapping querykind.ErrNotFound.
func splitRecordID(id string) (ids.ProjectID, string, error) {
	head, rest, found := strings.Cut(id, "/")
	project, err := ids.Parse[ids.ProjectID](head)
	if !found || rest == "" || err != nil {
		return "", "", fmt.Errorf("%w: %q is not <project>/<record>", querykind.ErrNotFound, id)
	}
	return project, rest, nil
}

// numberOf returns the number rest names: the decimal text of a number of at
// least 1, without a sign, leading zeros or spaces. It returns false for any
// other text.
func numberOf(rest string) (int64, bool) {
	n, err := strconv.ParseInt(rest, 10, 64)
	if err != nil || n < 1 || strconv.FormatInt(n, 10) != rest {
		return 0, false
	}
	return n, true
}

// inTx runs fn in tx, or, when tx is nil, in one read-only transaction of s,
// and returns fn's error unchanged.
func inTx(ctx context.Context, s store.ReadRepository, tx *gorm.DB, fn func(tx *gorm.DB) error) error {
	if tx != nil {
		return fn(tx)
	}
	return s.ReadOnly(ctx, fn)
}
