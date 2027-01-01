package reads

import (
	"encoding/base64"
	"fmt"
	"slices"
	"strings"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
)

// maxLimit is the largest Limit of a paged query.
const maxLimit = 1000

// pageRequest is the checked Limit and Cursor of a paged query of method: the
// page holds the identifiers after after, at most limit of them.
type pageRequest[T ids.ID] struct {
	method string
	after  T
	limit  int
}

// newPageRequest checks limit and cursor for method. A limit outside 1 to
// maxLimit, or a cursor that encodeCursor did not give for method, is an error
// wrapping ledger.ErrInvalidQuery; an empty cursor asks for the first page.
func newPageRequest[T ids.ID](method, cursor string, limit int) (pageRequest[T], error) {
	if limit < 1 || limit > maxLimit {
		return pageRequest[T]{}, fmt.Errorf("%w: limit %d is not between 1 and %d", ledger.ErrInvalidQuery, limit, maxLimit)
	}
	q := pageRequest[T]{method: method, limit: limit}
	if cursor == "" {
		return q, nil
	}
	foreign := fmt.Errorf("%w: cursor %q was not issued by %s", ledger.ErrInvalidQuery, cursor, method)
	raw, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil {
		return pageRequest[T]{}, foreign
	}
	name, last, ok := strings.Cut(string(raw), "\n")
	if !ok || name != method {
		return pageRequest[T]{}, foreign
	}
	if q.after, err = ids.Parse[T](last); err != nil {
		return pageRequest[T]{}, foreign
	}
	return q, nil
}

// encodeCursor returns the cursor of method's page that follows last.
func encodeCursor[T ids.ID](method string, last T) string {
	return base64.RawURLEncoding.EncodeToString([]byte(method + "\n" + string(last)))
}

// page is one page of an ascending list of identifiers: Total counts the whole
// list and Next is the cursor of the following page, empty on the last one.
type page[T ids.ID] struct {
	IDs   []T
	Total int
	Next  string
}

// slice returns the page q asks for of sorted, which is in ascending order.
func (q pageRequest[T]) slice(sorted []T) page[T] {
	start := 0
	if q.after != "" {
		i, found := slices.BinarySearch(sorted, q.after)
		if found {
			i++
		}
		start = i
	}
	end := min(start+q.limit, len(sorted))
	p := page[T]{IDs: sorted[start:end:end], Total: len(sorted)}
	if end < len(sorted) {
		p.Next = encodeCursor(q.method, sorted[end-1])
	}
	return p
}
