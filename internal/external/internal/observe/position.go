// Package observe observes the projects of external: one round reads the
// issue and comment lists from their read positions and the target branches,
// and records the result and the differences.
package observe

import (
	"context"
	"time"

	"github.com/wangzw/deepflow/internal/external/forge"
)

const (
	positionLag        = 5 * time.Minute
	maxRequestsPerList = 10
)

type listPage[T any] struct {
	Entries     []T
	Full        bool
	NotModified bool
}

type pageFetcher[T any] func(ctx context.Context, q forge.ListQuery) (listPage[T], error)

type listRead[T any] struct {
	// Entries holds every entry read, in request order; an entry may appear
	// more than once.
	Entries []T
	// Position is the read position to store.
	Position time.Time
	// Complete is false when the request budget ran out before the end of
	// the list.
	Complete bool
}

// readList reads one list from since. On error it returns the error and the
// old position, and the caller stores nothing of the list.
func readList[T any](ctx context.Context, since time.Time, fetch pageFetcher[T], updated func(T) time.Time) (listRead[T], error) {
	out := listRead[T]{Position: since}
	var latest time.Time
	start, pageNo := since, 1
	for requests := 0; ; requests++ {
		if requests == maxRequestsPerList {
			out.Position = laterOf(since, latest)
			return out, nil
		}
		page, err := fetch(ctx, forge.ListQuery{Since: start, Page: pageNo})
		if err != nil {
			return listRead[T]{Position: since}, err
		}
		out.Entries = append(out.Entries, page.Entries...)
		pageLatest := time.Time{}
		sameAsStart := true
		for _, e := range page.Entries {
			u := updated(e)
			if u.After(pageLatest) {
				pageLatest = u
			}
			if !u.Equal(start) {
				sameAsStart = false
			}
		}
		if pageLatest.After(latest) {
			latest = pageLatest
		}
		if !page.Full || page.NotModified || len(page.Entries) == 0 {
			out.Complete = true
			if !latest.IsZero() {
				out.Position = laterOf(since, latest.Add(-positionLag))
			}
			return out, nil
		}
		if sameAsStart {
			pageNo++
		} else {
			start, pageNo = pageLatest, 1
		}
	}
}

func laterOf(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}
