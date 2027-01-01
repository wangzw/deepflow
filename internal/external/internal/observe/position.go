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
	Entries []T
	Full    bool
	// Latest is the latest update time on the forge's page, entries left
	// out of Entries included.
	Latest time.Time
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
		pageLatest := page.Latest
		for _, e := range page.Entries {
			pageLatest = laterOf(pageLatest, updated(e))
		}
		latest = laterOf(latest, pageLatest)
		if !page.Full {
			out.Complete = true
			if !latest.IsZero() {
				out.Position = laterOf(since, latest.Add(-positionLag))
			}
			return out, nil
		}
		if pageLatest.After(start) {
			start, pageNo = pageLatest, 1
		} else {
			pageNo++
		}
	}
}

func laterOf(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}
