package querykinds

import (
	"context"
	"fmt"
	"slices"
	"strconv"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/ledger"
)

const changeKindName = ledger.ModuleName + ".change"

// changeScanCap is the most changes an ascending read examines to fill a page
// and count its total.
const changeScanCap = 5000

// changeKind is the kind over the ledger's changes, read through
// Reader.Changes, Reader.Change and Reader.RecentChanges.
type changeKind struct{ r ledger.Reader }

func (changeKind) Descriptor() querykind.Descriptor {
	return querykind.Descriptor{
		Name:   changeKindName,
		Module: ledger.ModuleName,
		Description: "Changes of the ledger in commit order. An ascending read counts its total " +
			"within its read window: the matches among at most 5000 changes from the position read " +
			"from, so the total shrinks as the cursor moves.",
		Fields: []querykind.Field{
			{Name: "number", Type: querykind.FieldInteger, Description: "change number, global and increasing"},
			{Name: "project", Type: querykind.FieldID, Description: "project the change is recorded under"},
			{Name: "item", Type: querykind.FieldID, Description: "item the change is recorded under"},
			{Name: "kind", Type: querykind.FieldString, Description: "change kind"},
			{Name: "records", Type: querykind.FieldList, Description: "records the change touches: kind and identifier"},
			{Name: "at", Type: querykind.FieldTime, Description: "time of the change"},
			{Name: "by", Type: querykind.FieldObject, Description: "registrant"},
			{Name: "detail", Type: querykind.FieldObject, Description: "what the change carries besides the common fields"},
		},
		Filters: []querykind.Filter{
			{Name: "project", Type: querykind.FieldID, Description: "project; every project when absent"},
			{Name: "after", Type: querykind.FieldInteger, Description: "changes numbered above this, 0 when absent"},
			{Name: "kind", Type: querykind.FieldString, Description: "change kind", Values: texts(ledger.ChangeKind("").Values()), Multiple: true},
			{Name: "event_kind", Type: querykind.FieldString, Description: "kind of the event, for changes of kind event", Values: texts(ledger.EventKind("").Values()), Multiple: true},
			{Name: "latest", Type: querykind.FieldBoolean, Description: "true reads the newest changes first and gives no next page"},
		},
	}
}

// changeQuery is a decoded filter of the change kind.
type changeQuery struct {
	project    ids.ProjectID
	after      int64
	kinds      []ledger.ChangeKind
	eventKinds []ledger.EventKind
	latest     bool
}

func (k changeKind) query(req querykind.ListRequest) (changeQuery, error) {
	if err := querykind.CheckFilter(k.Descriptor(), req.Filter); err != nil {
		return changeQuery{}, err
	}
	in := req.Filter
	var q changeQuery
	var err error
	if q.project, err = idValue[ids.ProjectID](in, "project"); err != nil {
		return q, err
	}
	var hasAfter bool
	if q.after, hasAfter, err = intValue(in, "after"); err != nil {
		return q, err
	}
	if q.after < 0 {
		return q, invalidKey("after", "want a number of at least 0, got %d", q.after)
	}
	if q.kinds, err = enumValues(in, "kind", ledger.ChangeKind("").Values()); err != nil {
		return q, err
	}
	if q.eventKinds, err = enumValues(in, "event_kind", ledger.EventKind("").Values()); err != nil {
		return q, err
	}
	latest, err := boolValue(in, "latest")
	if err != nil {
		return q, err
	}
	q.latest = latest != nil && *latest
	if q.latest && (hasAfter || req.Cursor != "") {
		return q, invalidKey("latest", "cannot be combined with after or a cursor")
	}
	return q, nil
}

// matches applies the kind filters to a change as Reader.RecentChanges does:
// event_kind narrows only changes of kind event.
func (q changeQuery) matches(c ledger.Change) bool {
	if len(q.kinds) > 0 && !slices.Contains(q.kinds, c.Kind) {
		return false
	}
	return c.Kind != ledger.ChangeEvent || len(q.eventKinds) == 0 || slices.Contains(q.eventKinds, c.Detail.EventKind)
}

func (k changeKind) List(ctx context.Context, tx *gorm.DB, req querykind.ListRequest) (querykind.Page, error) {
	q, err := k.query(req)
	if err != nil {
		return querykind.Page{}, err
	}
	limit := clampLimit(req.Limit)
	if q.latest {
		changes, err := k.r.RecentChanges(ctx, tx, ledger.RecentQuery{
			Project: q.project, Kinds: q.kinds, EventKinds: q.eventKinds, Limit: limit,
		})
		if err != nil {
			return querykind.Page{}, readError(err)
		}
		return querykind.Page{Items: changeSummaries(changes), Total: len(changes)}, nil
	}
	pos := q.after
	if key, err := decodeCursor(changeKindName, req.Cursor, 1); err != nil {
		return querykind.Page{}, err
	} else if key != nil {
		if pos, err = strconv.ParseInt(key[0], 10, 64); err != nil || pos < 0 {
			return querykind.Page{}, invalidCursor()
		}
	}

	var matched []ledger.Change
	examined, more := 0, true
	for more && examined < changeScanCap {
		page, err := k.r.Changes(ctx, tx, ledger.ChangeQuery{
			Project: q.project, After: pos, Limit: min(maxLimit, changeScanCap-examined),
		})
		if err != nil {
			return querykind.Page{}, readError(err)
		}
		examined += len(page.Changes)
		for _, c := range page.Changes {
			if q.matches(c) {
				matched = append(matched, c)
			}
		}
		more = page.More && page.Next > pos
		pos = max(pos, page.Next)
	}

	out := matched
	next := ""
	switch {
	case len(matched) > limit:
		out = matched[:limit]
		next = encodeCursor(changeKindName, strconv.FormatInt(out[limit-1].Number, 10))
	case more:
		next = encodeCursor(changeKindName, strconv.FormatInt(pos, 10))
	}
	return querykind.Page{Items: changeSummaries(out), Total: len(matched), Next: next}, nil
}

func changeSummaries(changes []ledger.Change) []querykind.Summary {
	items := make([]querykind.Summary, len(changes))
	for i, c := range changes {
		items[i] = querykind.Summary{
			ID:     strconv.FormatInt(c.Number, 10),
			Title:  fmt.Sprintf("%s on %s", c.Kind, c.Item),
			Status: string(c.Kind),
			Time:   c.At,
		}
	}
	return items
}

func (k changeKind) Get(ctx context.Context, tx *gorm.DB, id string) (querykind.Record, error) {
	number, err := strconv.ParseInt(id, 10, 64)
	if err != nil || number < 1 || strconv.FormatInt(number, 10) != id {
		return nil, querykind.ErrNotFound
	}
	c, err := k.r.Change(ctx, tx, number)
	if err != nil {
		return nil, getError(err)
	}
	return structRecord(c, "item"), nil
}
