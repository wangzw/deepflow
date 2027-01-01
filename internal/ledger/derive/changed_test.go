package derive

import (
	"errors"
	"reflect"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// TestChangedItems checks the items ChangedItems lists for each field of a
// write, on the Book before and after it, each once and in ascending order,
// and that a record it looks up and the Book lacks is ErrIncomplete.
func TestChangedItems(t *testing.T) {
	b, r := applyBook()
	cases := applyCases(r)
	checkCasesCoverWrites(t, cases)
	cases = append(cases, applyCase{
		field: "several fields", changed: []ids.ItemID{"task-t", "unit-u", "work-w"},
		w: model.Writes{
			Events:      []ledger.EventRecord{{ID: "event-x", Item: "work-w", Seq: 9}},
			Deletions:   []model.EventDeletion{{Event: r.returned.ID}},
			Constraints: []ledger.ConstraintRecord{{Key: wait("task-t", "unit-u")}},
			Holds:       []ledger.HoldRecord{{ID: "hold-x", Item: "work-w"}},
			Repoints:    []model.Repoint{{Submission: r.submission}},
			Pendings:    []ledger.PendingRecord{{ID: "pending-x", Subject: ledger.PendingSubject{Item: "task-t"}}},
		},
	})
	for _, c := range cases {
		after, err := Apply(b, c.w)
		if err != nil {
			t.Fatalf("%s: Apply: %v", c.field, err)
		}
		for _, book := range []*model.Book{b, after} {
			if got, err := ChangedItems(book, c.w); err != nil || !reflect.DeepEqual(got, c.changed) {
				t.Errorf("%s: ChangedItems = %v, %v; want %v", c.field, got, err, c.changed)
			}
		}
	}
	for _, w := range []model.Writes{
		{Sizes: []model.SizeWrite{{Event: "event-gone"}}},
		{HoldReleases: []model.HoldRelease{{Hold: "hold-gone"}}},
		{Repoints: []model.Repoint{{Submission: "submission-gone"}}},
		{Corrections: []model.CorrectionWrite{{Decision: "decision-gone"}}},
		{PendingAnswers: []model.PendingAnswerWrite{{Pending: "pending-gone"}}},
	} {
		if got, err := ChangedItems(b, w); got != nil || !errors.Is(err, ErrIncomplete) {
			t.Errorf("ChangedItems(%+v) = %v, %v; want ErrIncomplete", w, got, err)
		}
	}
}
