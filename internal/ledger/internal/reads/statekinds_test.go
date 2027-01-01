package reads

import (
	"slices"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/derive"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// TestStateKindsCoverDerivedStatus checks that, for every status-changing
// event kind, the SQL pre-filter of a filter on the status derive.Status maps
// that kind to selects items whose latest status-changing event is of it.
func TestStateKindsCoverDerivedStatus(t *testing.T) {
	const id ids.ItemID = "00000000-0000-7000-8000-040000000001"
	checked := 0
	for _, k := range ledger.EventKind("").Values() {
		if !k.ChangesStatus() {
			continue
		}
		checked++
		events := []ledger.EventRecord{{Item: id, Seq: 1, Kind: ledger.EventCreated}}
		if k != ledger.EventCreated {
			events = append(events, ledger.EventRecord{Item: id, Seq: 2, Kind: k})
		}
		b := &model.Book{
			Items:  map[ids.ItemID]ledger.ItemRecord{id: {ID: id, Kind: ledger.ItemUnit}},
			Events: map[ids.ItemID][]ledger.EventRecord{id: events},
		}
		status, err := derive.Status(b, id)
		if err != nil {
			t.Fatalf("derive.Status with latest %s: %v", k, err)
		}
		kinds := derivedFilter{statuses: []ledger.Status{status}}.stateKinds()
		if !slices.Contains(kinds, k) {
			t.Errorf("pre-filter of status %s = %v, lacks %s, which derive.Status maps to it", status, kinds, k)
		}
	}
	if checked == 0 {
		t.Fatal("no event kind changes the status")
	}
}
