package store

import (
	"errors"
	"fmt"
	"maps"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
)

// TestLandedEntriesPage checks that LandedEntries returns whole updates of a
// target branch's landed entries below the given update, newest first, until
// it has at least Min, each with its landed segment's tip or its
// land-as-landed base and whether it landed from the train, and leaves out
// other targets, projects and tenants and entries that did not land.
func TestLandedEntriesPage(t *testing.T) {
	s, tn := openStore(t)
	landed := func(p ids.ProjectID, seq int64, target string, update int64) EntryRecord {
		e := testEntry(p, seq, ids.ItemID(fmt.Sprintf("unit-%d", seq)), target, train.EntryLanded)
		e.EndedAt, e.LandedTipUpdate = minutes(int(seq)), update
		return e
	}
	segment := func(p ids.ProjectID, number, seq int64, target string, state train.SegmentState) SegmentRecord {
		g := testSegment(p, number, seq, target, state)
		g.Tip = train.Commit(fmt.Sprintf("t%d", seq))
		return g
	}
	h := tn.db.WithContext(tn.first)
	a2 := landed(projA, 2, "main", 2)
	a2.Dependencies = []train.Dependency{{Unit: "unit-1", Until: train.StepLanded}}
	a3 := landed(projA, 3, "main", 2)
	a3.LandAsLandedBase = "base-3"
	alighted := testEntry(projA, 7, "unit-7", "main", train.EntryAlighted)
	alighted.EndedAt = minutes(7)
	for _, e := range []EntryRecord{
		landed(projA, 1, "main", 1), a2, a3, landed(projA, 4, "main", 4), landed(projA, 5, "main", 5),
		testEntry(projA, 6, "unit-6", "main", train.EntryQueued), alighted,
		landed(projA, 8, "release", 3), landed(projB, 4, "main", 4),
	} {
		seedEntry(t, h, e)
	}
	voided := segment(projA, 10, 2, "main", train.SegmentVoided)
	voided.Tip = "voided"
	voidedThenLanded := segment(projA, 14, 4, "main", train.SegmentLanded)
	voidedThenLanded.StateTimes = StateTimes{train.SegmentVoided: minutes(1), train.SegmentLanded: minutes(2)}
	for _, g := range []SegmentRecord{
		segment(projA, 11, 1, "main", train.SegmentLanded), voided, segment(projA, 12, 2, "main", train.SegmentLanded),
		voidedThenLanded, segment(projA, 15, 5, "main", train.SegmentLanded),
		segment(projA, 18, 8, "release", train.SegmentLanded), segment(projB, 14, 4, "main", train.SegmentLanded),
	} {
		seedSegment(t, h, g)
	}
	h2 := tn.db.WithContext(tn.second)
	seedEntry(t, h2, landed(projA, 9, "main", 4))
	seedSegment(t, h2, segment(projA, 19, 9, "main", train.SegmentLanded))

	name := func(e LandedEntry) string { return fmt.Sprintf("%s:%s", short(e.Project, e.Seq), e.LandedTip) }
	page := func(before int64, least int) LandedFilter {
		return LandedFilter{Project: projA, Target: "main", BeforeUpdate: before, Min: least}
	}
	for _, c := range []struct {
		name   string
		filter LandedFilter
		want   []string
	}{
		{"newest update", page(6, 1), []string{"a5:t5"}},
		{"two updates", page(6, 2), []string{"a5:t5", "a4:t4"}},
		{"whole last update", page(5, 2), []string{"a4:t4", "a3:base-3", "a2:t2"}},
		{"one update of two entries", page(3, 1), []string{"a3:base-3", "a2:t2"}},
		{"fewer than min", page(100, 10), []string{"a5:t5", "a4:t4", "a3:base-3", "a2:t2", "a1:t1"}},
		{"below the first update", page(1, 1), nil},
	} {
		got, err := s.LandedEntries(tn.first, nil, c.filter)
		checkNames(t, c.name, got, err, name, c.want...)
		for _, e := range got {
			if e.Seq == 2 && len(e.Dependencies) != 1 {
				t.Errorf("%s: a2 has dependencies %v, want its one", c.name, e.Dependencies)
			}
		}
	}
	all, err := s.LandedEntries(tn.first, nil, page(100, 10))
	fromTrain := map[int64]bool{}
	for _, e := range all {
		fromTrain[e.Seq] = e.FromTrain
	}
	if want := map[int64]bool{1: true, 2: true, 3: false, 4: false, 5: true}; err != nil || !maps.Equal(fromTrain, want) {
		t.Errorf("FromTrain by entry = %v, %v; want %v", fromTrain, err, want)
	}
	got, err := s.LandedEntries(tn.second, nil, page(100, 10))
	checkNames(t, "the other tenant", got, err, name, "a9:t9")

	for _, f := range []LandedFilter{
		{Target: "main", BeforeUpdate: 6, Min: 1},
		{Project: projA, BeforeUpdate: 6, Min: 1},
		{Project: projA, Target: "main", BeforeUpdate: 6},
	} {
		if _, err := s.LandedEntries(tn.first, nil, f); !errors.Is(err, ErrInvalid) {
			t.Errorf("LandedEntries(%+v): %v, want ErrInvalid", f, err)
		}
	}
}
