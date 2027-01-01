package query

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/core"
	"github.com/wangzw/deepflow/internal/train/internal/store"
	"github.com/wangzw/deepflow/internal/train/internal/store/storetest"
)

const (
	projA = ids.ProjectID("00000000-0000-4000-8000-00000000000a")
	projB = ids.ProjectID("00000000-0000-4000-8000-00000000000b")
)

var epoch = time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)

func minutes(n int) time.Time { return epoch.Add(time.Duration(n) * time.Minute) }

func commit(c byte) train.Commit { return train.Commit(strings.Repeat(string(c), 40)) }

func unitOf(seq int64) ids.ItemID {
	return ids.ItemID(fmt.Sprintf("00000000-0000-4000-8000-%012d", seq))
}

func approvalOf(seq int64) ids.ApprovalID {
	return ids.ApprovalID(fmt.Sprintf("00000000-0000-4000-9000-%012d", seq))
}

// fixture is a database migrated by storetest.Open, a store with a change
// sequence, the snapshots seed serves, the queries on them, and contexts of
// two tenants.
type fixture struct {
	t       *testing.T
	db      *gorm.DB
	store   *store.Store
	seq     changeseq.Seq
	snaps   *fakeSnapshots
	queries *Queries
	first   context.Context
	second  context.Context
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	seq := changeseq.New()
	db := storetest.Open(t)
	s, err := store.New(store.Config{DB: db, Seq: seq})
	if err != nil {
		t.Fatalf("store.New: %v", err)
	}
	snaps := &fakeSnapshots{states: map[ids.ProjectID][]core.State{}}
	q, err := New(Config{Store: s, Snapshots: snaps})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return &fixture{
		t: t, db: db, store: s, seq: seq, snaps: snaps, queries: q,
		first:  tenanttest.Enter(t, t.Context(), "tenant-one"),
		second: tenanttest.Enter(t, t.Context(), "tenant-two"),
	}
}

// put writes records of the store's record types in one committed
// transaction in ctx. A period with an end is opened and then closed.
func (f *fixture) put(ctx context.Context, records ...any) {
	f.t.Helper()
	err := f.store.Transact(ctx, func(ctx context.Context, tx *gorm.DB) error {
		for _, r := range records {
			var err error
			switch r := r.(type) {
			case store.TargetRecord:
				err = f.store.PutTarget(ctx, tx, r)
			case store.EntryRecord:
				err = f.store.PutEntry(ctx, tx, r)
			case store.SegmentRecord:
				err = f.store.PutSegment(ctx, tx, r)
			case store.ReportRecord:
				err = f.store.PutReport(ctx, tx, r)
			case store.ActionRecord:
				_, _, err = f.store.AddAction(ctx, tx, r)
			case store.PeriodRecord:
				end := r.EndedAt
				r.EndedAt = time.Time{}
				if _, _, err = f.store.OpenPeriod(ctx, tx, r); err == nil && !end.IsZero() {
					_, err = f.store.ClosePeriod(ctx, tx, r.Project, r.Target, r.Reason, end)
				}
			default:
				err = fmt.Errorf("cannot put %T", r)
			}
			if err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		f.t.Fatalf("put: %v", err)
	}
}

// entry is an unfinished queued entry on main of the unit unitOf(seq).
func entry(project ids.ProjectID, seq int64) store.EntryRecord {
	return store.EntryRecord{
		Project: project, Seq: seq, Unit: unitOf(seq), Approval: approvalOf(seq), Target: "main",
		Priority: train.PriorityNormal, Range: train.CommitRange{From: commit('a'), To: commit('b')},
		Location: fmt.Sprintf("/work/u%d", seq), State: train.EntryQueued,
		StateSince: minutes(0), SubmittedAt: minutes(0),
	}
}

// segment is a segment on main awaiting check whose build started at minute 0.
func segment(project ids.ProjectID, number, entry int64) store.SegmentRecord {
	return store.SegmentRecord{
		Project: project, Number: number, Entry: entry, Target: "main",
		Base: commit('c'), Tip: commit('d'), Branch: fmt.Sprintf("train/%d", number),
		State: train.SegmentAwaitingCheck, BuildStartedAt: minutes(0),
	}
}

// checkEqual reports got and want unless they are deeply equal, comparing
// times with time.Equal.
func checkEqual(t *testing.T, what string, got, want any) {
	t.Helper()
	if !equalDeep(reflect.ValueOf(got), reflect.ValueOf(want)) {
		t.Errorf("%s:\n got %+v\nwant %+v", what, got, want)
	}
}

var timeType = reflect.TypeFor[time.Time]()

func equalDeep(a, b reflect.Value) bool {
	if !a.IsValid() || !b.IsValid() {
		return a.IsValid() == b.IsValid()
	}
	if a.Type() != b.Type() {
		return false
	}
	if a.Type() == timeType {
		return a.Interface().(time.Time).Equal(b.Interface().(time.Time))
	}
	switch a.Kind() {
	case reflect.Pointer, reflect.Interface:
		if a.IsNil() || b.IsNil() {
			return a.IsNil() == b.IsNil()
		}
		return equalDeep(a.Elem(), b.Elem())
	case reflect.Struct:
		for i := range a.NumField() {
			if !equalDeep(a.Field(i), b.Field(i)) {
				return false
			}
		}
		return true
	case reflect.Slice:
		if a.IsNil() != b.IsNil() || a.Len() != b.Len() {
			return false
		}
		for i := range a.Len() {
			if !equalDeep(a.Index(i), b.Index(i)) {
				return false
			}
		}
		return true
	default:
		return reflect.DeepEqual(a.Interface(), b.Interface())
	}
}
