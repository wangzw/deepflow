package store

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/train"
)

// writeCalls lists every method of WriteRepository once, each called with
// arguments that are otherwise acceptable.
var writeCalls = map[string]func(ctx context.Context, r WriteRepository) error{
	"PutParams": func(ctx context.Context, r WriteRepository) error {
		return r.PutParams(ctx, nil, "p", train.DefaultParams())
	},
	"SetPaused": func(ctx context.Context, r WriteRepository) error {
		return r.SetPaused(ctx, nil, "p", time.Unix(1, 0))
	},
	"SetSandbox": func(ctx context.Context, r WriteRepository) error {
		return r.SetSandbox(ctx, nil, "p", nil)
	},
	"AdvanceCounters": func(ctx context.Context, r WriteRepository) error {
		return r.AdvanceCounters(ctx, nil, "p", ones)
	},
	"PutTarget": func(ctx context.Context, r WriteRepository) error {
		return r.PutTarget(ctx, nil, TargetRecord{Project: "p", Target: "main"})
	},
	"PutEntry": func(ctx context.Context, r WriteRepository) error {
		return r.PutEntry(ctx, nil, EntryRecord{Project: "p", Seq: 1})
	},
	"PutSegment": func(ctx context.Context, r WriteRepository) error {
		return r.PutSegment(ctx, nil, SegmentRecord{Project: "p", Number: 1})
	},
	"PutReport": func(ctx context.Context, r WriteRepository) error {
		return r.PutReport(ctx, nil, ReportRecord{Project: "p", Number: 1})
	},
	"AppendEvents": func(ctx context.Context, r WriteRepository) error {
		_, err := r.AppendEvents(ctx, nil, "p", nil)
		return err
	},
	"AddAction": func(ctx context.Context, r WriteRepository) error {
		_, _, err := r.AddAction(ctx, nil, ActionRecord{Project: "p", Key: "k"})
		return err
	},
	"UpdateAction": func(ctx context.Context, r WriteRepository) error {
		_, err := r.UpdateAction(ctx, nil, ActionRecord{Project: "p", Key: "k"})
		return err
	},
	"RenewAction": func(ctx context.Context, r WriteRepository) error {
		_, err := r.RenewAction(ctx, nil, ActionRecord{Project: "p", Key: "k"}, false)
		return err
	},
	"PruneActions": func(ctx context.Context, r WriteRepository) error {
		_, err := r.PruneActions(ctx, nil, "p", time.Unix(1, 0))
		return err
	},
	"OpenPeriod": func(ctx context.Context, r WriteRepository) error {
		_, _, err := r.OpenPeriod(ctx, nil, PeriodRecord{Project: "p"})
		return err
	},
	"ClosePeriod": func(ctx context.Context, r WriteRepository) error {
		_, err := r.ClosePeriod(ctx, nil, "p", "", "paused", time.Unix(1, 0))
		return err
	},
	"PutBaseCheck": func(ctx context.Context, r WriteRepository) error {
		_, _, err := r.PutBaseCheck(ctx, nil, BaseCheckRecord{Project: "p"})
		return err
	},
}

// readNames lists the methods of ReadRepository and the three that
// Repository adds to the reads and writes.
var (
	readNames = []string{
		"Project", "Projects", "Targets", "Entries", "Segments", "Reports", "Events", "Actions", "Periods",
		"BaseCheck", "BaseChecks", "ReadOnly", "LandedEntries",
		"EntryPage", "SegmentPage", "ReportPage", "ActionPage", "EventPage", "PeriodPage", "BaseCheckPage",
	}
	otherNames = []string{"Transact", "ChangeSeq", "WaitChange"}
)

func methodNames(t reflect.Type) []string {
	names := make([]string, 0, t.NumMethod())
	for i := range t.NumMethod() {
		names = append(names, t.Method(i).Name)
	}
	slices.Sort(names)
	return names
}

func TestEveryWriteNeedsTransact(t *testing.T) {
	s, tn := openSeqStore(t)
	var repo Repository = s

	var listed []string
	listed = append(listed, readNames...)
	listed = append(listed, otherNames...)
	for name := range writeCalls {
		listed = append(listed, name)
	}
	slices.Sort(listed)
	if got := methodNames(reflect.TypeFor[Repository]()); !slices.Equal(got, listed) {
		t.Errorf("Repository has methods %v, the test lists %v; list a new method as a read, a write or another", got, listed)
	}
	var writes []string
	for name := range writeCalls {
		writes = append(writes, name)
	}
	slices.Sort(writes)
	if got := methodNames(reflect.TypeFor[WriteRepository]()); !slices.Equal(got, writes) {
		t.Errorf("WriteRepository has methods %v, the test lists %v", got, writes)
	}
	if got, want := methodNames(reflect.TypeFor[ReadRepository]()), func() []string {
		names := slices.Clone(readNames)
		slices.Sort(names)
		return names
	}(); !slices.Equal(got, want) {
		t.Errorf("ReadRepository has methods %v, the test lists %v", got, want)
	}

	for name, call := range writeCalls {
		if err := call(tn.first, repo); !errors.Is(err, ErrOutsideTransact) {
			t.Errorf("%s with a plain tenant context: %v, want ErrOutsideTransact", name, err)
		}
	}
	if n := rowCount(t, tn, tableProjects); n != 0 {
		t.Errorf("train_projects has %d rows after refused writes, want 0", n)
	}
}

func rowCount(t *testing.T, tn tenants, table string) int64 {
	t.Helper()
	var n int64
	if err := tn.db.WithContext(tn.first).Table(table).Count(&n).Error; err != nil {
		t.Fatalf("count %s: %v", table, err)
	}
	return n
}
