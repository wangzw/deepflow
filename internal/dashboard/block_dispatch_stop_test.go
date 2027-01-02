package dashboard

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

var _ DispatchStopsPort = (*fakeDispatchStops)(nil)

// fakeDispatchStops is a DispatchStopsPort returning its facts as they are,
// whatever project was asked for, so that a test can see a careless port.
type fakeDispatchStops struct {
	fakeLabelLog
	facts []DispatchStopFact
}

func (f *fakeDispatchStops) DispatchStops(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]DispatchStopFact, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.begin(ctx, tx, []string{string(project)}); err != nil {
		return nil, err
	}
	return slices.Clone(f.facts), nil
}

func stopFacts() []DispatchStopFact {
	t0 := time.Date(2026, 5, 1, 8, 0, 0, 0, time.UTC)
	retry := func(d time.Duration) *time.Time { r := t0.Add(d); return &r }
	return []DispatchStopFact{
		{Project: "p2", Reason: DispatchStopUsageLimit, Since: t0.Add(2 * time.Hour), RetryAt: retry(5 * time.Hour)},
		{Project: "p1", Reason: DispatchStopLoginExpired, Since: t0.Add(time.Hour)},
		{Project: "p3", Reason: DispatchStopUsageLimit, Since: t0.Add(time.Hour), RetryAt: retry(4 * time.Hour)},
		{Project: "p1", Reason: DispatchStopUsageLimit, Since: t0.Add(time.Hour), RetryAt: retry(6 * time.Hour)},
	}
}

func TestDispatchStopGroupsByReason(t *testing.T) {
	ctx := inTenant(t)
	port := &fakeDispatchStops{facts: stopFacts()}
	r, err := newDispatchStopReader(sqlitetest.Open(t).DB(), port)
	if err != nil {
		t.Fatalf("newDispatchStopReader: %v", err)
	}
	v, err := r.Read(ctx, nil, ReadRequest{})
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	t0 := time.Date(2026, 5, 1, 8, 0, 0, 0, time.UTC)
	at := func(d time.Duration) time.Time { return t0.Add(d) }
	atp := func(d time.Duration) *time.Time { x := at(d); return &x }
	want := DispatchStopBlock{Reasons: []DispatchStop{
		{Reason: DispatchStopLoginExpired, Since: at(time.Hour), Projects: []DispatchStopProject{
			{Project: "p1", Since: at(time.Hour)},
		}},
		{Reason: DispatchStopUsageLimit, Since: at(time.Hour), NextRetry: atp(4 * time.Hour), Projects: []DispatchStopProject{
			{Project: "p1", Since: at(time.Hour), NextRetry: atp(6 * time.Hour)},
			{Project: "p3", Since: at(time.Hour), NextRetry: atp(4 * time.Hour)},
			{Project: "p2", Since: at(2 * time.Hour), NextRetry: atp(5 * time.Hour)},
		}},
	}}
	if got := v.(DispatchStopBlock); !reflect.DeepEqual(got, want) {
		t.Errorf("Read = %+v, want %+v", got, want)
	}

	tie := []DispatchStopFact{
		{Project: "p1", Reason: DispatchStopSandboxBackend, Since: t0},
		{Project: "p1", Reason: DispatchStopPlatformToken, Since: t0},
	}
	port.facts = tie
	v, err = r.Read(ctx, nil, ReadRequest{})
	if err != nil {
		t.Fatalf("Read ties: %v", err)
	}
	var order []DispatchStopReason
	for _, s := range v.(DispatchStopBlock).Reasons {
		order = append(order, s.Reason)
	}
	if !reflect.DeepEqual(order, []DispatchStopReason{DispatchStopPlatformToken, DispatchStopSandboxBackend}) {
		t.Errorf("reasons with equal since are ordered %v, want the fixed reason order", order)
	}

	port.facts = nil
	v, err = r.Read(ctx, nil, ReadRequest{})
	if err != nil {
		t.Fatalf("Read none: %v", err)
	}
	if got := v.(DispatchStopBlock).Reasons; got == nil || len(got) != 0 {
		t.Errorf("no stops gives %#v, want an empty list", got)
	}

	boom := errors.New("boom")
	port.fail = boom
	if _, err := r.Read(ctx, nil, ReadRequest{}); !errors.Is(err, boom) || !strings.Contains(err.Error(), "dispatch_stop") {
		t.Errorf("failed port: error %v, want one wrapping boom and naming the block", err)
	}

	checkReaderContract(t, BlockDispatchStop, ReadRequest{},
		func(t *testing.T, db *gorm.DB, reversed bool) (BlockReader, func() []*gorm.DB) {
			p := &fakeDispatchStops{facts: stopFacts()}
			if reversed {
				slices.Reverse(p.facts)
			}
			r, err := newDispatchStopReader(db, p)
			if err != nil {
				t.Fatalf("newDispatchStopReader: %v", err)
			}
			return r, func() []*gorm.DB {
				var txs []*gorm.DB
				for _, c := range p.calls() {
					txs = append(txs, c.Tx)
				}
				return txs
			}
		})
}

func TestDispatchStopNarrowsToProject(t *testing.T) {
	ctx := inTenant(t)
	port := &fakeDispatchStops{facts: stopFacts()}
	r, err := newDispatchStopReader(sqlitetest.Open(t).DB(), port)
	if err != nil {
		t.Fatalf("newDispatchStopReader: %v", err)
	}
	v, err := r.Read(ctx, nil, ReadRequest{Project: "p3"})
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	got := v.(DispatchStopBlock).Reasons
	if len(got) != 1 || got[0].Reason != DispatchStopUsageLimit || len(got[0].Projects) != 1 || got[0].Projects[0].Project != "p3" {
		t.Errorf("Read(p3) = %+v, want only p3's usage-limit stop", got)
	}
	if got[0].NextRetry == nil || !got[0].NextRetry.Equal(*got[0].Projects[0].NextRetry) {
		t.Errorf("reason retry %v, want p3's retry %v", got[0].NextRetry, got[0].Projects[0].NextRetry)
	}
	if _, err := r.Read(ctx, nil, ReadRequest{}); err != nil {
		t.Fatalf("Read all: %v", err)
	}
	calls := port.calls()
	if len(calls) != 2 || calls[0].Args[0][0] != "p3" || calls[1].Args[0][0] != "" {
		t.Errorf("port calls %+v, want the project p3 and then none", calls)
	}
}

func TestDispatchStopRefusesUnknownReason(t *testing.T) {
	ctx := inTenant(t)
	port := &fakeDispatchStops{facts: []DispatchStopFact{
		{Project: "p1", Reason: DispatchStopUsageLimit, Since: time.Date(2026, 5, 1, 8, 0, 0, 0, time.UTC)},
		{Project: "p1", Reason: "mystery-stop", Since: time.Date(2026, 5, 1, 8, 0, 0, 0, time.UTC)},
	}}
	r, err := newDispatchStopReader(sqlitetest.Open(t).DB(), port)
	if err != nil {
		t.Fatalf("newDispatchStopReader: %v", err)
	}
	v, err := r.Read(ctx, nil, ReadRequest{})
	if err == nil || strings.Contains(err.Error(), "mystery-stop") || !strings.Contains(err.Error(), "dispatch_stop") || v != nil {
		t.Errorf("Read = %v, %v; want no block and an error naming the block and not the reason", v, err)
	}
}

func TestDispatchStopReaderRequiresParts(t *testing.T) {
	_, err := newDispatchStopReader(nil, nil)
	if err == nil || !strings.Contains(err.Error(), "nil db") || !strings.Contains(err.Error(), "nil stops") {
		t.Errorf("newDispatchStopReader(nil, nil) error = %v, want both nil arguments named", err)
	}
	if _, err := newDispatchStopReader(sqlitetest.Open(t).DB(), &fakeDispatchStops{}); err != nil {
		t.Errorf("newDispatchStopReader with parts: %v", err)
	}
}
