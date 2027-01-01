package intake_test

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/intake"
)

var (
	_ intake.DigestLedger    = (*digestFakeLedger)(nil)
	_ intake.DigestAnomalies = (*digestFakeAnomalies)(nil)
	_ intake.DigestControls  = (*digestFakeControls)(nil)
)

// digestFakeCall is one call a digest source fake received.
type digestFakeCall struct {
	Method  string
	Tx      *gorm.DB
	After   uint64
	UpTo    uint64
	Project ids.ProjectID
	Limit   int
}

// digestFakeSource keeps the changes of one source in memory, ascending by
// position, answers (after, upTo] queries, fails every call with a programmed
// error and records every call.
type digestFakeSource[C any] struct {
	mu      sync.Mutex
	pos     func(C) uint64
	changes []C
	err     error
	page    int
	log     []digestFakeCall
}

// shortPages makes the source return at most n changes per call, whatever the
// limit, as the ports allow.
func (s *digestFakeSource[C]) shortPages(n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.page = n
}

func (s *digestFakeSource[C]) add(cs ...C) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.changes = append(s.changes, cs...)
	slices.SortStableFunc(s.changes, func(a, b C) int { return cmp.Compare(s.pos(a), s.pos(b)) })
}

func (s *digestFakeSource[C]) fail(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.err = err
}

func (s *digestFakeSource[C]) calls() []digestFakeCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.log)
}

func (s *digestFakeSource[C]) tail(method string, tx *gorm.DB) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.log = append(s.log, digestFakeCall{Method: method, Tx: tx})
	if s.err != nil {
		return 0, s.err
	}
	if len(s.changes) == 0 {
		return 0, nil
	}
	return s.pos(s.changes[len(s.changes)-1]), nil
}

func (s *digestFakeSource[C]) between(call digestFakeCall, keep func(C) bool) ([]C, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.log = append(s.log, call)
	if s.err != nil {
		return nil, s.err
	}
	if call.Limit <= 0 {
		return nil, fmt.Errorf("digest fake: limit %d is not positive", call.Limit)
	}
	limit := call.Limit
	if s.page > 0 {
		limit = min(limit, s.page)
	}
	var out []C
	for _, c := range s.changes {
		if p := s.pos(c); p > call.After && p <= call.UpTo && keep(c) {
			out = append(out, c)
			if len(out) == limit {
				break
			}
		}
	}
	return out, nil
}

// digestFakeLedger is a DigestLedger over pending changes kept in memory; a
// non-empty project keeps only that project's changes.
type digestFakeLedger struct {
	digestFakeSource[intake.PendingChange]
}

func newDigestFakeLedger() *digestFakeLedger {
	return &digestFakeLedger{digestFakeSource[intake.PendingChange]{pos: func(c intake.PendingChange) uint64 { return c.Pos }}}
}

func (l *digestFakeLedger) PendingTail(_ context.Context, tx *gorm.DB) (uint64, error) {
	return l.tail("PendingTail", tx)
}

func (l *digestFakeLedger) PendingChanges(_ context.Context, tx *gorm.DB, after, upTo uint64, project ids.ProjectID, limit int) ([]intake.PendingChange, error) {
	call := digestFakeCall{Method: "PendingChanges", Tx: tx, After: after, UpTo: upTo, Project: project, Limit: limit}
	return l.between(call, func(c intake.PendingChange) bool { return project == "" || c.Project == project })
}

// digestFakeAnomalies is a DigestAnomalies over anomaly changes kept in
// memory.
type digestFakeAnomalies struct {
	digestFakeSource[intake.AnomalyChange]
}

func newDigestFakeAnomalies() *digestFakeAnomalies {
	return &digestFakeAnomalies{digestFakeSource[intake.AnomalyChange]{pos: func(c intake.AnomalyChange) uint64 { return c.Pos }}}
}

func (a *digestFakeAnomalies) AnomalyTail(_ context.Context, tx *gorm.DB) (uint64, error) {
	return a.tail("AnomalyTail", tx)
}

func (a *digestFakeAnomalies) AnomalyChanges(_ context.Context, tx *gorm.DB, after, upTo uint64, limit int) ([]intake.AnomalyChange, error) {
	call := digestFakeCall{Method: "AnomalyChanges", Tx: tx, After: after, UpTo: upTo, Limit: limit}
	return a.between(call, func(intake.AnomalyChange) bool { return true })
}

// digestFakeControls is a DigestControls over control changes kept in
// memory.
type digestFakeControls struct {
	digestFakeSource[intake.ControlChange]
}

func newDigestFakeControls() *digestFakeControls {
	return &digestFakeControls{digestFakeSource[intake.ControlChange]{pos: func(c intake.ControlChange) uint64 { return c.Pos }}}
}

func (c *digestFakeControls) ControlTail(_ context.Context, tx *gorm.DB) (uint64, error) {
	return c.tail("ControlTail", tx)
}

func (c *digestFakeControls) ControlChanges(_ context.Context, tx *gorm.DB, after, upTo uint64, limit int) ([]intake.ControlChange, error) {
	call := digestFakeCall{Method: "ControlChanges", Tx: tx, After: after, UpTo: upTo, Limit: limit}
	return c.between(call, func(intake.ControlChange) bool { return true })
}

// TestDigestFakesAnswerBetweenPositions checks that the digest source fakes
// answer (after, upTo] queries in position order up to the limit, filter the
// ledger by project, report their tail, fail when programmed and record the
// transaction of every call.
func TestDigestFakesAnswerBetweenPositions(t *testing.T) {
	ctx := context.Background()
	tx := &gorm.DB{}
	const p1, p2 ids.ProjectID = "p1", "p2"

	ledger := newDigestFakeLedger()
	if n, err := ledger.PendingTail(ctx, tx); n != 0 || err != nil {
		t.Fatalf("empty PendingTail = %d, %v; want 0", n, err)
	}
	ledger.add(
		intake.PendingChange{Pos: 4, Project: p1},
		intake.PendingChange{Pos: 1, Project: p1},
		intake.PendingChange{Pos: 3, Project: p2},
		intake.PendingChange{Pos: 2, Project: p1},
	)
	pos := func(cs []intake.PendingChange) []uint64 {
		var out []uint64
		for _, c := range cs {
			out = append(out, c.Pos)
		}
		return out
	}
	for _, tc := range []struct {
		after, upTo uint64
		project     ids.ProjectID
		limit       int
		want        []uint64
	}{
		{0, 4, "", 10, []uint64{1, 2, 3, 4}},
		{1, 3, "", 10, []uint64{2, 3}},
		{0, 4, p1, 10, []uint64{1, 2, 4}},
		{0, 4, "", 2, []uint64{1, 2}},
		{4, 9, "", 10, nil},
	} {
		got, err := ledger.PendingChanges(ctx, tx, tc.after, tc.upTo, tc.project, tc.limit)
		if err != nil || !slices.Equal(pos(got), tc.want) {
			t.Errorf("PendingChanges(%d, %d, %q, %d) = %v, %v; want %v", tc.after, tc.upTo, tc.project, tc.limit, pos(got), err, tc.want)
		}
	}
	if _, err := ledger.PendingChanges(ctx, tx, 0, 4, "", 0); err == nil {
		t.Error("PendingChanges with limit 0 succeeded")
	}
	if n, err := ledger.PendingTail(ctx, tx); n != 4 || err != nil {
		t.Errorf("PendingTail = %d, %v; want 4", n, err)
	}

	anomalies := newDigestFakeAnomalies()
	anomalies.add(intake.AnomalyChange{Pos: 7, Key: "k7"}, intake.AnomalyChange{Pos: 5, Key: "k5"})
	if got, err := anomalies.AnomalyChanges(ctx, tx, 5, 7, 10); err != nil || len(got) != 1 || got[0].Key != "k7" {
		t.Errorf("AnomalyChanges(5, 7) = %+v, %v; want k7 only", got, err)
	}
	if n, err := anomalies.AnomalyTail(ctx, tx); n != 7 || err != nil {
		t.Errorf("AnomalyTail = %d, %v; want 7", n, err)
	}

	controls := newDigestFakeControls()
	controls.add(intake.ControlChange{Pos: 2, Key: "c2"})
	boom := errors.New("boom")
	controls.fail(boom)
	if _, err := controls.ControlTail(ctx, tx); !errors.Is(err, boom) {
		t.Errorf("failing ControlTail = %v; want %v", err, boom)
	}
	if _, err := controls.ControlChanges(ctx, tx, 0, 2, 10); !errors.Is(err, boom) {
		t.Errorf("failing ControlChanges = %v; want %v", err, boom)
	}

	wantControls := []digestFakeCall{
		{Method: "ControlTail", Tx: tx},
		{Method: "ControlChanges", Tx: tx, UpTo: 2, Limit: 10},
	}
	if got := controls.calls(); !slices.Equal(got, wantControls) {
		t.Errorf("control calls = %+v; want %+v", got, wantControls)
	}
	for _, c := range slices.Concat(ledger.calls(), anomalies.calls()) {
		if c.Tx != tx {
			t.Errorf("%s received tx %p; want %p", c.Method, c.Tx, tx)
		}
	}
	if got := ledger.calls(); len(got) != 8 || got[3].Project != p1 {
		t.Errorf("ledger calls = %+v; want 8 with the project of the third query", got)
	}
}
