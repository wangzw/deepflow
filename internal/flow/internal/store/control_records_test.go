package store

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// TestControlRecordLog checks that control records get the tenant's positions
// from 1 in commit order, that the reads return them in pages with the last
// position, the tail and the last record of a control, that a record without
// a required field, with a Result that is not JSON or for a control that has
// no result is refused, and that another tenant sees none.
func TestControlRecordLog(t *testing.T) {
	tn := openTenants(t)
	s := newSeqStore(t, tn.db)
	conversation := ids.New[ids.ConversationID]()
	for _, id := range []ids.IdempotencyKey{"res-a", "res-b"} {
		if _, _, err := addIn(tn.first, s, s.AddControlResult, ControlResult{
			ID: id, Project: projectA, Kind: "pause", CreatedAt: at(1), UpdatedAt: at(1),
		}); err != nil {
			t.Fatalf("AddControlResult %s: %v", id, err)
		}
	}
	record := func(control ids.IdempotencyKey, kind, outcome string, minute int) ControlRecord {
		return ControlRecord{
			Control: control, Project: projectA, Conversation: conversation, ControlKind: "pause", Kind: kind,
			Target: string(projectA), Outcome: outcome, Reason: "why", Result: json.RawMessage(`{"n":` + string(rune('0'+minute)) + `}`),
			At: at(minute),
		}
	}
	add := func(ctx context.Context, r ControlRecord) (ControlRecord, error) {
		return inTx(ctx, s, func(ctx context.Context, tx *gorm.DB) (ControlRecord, error) { return s.AddControlRecord(ctx, tx, r) })
	}

	if tail, err := s.ControlRecordTail(tn.first, nil); err != nil || tail != 0 {
		t.Errorf("ControlRecordTail without records: %d, %v; want 0", tail, err)
	}
	if recs, last, err := s.ControlRecordsAfter(tn.first, nil, 0, 10); err != nil || len(recs) != 0 || last != 0 {
		t.Errorf("ControlRecordsAfter without records: %v, %d, %v; want none and 0", recs, last, err)
	}
	var want []ControlRecord
	for i, r := range []ControlRecord{
		record("res-a", "recorded", "pending", 1), record("res-b", "recorded", "pending", 2), record("res-a", "resulted", "applied", 3),
	} {
		got, err := add(tn.first, r)
		r.Position = int64(i) + 1
		if err != nil || !sameRecord(got, r) {
			t.Fatalf("AddControlRecord %d: %+v, %v; want %+v", i+1, got, err, r)
		}
		want = append(want, r)
	}

	if tail, err := s.ControlRecordTail(tn.first, nil); err != nil || tail != 3 {
		t.Errorf("ControlRecordTail: %d, %v; want 3", tail, err)
	}
	for _, c := range []struct {
		name         string
		after, limit int
		want         []ControlRecord
		last         int64
	}{
		{"the first page", 0, 2, want[:2], 2},
		{"the next page", 2, 2, want[2:], 3},
		{"all of them", 0, 10, want, 3},
		{"past the tail", 3, 10, nil, 3},
		{"beyond the tail", 7, 10, nil, 7},
	} {
		got, last, err := s.ControlRecordsAfter(tn.first, nil, int64(c.after), c.limit)
		if err != nil || last != c.last || !sameRecord(got, c.want) {
			t.Errorf("ControlRecordsAfter %s: %+v, %d, %v; want %+v, %d", c.name, got, last, err, c.want, c.last)
		}
	}
	if _, _, err := s.ControlRecordsAfter(tn.first, nil, 0, 0); !errors.Is(err, ErrInvalid) {
		t.Errorf("ControlRecordsAfter with limit 0: %v, want ErrInvalid", err)
	}
	for _, c := range []struct {
		control ids.IdempotencyKey
		want    *ControlRecord
	}{{"res-a", &want[2]}, {"res-b", &want[1]}, {"res-x", nil}} {
		got, ok, err := s.LastControlRecord(tn.first, nil, c.control)
		switch {
		case err != nil || ok != (c.want != nil):
			t.Errorf("LastControlRecord %s: %+v, %t, %v; want found %t", c.control, got, ok, err, c.want != nil)
		case c.want != nil && !sameRecord(got, *c.want):
			t.Errorf("LastControlRecord %s: %+v; want %+v", c.control, got, *c.want)
		}
	}

	valid := record("res-a", "resulted", "applied", 4)
	for _, c := range []struct {
		name   string
		mutate func(*ControlRecord)
		want   error
	}{
		{"no Control", func(r *ControlRecord) { r.Control = "" }, ErrInvalid},
		{"no ControlKind", func(r *ControlRecord) { r.ControlKind = "" }, ErrInvalid},
		{"no Kind", func(r *ControlRecord) { r.Kind = "" }, ErrInvalid},
		{"no Target", func(r *ControlRecord) { r.Target = "" }, ErrInvalid},
		{"no Outcome", func(r *ControlRecord) { r.Outcome = "" }, ErrInvalid},
		{"no At", func(r *ControlRecord) { r.At = time.Time{} }, ErrInvalid},
		{"a Result that is not JSON", func(r *ControlRecord) { r.Result = json.RawMessage("{") }, ErrInvalid},
		{"a control never recorded", func(r *ControlRecord) { r.Control = "res-x" }, ErrNotFound},
	} {
		r := valid
		c.mutate(&r)
		if _, err := add(tn.first, r); !errors.Is(err, c.want) {
			t.Errorf("AddControlRecord with %s: %v, want %v", c.name, err, c.want)
		}
	}
	if tail, err := s.ControlRecordTail(tn.first, nil); err != nil || tail != 3 {
		t.Errorf("ControlRecordTail after the refusals: %d, %v; want 3", tail, err)
	}
	checkSeq(t, "after three records and the refusals", s, 5)

	if _, err := add(tn.second, valid); !errors.Is(err, ErrNotFound) {
		t.Errorf("AddControlRecord in a tenant without the control: %v, want ErrNotFound", err)
	}
	if tail, err := s.ControlRecordTail(tn.second, nil); err != nil || tail != 0 {
		t.Errorf("ControlRecordTail in another tenant: %d, %v; want 0", tail, err)
	}
	if recs, _, err := s.ControlRecordsAfter(tn.second, nil, 0, 10); err != nil || len(recs) != 0 {
		t.Errorf("ControlRecordsAfter in another tenant: %v, %v; want none", recs, err)
	}
	if _, ok, err := s.LastControlRecord(tn.second, nil, "res-a"); err != nil || ok {
		t.Errorf("LastControlRecord in another tenant: %t, %v; want none", ok, err)
	}
	if _, _, err := addIn(tn.second, s, s.AddControlResult, ControlResult{ID: "res-a", Kind: "pause", CreatedAt: at(1), UpdatedAt: at(1)}); err != nil {
		t.Fatalf("AddControlResult in the other tenant: %v", err)
	}
	if got, err := add(tn.second, valid); err != nil || got.Position != 1 {
		t.Errorf("AddControlRecord in the other tenant: position %d, %v; want 1", got.Position, err)
	}
}

// TestControlRecordPositionsKeepCommitOrder checks that a record added in a
// transaction that rolls back leaves no gap and gives its position to the
// next one.
func TestControlRecordPositionsKeepCommitOrder(t *testing.T) {
	tn := openTenants(t)
	s := newSeqStore(t, tn.db)
	if _, _, err := addIn(tn.first, s, s.AddControlResult, ControlResult{ID: "res-a", Kind: "pause", CreatedAt: at(1), UpdatedAt: at(1)}); err != nil {
		t.Fatalf("AddControlResult: %v", err)
	}
	r := ControlRecord{Control: "res-a", ControlKind: "pause", Kind: "recorded", Target: "t", Outcome: "pending", At: at(1)}
	errRollBack := errors.New("roll back")
	err := s.Transact(tn.first, func(ctx context.Context, tx *gorm.DB) error {
		if _, err := s.AddControlRecord(ctx, tx, r); err != nil {
			return err
		}
		return errRollBack
	})
	if !errors.Is(err, errRollBack) {
		t.Fatalf("Transact: %v, want the rollback error", err)
	}
	got, err := inTx(tn.first, s, func(ctx context.Context, tx *gorm.DB) (ControlRecord, error) { return s.AddControlRecord(ctx, tx, r) })
	if err != nil || got.Position != 1 {
		t.Errorf("AddControlRecord after a rollback: position %d, %v; want 1", got.Position, err)
	}
	if tail, err := s.ControlRecordTail(tn.first, nil); err != nil || tail != 1 {
		t.Errorf("ControlRecordTail: %d, %v; want 1", tail, err)
	}
}
