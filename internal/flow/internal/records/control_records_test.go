package records_test

import (
	"context"
	"errors"
	"testing"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/internal/records"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
)

const (
	conversation ids.ConversationID = "00000000-0000-0000-0000-000000000001"
	registered   ids.ProjectID      = "00000000-0000-0000-0000-0000000000a1"
)

// addControl stores a pending control result of c, as a call does, and
// returns its identifier.
func (r rig) addControl(id ids.IdempotencyKey, c flow.Control) ids.IdempotencyKey {
	r.t.Helper()
	raw, err := flow.EncodeControl(c)
	if err != nil {
		r.t.Fatalf("EncodeControl: %v", err)
	}
	if err := r.tx(func(ctx context.Context, tx *gorm.DB) error {
		_, _, err := r.s.AddControlResult(ctx, tx, store.ControlResult{
			ID: id, Project: registered, Conversation: conversation, Words: "words", Kind: string(c.Kind()), Request: raw,
			Step: records.StepRecorded, Outcome: string(flow.OutcomePending), CreatedAt: at(1), UpdatedAt: at(1),
		})
		return err
	}); err != nil {
		r.t.Fatalf("AddControlResult: %v", err)
	}
	return id
}

// record calls RecordControl in a write transaction and returns whether it
// appended.
func (r rig) record(id ids.IdempotencyKey, n int) (bool, error) {
	var added bool
	err := r.tx(func(ctx context.Context, tx *gorm.DB) (err error) {
		added, err = records.RecordControl(ctx, tx, r.s, id, at(n))
		return err
	})
	return added, err
}

func (r rig) log() []store.ControlRecord {
	r.t.Helper()
	got, _, err := r.s.ControlRecordsAfter(r.ctx, nil, 0, 100)
	if err != nil {
		r.t.Fatalf("ControlRecordsAfter: %v", err)
	}
	return got
}

// convert maps a stored record to the record of the stream, as the reads of
// the service do.
func convert(t *testing.T, s store.ControlRecord) flow.ControlRecord {
	t.Helper()
	detail, err := records.DecodeControlDetail(flow.ControlKind(s.ControlKind), s.Result)
	if err != nil {
		t.Fatalf("DecodeControlDetail: %v", err)
	}
	rec := flow.ControlRecord{
		Pos: uint64(s.Position), Kind: flow.ControlRecordKind(s.Kind), ID: s.Control, Conversation: s.Conversation,
		Project: s.Project, Control: flow.ControlKind(s.ControlKind), Target: s.Target,
		Outcome: flow.ControlOutcome(s.Outcome), Reason: s.Reason, Detail: detail, At: s.At,
	}
	if d, ok := detail.(flow.TellDetail); ok {
		rec.Tell = d.Outcome
	}
	return rec
}

func (r rig) setResult(id ids.IdempotencyKey, reply flow.ControlReply, n int) {
	r.t.Helper()
	r.apply(at(n), core.ControlResultWrite{Control: id, Reply: reply})
}

// TestRecordControl checks which changes of a control result become a record:
// a pending control is recorded once, a tell only from its first outcome, a
// later change of outcome, reason or detail is a resulted record, and nothing
// else is.
func TestRecordControl(t *testing.T) {
	t.Run("pending control", func(t *testing.T) {
		r := open(t)
		id := r.addControl("conv-a:submit", flow.SubmitRequirement{Project: project, Statement: "s"})
		if added, err := r.record(id, 2); err != nil || !added {
			t.Fatalf("first call: %v, %v; want a record appended", added, err)
		}
		if added, err := r.record(id, 3); err != nil || added {
			t.Errorf("unchanged control: %v, %v; want nothing appended", added, err)
		}
		got := r.log()
		if len(got) != 1 || got[0].Kind != string(flow.ControlRecordRecorded) || got[0].Outcome != string(flow.OutcomePending) ||
			got[0].Target != string(project) || got[0].Control != id || got[0].At != at(2) {
			t.Fatalf("log = %+v, want one pending recorded record of the project", got)
		}
	})
	t.Run("results", func(t *testing.T) {
		r := open(t)
		id := r.addControl("conv-a:submit", flow.SubmitRequirement{Project: project, Statement: "s"})
		if _, err := r.record(id, 2); err != nil {
			t.Fatal(err)
		}
		applied := flow.ControlReply{Outcome: flow.OutcomeApplied, Detail: flow.SubmitRequirementDetail{Requirement: "req-a"}}
		r.setResult(id, applied, 3)
		var kinds []string
		for _, rec := range r.log() {
			kinds = append(kinds, rec.Kind)
		}
		if len(kinds) != 2 || kinds[1] != string(flow.ControlRecordResulted) {
			t.Fatalf("kinds after the result = %v, want recorded then resulted", kinds)
		}
		if added, err := r.record(id, 4); err != nil || added {
			t.Errorf("unchanged result: %v, %v; want nothing", added, err)
		}
		changed := flow.ControlReply{Outcome: flow.OutcomeApplied, Detail: flow.SubmitRequirementDetail{Requirement: "req-b"}}
		r.setResult(id, changed, 5)
		if got := r.log(); len(got) != 3 || got[2].Kind != string(flow.ControlRecordResulted) {
			t.Errorf("a changed detail gave %d records, want 3 with a resulted last", len(got))
		}
		refused := flow.ControlReply{Outcome: flow.OutcomeNotApplied, Reason: "gone"}
		r.setResult(id, refused, 6)
		if got := r.log(); len(got) != 4 || got[3].Outcome != string(flow.OutcomeNotApplied) || got[3].Reason != "gone" {
			t.Errorf("a changed outcome and reason gave %+v, want a fourth record", got)
		}
		if err := r.write(core.ControlResultWrite{Control: id, Reply: flow.ControlReply{Outcome: flow.OutcomePending}}, at(7)); err != nil {
			t.Fatalf("pending write: %v", err)
		}
		if got := r.log(); len(got) != 4 {
			t.Errorf("a pending write after a final one gave %d records, want 4", len(got))
		}
	})
	t.Run("tell", func(t *testing.T) {
		r := open(t)
		id := r.addControl("conv-a:tell", flow.TellSession{Session: "session-a", Text: "hi"})
		if added, err := r.record(id, 2); err != nil || added {
			t.Fatalf("pending tell: %v, %v; want no record", added, err)
		}
		r.setResult(id, flow.ControlReply{Outcome: flow.OutcomeApplied, Detail: flow.TellDetail{Outcome: flow.TellHandedToEngine}}, 3)
		got := r.log()
		if len(got) != 1 || got[0].Kind != string(flow.ControlRecordRecorded) || got[0].Target != "session-a" {
			t.Fatalf("log after the first outcome = %+v, want one recorded record", got)
		}
		r.setResult(id, flow.ControlReply{Outcome: flow.OutcomeApplied, Detail: flow.TellDetail{Outcome: flow.TellDelivered}}, 4)
		if got = r.log(); len(got) != 2 || got[1].Kind != string(flow.ControlRecordResulted) {
			t.Fatalf("log after the delivery = %+v, want a resulted record", got)
		}
		for _, rec := range got {
			if err := convert(t, rec).Validate(); err != nil {
				t.Errorf("record %d: %v", rec.Position, err)
			}
		}
	})
	t.Run("refusal", func(t *testing.T) {
		r := open(t)
		id := r.addControl("conv-a:halt", flow.HaltUnit{Unit: "unit-a"})
		r.setResult(id, flow.ControlReply{Outcome: flow.OutcomeNotApplied, Reason: "no such unit"}, 2)
		got := r.log()
		if len(got) != 1 || got[0].Kind != string(flow.ControlRecordRecorded) || got[0].Reason != "no such unit" {
			t.Fatalf("log = %+v, want one recorded refusal", got)
		}
		if err := convert(t, got[0]).Validate(); err != nil {
			t.Errorf("Validate: %v", err)
		}
	})
	t.Run("errors", func(t *testing.T) {
		r := open(t)
		if _, err := r.record("conv-a:none", 2); !errors.Is(err, store.ErrNotFound) {
			t.Errorf("unknown control: %v, want ErrNotFound", err)
		}
		id := r.addControl("conv-a:bad", flow.HoldItem{Item: "item-a"})
		if err := r.tx(func(ctx context.Context, tx *gorm.DB) error {
			c, err := r.s.ControlResult(ctx, tx, id)
			if err != nil {
				return err
			}
			c.Request = []byte(`{"kind":"hold-item","payload":{"nope":1}}`)
			_, err = r.s.PutControlResult(ctx, tx, c)
			return err
		}); err != nil {
			t.Fatalf("PutControlResult: %v", err)
		}
		if _, err := r.record(id, 2); !errors.Is(err, core.ErrInvalid) {
			t.Errorf("request that does not decode: %v, want ErrInvalid", err)
		}
	})
}
