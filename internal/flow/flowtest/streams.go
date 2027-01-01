package flowtest

import (
	"context"
	"fmt"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
)

// appendRecordLocked writes a record of kind k for c with c's current
// outcome, at the next position. The record must pass Validate, and nothing
// is written when it does not.
func (f *Fake) appendRecordLocked(k flow.ControlRecordKind, id ids.IdempotencyKey, c *control, at time.Time) error {
	r := flow.ControlRecord{
		Pos: uint64(len(f.records)) + 1, Kind: k, ID: id, Conversation: c.request.Conversation,
		Project: c.project, Control: c.kind, Target: c.target, Outcome: c.reply.Outcome,
		Reason: c.reply.Reason, Detail: c.reply.Detail, At: at,
	}
	if d, ok := c.reply.Detail.(flow.TellDetail); ok {
		r.Tell = d.Outcome
	}
	if err := r.Validate(); err != nil {
		return err
	}
	f.records = append(f.records, r)
	f.bumpLocked()
	return nil
}

// Result records a result that came after the call of control id returned:
// reply becomes the control's current outcome and one
// flow.ControlRecordResulted is appended to the control-record stream. The
// reply must pass flow.ControlReply.Validate for the control's kind and must
// not be flow.OutcomePending. An id never called is flow.ErrUnknownControl.
func (f *Fake) Result(id ids.IdempotencyKey, reply flow.ControlReply) (flow.ControlRecord, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	c, ok := f.controls[id]
	if !ok {
		return flow.ControlRecord{}, flow.ErrUnknownControl
	}
	if err := reply.Validate(c.kind); err != nil {
		return flow.ControlRecord{}, err
	}
	at := f.now()
	before := *c
	c.reply, c.step, c.resulted = reply, "resulted", &at
	if err := f.appendRecordLocked(flow.ControlRecordResulted, id, c, at); err != nil {
		*c = before
		return flow.ControlRecord{}, err
	}
	return f.records[len(f.records)-1], nil
}

// AddReply appends r to the reply stream at the next position, whatever Pos
// it carries, and fills an empty ID with one of its own and a zero At with the
// time now. It must pass flow.Reply.Validate once filled in.
func (f *Fake) AddReply(r flow.Reply) (flow.Reply, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	r.Pos = uint64(len(f.replyLog)) + 1
	if r.ID == "" {
		r.ID = fmt.Sprintf("reply-%d", r.Pos)
	}
	if r.At.IsZero() {
		r.At = f.now()
	}
	if err := r.Validate(); err != nil {
		return flow.Reply{}, err
	}
	f.replyLog = append(f.replyLog, r)
	f.bumpLocked()
	return r, nil
}

// page returns the entries after position after, at most limit of them; the
// entry at index i has position i+1.
func page[T any](entries []T, after uint64, limit int) ([]T, uint64, error) {
	if limit < 1 {
		return nil, 0, fmt.Errorf("%w: limit: %d is not positive", flow.ErrInvalidRequest, limit)
	}
	if after > uint64(len(entries)) {
		return nil, 0, flow.ErrInvalidPosition
	}
	end := min(after+uint64(limit), uint64(len(entries)))
	return append([]T(nil), entries[after:end]...), max(after, end), nil
}

// Control returns the control identified by id as flow keeps it.
func (f *Fake) Control(_ context.Context, tx *gorm.DB, id ids.IdempotencyKey) (flow.ControlView, error) {
	if err := f.begin(Call{Method: "Control", TxNil: tx == nil, ID: id}); err != nil {
		return flow.ControlView{}, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	c, ok := f.controls[id]
	if !ok {
		return flow.ControlView{}, flow.ErrUnknownControl
	}
	return flow.ControlView{
		Request: c.request, Project: c.project, Target: c.target, Step: c.step,
		Outcome: c.reply.Outcome, Reason: c.reply.Reason, Detail: c.reply.Detail,
		RecordedAt: c.recorded, ResultAt: c.resulted,
	}, nil
}

// ControlRecords reads the control-record stream.
func (f *Fake) ControlRecords(_ context.Context, tx *gorm.DB, after uint64, limit int) (flow.ControlRecordPage, error) {
	if err := f.begin(Call{Method: "ControlRecords", TxNil: tx == nil, After: after, Limit: limit}); err != nil {
		return flow.ControlRecordPage{}, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	records, next, err := page(f.records, after, limit)
	return flow.ControlRecordPage{Records: records, Next: next}, err
}

// ControlTail returns the last position of the control-record stream.
func (f *Fake) ControlTail(_ context.Context, tx *gorm.DB) (uint64, error) {
	if err := f.begin(Call{Method: "ControlTail", TxNil: tx == nil}); err != nil {
		return 0, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return uint64(len(f.records)), nil
}

// Replies reads the reply stream.
func (f *Fake) Replies(_ context.Context, tx *gorm.DB, after uint64, limit int) (flow.ReplyPage, error) {
	if err := f.begin(Call{Method: "Replies", TxNil: tx == nil, After: after, Limit: limit}); err != nil {
		return flow.ReplyPage{}, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	replies, next, err := page(f.replyLog, after, limit)
	return flow.ReplyPage{Replies: replies, Next: next}, err
}

// ReplyTail returns the last position of the reply stream.
func (f *Fake) ReplyTail(_ context.Context, tx *gorm.DB) (uint64, error) {
	if err := f.begin(Call{Method: "ReplyTail", TxNil: tx == nil}); err != nil {
		return 0, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return uint64(len(f.replyLog)), nil
}
