package service

import (
	"context"
	"errors"
	"fmt"
	"math"

	"github.com/vislake/speed/pkg/db"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/errclass"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/internal/records"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// read runs fn after the tenant check, in tx or in a read-only transaction of
// its own when tx is nil.
func (s *Service) read(ctx context.Context, tx *gorm.DB, fn func(tx *gorm.DB) error) error {
	if err := requireTenant(ctx); err != nil {
		return err
	}
	var fnErr error
	err := dbtx.ReadOnly(ctx, s.db, tx, func(tx *gorm.DB) error {
		fnErr = fn(tx)
		return fnErr
	})
	switch {
	case fnErr != nil:
		return fnErr
	case err != nil:
		return readFailed("its transaction", err)
	}
	return nil
}

// readError is an error of a read whose text names the operation and the
// class of its cause, never the cause's text.
type readError struct {
	text  string
	cause error
}

func (e *readError) Error() string { return e.text }
func (e *readError) Unwrap() error { return e.cause }

var readClasses = []errclass.Named{
	{Err: db.ErrBusy, Name: "busy"},
	{Err: core.ErrInvalid, Name: "invalid"},
	{Err: store.ErrConflict, Name: "conflict"},
	{Err: store.ErrNotFound, Name: "not found"},
}

// readFailed returns err, the failure of what a read was doing, as an error
// that wraps it and names only its class.
func readFailed(what string, err error) error {
	var re *readError
	if errors.As(err, &re) {
		return err
	}
	return &readError{text: fmt.Sprintf("flow: read: %s failed: %s", what, errclass.Of(err, readClasses...)), cause: err}
}

// Control reads the control identified by id. It returns flow.ErrUnknownControl
// when there is none.
func (s *Service) Control(ctx context.Context, tx *gorm.DB, id ids.IdempotencyKey) (flow.ControlView, error) {
	var view flow.ControlView
	err := s.read(ctx, tx, func(tx *gorm.DB) error {
		c, err := s.store.ControlResult(ctx, tx, id)
		if errors.Is(err, store.ErrNotFound) {
			return fmt.Errorf("%w: %q", flow.ErrUnknownControl, id)
		}
		if err != nil {
			return readFailed("the control", err)
		}
		last, has, err := s.store.LastControlRecord(ctx, tx, id)
		if err != nil {
			return readFailed("the last record of the control", err)
		}
		if view, err = controlView(c); err != nil {
			return err
		}
		if has && last.Kind == string(flow.ControlRecordResulted) {
			at := last.At
			view.ResultAt = &at
		}
		return nil
	})
	return view, err
}

func controlView(c store.ControlResult) (flow.ControlView, error) {
	kind := flow.ControlKind(c.Kind)
	payload, err := flow.DecodeControl(kind, c.Request)
	if err != nil {
		return flow.ControlView{}, fmt.Errorf("%w: request of control %q: %w", core.ErrInvalid, c.ID, err)
	}
	detail, err := records.DecodeControlDetail(kind, c.Result)
	if err != nil {
		return flow.ControlView{}, err
	}
	return flow.ControlView{
		Request: flow.ControlRequest{ID: c.ID, Conversation: c.Conversation, Words: c.Words, Control: payload},
		Project: c.Project, Target: records.ControlTarget(payload), Step: c.Step,
		Outcome: flow.ControlOutcome(c.Outcome), Reason: c.Reason, Detail: detail, RecordedAt: c.CreatedAt,
	}, nil
}

// ControlRecords reads the control-record stream after the position after. A
// limit below 1 is flow.ErrInvalidRequest, and an after beyond the tail
// flow.ErrInvalidPosition.
func (s *Service) ControlRecords(ctx context.Context, tx *gorm.DB, after uint64, limit int) (flow.ControlRecordPage, error) {
	var page flow.ControlRecordPage
	err := s.page(ctx, tx, after, limit, s.store.ControlRecordTail, func(tx *gorm.DB) (last uint64, err error) {
		stored, next, err := s.store.ControlRecordsAfter(ctx, tx, stored64(after), limit)
		if err != nil {
			return 0, readFailed("the control records", err)
		}
		for _, r := range stored {
			rec, err := controlRecord(r)
			if err != nil {
				return 0, err
			}
			page.Records = append(page.Records, rec)
		}
		return position(next), nil
	}, &page.Next)
	return page, err
}

func controlRecord(r store.ControlRecord) (flow.ControlRecord, error) {
	kind := flow.ControlKind(r.ControlKind)
	detail, err := records.DecodeControlDetail(kind, r.Result)
	if err != nil {
		return flow.ControlRecord{}, err
	}
	rec := flow.ControlRecord{
		Pos: position(r.Position), Kind: flow.ControlRecordKind(r.Kind), ID: r.Control, Conversation: r.Conversation,
		Project: r.Project, Control: kind, Target: r.Target, Outcome: flow.ControlOutcome(r.Outcome),
		Reason: r.Reason, Detail: detail, At: r.At,
	}
	if d, ok := detail.(flow.TellDetail); ok {
		rec.Tell = d.Outcome
	}
	if err := rec.Validate(); err != nil {
		return flow.ControlRecord{}, fmt.Errorf("%w: control record %d: %w", core.ErrInvalid, r.Position, err)
	}
	return rec, nil
}

// ControlTail returns the last position of the control-record stream, 0 when
// there is none.
func (s *Service) ControlTail(ctx context.Context, tx *gorm.DB) (uint64, error) {
	return s.tail(ctx, tx, s.store.ControlRecordTail)
}

// Replies reads the reply stream after the position after, with the limits
// and errors of ControlRecords.
func (s *Service) Replies(ctx context.Context, tx *gorm.DB, after uint64, limit int) (flow.ReplyPage, error) {
	var page flow.ReplyPage
	err := s.page(ctx, tx, after, limit, s.store.ReplyPosition, func(tx *gorm.DB) (uint64, error) {
		stored, next, err := s.store.RepliesAfter(ctx, tx, stored64(after), limit)
		if err != nil {
			return 0, readFailed("the replies", err)
		}
		for _, d := range stored {
			if d.Kind != string(core.DeliveryWords) {
				continue
			}
			rep, err := s.reply(ctx, tx, d)
			if err != nil {
				return 0, err
			}
			page.Replies = append(page.Replies, rep)
		}
		return position(next), nil
	}, &page.Next)
	return page, err
}

// reply converts the delivery of a tell's words that has a reply.
func (s *Service) reply(ctx context.Context, tx *gorm.DB, d store.Delivery) (flow.Reply, error) {
	control := ids.IdempotencyKey(d.Ref)
	c, err := s.store.ControlResult(ctx, tx, control)
	if err != nil {
		return flow.Reply{}, readFailed(fmt.Sprintf("the tell answered by reply %d", d.Reply.Position), err)
	}
	payload, err := flow.DecodeControl(flow.ControlKind(c.Kind), c.Request)
	if err != nil {
		return flow.Reply{}, fmt.Errorf("%w: request of control %q: %w", core.ErrInvalid, c.ID, err)
	}
	tell, ok := payload.(flow.TellSession)
	if !ok {
		return flow.Reply{}, fmt.Errorf("%w: control %q answered by a reply is a %s", core.ErrInvalid, c.ID, c.Kind)
	}
	owner, err := s.owner(ctx, tx, d.Session)
	if err != nil {
		return flow.Reply{}, err
	}
	rep := flow.Reply{
		Pos: position(d.Reply.Position), ID: d.Ref, Control: control, Session: d.Session, Owner: owner,
		Text: d.Reply.Text, Words: tell.Text, ByEngine: d.Reply.By == records.ReplyByEngine, At: d.Reply.At,
	}
	if err := rep.Validate(); err != nil {
		return flow.Reply{}, fmt.Errorf("%w: reply %d: %w", core.ErrInvalid, rep.Pos, err)
	}
	return rep, nil
}

// owner names what agent's session works for: a unit for an engineer or a
// reviewer, a task for an architect, a report for a triage session, the
// project for the dispatcher. It is zero for a session flow does not manage.
func (s *Service) owner(ctx context.Context, tx *gorm.DB, session ids.SessionID) (flow.ObjectRef, error) {
	info, err := s.agent.Session(ctx, tx, session)
	if errors.Is(err, port.ErrUnknownSession) {
		return flow.ObjectRef{}, nil
	}
	if err != nil {
		return flow.ObjectRef{}, readFailed("the session of a reply", err)
	}
	o := info.Owner
	switch info.Kind {
	case port.SessionKindEngineer, port.SessionKindReviewer:
		return flow.ObjectRef{Kind: flow.ObjectUnit, Project: o.Project, ID: string(o.Item)}, nil
	case port.SessionKindArchitect:
		return flow.ObjectRef{Kind: flow.ObjectTask, Project: o.Project, ID: string(o.Item)}, nil
	case port.SessionKindTriager:
		return flow.ObjectRef{Kind: flow.ObjectReport, Project: o.Project, ID: string(o.Report)}, nil
	case port.SessionKindDispatcher:
		return flow.ObjectRef{Kind: flow.ObjectProject, Project: o.Project}, nil
	default:
		return flow.ObjectRef{}, nil
	}
}

// ReplyTail returns the last position of the reply stream, 0 when there is
// none.
func (s *Service) ReplyTail(ctx context.Context, tx *gorm.DB) (uint64, error) {
	return s.tail(ctx, tx, s.store.ReplyPosition)
}

func (s *Service) tail(ctx context.Context, tx *gorm.DB, last func(context.Context, *gorm.DB) (int64, error)) (uint64, error) {
	var tail int64
	err := s.read(ctx, tx, func(tx *gorm.DB) (err error) {
		tail, err = last(ctx, tx)
		if err != nil {
			return readFailed("the tail of the stream", err)
		}
		return nil
	})
	return position(tail), err
}

// page runs the reads of one page of a stream in one transaction: it checks
// limit and after against the stream's tail, then runs read, which returns the
// position the page ends at.
func (s *Service) page(ctx context.Context, tx *gorm.DB, after uint64, limit int,
	tail func(context.Context, *gorm.DB) (int64, error), read func(tx *gorm.DB) (uint64, error), next *uint64,
) error {
	if err := requireTenant(ctx); err != nil {
		return err
	}
	if limit < 1 {
		return fmt.Errorf("%w: limit %d is below 1", flow.ErrInvalidRequest, limit)
	}
	return s.read(ctx, tx, func(tx *gorm.DB) error {
		last, err := tail(ctx, tx)
		if err != nil {
			return readFailed("the tail of the stream", err)
		}
		if after > position(last) {
			return fmt.Errorf("%w: %d, the last is %d", flow.ErrInvalidPosition, after, last)
		}
		*next, err = read(tx)
		return err
	})
}

// position is a stored position as the contract's; positions are never
// negative.
func position(p int64) uint64 {
	if p < 0 {
		return 0
	}
	return uint64(p)
}

// stored64 is a position of the contract as the store's.
func stored64(p uint64) int64 {
	if p > math.MaxInt64 {
		return math.MaxInt64
	}
	return int64(p)
}
