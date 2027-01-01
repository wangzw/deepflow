// Package records maps flow's own records between the decision core's values
// and flow's store: Writer applies the changes a decision returns, and Loader
// reads the snapshot a decision reads.
package records

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
)

// The texts Writer stores in the store's free-text fields.
const (
	// GrantByUser and GrantByPending are Grant.Source: the user gave the
	// grant, or it answers the pending item Grant.Pending names.
	GrantByUser    = "user"
	GrantByPending = "pending"
	// BoxArchitect, BoxMailbox and BoxHandover are QueueItem.Box: an
	// architect's queue, its mailbox, and the things to hand a unit's
	// engineer or judging session.
	BoxArchitect = "architect"
	BoxMailbox   = "mailbox"
	BoxHandover  = "handover"
	// SettledConcluded, SettledWithdrawn and SettledDelivered are
	// QueueItem.Settled: a queue entry left on its architect's conclusion or
	// was withdrawn, a mailbox or handover item reached its session.
	SettledConcluded = "concluded"
	SettledWithdrawn = "withdrawn"
	SettledDelivered = "delivered"
	// DeliveryHeld, DeliveryPending and DeliveryDelivered are
	// Delivery.Status: an answer its answering project's line has not
	// released, a thing not yet delivered, a thing delivered.
	DeliveryHeld      = "held"
	DeliveryPending   = "pending"
	DeliveryDelivered = "delivered"
	// ReplyBySession and ReplyByEngine are Reply.By.
	ReplyBySession = "session"
	ReplyByEngine  = "engine"
	// MemberFailed is BatchMember.Conclusion of a member that did not pass.
	MemberFailed = "failed"
)

// Writer applies core.FlowWrite values to flow's store. It is safe for
// concurrent use.
type Writer struct {
	repo store.Repository
}

// NewWriter returns a Writer over repo.
func NewWriter(repo store.Repository) *Writer { return &Writer{repo: repo} }

// Write applies w, a write of any kind but core.StallWrite, core.TimerWrite
// and core.ActionWrite, to the records of project in tx, the caller's
// transaction of the store's Transact. at is the instant of the decision:
// every time the records gain that the write does not carry is at. It
// returns an error wrapping core.ErrInvalid for a kind it does not
// apply or a write it cannot map, store.ErrNotFound for a change of a record
// that does not exist, and the store's other errors as they come.
func (wr *Writer) Write(ctx context.Context, tx *gorm.DB, project ids.ProjectID, w core.FlowWrite, at time.Time) error {
	a := applier{repo: wr.repo, ctx: ctx, tx: tx, project: project, at: at}
	var err error
	switch w := w.(type) {
	case core.ControlResultWrite:
		err = a.controlResult(w)
	case core.RequirementWrite:
		err = a.requirement(w)
	case core.ReportWrite:
		err = a.report(w.Record)
	case core.GrantWrite:
		err = a.grant(w)
	case core.InstructionWrite:
		err = a.instruction(w)
	case core.PolicyWrite:
		err = a.policy(w)
	case core.PauseWrite:
		err = a.pause(w)
	case core.DispatchStopWrite:
		err = a.dispatchStop(w)
	case core.QueueWrite:
		err = a.queue(w)
	case core.MailboxWrite:
		err = a.item(object(flow.ObjectTask, w.Task), BoxMailbox, string(w.Entry.Kind), w.Entry.Units, "", w.Entry.Since, w.Removed)
	case core.EngineerItemWrite:
		err = a.item(object(flow.ObjectUnit, w.Unit), BoxHandover, string(w.Item.Kind), nil, w.Item.Text, w.Item.Since, w.Removed)
	case core.DeliveryWrite:
		err = a.delivery(w)
	case core.WorktreeWrite:
		err = a.worktree(w)
	case core.EngineRecordWrite:
		err = a.engineRecord(w)
	case core.TaskRecordWrite:
		err = a.taskRecord(w)
	case core.TrainRecordWrite:
		err = a.trainRecord(w)
	case core.BatchWrite:
		err = a.batch(w)
	case core.DispatcherWrite:
		err = a.dispatcher(w)
	case core.DispatcherRunWrite:
		err = a.dispatcherRun(w)
	case core.RunWrite:
		err = a.runRecord(w)
	case core.FaultWrite:
		err = a.fault(w)
	default:
		err = fmt.Errorf("%w: not a record the writer applies", core.ErrInvalid)
	}
	if err != nil {
		return fmt.Errorf("records: %T: %w", w, err)
	}
	return nil
}

// applier applies the writes of one call of Write.
type applier struct {
	repo    store.Repository
	ctx     context.Context
	tx      *gorm.DB
	project ids.ProjectID
	at      time.Time
}

func (a *applier) controlResult(w core.ControlResultWrite) error {
	c, err := a.repo.ControlResult(a.ctx, a.tx, w.Control)
	if err != nil {
		return err
	}
	if err = w.Reply.Validate(flow.ControlKind(c.Kind)); err != nil {
		return fmt.Errorf("%w: %w", core.ErrInvalid, err)
	}
	if c.Result, err = EncodeControlDetail(w.Reply.Detail); err != nil {
		return err
	}
	c.Outcome, c.Reason = string(w.Reply.Outcome), w.Reply.Reason
	c.Final, c.UpdatedAt = w.Reply.Outcome != flow.OutcomePending, a.at
	if c.Final {
		c.Step = StepResulted
	}
	if _, err = a.repo.PutControlResult(a.ctx, a.tx, c); err != nil {
		return err
	}
	_, err = RecordControl(a.ctx, a.tx, a.repo, w.Control, a.at)
	return err
}

func (a *applier) requirement(w core.RequirementWrite) error {
	if s := w.Spec; s != nil {
		r, _, err := a.repo.AddRequirement(a.ctx, a.tx, store.Requirement{
			ID: w.Requirement, Project: a.project, Words: w.Words, Statement: s.Statement, DesignDoc: s.DesignDocument,
			TargetBranch: s.TargetBranch, Completion: s.CompletionCriteria, Conversation: w.Conversation,
			Control: w.Control, SubmittedAt: a.at,
		})
		if err != nil {
			return err
		}
		if r.ID != w.Requirement {
			return fmt.Errorf("%w: control %q registered requirement %s", store.ErrConflict, w.Control, r.ID)
		}
	}
	if !w.Withdrawn {
		return nil
	}
	_, err := a.repo.WithdrawRequirement(a.ctx, a.tx, w.Requirement, a.at, "")
	return err
}

func (a *applier) report(v core.ReportView) error {
	stored, err := a.repo.Reports(a.ctx, a.tx, store.ReportFilter{Projects: []ids.ProjectID{a.project}, IDs: []ids.ReportID{v.ID}})
	if err != nil {
		return err
	}
	r := store.Report{ReceivedAt: a.at}
	if len(stored) > 0 {
		r = stored[0]
	}
	if r.KnownItems, err = encode(v.Known, len(v.Known) == 0); err != nil {
		return err
	}
	if r.Conclusion, err = encode(v.Conclusion, v.Conclusion == nil); err != nil {
		return err
	}
	if r.UserAnswer, err = encode(v.UserAnswer, v.UserAnswer == nil); err != nil {
		return err
	}
	r.ID, r.Project, r.FromProject, r.FromTask, r.Follows = v.ID, a.project, v.FromProject, v.FromTask, v.Follows
	r.Content, r.Basis, r.Progress, r.Completions, r.UpdatedAt = v.Content, v.Basis, string(v.Progress), v.Completions, a.at
	if v.Progress == flow.ReportWithdrawn && r.WithdrawnAt == nil {
		r.WithdrawnAt = ptr(a.at)
	}
	return a.repo.PutReport(a.ctx, a.tx, r)
}

func (a *applier) grant(w core.GrantWrite) error {
	if t := w.Terms; t != nil {
		source := GrantByUser
		if w.Pending != "" {
			source = GrantByPending
		}
		_, _, err := a.repo.AddGrant(a.ctx, a.tx, store.Grant{
			ID: string(w.Grant), Project: a.project, Words: w.Words, Scope: t.Scope, ExpiresAt: t.Until,
			Credentials: t.Credentials, Source: source, Pending: w.Pending, Control: w.Control, GrantedAt: a.at,
		})
		if err != nil {
			return err
		}
	}
	if !w.Revoked {
		return nil
	}
	_, err := a.repo.RevokeGrant(a.ctx, a.tx, a.project, string(w.Grant), a.at, w.Control)
	return err
}

func (a *applier) instruction(w core.InstructionWrite) error {
	if w.Words != "" {
		d := store.Directive{ID: string(w.Instruction), Project: a.project, Words: w.Words, Control: w.Control, AddedAt: a.at}
		if _, _, err := a.repo.AddDirective(a.ctx, a.tx, d); err != nil {
			return err
		}
	}
	if !w.Deleted {
		return nil
	}
	_, err := a.repo.DeleteDirective(a.ctx, a.tx, a.project, string(w.Instruction), a.at, w.Control)
	return err
}

func (a *applier) policy(w core.PolicyWrite) error {
	doc, err := json.Marshal(w.Policy)
	if err != nil {
		return err
	}
	return a.repo.PutPolicy(a.ctx, a.tx, store.Policy{Project: a.project, Document: doc, Control: w.Control, UpdatedAt: a.at})
}

func (a *applier) pause(w core.PauseWrite) error {
	var err error
	if w.Resumed {
		_, err = a.repo.EndPause(a.ctx, a.tx, a.project, w.At, w.Control)
	} else {
		_, err = a.repo.StartPause(a.ctx, a.tx, a.project, w.At, w.Control)
	}
	return err
}

func (a *applier) dispatchStop(w core.DispatchStopWrite) error {
	stops, err := a.repo.DispatchStops(a.ctx, a.tx, store.PeriodFilter{Projects: []ids.ProjectID{a.project}, OpenOnly: true})
	if err != nil {
		return err
	}
	reason := string(w.Stop.Reason)
	i := slices.IndexFunc(stops, func(d store.DispatchStop) bool { return d.Reason == reason })
	switch {
	case i < 0 && w.End != nil:
		return fmt.Errorf("%w: no dispatch stop for %s in force", store.ErrNotFound, reason)
	case i < 0:
		d := store.DispatchStop{Project: a.project, Reason: reason, StartedAt: w.Stop.Since}
		retry(&d, w.Stop)
		_, err := a.repo.StartDispatchStop(a.ctx, a.tx, d)
		return err
	}
	d := stops[i]
	d.EndedAt = w.End
	retry(&d, w.Stop)
	return a.repo.PutDispatchStop(a.ctx, a.tx, d)
}

// retry puts the retry time, reset time, detail and trial of s on d.
func retry(d *store.DispatchStop, s core.DispatchStop) {
	d.NextTryAt, d.ResetAt, d.Detail, d.Trial, d.TrialAt = s.RetryAt, s.ResetAt, s.Detail, store.Object{}, s.TrialAt
	if s.Trial != nil {
		d.Trial = store.Object{Kind: string(s.Trial.Kind), ID: s.Trial.ID}
	}
}

// encode returns encoding/json of v, or nothing when empty.
func encode(v any, empty bool) (json.RawMessage, error) {
	if empty {
		return nil, nil
	}
	return json.Marshal(v)
}

func object(kind flow.ObjectKind, id ids.ItemID) store.Object {
	return store.Object{Kind: string(kind), ID: string(id)}
}
