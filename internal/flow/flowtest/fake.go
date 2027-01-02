// Package flowtest holds the test double of package flow: an in-memory
// Service for the tests of the modules that call flow.
//
// Besides the methods of flow.Service, a Fake has these helpers:
//   - Calls and FailMethod: the calls made so far, and an error for every
//     later call of a method;
//   - SetReply and SetError: the reply or the error of the controls of a kind;
//   - Result and AddReply: a control's result and a reply on the streams;
//   - BindRun and ActiveStalls: the session of a run, and the stalls held;
//   - Bump: a raise of the change sequence;
//   - the setters of the query results: SetItems, SetActions, SetStalls,
//     SetProjects, SetPositions, SetQueues, SetSessionWaits,
//     SetAssistantPolicy, SetRequirements, SetReports, SetGrants,
//     SetInstructions, SetTrainBlockers and SetIneffectiveCancels.
//
// Every result is a copy that shares nothing with what the Fake holds.
package flowtest

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
)

var (
	_ flow.Service  = (*Fake)(nil)
	_ changeseq.Seq = (*Fake)(nil)
)

// Call is one call made to a Fake. Only the arguments of the method that was
// called are set.
type Call struct {
	Method string
	// TxNil reports whether the call passed a nil transaction; it is true for
	// the methods that take none.
	TxNil     bool
	Request   flow.ControlRequest
	ID        ids.IdempotencyKey
	Run       ids.RunID
	Situation flow.Situation
	Project   ids.ProjectID
	After     uint64
	Limit     int
}

// ActiveStall is a stall the Fake holds. Object is the run for every
// situation but flow.SituationAssistantInvalid, and the session of the run
// for that one, of which a session has at most one.
type ActiveStall struct {
	Situation flow.Situation
	Object    string
}

type control struct {
	request  flow.ControlRequest
	kind     flow.ControlKind
	target   string
	project  ids.ProjectID
	reply    flow.ControlReply
	first    flow.ControlReply
	recorded time.Time
	resulted *time.Time
	step     string
}

// Fake implements flow.Service in memory. The zero value is ready to use.
//
// Call answers every control with the reply set for its kind, flow.OutcomeApplied
// by default (a tell is delivered), and keeps what flow keeps: the control, its
// record on the control-record stream, and the first reply to its identifier.
// The helpers of the streams, the stall set and the setters of the query
// results change the data a reader sees, and each of them raises the change
// sequence.
type Fake struct {
	// Now gives the time of records and views; it defaults to time.Now.
	Now func() time.Time

	mu         sync.Mutex
	calls      []Call
	failing    map[string]error
	replies    map[flow.ControlKind]flow.ControlReply
	errs       map[flow.ControlKind]error
	controls   map[ids.IdempotencyKey]*control
	records    []flow.ControlRecord
	replyLog   []flow.Reply
	runSession map[ids.RunID]ids.SessionID
	stalls     []ActiveStall

	items     []flow.ItemView
	actions   []flow.ActionRecord
	stallRecs []flow.StallRecord
	projects  []flow.ProjectView
	positions flow.Positions
	queues    map[ids.ProjectID]flow.QueueView
	waits     []flow.SessionWait
	assistant map[ids.ProjectID]flow.AssistantPolicy

	requirements []flow.RequirementView
	reports      []flow.ReportView
	grants       []flow.GrantView
	instructions []flow.InstructionView
	blockers     []flow.TrainBlocker
	cancels      []flow.IneffectiveCancel

	seq     uint64
	changed chan struct{}
}

// Calls returns the calls made so far, in order.
func (f *Fake) Calls() []Call {
	f.mu.Lock()
	defer f.mu.Unlock()
	return clone(f.calls)
}

// FailMethod makes every later call of the named method, such as "Items" or
// "ControlTail", return err without reading anything; a nil err undoes it.
func (f *Fake) FailMethod(method string, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failing == nil {
		f.failing = map[string]error{}
	}
	f.failing[method] = err
}

// begin records c and returns the error set for its method.
func (f *Fake) begin(c Call) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, c)
	return f.failing[c.Method]
}

func (f *Fake) now() time.Time {
	if f.Now != nil {
		return f.Now()
	}
	return time.Now()
}

// ChangeSeq returns the current sequence, which starts at zero.
func (f *Fake) ChangeSeq() uint64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.seq
}

// WaitChange returns the sequence at once when it is greater than seen and
// otherwise after the next Bump. It returns ctx.Err() when ctx ends first.
func (f *Fake) WaitChange(ctx context.Context, seen uint64) (uint64, error) {
	for {
		f.mu.Lock()
		if f.seq > seen {
			seq := f.seq
			f.mu.Unlock()
			return seq, nil
		}
		if f.changed == nil {
			f.changed = make(chan struct{})
		}
		ch := f.changed
		f.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
}

// Bump increments the sequence and wakes every waiter.
func (f *Fake) Bump() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.bumpLocked()
}

func (f *Fake) bumpLocked() {
	f.seq++
	if f.changed != nil {
		close(f.changed)
		f.changed = nil
	}
}

// SetReply sets the reply Call gives to every later control of kind k. The
// reply must pass flow.ControlReply.Validate for k.
func (f *Fake) SetReply(k flow.ControlKind, r flow.ControlReply) error {
	if err := r.Validate(k); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.replies == nil {
		f.replies = map[flow.ControlKind]flow.ControlReply{}
	}
	f.replies[k] = r
	return nil
}

// SetError makes Call return err for every later new control of kind k,
// recording nothing, as flow does when it could not record the control; a nil
// err undoes it.
func (f *Fake) SetError(k flow.ControlKind, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.errs == nil {
		f.errs = map[flow.ControlKind]error{}
	}
	f.errs[k] = err
}

func (f *Fake) replyFor(k flow.ControlKind) flow.ControlReply {
	if r, ok := f.replies[k]; ok {
		return clone(r)
	}
	r := flow.ControlReply{Outcome: flow.OutcomeApplied}
	if k == flow.ControlTellSession {
		r.Detail = flow.TellDetail{Outcome: flow.TellDelivered}
	}
	return r
}

// describe returns the target of c, which is its payload in encoded form, and
// the project its payload names, empty when it names none.
func describe(c flow.Control) (target string, project ids.ProjectID, err error) {
	raw, err := flow.EncodeControl(c)
	if err != nil {
		return "", "", err
	}
	var env struct{ Payload json.RawMessage }
	var named struct{ Project ids.ProjectID }
	if err := json.Unmarshal(raw, &env); err != nil {
		return "", "", err
	}
	if err := json.Unmarshal(env.Payload, &named); err != nil {
		return "", "", err
	}
	return string(env.Payload), named.Project, nil
}

// Call executes req as flow does: a request failing Validate is
// flow.ErrInvalidRequest; a repeated ID returns the first reply and acts once;
// the same ID with another kind or payload is flow.ErrIDConflict. A new
// control gets the reply set for its kind and one flow.ControlRecordRecorded
// on the control-record stream.
func (f *Fake) Call(_ context.Context, req flow.ControlRequest) (flow.ControlReply, error) {
	if err := f.begin(Call{Method: "Call", TxNil: true, Request: req}); err != nil {
		return flow.ControlReply{}, err
	}
	if err := req.Validate(); err != nil {
		return flow.ControlReply{}, err
	}
	kind := req.Control.Kind()
	target, project, err := describe(req.Control)
	if err != nil {
		return flow.ControlReply{}, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if c, ok := f.controls[req.ID]; ok {
		if c.kind != kind || c.target != target {
			return flow.ControlReply{}, flow.ErrIDConflict
		}
		return clone(c.first), nil
	}
	if err := f.errs[kind]; err != nil {
		return flow.ControlReply{}, err
	}
	reply := f.replyFor(kind)
	at := f.now()
	c := &control{
		request: req, kind: kind, target: target, project: project,
		reply: reply, first: reply, recorded: at, step: "recorded",
	}
	if err := f.appendRecordLocked(flow.ControlRecordRecorded, req.ID, c, at); err != nil {
		return flow.ControlReply{}, err
	}
	if f.controls == nil {
		f.controls = map[ids.IdempotencyKey]*control{}
	}
	f.controls[req.ID] = c
	return clone(reply), nil
}

func (f *Fake) stallKey(run ids.RunID, s flow.Situation) ActiveStall {
	if session, ok := f.runSession[run]; ok && s == flow.SituationAssistantInvalid {
		return ActiveStall{Situation: s, Object: string(session)}
	}
	return ActiveStall{Situation: s, Object: string(run)}
}

// BindRun says that run is a run of session, which decides which stall
// flow.SituationAssistantInvalid proposed or cleared for the run means.
func (f *Fake) BindRun(run ids.RunID, session ids.SessionID) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.runSession == nil {
		f.runSession = map[ids.RunID]ids.SessionID{}
	}
	f.runSession[run] = session
}

func checkStall(run ids.RunID, s flow.Situation) error {
	if _, err := ids.Parse[ids.RunID](string(run)); err != nil {
		return fmt.Errorf("%w: run: %w", flow.ErrInvalidRequest, err)
	}
	if !s.Valid() {
		return fmt.Errorf("%w: situation: unknown %q", flow.ErrInvalidRequest, s)
	}
	return nil
}

// ProposeStall records the proposal and holds the stall; a repeat changes
// nothing.
func (f *Fake) ProposeStall(_ context.Context, run ids.RunID, s flow.Situation) error {
	if err := f.begin(Call{Method: "ProposeStall", TxNil: true, Run: run, Situation: s}); err != nil {
		return err
	}
	if err := checkStall(run, s); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if key := f.stallKey(run, s); !slices.Contains(f.stalls, key) {
		f.stalls = append(f.stalls, key)
		f.bumpLocked()
	}
	return nil
}

// ClearStall records the clearing and drops the stall; clearing one that is
// not held changes nothing. The assistant's stall goes with any run of its
// session.
func (f *Fake) ClearStall(_ context.Context, run ids.RunID, s flow.Situation) error {
	if err := f.begin(Call{Method: "ClearStall", TxNil: true, Run: run, Situation: s}); err != nil {
		return err
	}
	if err := checkStall(run, s); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if i := slices.Index(f.stalls, f.stallKey(run, s)); i >= 0 {
		f.stalls = slices.Delete(f.stalls, i, i+1)
		f.bumpLocked()
	}
	return nil
}

// ActiveStalls returns the stalls held, in the order they were proposed.
func (f *Fake) ActiveStalls() []ActiveStall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return clone(f.stalls)
}

func set[T any](f *Fake, dst *T, v T) {
	f.mu.Lock()
	defer f.mu.Unlock()
	*dst = v
	f.bumpLocked()
}

// SetItems sets what Items selects from.
func (f *Fake) SetItems(v []flow.ItemView) { set(f, &f.items, slices.Clone(v)) }

// SetActions sets what Actions selects from, oldest first.
func (f *Fake) SetActions(v []flow.ActionRecord) { set(f, &f.actions, slices.Clone(v)) }

// SetStalls sets what Stalls selects from.
func (f *Fake) SetStalls(v []flow.StallRecord) { set(f, &f.stallRecs, slices.Clone(v)) }

// SetProjects sets the registered projects Projects returns.
func (f *Fake) SetProjects(v []flow.ProjectView) { set(f, &f.projects, slices.Clone(v)) }

// SetPositions sets what Positions returns.
func (f *Fake) SetPositions(v flow.Positions) { set(f, &f.positions, v) }

// SetSessionWaits sets what SessionWaits selects from; a session belongs to
// the project of its owner.
func (f *Fake) SetSessionWaits(v []flow.SessionWait) { set(f, &f.waits, slices.Clone(v)) }

// SetQueues sets the queues of project.
func (f *Fake) SetQueues(project ids.ProjectID, v flow.QueueView) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.queues == nil {
		f.queues = map[ids.ProjectID]flow.QueueView{}
	}
	f.queues[project] = v
	f.bumpLocked()
}

// SetAssistantPolicy registers project with the assistant policy p.
func (f *Fake) SetAssistantPolicy(project ids.ProjectID, p flow.AssistantPolicy) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.assistant == nil {
		f.assistant = map[ids.ProjectID]flow.AssistantPolicy{}
	}
	f.assistant[project] = p
	f.bumpLocked()
}

// inProject reports whether an object of project p is selected by the query's
// project, where empty selects every one.
func inProject(query, p ids.ProjectID) bool { return query == "" || query == p }

func checkProject(project ids.ProjectID) error {
	if project == "" {
		return nil
	}
	if _, err := ids.Parse[ids.ProjectID](string(project)); err != nil {
		return fmt.Errorf("%w: project: %w", flow.ErrInvalidRequest, err)
	}
	return nil
}

func open(v flow.ItemView) bool {
	return v.UnitState != flow.UnitEnded && v.TaskState != flow.TaskEnded
}

// Items returns the items set that q selects.
func (f *Fake) Items(_ context.Context, tx *gorm.DB, q flow.ItemQuery) ([]flow.ItemView, error) {
	if err := f.begin(Call{Method: "Items", TxNil: tx == nil, Project: q.Project}); err != nil {
		return nil, err
	}
	if err := q.Validate(); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []flow.ItemView
	for _, v := range f.items {
		if inProject(q.Project, v.Object.Project) && (!q.Open || open(v)) &&
			(len(q.Items) == 0 || slices.Contains(q.Items, ids.ItemID(v.Object.ID))) {
			out = append(out, v)
		}
	}
	return clone(out), nil
}

// Actions returns a page of the actions set that q selects. A cursor is the
// decimal offset of the page's first record, and any other text is
// flow.ErrInvalidRequest.
func (f *Fake) Actions(_ context.Context, tx *gorm.DB, q flow.ActionQuery) (flow.ActionPage, error) {
	if err := f.begin(Call{Method: "Actions", TxNil: tx == nil, Project: q.Project, Limit: q.Limit}); err != nil {
		return flow.ActionPage{}, err
	}
	if err := q.Validate(); err != nil {
		return flow.ActionPage{}, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	var selected []flow.ActionRecord
	for _, a := range f.actions {
		if inProject(q.Project, a.Project) && (!q.Open || a.DoneAt == nil) &&
			(q.Object == nil || *q.Object == a.Object) {
			selected = append(selected, a)
		}
	}
	start := 0
	if q.Cursor != "" {
		n, err := strconv.Atoi(q.Cursor)
		if err != nil || n < 1 || n > len(selected) {
			return flow.ActionPage{}, fmt.Errorf("%w: cursor: %q was not given out", flow.ErrInvalidRequest, q.Cursor)
		}
		start = n
	}
	end := min(start+q.Limit, len(selected))
	page := flow.ActionPage{Actions: clone(selected[start:end])}
	if end < len(selected) {
		page.Next = strconv.Itoa(end)
	}
	return page, nil
}

// Stalls returns the stall records set that q selects.
func (f *Fake) Stalls(_ context.Context, tx *gorm.DB, q flow.StallQuery) ([]flow.StallRecord, error) {
	if err := f.begin(Call{Method: "Stalls", TxNil: tx == nil, Project: q.Project}); err != nil {
		return nil, err
	}
	if err := q.Validate(); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []flow.StallRecord
	for _, r := range f.stallRecs {
		if r.Project == "" && q.ServiceLevel || r.Project != "" && inProject(q.Project, r.Project) {
			out = append(out, r)
		}
	}
	return clone(out), nil
}

// Projects returns the projects set, or the one named.
func (f *Fake) Projects(_ context.Context, tx *gorm.DB, project ids.ProjectID) ([]flow.ProjectView, error) {
	if err := f.begin(Call{Method: "Projects", TxNil: tx == nil, Project: project}); err != nil {
		return nil, err
	}
	if err := checkProject(project); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []flow.ProjectView
	for _, v := range f.projects {
		if inProject(project, v.Project) {
			out = append(out, v)
		}
	}
	return clone(out), nil
}

// Positions returns the positions set.
func (f *Fake) Positions(_ context.Context, tx *gorm.DB) (flow.Positions, error) {
	if err := f.begin(Call{Method: "Positions", TxNil: tx == nil}); err != nil {
		return flow.Positions{}, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return clone(f.positions), nil
}

// Queues returns the queues set for project, or for an empty project those of
// every project put together in the order of their identifiers.
func (f *Fake) Queues(_ context.Context, tx *gorm.DB, project ids.ProjectID) (flow.QueueView, error) {
	if err := f.begin(Call{Method: "Queues", TxNil: tx == nil, Project: project}); err != nil {
		return flow.QueueView{}, err
	}
	if err := checkProject(project); err != nil {
		return flow.QueueView{}, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	var out flow.QueueView
	keys := make([]ids.ProjectID, 0, len(f.queues))
	for p := range f.queues {
		keys = append(keys, p)
	}
	slices.Sort(keys)
	for _, p := range keys {
		if !inProject(project, p) {
			continue
		}
		v := f.queues[p]
		out.Architect = append(out.Architect, v.Architect...)
		out.Mailbox = append(out.Mailbox, v.Mailbox...)
		out.Deliveries = append(out.Deliveries, v.Deliveries...)
		out.Dispatcher = append(out.Dispatcher, v.Dispatcher...)
		out.Batches = append(out.Batches, v.Batches...)
	}
	return clone(out), nil
}

// SessionWaits returns the session waits set for project, or for every
// project when it is empty.
func (f *Fake) SessionWaits(_ context.Context, tx *gorm.DB, project ids.ProjectID) ([]flow.SessionWait, error) {
	if err := f.begin(Call{Method: "SessionWaits", TxNil: tx == nil, Project: project}); err != nil {
		return nil, err
	}
	if err := checkProject(project); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []flow.SessionWait
	for _, w := range f.waits {
		if inProject(project, w.Owner.Project) {
			out = append(out, w)
		}
	}
	return clone(out), nil
}

// AssistantPolicy returns the policy set for project: an empty project is
// flow.ErrInvalidRequest and one never set flow.ErrUnknownProject.
func (f *Fake) AssistantPolicy(_ context.Context, tx *gorm.DB, project ids.ProjectID) (flow.AssistantPolicy, error) {
	if err := f.begin(Call{Method: "AssistantPolicy", TxNil: tx == nil, Project: project}); err != nil {
		return flow.AssistantPolicy{}, err
	}
	if project == "" {
		return flow.AssistantPolicy{}, fmt.Errorf("%w: project: required", flow.ErrInvalidRequest)
	}
	if err := checkProject(project); err != nil {
		return flow.AssistantPolicy{}, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	p, ok := f.assistant[project]
	if !ok {
		return flow.AssistantPolicy{}, flow.ErrUnknownProject
	}
	return p, nil
}
