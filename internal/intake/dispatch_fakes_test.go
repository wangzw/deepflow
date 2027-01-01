package intake_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/intake"
)

// errDispatchAnswerLost is what the agent double answers when a call took
// effect and its answer did not come back.
var errDispatchAnswerLost = errors.New("answer lost")

var (
	_ intake.AssistantRuns = (*dispatchFakeAgent)(nil)
	_ intake.AssistantFlow = (*dispatchFakeFlow)(nil)
	_ intake.TenantRoster  = (*dispatchFakeRoster)(nil)
	_ changeseq.Waiter     = (*dispatchFakeAgent)(nil)
)

// dispatchAgentCall is one call the agent double received.
type dispatchAgentCall struct {
	Op           string // "start", "resume", "send"
	Key          ids.IdempotencyKey
	Conversation ids.ConversationID
	Session      ids.SessionID
	Run          ids.RunID
	Message      string
	Text         string
	Start        intake.AssistantStart
	Resume       intake.AssistantResume
}

// dispatchRead is one Changes call the agent double received.
type dispatchRead struct {
	Tenant tenant.ID
	After  uint64
	Limit  int
}

// dispatchPublished is one change of the double's stream and its tenant.
type dispatchPublished struct {
	Tenant tenant.ID
	Change intake.AssistantChange
}

// dispatchStartAnswer scripts the answer to one start or resume.
type dispatchStartAnswer struct {
	Started intake.AssistantStarted
	Err     error
}

// dispatchFakeAgent scripts intake.AssistantRuns. A start or resume answers
// what is scripted for its key; without a script it creates a session (start)
// and a run, and repeating a key returns the same run. Send answers
// MessageWritten unless scripted for the message. Changes serves the changes
// Publish added for the tenant of its ctx, numbered across tenants.
type dispatchFakeAgent struct {
	mu sync.Mutex

	// StartAnswers and ResumeAnswers are scripted per key. An answer is used
	// every time its key is sent.
	StartAnswers  map[ids.IdempotencyKey]dispatchStartAnswer
	ResumeAnswers map[ids.IdempotencyKey]dispatchStartAnswer
	// SendAnswers is scripted per message identifier.
	SendAnswers map[string]dispatchSendAnswer
	// LoseAnswers counts, per key, the unscripted starts and resumes that
	// take effect and then answer errDispatchAnswerLost.
	LoseAnswers map[ids.IdempotencyKey]int
	// Ended lists the sessions whose unscripted resumes answer
	// intake.ErrAgentSessionEnded.
	Ended map[ids.SessionID]bool
	// ChangeErr fails Changes when set.
	ChangeErr error
	// Hook runs inside every start, resume and send, before it answers, so a
	// test can hold a call open.
	Hook func(c dispatchAgentCall)

	calls     []dispatchAgentCall
	reads     []dispatchRead
	started   map[ids.IdempotencyKey]intake.AssistantStarted
	sessions  map[ids.SessionID]ids.ConversationID
	runs      map[ids.RunID]ids.ConversationID
	inFlight  map[ids.ConversationID]int
	overlaps  int
	changes   []dispatchPublished
	seq       uint64
	changed   chan struct{}
	changeSeq uint64
}

// dispatchSendAnswer scripts the answer to one Send.
type dispatchSendAnswer struct {
	Delivery intake.MessageDelivery
	Err      error
}

func (a *dispatchFakeAgent) init() {
	if a.started == nil {
		a.started = map[ids.IdempotencyKey]intake.AssistantStarted{}
		a.sessions = map[ids.SessionID]ids.ConversationID{}
		a.runs = map[ids.RunID]ids.ConversationID{}
		a.inFlight = map[ids.ConversationID]int{}
		a.changed = make(chan struct{})
	}
}

// enter notes the start of a call for conv and counts an overlap with
// another call for the same conversation.
func (a *dispatchFakeAgent) enter(conv ids.ConversationID, c dispatchAgentCall) {
	a.mu.Lock()
	a.init()
	a.calls = append(a.calls, c)
	if a.inFlight[conv] > 0 {
		a.overlaps++
	}
	a.inFlight[conv]++
	hook := a.Hook
	a.mu.Unlock()
	if hook != nil {
		hook(c)
	}
}

func (a *dispatchFakeAgent) leave(conv ids.ConversationID) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.inFlight[conv]--
}

// Start implements intake.AssistantRuns.
func (a *dispatchFakeAgent) Start(_ context.Context, req intake.AssistantStart) (intake.AssistantStarted, error) {
	a.enter(req.Conversation, dispatchAgentCall{Op: "start", Key: req.Key, Conversation: req.Conversation, Message: req.Message, Start: req})
	defer a.leave(req.Conversation)
	a.mu.Lock()
	defer a.mu.Unlock()
	if ans, ok := a.StartAnswers[req.Key]; ok {
		a.learn(req.Conversation, ans.Started)
		return ans.Started, ans.Err
	}
	if s, ok := a.started[req.Key]; ok {
		return a.answer(req.Key, s)
	}
	n := len(a.started) + 1
	s := intake.AssistantStarted{
		Session: ids.SessionID(fmt.Sprintf("session-%d", n)),
		Run:     ids.RunID(fmt.Sprintf("run-%d", n)),
	}
	a.started[req.Key] = s
	a.learn(req.Conversation, s)
	return a.answer(req.Key, s)
}

// Resume implements intake.AssistantRuns.
func (a *dispatchFakeAgent) Resume(_ context.Context, req intake.AssistantResume) (intake.AssistantStarted, error) {
	a.mu.Lock()
	a.init()
	conv := a.sessions[req.Session]
	a.mu.Unlock()
	a.enter(conv, dispatchAgentCall{Op: "resume", Key: req.Key, Conversation: conv, Session: req.Session, Message: req.Message, Resume: req})
	defer a.leave(conv)
	a.mu.Lock()
	defer a.mu.Unlock()
	if ans, ok := a.ResumeAnswers[req.Key]; ok {
		a.learn(conv, ans.Started)
		return ans.Started, ans.Err
	}
	if a.Ended[req.Session] {
		return intake.AssistantStarted{}, intake.ErrAgentSessionEnded
	}
	if s, ok := a.started[req.Key]; ok {
		return a.answer(req.Key, s)
	}
	n := len(a.started) + 1
	s := intake.AssistantStarted{Session: req.Session, Run: ids.RunID(fmt.Sprintf("run-%d", n))}
	a.started[req.Key] = s
	a.learn(conv, s)
	return a.answer(req.Key, s)
}

// answer returns s, or errDispatchAnswerLost while LoseAnswers counts key.
func (a *dispatchFakeAgent) answer(key ids.IdempotencyKey, s intake.AssistantStarted) (intake.AssistantStarted, error) {
	if a.LoseAnswers[key] > 0 {
		a.LoseAnswers[key]--
		return intake.AssistantStarted{}, errDispatchAnswerLost
	}
	return s, nil
}

func (a *dispatchFakeAgent) learn(conv ids.ConversationID, s intake.AssistantStarted) {
	if s.Session != "" {
		a.sessions[s.Session] = conv
	}
	if s.Run != "" {
		a.runs[s.Run] = conv
	}
}

// Send implements intake.AssistantRuns.
func (a *dispatchFakeAgent) Send(_ context.Context, run ids.RunID, msg string, text string) (intake.MessageDelivery, error) {
	a.mu.Lock()
	a.init()
	conv := a.runs[run]
	a.mu.Unlock()
	a.enter(conv, dispatchAgentCall{Op: "send", Conversation: conv, Run: run, Message: msg, Text: text})
	defer a.leave(conv)
	a.mu.Lock()
	defer a.mu.Unlock()
	if ans, ok := a.SendAnswers[msg]; ok {
		return ans.Delivery, ans.Err
	}
	return intake.MessageWritten, nil
}

// Changes implements intake.AssistantRuns.
func (a *dispatchFakeAgent) Changes(ctx context.Context, tx *gorm.DB, after uint64, limit int) ([]intake.AssistantChange, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.init()
	id, ok := tenant.FromContext(ctx)
	a.reads = append(a.reads, dispatchRead{Tenant: id, After: after, Limit: limit})
	switch {
	case a.ChangeErr != nil:
		return nil, a.ChangeErr
	case !ok:
		return nil, tenant.ErrNoTenantInContext
	case tx == nil:
		return nil, fmt.Errorf("Changes without a transaction")
	}
	var out []intake.AssistantChange
	for _, p := range a.changes {
		if p.Tenant == id && p.Change.Seq > after && len(out) < limit {
			out = append(out, p.Change)
		}
	}
	return out, nil
}

// Publish appends a change to the stream of tenant id, numbering it, wakes
// waiters and returns its number.
func (a *dispatchFakeAgent) Publish(id tenant.ID, c intake.AssistantChange) uint64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.init()
	a.seq++
	c.Seq = a.seq
	a.changes = append(a.changes, dispatchPublished{Tenant: id, Change: c})
	a.changeSeq++
	close(a.changed)
	a.changed = make(chan struct{})
	return c.Seq
}

// Reads returns the Changes calls in order.
func (a *dispatchFakeAgent) Reads() []dispatchRead {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]dispatchRead(nil), a.reads...)
}

// ChangeSeq implements changeseq.Waiter.
func (a *dispatchFakeAgent) ChangeSeq() uint64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.changeSeq
}

// WaitChange implements changeseq.Waiter.
func (a *dispatchFakeAgent) WaitChange(ctx context.Context, seen uint64) (uint64, error) {
	for {
		a.mu.Lock()
		a.init()
		cur, ch := a.changeSeq, a.changed
		a.mu.Unlock()
		if cur > seen {
			return cur, nil
		}
		select {
		case <-ch:
		case <-ctx.Done():
			return cur, ctx.Err()
		}
	}
}

// Calls returns the start, resume and send calls in order.
func (a *dispatchFakeAgent) Calls() []dispatchAgentCall {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]dispatchAgentCall(nil), a.calls...)
}

// Ops returns the calls of kind op in order.
func (a *dispatchFakeAgent) Ops(op string) []dispatchAgentCall {
	var out []dispatchAgentCall
	for _, c := range a.Calls() {
		if c.Op == op {
			out = append(out, c)
		}
	}
	return out
}

// RunCount returns how many runs the unscripted starts and resumes created.
func (a *dispatchFakeAgent) RunCount() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.started)
}

// Overlaps counts the calls that began while another call for the same
// conversation was still in flight.
func (a *dispatchFakeAgent) Overlaps() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.overlaps
}

// dispatchFlowCall is one call the flow double received.
type dispatchFlowCall struct {
	Stuck intake.StuckAssistant
	Conv  ids.ConversationID
	Sess  ids.SessionID
	Key   ids.IdempotencyKey
	Tx    *gorm.DB
}

// dispatchFakeFlow scripts intake.AssistantFlow.
type dispatchFakeFlow struct {
	mu sync.Mutex

	// Policies is per project; Default answers the others.
	Policies map[ids.ProjectID]intake.AssistantPolicy
	Default  intake.AssistantPolicy
	// PolicyErr, ProposeErr, ClearErr and DiscardErr fail the call when set.
	PolicyErr, ProposeErr, ClearErr, DiscardErr error
	// LatestRuns is the run a proposal naming no run is made with, per
	// session; for a session without one the proposal fails.
	LatestRuns map[ids.SessionID]ids.RunID

	policies  []dispatchFlowCall
	proposals []dispatchFlowCall
	clears    []dispatchFlowCall
	discards  []dispatchFlowCall
}

// AssistantPolicy implements intake.AssistantFlow.
func (f *dispatchFakeFlow) AssistantPolicy(_ context.Context, tx *gorm.DB, project ids.ProjectID) (intake.AssistantPolicy, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.policies = append(f.policies, dispatchFlowCall{Tx: tx})
	if f.PolicyErr != nil {
		return intake.AssistantPolicy{}, f.PolicyErr
	}
	if p, ok := f.Policies[project]; ok {
		return p, nil
	}
	return f.Default, nil
}

// ProposeStuck implements intake.AssistantFlow.
func (f *dispatchFakeFlow) ProposeStuck(_ context.Context, s intake.StuckAssistant) (ids.RunID, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.proposals = append(f.proposals, dispatchFlowCall{Stuck: s})
	if f.ProposeErr != nil {
		return "", f.ProposeErr
	}
	if s.Run != "" {
		return s.Run, nil
	}
	if run, ok := f.LatestRuns[s.Session]; ok {
		return run, nil
	}
	return "", fmt.Errorf("no run of session %q", s.Session)
}

// ClearStuck implements intake.AssistantFlow.
func (f *dispatchFakeFlow) ClearStuck(_ context.Context, s intake.StuckAssistant) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.clears = append(f.clears, dispatchFlowCall{Stuck: s})
	return f.ClearErr
}

// DiscardConversation implements intake.AssistantFlow.
func (f *dispatchFakeFlow) DiscardConversation(_ context.Context, conv ids.ConversationID, session ids.SessionID, key ids.IdempotencyKey) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.discards = append(f.discards, dispatchFlowCall{Conv: conv, Sess: session, Key: key})
	return f.DiscardErr
}

// Proposals returns the stuck proposals in order.
func (f *dispatchFakeFlow) Proposals() []intake.StuckAssistant {
	f.mu.Lock()
	defer f.mu.Unlock()
	return dispatchStuckOf(f.proposals)
}

// Clears returns the stuck clears in order.
func (f *dispatchFakeFlow) Clears() []intake.StuckAssistant {
	f.mu.Lock()
	defer f.mu.Unlock()
	return dispatchStuckOf(f.clears)
}

// Discards returns the discard calls in order.
func (f *dispatchFakeFlow) Discards() []dispatchFlowCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]dispatchFlowCall(nil), f.discards...)
}

// PolicyTxs returns the transaction of every AssistantPolicy call.
func (f *dispatchFakeFlow) PolicyTxs() []*gorm.DB {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]*gorm.DB, len(f.policies))
	for i, c := range f.policies {
		out[i] = c.Tx
	}
	return out
}

func dispatchStuckOf(calls []dispatchFlowCall) []intake.StuckAssistant {
	out := make([]intake.StuckAssistant, len(calls))
	for i, c := range calls {
		out[i] = c.Stuck
	}
	return out
}

// dispatchFakeRoster is a fixed tenant roster that enters with tenanttest.
type dispatchFakeRoster struct {
	T       testing.TB
	Tenants []tenant.Tenant
	// ListErr is what List returns when set.
	ListErr error
}

// List implements intake.TenantRoster.
func (r *dispatchFakeRoster) List(context.Context) ([]tenant.Tenant, error) {
	if r.ListErr != nil {
		return nil, r.ListErr
	}
	return append([]tenant.Tenant(nil), r.Tenants...), nil
}

// EnterRegistered implements intake.TenantRoster.
func (r *dispatchFakeRoster) EnterRegistered(ctx context.Context, id tenant.ID) (context.Context, error) {
	for _, t := range r.Tenants {
		if t.ID == id {
			return tenanttest.Enter(r.T, ctx, id), nil
		}
	}
	return nil, fmt.Errorf("tenant %s: %w", id, tenant.ErrInvalidTenant)
}

// TestDispatchMigrationAddsStuckRunAndOpenRunIndex checks, from the schema,
// the column and the partial unique index of migration 0002.
func TestDispatchMigrationAddsStuckRunAndOpenRunIndex(t *testing.T) {
	h := openIntakeDB(t)

	var column struct {
		Type    string
		NotNull bool
		Default *string
	}
	if err := h.Raw("SELECT type, \"notnull\" AS not_null, dflt_value AS `default` FROM pragma_table_info('intake_conversations') WHERE name = 'stuck_run_id'").
		Row().Scan(&column.Type, &column.NotNull, &column.Default); err != nil {
		t.Fatalf("read column stuck_run_id: %v", err)
	}
	if column.Type != "TEXT" || !column.NotNull || column.Default == nil || *column.Default != "''" {
		t.Errorf("stuck_run_id = %+v, want TEXT NOT NULL DEFAULT ''", column)
	}

	var indexes []string
	if err := h.Raw("SELECT sql FROM sqlite_master WHERE type = 'index' AND tbl_name = 'intake_runs' AND sql LIKE '%WHERE%'").
		Scan(&indexes).Error; err != nil {
		t.Fatalf("read indexes: %v", err)
	}
	if len(indexes) != 1 {
		t.Fatalf("partial indexes of intake_runs = %q, want exactly one", indexes)
	}
	def := strings.Join(strings.Fields(indexes[0]), " ")
	for _, part := range []string{"UNIQUE INDEX", "intake_runs (tenant_id, conversation_id)", "WHERE outcome = ''"} {
		if !strings.Contains(def, part) {
			t.Errorf("index definition %q lacks %q", def, part)
		}
	}
}
