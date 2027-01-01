package intake

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"testing"

	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
)

var (
	_ FlowControls      = (*fakeFlowControls)(nil)
	_ ControlResultFeed = (*fakeControlFeed)(nil)
	_ changeseq.Seq     = (*fakeControlFeed)(nil)
	_ controlRoster     = (*fakeControlRoster)(nil)
	_ controlRunner     = (*fakeControlRunner)(nil)
)

// flowControlsCall is one call fakeFlowControls received.
type flowControlsCall struct {
	// Method is the name of the FlowControls method called.
	Method string
	Origin ControlOrigin
	// Args are the arguments after the origin, in order.
	Args []any
}

// fakeFlowControls answers each method with its programmed reply, or with
// errs[method] when that is set, and records every call.
type fakeFlowControls struct {
	mu         sync.Mutex
	registered ProjectRegistration
	policy     PolicySet
	submitted  RequirementSubmitted
	withdrawn  ControlReply
	answered   PendingAnswered
	given      GrantGiven
	revoked    ControlReply
	added      InstructionAdded
	deleted    ControlReply
	errs       map[string]error
	calls      []flowControlsCall
}

// record must be called with f.mu held.
func (f *fakeFlowControls) record(method string, o ControlOrigin, args ...any) error {
	f.calls = append(f.calls, flowControlsCall{Method: method, Origin: o, Args: args})
	return f.errs[method]
}

func (f *fakeFlowControls) RegisterProject(_ context.Context, o ControlOrigin, directory string) (ProjectRegistration, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record("RegisterProject", o, directory); err != nil {
		return ProjectRegistration{}, err
	}
	return f.registered, nil
}

func (f *fakeFlowControls) SetPolicy(_ context.Context, o ControlOrigin, project ids.ProjectID, parameters json.RawMessage) (PolicySet, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record("SetPolicy", o, project, parameters); err != nil {
		return PolicySet{}, err
	}
	return f.policy, nil
}

func (f *fakeFlowControls) SubmitRequirement(_ context.Context, o ControlOrigin, r RequirementSubmission) (RequirementSubmitted, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record("SubmitRequirement", o, r); err != nil {
		return RequirementSubmitted{}, err
	}
	return f.submitted, nil
}

func (f *fakeFlowControls) WithdrawRequirement(_ context.Context, o ControlOrigin, requirement ids.RequirementID) (ControlReply, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record("WithdrawRequirement", o, requirement); err != nil {
		return ControlReply{}, err
	}
	return f.withdrawn, nil
}

func (f *fakeFlowControls) AnswerPending(_ context.Context, o ControlOrigin, a PendingAnswer) (PendingAnswered, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record("AnswerPending", o, a); err != nil {
		return PendingAnswered{}, err
	}
	return f.answered, nil
}

func (f *fakeFlowControls) GiveGrant(_ context.Context, o ControlOrigin, g GrantRequest) (GrantGiven, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record("GiveGrant", o, g); err != nil {
		return GrantGiven{}, err
	}
	return f.given, nil
}

func (f *fakeFlowControls) RevokeGrant(_ context.Context, o ControlOrigin, grant string) (ControlReply, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record("RevokeGrant", o, grant); err != nil {
		return ControlReply{}, err
	}
	return f.revoked, nil
}

func (f *fakeFlowControls) AddInstruction(_ context.Context, o ControlOrigin, project ids.ProjectID) (InstructionAdded, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record("AddInstruction", o, project); err != nil {
		return InstructionAdded{}, err
	}
	return f.added, nil
}

func (f *fakeFlowControls) DeleteInstruction(_ context.Context, o ControlOrigin, instruction string) (ControlReply, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record("DeleteInstruction", o, instruction); err != nil {
		return ControlReply{}, err
	}
	return f.deleted, nil
}

func (f *fakeFlowControls) flowCalls() []flowControlsCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.calls)
}

// controlFeedRead is one read fakeControlFeed received.
type controlFeedRead struct {
	Tenant tenant.ID
	Tx     *gorm.DB
	After  string
	Limit  int
}

// fakeControlFeed serves the results added per tenant, in the order added, at
// most limit per page; a position is the decimal count of results before it.
// While a failure is set every read returns it; while stalled a page with
// results carries the position read after as its Next. Its Waiter is its own
// working sequence: call Bump after add.
type fakeControlFeed struct {
	fakeSeq

	mu      sync.Mutex
	results map[tenant.ID][]ControlFeedResult
	err     error
	stalled bool
	reads   []controlFeedRead
}

func (f *fakeControlFeed) add(id tenant.ID, rs ...ControlFeedResult) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.results == nil {
		f.results = map[tenant.ID][]ControlFeedResult{}
	}
	f.results[id] = append(f.results[id], rs...)
}

// fail makes every read return err; nil ends the failure.
func (f *fakeControlFeed) fail(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.err = err
}

// stall makes pages with results keep the position read after as their
// Next while on is true.
func (f *fakeControlFeed) stall(on bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.stalled = on
}

func (f *fakeControlFeed) ControlResultsAfter(ctx context.Context, tx *gorm.DB, after string, limit int) (ControlFeedPage, error) {
	id, ok := tenant.FromContext(ctx)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reads = append(f.reads, controlFeedRead{Tenant: id, Tx: tx, After: after, Limit: limit})
	if f.err != nil {
		return ControlFeedPage{}, f.err
	}
	if !ok {
		return ControlFeedPage{}, errors.New("fake control feed: no tenant in the context")
	}
	start := 0
	if after != "" {
		n, err := strconv.Atoi(after)
		if err != nil || n < 0 {
			return ControlFeedPage{}, fmt.Errorf("fake control feed: invalid position %q", after)
		}
		start = n
	}
	all := f.results[id]
	start = min(start, len(all))
	end := min(start+max(limit, 0), len(all))
	if end == start {
		return ControlFeedPage{Next: after}, nil
	}
	next := strconv.Itoa(end)
	if f.stalled {
		next = after
	}
	return ControlFeedPage{Results: slices.Clone(all[start:end]), Next: next}, nil
}

func (f *fakeControlFeed) readCalls() []controlFeedRead {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.reads)
}

// fakeControlRoster lists the programmed tenants, deleted ones included, and
// enters a listed tenant with tenanttest.Enter; it records the tenants
// entered.
type fakeControlRoster struct {
	t       testing.TB
	mu      sync.Mutex
	tenants []tenant.Tenant
	listErr error
	entered []tenant.ID
}

func (r *fakeControlRoster) List(context.Context) ([]tenant.Tenant, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.listErr != nil {
		return nil, r.listErr
	}
	return slices.Clone(r.tenants), nil
}

func (r *fakeControlRoster) EnterRegistered(ctx context.Context, id tenant.ID) (context.Context, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !slices.ContainsFunc(r.tenants, func(tn tenant.Tenant) bool { return tn.ID == id }) {
		return ctx, fmt.Errorf("fake control roster: tenant %q is not listed", id)
	}
	r.entered = append(r.entered, id)
	return tenanttest.Enter(r.t, ctx, id), nil
}

func (r *fakeControlRoster) enteredTenants() []tenant.ID {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.entered)
}

// controlRunnerCall is one call fakeControlRunner received.
type controlRunnerCall struct {
	Caller Caller
	Call   controlCall
}

// fakeControlRunner records every call and checks its key with toolKey. It
// then returns the programmed error, or invokes the call with the scoped key,
// the caller's conversation and the programmed words, and returns the
// programmed entry number with the reply's outcome and reason. An error of
// toolKey or Invoke is returned unchanged.
type fakeControlRunner struct {
	mu    sync.Mutex
	words string
	entry EntryNo
	err   error
	calls []controlRunnerCall
}

func (r *fakeControlRunner) run(ctx context.Context, c Caller, call controlCall) (controlRecord, error) {
	r.mu.Lock()
	r.calls = append(r.calls, controlRunnerCall{Caller: c, Call: call})
	words, entry, programmed := r.words, r.entry, r.err
	r.mu.Unlock()
	key, err := toolKey(c.Conversation, call.Key)
	if err != nil {
		return controlRecord{}, err
	}
	if programmed != nil {
		return controlRecord{}, programmed
	}
	reply, err := call.Invoke(ctx, ControlOrigin{Key: key, Conversation: c.Conversation, Words: words})
	if err != nil {
		return controlRecord{}, err
	}
	return controlRecord{Entry: entry, Outcome: reply.Outcome, Reason: reply.Reason}, nil
}

func (r *fakeControlRunner) runCalls() []controlRunnerCall {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.calls)
}

// TestControlDoublesRecordWhatTheyReceive checks that the control doubles
// answer as programmed and record every call.
func TestControlDoublesRecordWhatTheyReceive(t *testing.T) {
	ctx := context.Background()
	conv := ids.New[ids.ConversationID]()
	origin := ControlOrigin{Key: ids.IdempotencyKey(string(conv) + ":k1"), Conversation: conv, Words: "words"}
	boom := errors.New("boom")

	t.Run("flow controls", func(t *testing.T) {
		project := ids.New[ids.ProjectID]()
		params := json.RawMessage(`{"a":1}`)
		f := &fakeFlowControls{
			registered: ProjectRegistration{ControlReply: ControlReply{Outcome: ControlApplied}, Project: project, Remote: "r"},
			policy:     PolicySet{ControlReply: ControlReply{Outcome: ControlNotApplied, Reason: "no"}},
			added:      InstructionAdded{ControlReply: ControlReply{Outcome: ControlApplied}, Instruction: "i1"},
			errs:       map[string]error{"RevokeGrant": boom},
		}
		if got, err := f.RegisterProject(ctx, origin, "/srv/p"); err != nil || got.Project != project || got.Remote != "r" || got.Outcome != ControlApplied {
			t.Fatalf("RegisterProject = %+v, %v", got, err)
		}
		if got, err := f.SetPolicy(ctx, origin, project, params); err != nil || got.Outcome != ControlNotApplied || got.Reason != "no" {
			t.Fatalf("SetPolicy = %+v, %v", got, err)
		}
		if _, err := f.SubmitRequirement(ctx, origin, RequirementSubmission{Project: project, Statement: "s"}); err != nil {
			t.Fatalf("SubmitRequirement: %v", err)
		}
		if _, err := f.WithdrawRequirement(ctx, origin, "req"); err != nil {
			t.Fatalf("WithdrawRequirement: %v", err)
		}
		if _, err := f.AnswerPending(ctx, origin, PendingAnswer{Pending: "p", Choice: "agree"}); err != nil {
			t.Fatalf("AnswerPending: %v", err)
		}
		if _, err := f.GiveGrant(ctx, origin, GrantRequest{Project: project, GrantTerms: GrantTerms{Scope: "s", UntilRevoked: true}}); err != nil {
			t.Fatalf("GiveGrant: %v", err)
		}
		if _, err := f.RevokeGrant(ctx, origin, "g1"); !errors.Is(err, boom) {
			t.Fatalf("RevokeGrant error = %v, want boom", err)
		}
		if got, err := f.AddInstruction(ctx, origin, project); err != nil || got.Instruction != "i1" {
			t.Fatalf("AddInstruction = %+v, %v", got, err)
		}
		if _, err := f.DeleteInstruction(ctx, origin, "i1"); err != nil {
			t.Fatalf("DeleteInstruction: %v", err)
		}
		calls := f.flowCalls()
		var methods []string
		for _, c := range calls {
			if c.Origin != origin {
				t.Fatalf("%s origin = %+v, want %+v", c.Method, c.Origin, origin)
			}
			methods = append(methods, c.Method)
		}
		want := []string{"RegisterProject", "SetPolicy", "SubmitRequirement", "WithdrawRequirement", "AnswerPending", "GiveGrant", "RevokeGrant", "AddInstruction", "DeleteInstruction"}
		if !slices.Equal(methods, want) {
			t.Fatalf("methods = %v, want %v", methods, want)
		}
		if got, ok := calls[1].Args[1].(json.RawMessage); !ok || string(got) != string(params) || calls[1].Args[0] != project {
			t.Fatalf("SetPolicy args = %v", calls[1].Args)
		}
		if len(calls[7].Args) != 1 || calls[7].Args[0] != project {
			t.Fatalf("AddInstruction args = %v", calls[7].Args)
		}
	})

	t.Run("control feed", func(t *testing.T) {
		a := tenanttest.Enter(t, ctx, "tenant-a")
		b := tenanttest.Enter(t, ctx, "tenant-b")
		f := &fakeControlFeed{}
		f.add("tenant-a", ControlFeedResult{Key: "c:1", Outcome: ControlApplied}, ControlFeedResult{Key: "c:2"}, ControlFeedResult{Key: "c:3"})
		seen := f.ChangeSeq()
		f.Bump()
		if got, err := f.WaitChange(ctx, seen); err != nil || got != seen+1 {
			t.Fatalf("WaitChange = %d, %v", got, err)
		}
		tx := &gorm.DB{}
		page, err := f.ControlResultsAfter(a, tx, "", 2)
		if err != nil || len(page.Results) != 2 || page.Results[0].Key != "c:1" || page.Next != "2" {
			t.Fatalf("first page = %+v, %v", page, err)
		}
		page, err = f.ControlResultsAfter(a, tx, page.Next, 2)
		if err != nil || len(page.Results) != 1 || page.Results[0].Key != "c:3" || page.Next != "3" {
			t.Fatalf("second page = %+v, %v", page, err)
		}
		page, err = f.ControlResultsAfter(a, tx, page.Next, 2)
		if err != nil || len(page.Results) != 0 || page.Next != "3" {
			t.Fatalf("empty page = %+v, %v", page, err)
		}
		if page, err = f.ControlResultsAfter(b, tx, "", 2); err != nil || len(page.Results) != 0 || page.Next != "" {
			t.Fatalf("tenant b page = %+v, %v", page, err)
		}
		f.fail(boom)
		if _, err := f.ControlResultsAfter(a, tx, "", 2); !errors.Is(err, boom) {
			t.Fatalf("failing read error = %v, want boom", err)
		}
		f.fail(nil)
		if _, err := f.ControlResultsAfter(ctx, tx, "", 2); err == nil {
			t.Fatal("a read without a tenant succeeded")
		}
		f.stall(true)
		if page, err := f.ControlResultsAfter(a, tx, "1", 2); err != nil || len(page.Results) != 2 || page.Next != "1" {
			t.Fatalf("stalled page = %+v, %v", page, err)
		}
		f.stall(false)
		reads := f.readCalls()
		if len(reads) != 7 || reads[0] != (controlFeedRead{Tenant: "tenant-a", Tx: tx, After: "", Limit: 2}) || reads[3].Tenant != "tenant-b" {
			t.Fatalf("reads = %+v", reads)
		}
	})

	t.Run("control roster", func(t *testing.T) {
		r := &fakeControlRoster{t: t, tenants: []tenant.Tenant{
			{ID: "tenant-a", Status: tenant.StatusActive},
			{ID: "tenant-d", Status: tenant.StatusDeleted},
		}}
		listed, err := r.List(ctx)
		if err != nil || len(listed) != 2 {
			t.Fatalf("List = %+v, %v", listed, err)
		}
		entered, err := r.EnterRegistered(ctx, "tenant-a")
		if err != nil {
			t.Fatalf("EnterRegistered: %v", err)
		}
		if id, ok := tenant.FromContext(entered); !ok || id != "tenant-a" {
			t.Fatalf("entered tenant = %q, %v", id, ok)
		}
		if _, err := r.EnterRegistered(ctx, "tenant-x"); err == nil {
			t.Fatal("entering an unlisted tenant succeeded")
		}
		if got := r.enteredTenants(); !slices.Equal(got, []tenant.ID{"tenant-a"}) {
			t.Fatalf("entered = %v", got)
		}
		r.listErr = boom
		if _, err := r.List(ctx); !errors.Is(err, boom) {
			t.Fatalf("List error = %v, want boom", err)
		}
	})

	t.Run("control runner", func(t *testing.T) {
		c := Caller{Kind: SessionKindAssistant, Conversation: conv}
		r := &fakeControlRunner{words: "words", entry: 7}
		f := &fakeFlowControls{revoked: ControlReply{Outcome: ControlNotApplied, Reason: "why"}}
		d := controlDeps{Guard: &fakeGuard{caller: c}, Runner: r, Flow: f}
		invoke := func(ctx context.Context, o ControlOrigin) (ControlReply, error) {
			return d.Flow.RevokeGrant(ctx, o, "g1")
		}
		rec, err := d.Runner.run(ctx, c, controlCall{Key: "k1", Control: controlIDRevokeGrant, Target: "g1", Keyed: true, Invoke: invoke})
		if err != nil || rec != (controlRecord{Entry: 7, Outcome: ControlNotApplied, Reason: "why"}) {
			t.Fatalf("run = %+v, %v", rec, err)
		}
		if fc := f.flowCalls(); len(fc) != 1 || fc[0].Origin != origin || fc[0].Args[0] != "g1" {
			t.Fatalf("flow calls = %+v, want one RevokeGrant with origin %+v", fc, origin)
		}
		invoked := false
		failing := func(context.Context, ControlOrigin) (ControlReply, error) {
			invoked = true
			return ControlReply{}, boom
		}
		if _, err := r.run(ctx, c, controlCall{Key: "bad key", Invoke: failing}); !errors.Is(err, ErrInvalidRequest) || invoked {
			t.Fatalf("run with an invalid key = %v, invoked %v", err, invoked)
		}
		if _, err := r.run(ctx, c, controlCall{Key: "k2", Invoke: failing}); !errors.Is(err, boom) || !invoked {
			t.Fatalf("run with a failing invoke = %v, invoked %v", err, invoked)
		}
		invoked = false
		r.err = ErrConversationDiscarded
		if _, err := r.run(ctx, c, controlCall{Key: "k3", Invoke: failing}); !errors.Is(err, ErrConversationDiscarded) || invoked {
			t.Fatalf("run with a programmed error = %v, invoked %v", err, invoked)
		}
		calls := r.runCalls()
		if len(calls) != 4 || calls[0].Caller != c || calls[0].Call.Control != controlIDRevokeGrant || calls[0].Call.Target != "g1" || !calls[0].Call.Keyed || calls[3].Call.Key != "k3" {
			t.Fatalf("calls = %+v", calls)
		}
	})
}
