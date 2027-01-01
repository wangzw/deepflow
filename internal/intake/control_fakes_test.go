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
	_ flowControls      = (*fakeFlowControls)(nil)
	_ controlResultFeed = (*fakeControlFeed)(nil)
	_ changeseq.Seq     = (*fakeControlFeed)(nil)
	_ controlRoster     = (*fakeControlRoster)(nil)
	_ controlRunner     = (*fakeControlRunner)(nil)
)

// flowControlsCall is one call fakeFlowControls received.
type flowControlsCall struct {
	// Method is the name of the flowControls method called.
	Method string
	Origin controlOrigin
	// Args are the arguments after the origin, in order.
	Args []any
}

// fakeFlowControls answers each method with its programmed reply, or with
// errs[method] when that is set, and records every call.
type fakeFlowControls struct {
	mu         sync.Mutex
	registered projectRegistration
	policy     policySet
	submitted  requirementSubmitted
	withdrawn  controlReply
	answered   pendingAnswered
	given      grantGiven
	revoked    controlReply
	added      instructionAdded
	deleted    controlReply
	errs       map[string]error
	calls      []flowControlsCall
}

// record must be called with f.mu held.
func (f *fakeFlowControls) record(method string, o controlOrigin, args ...any) error {
	f.calls = append(f.calls, flowControlsCall{Method: method, Origin: o, Args: args})
	return f.errs[method]
}

func (f *fakeFlowControls) registerProject(_ context.Context, o controlOrigin, directory string) (projectRegistration, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record("registerProject", o, directory); err != nil {
		return projectRegistration{}, err
	}
	return f.registered, nil
}

func (f *fakeFlowControls) setPolicy(_ context.Context, o controlOrigin, project ids.ProjectID, parameters json.RawMessage) (policySet, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record("setPolicy", o, project, parameters); err != nil {
		return policySet{}, err
	}
	return f.policy, nil
}

func (f *fakeFlowControls) submitRequirement(_ context.Context, o controlOrigin, r requirementSubmission) (requirementSubmitted, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record("submitRequirement", o, r); err != nil {
		return requirementSubmitted{}, err
	}
	return f.submitted, nil
}

func (f *fakeFlowControls) withdrawRequirement(_ context.Context, o controlOrigin, requirement ids.RequirementID) (controlReply, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record("withdrawRequirement", o, requirement); err != nil {
		return controlReply{}, err
	}
	return f.withdrawn, nil
}

func (f *fakeFlowControls) answerPending(_ context.Context, o controlOrigin, a pendingAnswer) (pendingAnswered, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record("answerPending", o, a); err != nil {
		return pendingAnswered{}, err
	}
	return f.answered, nil
}

func (f *fakeFlowControls) giveGrant(_ context.Context, o controlOrigin, g grantRequest) (grantGiven, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record("giveGrant", o, g); err != nil {
		return grantGiven{}, err
	}
	return f.given, nil
}

func (f *fakeFlowControls) revokeGrant(_ context.Context, o controlOrigin, grant string) (controlReply, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record("revokeGrant", o, grant); err != nil {
		return controlReply{}, err
	}
	return f.revoked, nil
}

func (f *fakeFlowControls) addInstruction(_ context.Context, o controlOrigin, project ids.ProjectID) (instructionAdded, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record("addInstruction", o, project); err != nil {
		return instructionAdded{}, err
	}
	return f.added, nil
}

func (f *fakeFlowControls) deleteInstruction(_ context.Context, o controlOrigin, instruction string) (controlReply, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record("deleteInstruction", o, instruction); err != nil {
		return controlReply{}, err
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
	results map[tenant.ID][]controlFeedResult
	err     error
	stalled bool
	reads   []controlFeedRead
}

func (f *fakeControlFeed) add(id tenant.ID, rs ...controlFeedResult) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.results == nil {
		f.results = map[tenant.ID][]controlFeedResult{}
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

func (f *fakeControlFeed) controlResultsAfter(ctx context.Context, tx *gorm.DB, after string, limit int) (controlFeedPage, error) {
	id, ok := tenant.FromContext(ctx)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reads = append(f.reads, controlFeedRead{Tenant: id, Tx: tx, After: after, Limit: limit})
	if f.err != nil {
		return controlFeedPage{}, f.err
	}
	if !ok {
		return controlFeedPage{}, errors.New("fake control feed: no tenant in the context")
	}
	start := 0
	if after != "" {
		n, err := strconv.Atoi(after)
		if err != nil || n < 0 {
			return controlFeedPage{}, fmt.Errorf("fake control feed: invalid position %q", after)
		}
		start = n
	}
	all := f.results[id]
	start = min(start, len(all))
	end := min(start+max(limit, 0), len(all))
	if end == start {
		return controlFeedPage{Next: after}, nil
	}
	next := strconv.Itoa(end)
	if f.stalled {
		next = after
	}
	return controlFeedPage{Results: slices.Clone(all[start:end]), Next: next}, nil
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
	reply, err := call.Invoke(ctx, controlOrigin{Key: key, Conversation: c.Conversation, Words: words})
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
	origin := controlOrigin{Key: ids.IdempotencyKey(string(conv) + ":k1"), Conversation: conv, Words: "words"}
	boom := errors.New("boom")

	t.Run("flow controls", func(t *testing.T) {
		project := ids.New[ids.ProjectID]()
		params := json.RawMessage(`{"a":1}`)
		f := &fakeFlowControls{
			registered: projectRegistration{controlReply: controlReply{Outcome: ControlApplied}, Project: project, Remote: "r"},
			policy:     policySet{controlReply: controlReply{Outcome: ControlNotApplied, Reason: "no"}},
			added:      instructionAdded{controlReply: controlReply{Outcome: ControlApplied}, Instruction: "i1"},
			errs:       map[string]error{"revokeGrant": boom},
		}
		if got, err := f.registerProject(ctx, origin, "/srv/p"); err != nil || got.Project != project || got.Remote != "r" || got.Outcome != ControlApplied {
			t.Fatalf("registerProject = %+v, %v", got, err)
		}
		if got, err := f.setPolicy(ctx, origin, project, params); err != nil || got.Outcome != ControlNotApplied || got.Reason != "no" {
			t.Fatalf("setPolicy = %+v, %v", got, err)
		}
		if _, err := f.submitRequirement(ctx, origin, requirementSubmission{Project: project, Statement: "s"}); err != nil {
			t.Fatalf("submitRequirement: %v", err)
		}
		if _, err := f.withdrawRequirement(ctx, origin, "req"); err != nil {
			t.Fatalf("withdrawRequirement: %v", err)
		}
		if _, err := f.answerPending(ctx, origin, pendingAnswer{Pending: "p", Choice: "agree"}); err != nil {
			t.Fatalf("answerPending: %v", err)
		}
		if _, err := f.giveGrant(ctx, origin, grantRequest{Project: project, grantTerms: grantTerms{Scope: "s", UntilRevoked: true}}); err != nil {
			t.Fatalf("giveGrant: %v", err)
		}
		if _, err := f.revokeGrant(ctx, origin, "g1"); !errors.Is(err, boom) {
			t.Fatalf("revokeGrant error = %v, want boom", err)
		}
		if got, err := f.addInstruction(ctx, origin, project); err != nil || got.Instruction != "i1" {
			t.Fatalf("addInstruction = %+v, %v", got, err)
		}
		if _, err := f.deleteInstruction(ctx, origin, "i1"); err != nil {
			t.Fatalf("deleteInstruction: %v", err)
		}
		calls := f.flowCalls()
		var methods []string
		for _, c := range calls {
			if c.Origin != origin {
				t.Fatalf("%s origin = %+v, want %+v", c.Method, c.Origin, origin)
			}
			methods = append(methods, c.Method)
		}
		want := []string{"registerProject", "setPolicy", "submitRequirement", "withdrawRequirement", "answerPending", "giveGrant", "revokeGrant", "addInstruction", "deleteInstruction"}
		if !slices.Equal(methods, want) {
			t.Fatalf("methods = %v, want %v", methods, want)
		}
		if got, ok := calls[1].Args[1].(json.RawMessage); !ok || string(got) != string(params) || calls[1].Args[0] != project {
			t.Fatalf("setPolicy args = %v", calls[1].Args)
		}
		if len(calls[7].Args) != 1 || calls[7].Args[0] != project {
			t.Fatalf("addInstruction args = %v", calls[7].Args)
		}
	})

	t.Run("control feed", func(t *testing.T) {
		a := tenanttest.Enter(t, ctx, "tenant-a")
		b := tenanttest.Enter(t, ctx, "tenant-b")
		f := &fakeControlFeed{}
		f.add("tenant-a", controlFeedResult{Key: "c:1", Outcome: ControlApplied}, controlFeedResult{Key: "c:2"}, controlFeedResult{Key: "c:3"})
		seen := f.ChangeSeq()
		f.Bump()
		if got, err := f.WaitChange(ctx, seen); err != nil || got != seen+1 {
			t.Fatalf("WaitChange = %d, %v", got, err)
		}
		tx := &gorm.DB{}
		page, err := f.controlResultsAfter(a, tx, "", 2)
		if err != nil || len(page.Results) != 2 || page.Results[0].Key != "c:1" || page.Next != "2" {
			t.Fatalf("first page = %+v, %v", page, err)
		}
		page, err = f.controlResultsAfter(a, tx, page.Next, 2)
		if err != nil || len(page.Results) != 1 || page.Results[0].Key != "c:3" || page.Next != "3" {
			t.Fatalf("second page = %+v, %v", page, err)
		}
		page, err = f.controlResultsAfter(a, tx, page.Next, 2)
		if err != nil || len(page.Results) != 0 || page.Next != "3" {
			t.Fatalf("empty page = %+v, %v", page, err)
		}
		if page, err = f.controlResultsAfter(b, tx, "", 2); err != nil || len(page.Results) != 0 || page.Next != "" {
			t.Fatalf("tenant b page = %+v, %v", page, err)
		}
		f.fail(boom)
		if _, err := f.controlResultsAfter(a, tx, "", 2); !errors.Is(err, boom) {
			t.Fatalf("failing read error = %v, want boom", err)
		}
		f.fail(nil)
		if _, err := f.controlResultsAfter(ctx, tx, "", 2); err == nil {
			t.Fatal("a read without a tenant succeeded")
		}
		f.stall(true)
		if page, err := f.controlResultsAfter(a, tx, "1", 2); err != nil || len(page.Results) != 2 || page.Next != "1" {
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
		f := &fakeFlowControls{revoked: controlReply{Outcome: ControlNotApplied, Reason: "why"}}
		d := controlDeps{Guard: &fakeGuard{caller: c}, Runner: r, Flow: f}
		invoke := func(ctx context.Context, o controlOrigin) (controlReply, error) {
			return d.Flow.revokeGrant(ctx, o, "g1")
		}
		rec, err := d.Runner.run(ctx, c, controlCall{Key: "k1", Control: controlIDRevokeGrant, Target: "g1", Keyed: true, Invoke: invoke})
		if err != nil || rec != (controlRecord{Entry: 7, Outcome: ControlNotApplied, Reason: "why"}) {
			t.Fatalf("run = %+v, %v", rec, err)
		}
		if fc := f.flowCalls(); len(fc) != 1 || fc[0].Origin != origin || fc[0].Args[0] != "g1" {
			t.Fatalf("flow calls = %+v, want one revokeGrant with origin %+v", fc, origin)
		}
		invoked := false
		failing := func(context.Context, controlOrigin) (controlReply, error) {
			invoked = true
			return controlReply{}, boom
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
