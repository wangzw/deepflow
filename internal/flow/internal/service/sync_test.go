package service_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/internal/records"
	"github.com/wangzw/deepflow/internal/flow/internal/service"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
)

const (
	tellWait                      = 7 * time.Second
	newProject ids.ProjectID      = "00000000-0000-0000-0000-0000000000a3"
	tellID     ids.IdempotencyKey = "conv:tell"
	hostSecret                    = "/host/secret/dir"
)

// signalWaiter tells the test that a call is about to wait for a change.
type signalWaiter struct {
	changeseq.Waiter
	waiting chan struct{}
}

func (w signalWaiter) WaitChange(ctx context.Context, seen uint64) (uint64, error) {
	w.waiting <- struct{}{}
	return w.Waiter.WaitChange(ctx, seen)
}

// registrar is a registrar that stores a policy and records its reply in one
// transaction, as design-flow's registration does.
type registrar struct {
	r         rig
	project   ids.ProjectID
	reply     flow.ControlReply
	err       error
	failAfter error
	twice     bool
	skip      bool
	swallow   bool
	calls     int
}

func (g *registrar) Register(ctx context.Context, _ flow.RegisterProject, record service.RecordFunc) error {
	g.calls++
	if g.err != nil || g.skip {
		return g.err
	}
	return g.r.s.Transact(ctx, func(ctx context.Context, tx *gorm.DB) error {
		if g.reply.Outcome == flow.OutcomeApplied {
			p := store.Policy{Project: g.project, Document: []byte(`{}`), UpdatedAt: at(0)}
			if err := g.r.s.PutPolicy(ctx, tx, p); err != nil {
				return err
			}
		}
		if err := record(ctx, tx, g.project, g.reply); err != nil && !g.swallow {
			return err
		}
		if g.twice {
			if err := record(ctx, tx, g.project, g.reply); err != nil {
				return err
			}
		}
		return g.failAfter
	})
}

// withWaiting returns a service with reg and a short tell wait, and the channel
// that gets a value each time a call waits for a change.
func (r rig) withWaiting(reg service.Registrar) (*service.Service, chan struct{}) {
	r.t.Helper()
	waiting := make(chan struct{}, 64)
	svc, err := service.New(service.Config{
		DB: r.db, Store: r.s, Changes: signalWaiter{Waiter: r.s, waiting: waiting}, Journal: r.journal, Ledger: r.ledger,
		Agent: r.agent, Clock: r.clock, Registrar: reg, TellWait: tellWait,
	})
	if err != nil {
		r.t.Fatalf("service.New: %v", err)
	}
	return svc, waiting
}

type callResult struct {
	reply flow.ControlReply
	err   error
}

func callAsync(ctx context.Context, svc *service.Service, req flow.ControlRequest) <-chan callResult {
	done := make(chan callResult, 1)
	go func() {
		reply, err := svc.Call(ctx, req)
		done <- callResult{reply, err}
	}()
	return done
}

// await waits until a call waits for a change and fails when a call returns
// first.
func await(t *testing.T, waiting <-chan struct{}, calls ...<-chan callResult) {
	t.Helper()
	cases := []reflect.SelectCase{{Dir: reflect.SelectRecv, Chan: reflect.ValueOf(waiting)}}
	for _, c := range calls {
		cases = append(cases, reflect.SelectCase{Dir: reflect.SelectRecv, Chan: reflect.ValueOf(c)})
	}
	i, v, _ := reflect.Select(cases)
	if i > 0 {
		res := v.Interface().(callResult)
		t.Fatalf("call %d returned %+v, %v before waiting for a change", i, res.reply, res.err)
	}
}

func tellReply(o flow.TellOutcome, reason string) flow.ControlReply {
	return flow.ControlReply{Outcome: flow.OutcomeApplied, Reason: reason, Detail: flow.TellDetail{Outcome: o}}
}

func tellRequest() flow.ControlRequest {
	return request(tellID, flow.TellSession{Session: sessionEng, Text: "keep going"})
}

// checkResulted checks that id is stored with reply, final, at the step
// resulted, with project.
func (r rig) checkResulted(id ids.IdempotencyKey, project ids.ProjectID, reply flow.ControlReply) {
	r.t.Helper()
	c, ok := r.control(id)
	if !ok || c.Project != project || c.Outcome != string(reply.Outcome) || c.Reason != reply.Reason ||
		c.Step != records.StepResulted || !c.Final {
		r.t.Errorf("control %s stored as %+v (found %t); want project %q, reply %+v, final, step resulted", id, c, ok, project, reply)
	}
}

func (r rig) checkRecordKinds(id ids.IdempotencyKey, want ...flow.ControlRecordKind) []flow.ControlRecord {
	r.t.Helper()
	recs := r.records(id)
	var got []flow.ControlRecordKind
	for _, rec := range recs {
		got = append(got, rec.Kind)
	}
	if !reflect.DeepEqual(got, want) {
		r.t.Fatalf("record kinds of %s = %v, want %v", id, got, want)
	}
	return recs
}

func TestRegisterProject(t *testing.T) {
	req := request("conv:reg", flow.RegisterProject{Directory: "/work/app"})
	applied := flow.ControlReply{
		Outcome: flow.OutcomeApplied, Detail: flow.RegisterProjectDetail{Project: newProject, Remote: "git@example.test:a/b.git"},
	}
	refused := flow.ControlReply{Outcome: flow.OutcomeNotApplied, Reason: "the directory is not a git repository"}

	t.Run("applied", func(t *testing.T) {
		r := open(t)
		g := &registrar{r: r, project: newProject, reply: applied}
		svc, _ := r.withWaiting(g)
		got, err := svc.Call(r.ctx, req)
		if err != nil || !reflect.DeepEqual(got, applied) {
			t.Fatalf("Call = %+v, %v; want %+v", got, err, applied)
		}
		r.checkResulted(req.ID, newProject, applied)
		recs := r.checkRecordKinds(req.ID, flow.ControlRecordRecorded)
		if recs[0].Outcome != flow.OutcomeApplied || !reflect.DeepEqual(recs[0].Detail, applied.Detail) ||
			recs[0].Project != newProject || recs[0].Target != "/work/app" {
			t.Errorf("record = %+v, want the registration's reply, project and directory", recs[0])
		}
		if in, w := r.inputs(), r.wakes.got(); len(in) != 0 || len(w) != 0 {
			t.Errorf("registration added inputs %+v and woke %q, want neither", in, w)
		}
	})
	t.Run("refused", func(t *testing.T) {
		r := open(t)
		g := &registrar{r: r, reply: refused}
		svc, _ := r.withWaiting(g)
		got, err := svc.Call(r.ctx, req)
		if err != nil || !reflect.DeepEqual(got, refused) {
			t.Fatalf("Call = %+v, %v; want %+v", got, err, refused)
		}
		r.checkResulted(req.ID, "", refused)
		r.checkRecordKinds(req.ID, flow.ControlRecordRecorded)
	})
	t.Run("nothing recorded", func(t *testing.T) {
		boom := errors.New("boom at " + hostSecret)
		cases := map[string]*registrar{
			"registrar error":       {err: boom},
			"failure after record":  {project: newProject, reply: applied, failAfter: boom},
			"record called twice":   {project: newProject, reply: applied, twice: true},
			"record never called":   {skip: true},
			"pending reply":         {reply: flow.ControlReply{Outcome: flow.OutcomePending}},
			"applied without id":    {reply: applied},
			"detail of another one": {project: newProject, reply: flow.ControlReply{Outcome: flow.OutcomeApplied, Detail: flow.GiveGrantDetail{}}},
		}
		for name, g := range cases {
			t.Run(name, func(t *testing.T) {
				r := open(t)
				g.r = r
				svc, _ := r.withWaiting(g)
				got, err := svc.Call(r.ctx, req)
				if err == nil {
					t.Fatalf("Call = %+v, nil; want an error", got)
				}
				if strings.Contains(err.Error(), hostSecret) {
					t.Errorf("error text %q carries the cause's text", err)
				}
				r.checkNothing(req.ID)
			})
		}
		t.Run("record error swallowed by the registrar", func(t *testing.T) {
			r := open(t)
			svc, _ := r.withWaiting(&registrar{r: r, reply: applied, swallow: true})
			got, err := svc.Call(r.ctx, req)
			if err == nil || !errors.Is(err, core.ErrInvalid) {
				t.Errorf("Call = %+v, %v; want record's error, classed invalid", got, err)
			}
			r.checkNothing(req.ID)
		})
		t.Run("cause is kept", func(t *testing.T) {
			r := open(t)
			svc, _ := r.withWaiting(&registrar{r: r, err: boom})
			if _, err := svc.Call(r.ctx, req); !errors.Is(err, boom) {
				t.Errorf("Call error = %v, want it to wrap the registrar's", err)
			}
		})
	})
	t.Run("registrar conflict is class and id only", func(t *testing.T) {
		r := open(t)
		svc, _ := r.withWaiting(&registrar{r: r, err: fmt.Errorf("%w: %s", flow.ErrIDConflict, hostSecret)})
		_, err := svc.Call(r.ctx, req)
		if !errors.Is(err, flow.ErrIDConflict) {
			t.Fatalf("Call error = %v, want ErrIDConflict", err)
		}
		if strings.Contains(err.Error(), hostSecret) {
			t.Errorf("error text %q carries the registrar's text", err)
		}
	})
	t.Run("repeat and conflict", func(t *testing.T) {
		r := open(t)
		g := &registrar{r: r, project: newProject, reply: applied}
		svc, _ := r.withWaiting(g)
		if _, err := svc.Call(r.ctx, req); err != nil {
			t.Fatalf("first Call: %v", err)
		}
		got, err := svc.Call(r.ctx, req)
		if err != nil || !reflect.DeepEqual(got, applied) {
			t.Errorf("repeat = %+v, %v; want the first reply", got, err)
		}
		other := request(req.ID, flow.RegisterProject{Directory: "/work/other"})
		if _, err := svc.Call(r.ctx, other); !errors.Is(err, flow.ErrIDConflict) {
			t.Errorf("another directory: error %v, want ErrIDConflict", err)
		}
		if g.calls != 1 {
			t.Errorf("registrar called %d times, want once", g.calls)
		}
		r.checkRecordKinds(req.ID, flow.ControlRecordRecorded)
	})
	t.Run("requires tenant", func(t *testing.T) {
		r := open(t)
		svc, _ := r.withWaiting(&registrar{r: r})
		if _, err := svc.Call(t.Context(), req); err == nil {
			t.Error("Call without a tenant returned nil")
		}
	})
}

func TestTellReturnsOutcome(t *testing.T) {
	for name, reply := range map[string]flow.ControlReply{
		"delivered": tellReply(flow.TellDelivered, ""),
		"handed":    tellReply(flow.TellHandedToEngine, ""),
		"ended":     tellReply(flow.TellEnded, "the session has ended"),
	} {
		t.Run(name, func(t *testing.T) {
			r := open(t)
			world(r)
			svc, waiting := r.withWaiting(noRegistrar{})
			done := callAsync(r.ctx, svc, tellRequest())
			await(t, waiting, done)
			r.result(tellID, reply, 2)
			got := <-done
			if got.err != nil || !reflect.DeepEqual(got.reply, reply) {
				t.Fatalf("Call = %+v, %v; want %+v", got.reply, got.err, reply)
			}
			r.checkResulted(tellID, registered, reply)
			recs := r.checkRecordKinds(tellID, flow.ControlRecordRecorded)
			if recs[0].Outcome != flow.OutcomeApplied || recs[0].Tell != reply.Detail.(flow.TellDetail).Outcome {
				t.Errorf("record = %+v, want the outcome written", recs[0])
			}
			if in, w := r.inputs(), r.wakes.got(); len(in) != 1 || !reflect.DeepEqual(w, []ids.ProjectID{registered}) {
				t.Errorf("inputs %+v, wakes %q; want one input and one wake of the project", in, w)
			}
		})
	}
}

func TestTellTimeLimit(t *testing.T) {
	r := open(t)
	world(r)
	svc, waiting := r.withWaiting(noRegistrar{})
	done := callAsync(r.ctx, svc, tellRequest())
	await(t, waiting, done)
	r.clock.Advance(tellWait)
	handed := tellReply(flow.TellHandedToEngine, "")
	got := <-done
	if got.err != nil || !reflect.DeepEqual(got.reply, handed) {
		t.Fatalf("Call = %+v, %v; want %+v", got.reply, got.err, handed)
	}
	r.checkResulted(tellID, registered, handed)
	r.checkRecordKinds(tellID, flow.ControlRecordRecorded)

	delivered := tellReply(flow.TellDelivered, "")
	r.result(tellID, delivered, 3)
	recs := r.checkRecordKinds(tellID, flow.ControlRecordRecorded, flow.ControlRecordResulted)
	if recs[0].Tell != flow.TellHandedToEngine || recs[1].Tell != flow.TellDelivered {
		t.Errorf("tell outcomes of the records = %q, %q; want handed then delivered", recs[0].Tell, recs[1].Tell)
	}
	again, err := svc.Call(r.ctx, tellRequest())
	if err != nil || !reflect.DeepEqual(again, delivered) {
		t.Errorf("repeat after delivery = %+v, %v; want the delivered reply", again, err)
	}
}

func TestTellTimeLimitKeepsLaterOutcome(t *testing.T) {
	r := open(t)
	world(r)
	svc, waiting := r.withWaiting(noRegistrar{})
	done := callAsync(r.ctx, svc, tellRequest())
	await(t, waiting, done)
	ended := tellReply(flow.TellEnded, "the session has ended")
	r.result(tellID, ended, 2)
	if got := <-done; got.err != nil || !reflect.DeepEqual(got.reply, ended) {
		t.Fatalf("Call = %+v, %v; want %+v", got.reply, got.err, ended)
	}
	if n := r.clock.Waiters(); n != 0 {
		t.Errorf("%d timers left armed after the call", n)
	}
}

func TestTellContextEnds(t *testing.T) {
	r := open(t)
	world(r)
	svc, waiting := r.withWaiting(noRegistrar{})
	ctx, cancel := context.WithCancel(r.ctx)
	defer cancel()
	done := callAsync(ctx, svc, tellRequest())
	await(t, waiting, done)
	cancel()
	handed := tellReply(flow.TellHandedToEngine, "")
	got := <-done
	if got.err != nil || !reflect.DeepEqual(got.reply, handed) {
		t.Fatalf("Call = %+v, %v; want %+v", got.reply, got.err, handed)
	}
	r.checkResulted(tellID, registered, handed)
	r.checkRecordKinds(tellID, flow.ControlRecordRecorded)
	if n := r.clock.Waiters(); n != 0 {
		t.Errorf("%d timers left armed after the call", n)
	}
}

func TestTellRepeatWhileWaiting(t *testing.T) {
	r := open(t)
	world(r)
	svc, waiting := r.withWaiting(noRegistrar{})
	first := callAsync(r.ctx, svc, tellRequest())
	await(t, waiting, first)
	second := callAsync(r.ctx, svc, tellRequest())
	await(t, waiting, first, second)
	delivered := tellReply(flow.TellDelivered, "")
	r.result(tellID, delivered, 2)
	for i, c := range []<-chan callResult{first, second} {
		if got := <-c; got.err != nil || !reflect.DeepEqual(got.reply, delivered) {
			t.Errorf("call %d = %+v, %v; want %+v", i+1, got.reply, got.err, delivered)
		}
	}
	if in := r.inputs(); len(in) != 1 {
		t.Errorf("%d inputs, want one", len(in))
	}
	r.checkRecordKinds(tellID, flow.ControlRecordRecorded)
	other := request(tellID, flow.TellSession{Session: sessionEng, Text: "something else"})
	if _, err := svc.Call(r.ctx, other); err != nil {
		t.Errorf("repeat with other words: %v", err)
	}
	another := request(tellID, flow.TellSession{Session: sessionAss, Text: "keep going"})
	if _, err := svc.Call(r.ctx, another); !errors.Is(err, flow.ErrIDConflict) {
		t.Errorf("repeat for another session: error %v, want ErrIDConflict", err)
	}
}

func TestTellRepeatWaitsToTheLimit(t *testing.T) {
	r := open(t)
	world(r)
	svc, waiting := r.withWaiting(noRegistrar{})
	first := callAsync(r.ctx, svc, tellRequest())
	await(t, waiting, first)
	second := callAsync(r.ctx, svc, tellRequest())
	await(t, waiting, first, second)
	r.clock.Advance(tellWait)
	handed := tellReply(flow.TellHandedToEngine, "")
	for i, c := range []<-chan callResult{first, second} {
		if got := <-c; got.err != nil || !reflect.DeepEqual(got.reply, handed) {
			t.Errorf("call %d = %+v, %v; want %+v", i+1, got.reply, got.err, handed)
		}
	}
	r.checkRecordKinds(tellID, flow.ControlRecordRecorded)
}

func TestTellRefusesUnknownSession(t *testing.T) {
	r := open(t)
	world(r)
	svc, waiting := r.withWaiting(noRegistrar{})
	got, err := svc.Call(r.ctx, request(tellID, flow.TellSession{Session: sessionGone, Text: "hello"}))
	if err != nil || got.Outcome != flow.OutcomeNotApplied || !strings.Contains(got.Reason, string(sessionGone)) {
		t.Fatalf("Call = %+v, %v; want a refusal naming the session", got, err)
	}
	if len(waiting) != 0 {
		t.Error("a refused tell waited for a change")
	}
	c, ok := r.control(tellID)
	if !ok || c.Outcome != string(flow.OutcomeNotApplied) || !c.Final {
		t.Errorf("stored control %+v (found %t), want a final refusal", c, ok)
	}
	r.checkRecordKinds(tellID, flow.ControlRecordRecorded)
	for _, in := range r.inputs() {
		t.Errorf("input %+v added", in)
	}
	if w := r.wakes.got(); len(w) != 0 {
		t.Errorf("lines woken: %q", w)
	}
}
