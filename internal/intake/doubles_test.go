package intake

import (
	"context"
	"errors"
	"sync"
	"testing"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
)

var (
	_ dispatcher       = (*fakeDispatcher)(nil)
	_ digester         = (*fakeDigester)(nil)
	_ liveReplies      = (*fakeLiveReplies)(nil)
	_ CallerSource     = (*fakeCallerSource)(nil)
	_ toolGuard        = (*fakeGuard)(nil)
	_ changeseq.Seq    = (*fakeSeq)(nil)
	_ bumper           = (*fakeSeq)(nil)
	_ changeseq.Waiter = (*fakeSeq)(nil)
)

type acceptCall struct {
	Tx   *gorm.DB
	Conv ids.ConversationID
	No   EntryNo
}

// fakeDispatcher answers accept with a programmed acceptance and records the
// transaction each call received.
type fakeDispatcher struct {
	mu       sync.Mutex
	result   acceptance
	err      error
	accepts  []acceptCall
	wakeList []ids.ConversationID
}

func (d *fakeDispatcher) accept(_ context.Context, tx *gorm.DB, conv ids.ConversationID, no EntryNo) (acceptance, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.accepts = append(d.accepts, acceptCall{Tx: tx, Conv: conv, No: no})
	if d.err != nil {
		return 0, d.err
	}
	if d.result == 0 {
		return acceptResume, nil
	}
	return d.result, nil
}

func (d *fakeDispatcher) wake(conv ids.ConversationID) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.wakeList = append(d.wakeList, conv)
}

func (d *fakeDispatcher) acceptCalls() []acceptCall {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]acceptCall(nil), d.accepts...)
}

func (d *fakeDispatcher) wakes() []ids.ConversationID {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]ids.ConversationID(nil), d.wakeList...)
}

type renderCall struct {
	Tx  *gorm.DB
	Req digestRequest
}

// fakeDigester returns a programmed tail and digest and records the
// transaction of each call.
type fakeDigester struct {
	mu        sync.Mutex
	tailValue digestPosition
	tailErr   error
	tailTxs   []*gorm.DB
	out       digest
	renderErr error
	renders   []renderCall
}

func (d *fakeDigester) tail(_ context.Context, tx *gorm.DB) (digestPosition, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.tailTxs = append(d.tailTxs, tx)
	return d.tailValue, d.tailErr
}

func (d *fakeDigester) render(_ context.Context, tx *gorm.DB, req digestRequest) (digest, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.renders = append(d.renders, renderCall{Tx: tx, Req: req})
	return d.out, d.renderErr
}

func (d *fakeDigester) renderCalls() []renderCall {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]renderCall(nil), d.renders...)
}

type watchCall struct {
	Conv ids.ConversationID
	Run  ids.RunID
}

// fakeLiveReplies serves a programmed text per run and records the watches.
type fakeLiveReplies struct {
	mu      sync.Mutex
	texts   map[ids.RunID]string
	err     error
	watches []watchCall
}

func (l *fakeLiveReplies) read(_ context.Context, _ ids.ConversationID, from LivePosition) (LiveReply, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.err != nil {
		return LiveReply{}, l.err
	}
	text, ok := l.texts[from.Run]
	if !ok {
		return LiveReply{}, nil
	}
	return LiveReply{Run: from.Run, From: from.From, Text: text}, nil
}

func (l *fakeLiveReplies) watch(_ context.Context, conv ids.ConversationID, run ids.RunID) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.watches = append(l.watches, watchCall{Conv: conv, Run: run})
}

func (l *fakeLiveReplies) watchCalls() []watchCall {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]watchCall(nil), l.watches...)
}

// fakeCallerSource returns a programmed caller or error.
type fakeCallerSource struct {
	caller Caller
	err    error
}

func (s *fakeCallerSource) CallerOf(context.Context) (Caller, error) {
	if s.err != nil {
		return Caller{}, s.err
	}
	return s.caller, nil
}

type finishCall struct {
	Caller Caller
	ToolID string
	Err    error
}

// fakeGuard admits a programmed caller or refuses with a programmed error
// and records the finishes.
type fakeGuard struct {
	mu       sync.Mutex
	caller   Caller
	err      error
	admitted []string
	finishes []finishCall
}

func (g *fakeGuard) admit(_ context.Context, toolID string, _ Audience) (Caller, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.admitted = append(g.admitted, toolID)
	if g.err != nil {
		return Caller{}, g.err
	}
	return g.caller, nil
}

func (g *fakeGuard) finish(_ context.Context, c Caller, toolID string, err error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.finishes = append(g.finishes, finishCall{Caller: c, ToolID: toolID, Err: err})
}

func (g *fakeGuard) finishCalls() []finishCall {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]finishCall(nil), g.finishes...)
}

// fakeSeq is a change sequence with a working WaitChange that counts bumps.
type fakeSeq struct {
	mu      sync.Mutex
	seq     uint64
	bumps   int
	changed chan struct{}
}

func (s *fakeSeq) ChangeSeq() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.seq
}

func (s *fakeSeq) WaitChange(ctx context.Context, seen uint64) (uint64, error) {
	for {
		s.mu.Lock()
		if s.changed == nil {
			s.changed = make(chan struct{})
		}
		seq, ch := s.seq, s.changed
		s.mu.Unlock()
		if seq > seen {
			return seq, nil
		}
		select {
		case <-ch:
		case <-ctx.Done():
			return seq, ctx.Err()
		}
	}
}

func (s *fakeSeq) Bump() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.seq++
	s.bumps++
	if s.changed != nil {
		close(s.changed)
	}
	s.changed = make(chan struct{})
}

func (s *fakeSeq) bumpCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.bumps
}

func TestInternalDoublesRecordWhatTheyReceive(t *testing.T) {
	ctx := context.Background()
	conv := ids.New[ids.ConversationID]()
	tx := &gorm.DB{}

	d := &fakeDispatcher{result: acceptDeliver}
	if got, err := d.accept(ctx, tx, conv, 3); err != nil || got != acceptDeliver {
		t.Fatalf("accept = %v, %v", got, err)
	}
	d.wake(conv)
	if calls := d.acceptCalls(); len(calls) != 1 || calls[0].Tx != tx || calls[0].No != 3 || calls[0].Conv != conv {
		t.Fatalf("accept calls = %+v", calls)
	}
	if w := d.wakes(); len(w) != 1 || w[0] != conv {
		t.Fatalf("wakes = %v", w)
	}

	g := &fakeDigester{tailValue: "p1", out: digest{Text: "t"}}
	if pos, err := g.tail(ctx, tx); err != nil || pos != "p1" {
		t.Fatalf("tail = %q, %v", pos, err)
	}
	req := digestRequest{Conversation: conv, From: "a", To: "b"}
	if out, err := g.render(ctx, tx, req); err != nil || out.Text != "t" {
		t.Fatalf("render = %+v, %v", out, err)
	}
	if calls := g.renderCalls(); len(calls) != 1 || calls[0].Tx != tx || calls[0].Req != req {
		t.Fatalf("render calls = %+v", calls)
	}

	l := &fakeLiveReplies{texts: map[ids.RunID]string{"r": "hi"}}
	if got, _ := l.read(ctx, conv, LivePosition{Run: "r"}); got.Text != "hi" {
		t.Fatalf("read = %+v", got)
	}
	l.watch(ctx, conv, "r")
	if w := l.watchCalls(); len(w) != 1 || w[0] != (watchCall{Conv: conv, Run: "r"}) {
		t.Fatalf("watches = %+v", w)
	}

	refused := errors.New("refused")
	guard := &fakeGuard{err: refused}
	if _, err := guard.admit(ctx, "query_list", AudienceAll); !errors.Is(err, refused) {
		t.Fatalf("admit = %v", err)
	}
	guard.finish(ctx, Caller{}, "query_list", refused)
	if f := guard.finishCalls(); len(f) != 1 || f[0].ToolID != "query_list" || !errors.Is(f[0].Err, refused) {
		t.Fatalf("finishes = %+v", f)
	}

	src := &fakeCallerSource{caller: Caller{Kind: SessionKindAssistant}}
	if c, err := src.CallerOf(ctx); err != nil || !c.Assistant() {
		t.Fatalf("CallerOf = %+v, %v", c, err)
	}
	src.err = ErrNoCaller
	if _, err := src.CallerOf(ctx); !errors.Is(err, ErrNoCaller) {
		t.Fatalf("CallerOf error = %v", err)
	}

	var seq fakeSeq
	seq.Bump()
	seq.Bump()
	if got, err := seq.WaitChange(ctx, 1); err != nil || got != 2 || seq.bumpCount() != 2 {
		t.Fatalf("WaitChange = %d, %v; bumps %d", got, err, seq.bumpCount())
	}
}
