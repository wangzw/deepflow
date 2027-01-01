package intake

import (
	"context"
	"slices"
	"sync"

	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// Exports of the dispatch area for the external test package.
type (
	DispatchConfig = dispatchConfig
	RelayedReply   = relayedReply
	DigestPosition = digestPosition
	Digest         = digest
	DigestRequest  = digestRequest
	FakeDigester   = fakeDigester
	FakeLive       = fakeLiveReplies
	FakeSeq        = fakeSeq
	Dispatcher     = assistantDispatcher
	Acceptance     = acceptance
	RunNote        = runNote
	NoteKind       = noteKind
	Applied        = applied
)

var (
	RunKey          = runKey
	ParseRunKey     = parseRunKey
	MessageID       = messageID
	ParseMessageID  = parseMessageID
	UnansweredWords = unansweredWords
	ErrRunUnknown   = errRunUnknown
)

// DefaultRetryAfter is the dispatcher's retry interval when none is set.
const DefaultRetryAfter = defaultRetryAfter

const (
	AssistantChangesSource = assistantChangesSource
	DispatchReadBatch      = readBatch
	DispatchReadBackoff    = readMinBackoff
)

// DispatchRead applies the changes of agent's assistant stream after the
// position of the tenant of ctx, as one read of d's reader does.
func DispatchRead(ctx context.Context, d *Dispatcher) error {
	id, _ := tenant.FromContext(ctx)
	_, err := d.readTenant(ctx, id)
	return err
}

// DispatchReaderIdle reports whether d's reader neither reads nor has a read
// pending or due.
func DispatchReaderIdle(d *Dispatcher) bool {
	d.mu.Lock()
	l := d.reader.loop
	d.mu.Unlock()
	return l == nil || l.Quiescent()
}

const (
	AcceptDeliver          = acceptDeliver
	AcceptResume           = acceptResume
	NoteFirstStart         = noteFirstStart
	NoteNewWords           = noteNewWords
	NoteAfterStop          = noteAfterStop
	NoteAfterLoginOrQuota  = noteAfterLoginOrQuota
	NoteAfterLimit         = noteAfterLimit
	NoteAfterNoResult      = noteAfterNoResult
	NoteAfterInvalidResult = noteAfterInvalidResult
	NoteAfterLost          = noteAfterLost
	NoteAfterServerError   = noteAfterServerError
)

// BareDispatcher returns a dispatcher over c without newDispatcher's checks
// and without starting anything, for the tests of the functions that run in a
// caller's transaction.
func BareDispatcher(c DispatchConfig) *Dispatcher { return &assistantDispatcher{c: c} }

// DispatchAccept calls d's accept.
func DispatchAccept(ctx context.Context, d *Dispatcher, tx *gorm.DB, conv ids.ConversationID, no EntryNo) (Acceptance, error) {
	return d.accept(ctx, tx, conv, no)
}

// UseTellAnswers makes d relay replies through the dispatcher's own
// relayedReplies.
func UseTellAnswers(d *Dispatcher) { d.c.Relay = tellAnswers{} }

// DispatchApply calls d's applyChange.
func DispatchApply(ctx context.Context, d *Dispatcher, tx *gorm.DB, ch AssistantChange) (Applied, error) {
	return d.applyChange(ctx, tx, ch)
}

// DispatchNotStarted calls d's applyNotStarted.
func DispatchNotStarted(ctx context.Context, d *Dispatcher, tx *gorm.DB, key ids.IdempotencyKey, e *AgentNotStartedError) (Applied, error) {
	return d.applyNotStarted(ctx, tx, key, e)
}

// NewDispatcher calls newDispatcher.
func NewDispatcher(c DispatchConfig) (*Dispatcher, error) { return newDispatcher(c) }

// DispatchStart calls d's start.
func DispatchStart(ctx context.Context, d *Dispatcher) error { return d.start(ctx) }

// DispatchStop calls d's stop.
func DispatchStop(ctx context.Context, d *Dispatcher) error { return d.stop(ctx) }

// DispatchWake calls d's wake.
func DispatchWake(d *Dispatcher, conv ids.ConversationID) { d.wake(conv) }

// DispatchIdle reports whether no start pass of d is in flight and no line is
// passing over its conversation.
func DispatchIdle(d *Dispatcher) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.lines.restarting > 0 {
		return false
	}
	for _, l := range d.lines.byKey {
		if l.busy {
			return false
		}
	}
	return true
}

// SetDigesterTail changes the tail position the digester double answers.
func SetDigesterTail(d *fakeDigester, tail string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.tailValue = digestPosition(tail)
}

// DispatchTenantsOf returns, sorted, the tenants d knows conv in.
func DispatchTenantsOf(d *Dispatcher, conv ids.ConversationID) []tenant.ID {
	d.mu.Lock()
	defer d.mu.Unlock()
	var out []tenant.ID
	for id := range d.tenants[conv] {
		out = append(out, id)
	}
	slices.Sort(out)
	return out
}

// NewFakeDigester returns the digester double of the intake tests with the
// tail position and the digest text it answers.
func NewFakeDigester(tail, text string) *fakeDigester {
	return &fakeDigester{tailValue: digestPosition(tail), out: digest{Text: text}}
}

// DigesterTailTxs returns the transactions of the tail calls.
func DigesterTailTxs(d *fakeDigester) []*gorm.DB {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]*gorm.DB(nil), d.tailTxs...)
}

// DigesterRenders returns the requests and transactions of the render calls.
func DigesterRenders(d *fakeDigester) []RenderCall {
	calls := d.renderCalls()
	out := make([]RenderCall, len(calls))
	for i, c := range calls {
		out[i] = RenderCall(c)
	}
	return out
}

// RenderCall is one render call of the digester double.
type RenderCall struct {
	Tx  *gorm.DB
	Req DigestRequest
}

// NewFakeLive returns the live reply double of the intake tests.
func NewFakeLive() *fakeLiveReplies { return &fakeLiveReplies{} }

// LiveWatch is one watch call of the live reply double.
type LiveWatch struct {
	Conv, Run string
}

// LiveWatches returns the watch calls in order.
func LiveWatches(l *fakeLiveReplies) []LiveWatch {
	calls := l.watchCalls()
	out := make([]LiveWatch, len(calls))
	for i, c := range calls {
		out[i] = LiveWatch{Conv: string(c.Conv), Run: string(c.Run)}
	}
	return out
}

// NewFakeSeq returns the change sequence double of the intake tests.
func NewFakeSeq() *fakeSeq { return &fakeSeq{} }

// SeqBumps returns how many times the sequence was bumped.
func SeqBumps(s *fakeSeq) int { return s.bumpCount() }

// FakeRelay is a relayedReplies that records what it received and fails with
// Err when set.
type FakeRelay struct {
	mu    sync.Mutex
	Err   error
	calls []RelayCall
}

// RelayCall is one call of FakeRelay.
type RelayCall struct {
	Tx    *gorm.DB
	Reply RelayedReply
}

var _ relayedReplies = (*FakeRelay)(nil)

func (r *FakeRelay) relayed(_ context.Context, tx *gorm.DB, reply relayedReply) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, RelayCall{Tx: tx, Reply: reply})
	return r.Err
}

// Calls returns the calls in order.
func (r *FakeRelay) Calls() []RelayCall {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]RelayCall(nil), r.calls...)
}
