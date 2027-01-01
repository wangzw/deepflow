package intake

import (
	"context"
	"sync"

	"gorm.io/gorm"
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
)

var (
	RunKey         = runKey
	ParseRunKey    = parseRunKey
	MessageID      = messageID
	ParseMessageID = parseMessageID
)

// DefaultRetryAfter is the dispatcher's retry interval when none is set.
const DefaultRetryAfter = defaultRetryAfter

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
