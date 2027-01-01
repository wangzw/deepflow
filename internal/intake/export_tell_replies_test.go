package intake

import (
	"context"
	"sync"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// Exports of the reply reader for the external test package.
type TellReplyReader = tellReplyReader

var (
	NewTellReplyReader    = newTellReplyReader
	TellSkipMessage       = tellSkipMessage
	TellPassFailedMessage = tellPassFailedMessage
)

// TellRegistry is the registry of tells being registered; a test makes its
// own, apart from the one of the process.
type TellRegistry = tellRegistry

func NewTestTellRegistry() *TellRegistry {
	return &tellRegistry{keys: map[ids.IdempotencyKey]int{}, ended: make(chan struct{})}
}

func (g *tellRegistry) Enter(key ids.IdempotencyKey) func() { return g.enter(key) }
func (g *tellRegistry) Mark() uint64                        { return g.mark() }
func (g *tellRegistry) Check(key ids.IdempotencyKey, since uint64) error {
	return g.check(key, since)
}

// Pass runs one pass, Run reads until ctx ends, SetPause sets the pause after
// a failing pass and SetBatch the most items of each stream a pass reads.
func (r *tellReplyReader) Pass(ctx context.Context) (bool, error) { return r.pass(ctx) }
func (r *tellReplyReader) Run(ctx context.Context)                { r.run(ctx) }
func (r *tellReplyReader) SetPause(d time.Duration)               { r.pause = d }
func (r *tellReplyReader) SetBatch(n int)                         { r.batch = n }

// TellReplyFlow is tellFakeFlow for the reply reader's tests. It records the
// positions Replies is asked for. OnResults, when set, runs before each
// TellResults call and fails it with the error it returns; OnWait, when set,
// runs when WaitChange is called; OnTell and OnReplies, when set, run before
// a Tell call is answered and before each Replies call.
type TellReplyFlow struct {
	tellFakeFlow
	OnResults func() error
	OnWait    func(seen uint64)
	OnTell    func(req TellFlowRequest)
	OnReplies func()

	afterMu sync.Mutex
	after   []string
}

// QueueReply and QueueChange add a reply or a result change at the next
// position and bump the sequence.
func (f *TellReplyFlow) QueueReply(r TellReply)         { f.queueReply(r) }
func (f *TellReplyFlow) QueueChange(c TellResultChange) { f.queueChange(c) }

// ReadTxs returns the transactions Replies and TellResults received, and
// RepliesAfter the positions Replies was asked for.
func (f *TellReplyFlow) ReadTxs() []*gorm.DB { return f.readTxs() }

func (f *TellReplyFlow) RepliesAfter() []string {
	f.afterMu.Lock()
	defer f.afterMu.Unlock()
	return append([]string(nil), f.after...)
}

func (f *TellReplyFlow) Tell(ctx context.Context, req TellFlowRequest) (TellFlowResult, error) {
	if f.OnTell != nil {
		f.OnTell(req)
	}
	return f.tellFakeFlow.Tell(ctx, req)
}

func (f *TellReplyFlow) Replies(ctx context.Context, tx *gorm.DB, after string, limit int) (TellReplyPage, error) {
	if f.OnReplies != nil {
		f.OnReplies()
	}
	f.afterMu.Lock()
	f.after = append(f.after, after)
	f.afterMu.Unlock()
	return f.tellFakeFlow.Replies(ctx, tx, after, limit)
}

func (f *TellReplyFlow) TellResults(ctx context.Context, tx *gorm.DB, after string, limit int) (TellResultPage, error) {
	if f.OnResults != nil {
		if err := f.OnResults(); err != nil {
			return TellResultPage{}, err
		}
	}
	return f.tellFakeFlow.TellResults(ctx, tx, after, limit)
}

func (f *TellReplyFlow) WaitChange(ctx context.Context, seen uint64) (uint64, error) {
	if f.OnWait != nil {
		f.OnWait(seen)
	}
	return f.tellFakeFlow.WaitChange(ctx, seen)
}
