package intake

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"testing"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

var _ TellFlow = (*tellFakeFlow)(nil)

// tellFakeFlow is a TellFlow with scripted results per key, queued replies
// and result changes with positions, and a working change sequence.
type tellFakeFlow struct {
	fakeSeq

	mu      sync.Mutex
	results map[ids.IdempotencyKey]TellFlowResult
	unknown map[ids.SessionID]bool
	err     error
	replies []tellFakeReply
	changes []tellFakeChange
	tells   []TellFlowRequest
	reads   []*gorm.DB
}

type tellFakeReply struct {
	pos   int
	reply TellReply
}

type tellFakeChange struct {
	pos    int
	change TellResultChange
}

// script sets the result returned for a key.
func (f *tellFakeFlow) script(key ids.IdempotencyKey, res TellFlowResult) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.results == nil {
		f.results = map[ids.IdempotencyKey]TellFlowResult{}
	}
	f.results[key] = res
}

// markUnknown makes Tell answer ErrTellUnknownSession for the session.
func (f *tellFakeFlow) markUnknown(s ids.SessionID) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.unknown == nil {
		f.unknown = map[ids.SessionID]bool{}
	}
	f.unknown[s] = true
}

// fail makes Tell return err.
func (f *tellFakeFlow) fail(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.err = err
}

// queueReply adds a reply at the next position and bumps the sequence.
func (f *tellFakeFlow) queueReply(r TellReply) {
	f.mu.Lock()
	f.replies = append(f.replies, tellFakeReply{pos: len(f.replies) + 1, reply: r})
	f.mu.Unlock()
	f.Bump()
}

// queueChange adds a result change at the next position and bumps the
// sequence.
func (f *tellFakeFlow) queueChange(c TellResultChange) {
	f.mu.Lock()
	f.changes = append(f.changes, tellFakeChange{pos: len(f.changes) + 1, change: c})
	f.mu.Unlock()
	f.Bump()
}

// tellCalls returns the recorded Tell calls.
func (f *tellFakeFlow) tellCalls() []TellFlowRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]TellFlowRequest(nil), f.tells...)
}

// readTxs returns the transactions Replies and TellResults received.
func (f *tellFakeFlow) readTxs() []*gorm.DB {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]*gorm.DB(nil), f.reads...)
}

func (f *tellFakeFlow) Tell(_ context.Context, req TellFlowRequest) (TellFlowResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.tells = append(f.tells, req)
	if f.err != nil {
		return TellFlowResult{}, f.err
	}
	if f.unknown[req.Session] {
		return TellFlowResult{}, ErrTellUnknownSession
	}
	if res, ok := f.results[req.Key]; ok {
		return res, nil
	}
	return TellFlowResult{Outcome: TellDelivered}, nil
}

func (f *tellFakeFlow) Replies(_ context.Context, tx *gorm.DB, after string, limit int) (TellReplyPage, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reads = append(f.reads, tx)
	from, err := tellFakePosition(after)
	if err != nil {
		return TellReplyPage{}, err
	}
	page := TellReplyPage{Next: after}
	for _, r := range f.replies {
		if r.pos <= from {
			continue
		}
		if len(page.Replies) == limit {
			break
		}
		page.Replies = append(page.Replies, r.reply)
		page.Next = strconv.Itoa(r.pos)
	}
	return page, nil
}

func (f *tellFakeFlow) TellResults(_ context.Context, tx *gorm.DB, after string, limit int) (TellResultPage, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reads = append(f.reads, tx)
	from, err := tellFakePosition(after)
	if err != nil {
		return TellResultPage{}, err
	}
	page := TellResultPage{Next: after}
	for _, c := range f.changes {
		if c.pos <= from {
			continue
		}
		if len(page.Changes) == limit {
			break
		}
		page.Changes = append(page.Changes, c.change)
		page.Next = strconv.Itoa(c.pos)
	}
	return page, nil
}

// tellFakePosition parses the fake's position: empty is the start.
func tellFakePosition(after string) (int, error) {
	if after == "" {
		return 0, nil
	}
	return strconv.Atoi(after)
}

func TestTellFakeFlowScriptsAndPages(t *testing.T) {
	ctx := context.Background()
	f := &tellFakeFlow{}
	conv := ids.New[ids.ConversationID]()
	sess := ids.New[ids.SessionID]()
	key, err := toolKey(conv, "k")
	if err != nil {
		t.Fatal(err)
	}

	f.script(key, TellFlowResult{Outcome: TellHandedToEngine, Reason: "r"})
	got, err := f.Tell(ctx, TellFlowRequest{Key: key, Conversation: conv, Session: sess})
	if err != nil || got.Outcome != TellHandedToEngine || got.Reason != "r" {
		t.Fatalf("Tell = %+v, %v", got, err)
	}
	f.markUnknown(sess)
	if _, err = f.Tell(ctx, TellFlowRequest{Key: key, Session: sess}); !errors.Is(err, ErrTellUnknownSession) {
		t.Fatalf("unknown session error = %v", err)
	}
	boom := errors.New("boom")
	f.fail(boom)
	if _, err = f.Tell(ctx, TellFlowRequest{Key: key}); !errors.Is(err, boom) {
		t.Fatalf("failure = %v", err)
	}
	if calls := f.tellCalls(); len(calls) != 3 {
		t.Fatalf("tell calls = %d", len(calls))
	}

	f.queueReply(TellReply{ID: "a"})
	f.queueReply(TellReply{ID: "b"})
	f.queueChange(TellResultChange{Key: key})
	tx := &gorm.DB{}
	page, err := f.Replies(ctx, tx, "", 1)
	if err != nil || len(page.Replies) != 1 || page.Replies[0].ID != "a" || page.Next != "1" {
		t.Fatalf("first page = %+v, %v", page, err)
	}
	page, err = f.Replies(ctx, tx, page.Next, 10)
	if err != nil || len(page.Replies) != 1 || page.Replies[0].ID != "b" {
		t.Fatalf("second page = %+v, %v", page, err)
	}
	page, err = f.Replies(ctx, tx, page.Next, 10)
	if err != nil || len(page.Replies) != 0 || page.Next != "2" {
		t.Fatalf("empty page = %+v, %v", page, err)
	}
	res, err := f.TellResults(ctx, tx, "", 10)
	if err != nil || len(res.Changes) != 1 || res.Next != "1" {
		t.Fatalf("results = %+v, %v", res, err)
	}
	if txs := f.readTxs(); len(txs) != 4 || txs[0] != tx {
		t.Fatalf("read txs = %v", txs)
	}
	if f.ChangeSeq() != 3 {
		t.Fatalf("seq = %d", f.ChangeSeq())
	}
}
