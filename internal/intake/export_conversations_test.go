package intake

import (
	"context"
	"slices"
	"sync"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// Exports of the conversations area for the external test package.
type (
	ConversationsConfig     = conversationsConfig
	ConversationsService    = conversationService
	ConversationsDispatcher = fakeDispatcher
	ConversationsAccept     = acceptCall
	ConversationsDigester   = fakeDigester
	ConversationsLive       = conversationLive
	ConversationsSeq        = fakeSeq
)

var NewConversations = newConversations

// ConversationsLiveRead is one read the live double received.
type ConversationsLiveRead struct {
	Conv ids.ConversationID
	From LivePosition
}

// conversationLive is fakeLiveReplies that also records every read.
type conversationLive struct {
	*fakeLiveReplies
	mu    sync.Mutex
	reads []ConversationsLiveRead
}

func (l *conversationLive) read(ctx context.Context, conv ids.ConversationID, from LivePosition) (LiveReply, error) {
	l.mu.Lock()
	l.reads = append(l.reads, ConversationsLiveRead{Conv: conv, From: from})
	l.mu.Unlock()
	return l.fakeLiveReplies.read(ctx, conv, from)
}

// ConversationsDispatcherFake returns a dispatcher double whose accept plans a
// resume.
func ConversationsDispatcherFake() *ConversationsDispatcher { return &fakeDispatcher{} }

// ConversationsFailAccept makes every later accept of d return err; nil makes
// it succeed again.
func ConversationsFailAccept(d *ConversationsDispatcher, err error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.err = err
}

// ConversationsAccepts returns the accept calls d received, in order.
func ConversationsAccepts(d *ConversationsDispatcher) []ConversationsAccept { return d.acceptCalls() }

// ConversationsWakes returns the conversations d was woken for, in order.
func ConversationsWakes(d *ConversationsDispatcher) []ids.ConversationID { return d.wakes() }

// ConversationsDigesterFake returns a digester double whose tail is tail.
func ConversationsDigesterFake(tail string) *ConversationsDigester {
	return &fakeDigester{tailValue: digestPosition(tail)}
}

// ConversationsFailTail makes every later tail of d return err; nil makes it
// succeed again.
func ConversationsFailTail(d *ConversationsDigester, err error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.tailErr = err
}

// ConversationsTailTxs returns the transaction of every tail call d received.
func ConversationsTailTxs(d *ConversationsDigester) []*gorm.DB {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Clone(d.tailTxs)
}

// ConversationsLiveFake returns a live-reply double with no text for any run.
func ConversationsLiveFake() *ConversationsLive {
	return &conversationLive{fakeLiveReplies: &fakeLiveReplies{}}
}

// ConversationsSetLive makes l serve text for run.
func ConversationsSetLive(l *ConversationsLive, run ids.RunID, text string) {
	l.fakeLiveReplies.mu.Lock()
	defer l.fakeLiveReplies.mu.Unlock()
	if l.texts == nil {
		l.texts = map[ids.RunID]string{}
	}
	l.texts[run] = text
}

// ConversationsFailLive makes every later read of l return err; nil makes it
// succeed again.
func ConversationsFailLive(l *ConversationsLive, err error) {
	l.fakeLiveReplies.mu.Lock()
	defer l.fakeLiveReplies.mu.Unlock()
	l.err = err
}

// ConversationsLiveReads returns the reads l received, in order.
func ConversationsLiveReads(l *ConversationsLive) []ConversationsLiveRead {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.reads)
}

// ConversationsSeqFake returns a change sequence double at 0.
func ConversationsSeqFake() *ConversationsSeq { return &fakeSeq{} }

// ConversationsBumps returns how often s was bumped.
func ConversationsBumps(s *ConversationsSeq) int { return s.bumpCount() }
