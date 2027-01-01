// Package intaketest holds the test double of intake's dashboard-facing
// interface.
package intaketest

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"
	"unicode/utf16"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/intake"
)

var _ intake.Conversations = (*FakeConversations)(nil)

// Call is one call the fake received.
type Call struct {
	Method string
	Args   []any
	// NilTx is true when the method takes a transaction and the caller passed
	// nil. It is false for methods that take none.
	NilTx bool
}

// FakeConversations is an in-memory intake.Conversations. It keeps the
// semantics of the interface: keys, ranges, validation through the request
// types, the refusal of a discarded conversation, and a sequence bumped on
// every change. It has one tenant: ctx is not read.
//
// The helpers change the conversations directly, as the parts of intake that
// are not behind the interface would, and bump the sequence.
type FakeConversations struct {
	mu      sync.Mutex
	seq     uint64
	changed chan struct{}
	convs   map[ids.ConversationID]*fakeConversation
	byKey   map[ids.IdempotencyKey]ids.ConversationID
	order   []ids.ConversationID
	calls   []Call
	fail    map[string]error
	now     func() time.Time
}

type fakeConversation struct {
	id        ids.ConversationID
	project   ids.ProjectID
	state     intake.ConversationState
	stop      intake.StopReason
	starting  bool
	createdAt time.Time
	activeAt  time.Time
	entries   []intake.Entry
	keys      map[ids.IdempotencyKey]intake.EntryNo
	liveRun   ids.RunID
	liveText  string
}

// NewFakeConversations returns an empty fake.
func NewFakeConversations() *FakeConversations {
	return &FakeConversations{
		changed: make(chan struct{}),
		convs:   make(map[ids.ConversationID]*fakeConversation),
		byKey:   make(map[ids.IdempotencyKey]ids.ConversationID),
		fail:    make(map[string]error),
		now:     time.Now,
	}
}

// ChangeSeq returns the current sequence.
func (f *FakeConversations) ChangeSeq() uint64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.seq
}

// WaitChange returns the current sequence once it is greater than seen, and
// ctx.Err() when ctx ends first.
func (f *FakeConversations) WaitChange(ctx context.Context, seen uint64) (uint64, error) {
	for {
		f.mu.Lock()
		seq, ch := f.seq, f.changed
		f.mu.Unlock()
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

// Bump increments the sequence and wakes every waiter.
func (f *FakeConversations) Bump() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.bumpLocked()
}

func (f *FakeConversations) bumpLocked() {
	f.seq++
	close(f.changed)
	f.changed = make(chan struct{})
}

// FailNext makes the next call of method return err. The call is still
// recorded and changes nothing.
func (f *FakeConversations) FailNext(method string, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.fail[method] = err
}

// Calls returns the calls received so far, oldest first.
func (f *FakeConversations) Calls() []Call {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]Call(nil), f.calls...)
}

// record notes a call and returns the error programmed for it.
func (f *FakeConversations) record(method string, tx *gorm.DB, takesTx bool, args ...any) error {
	f.calls = append(f.calls, Call{Method: method, Args: args, NilTx: takesTx && tx == nil})
	if err, ok := f.fail[method]; ok {
		delete(f.fail, method)
		return err
	}
	return nil
}

// Create registers a conversation.
func (f *FakeConversations) Create(_ context.Context, req intake.CreateRequest) (ids.ConversationID, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record("Create", nil, false, req); err != nil {
		return "", err
	}
	if err := req.Validate(); err != nil {
		return "", err
	}
	if id, ok := f.byKey[req.Key]; ok {
		return id, nil
	}
	now := f.now()
	c := &fakeConversation{
		id:        ids.New[ids.ConversationID](),
		project:   req.Project,
		state:     intake.StateIdle,
		createdAt: now,
		activeAt:  now,
		keys:      make(map[ids.IdempotencyKey]intake.EntryNo),
	}
	f.convs[c.id] = c
	f.byKey[req.Key] = c.id
	f.order = append(f.order, c.id)
	f.bumpLocked()
	return c.id, nil
}

// List returns the conversations that are not discarded, newest ActiveAt
// first.
func (f *FakeConversations) List(_ context.Context, tx *gorm.DB, project ids.ProjectID) ([]intake.ConversationSummary, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record("List", tx, true, project); err != nil {
		return nil, err
	}
	var out []intake.ConversationSummary
	for _, id := range f.order {
		c := f.convs[id]
		if c.state == intake.StateDiscarded {
			continue
		}
		if project != "" && c.project != "" && c.project != project {
			continue
		}
		out = append(out, c.summary())
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].ActiveAt.After(out[j].ActiveAt) })
	return out, nil
}

const titleRunes = 40

func (c *fakeConversation) summary() intake.ConversationSummary {
	s := intake.ConversationSummary{
		ID:        c.id,
		Project:   c.project,
		State:     c.state,
		CreatedAt: c.createdAt,
		ActiveAt:  c.activeAt,
	}
	for _, e := range c.entries {
		if e.Kind == intake.EntryUser {
			s.Title = firstRunes(e.Text, titleRunes)
			break
		}
	}
	if c.state == intake.StateReplying {
		s.Starting = c.starting
	}
	if c.state == intake.StateStopped {
		s.Stop = c.stop
	}
	return s
}

func firstRunes(s string, n int) string {
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	return string(r[:n])
}

// ReadEntries returns the entries selected by r.
func (f *FakeConversations) ReadEntries(_ context.Context, tx *gorm.DB, conv ids.ConversationID, r intake.EntryRange) (intake.EntryPage, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record("ReadEntries", tx, true, conv, r); err != nil {
		return intake.EntryPage{}, err
	}
	if err := r.Validate(); err != nil {
		return intake.EntryPage{}, err
	}
	c, ok := f.convs[conv]
	if !ok {
		return intake.EntryPage{}, intake.ErrConversationNotFound
	}
	part := selectRange(c.entries, r)
	page := intake.EntryPage{}
	if len(part) > 0 {
		page.Earlier = part[0].No > 1
	}
	have := make(map[intake.EntryNo]bool, len(part))
	for _, e := range part {
		have[e.No] = true
		page.Entries = append(page.Entries, cloneEntry(e))
	}
	for _, no := range r.Reread {
		if have[no] || no < 1 || int(no) > len(c.entries) {
			continue
		}
		have[no] = true
		page.Entries = append(page.Entries, cloneEntry(c.entries[no-1]))
	}
	sort.Slice(page.Entries, func(i, j int) bool { return page.Entries[i].No < page.Entries[j].No })
	return page, nil
}

// selectRange returns the range part of r: entries are ascending by number
// and numbered from 1 without gaps.
func selectRange(entries []intake.Entry, r intake.EntryRange) []intake.Entry {
	switch {
	case r.Tail:
		return entries[max(0, len(entries)-r.Limit):]
	case r.Before > 0:
		hi := min(int(r.Before)-1, len(entries))
		return entries[max(0, hi-r.Limit):hi]
	default:
		lo := min(int(r.After), len(entries))
		return entries[lo:min(len(entries), lo+r.Limit)]
	}
}

// ReadLive returns the live reply of the conversation from position from.
func (f *FakeConversations) ReadLive(_ context.Context, conv ids.ConversationID, from intake.LivePosition) (intake.LiveReply, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record("ReadLive", nil, false, conv, from); err != nil {
		return intake.LiveReply{}, err
	}
	c, ok := f.convs[conv]
	if !ok {
		return intake.LiveReply{}, intake.ErrConversationNotFound
	}
	if c.liveRun == "" {
		return intake.LiveReply{}, nil
	}
	pos := from.From
	if from.Run != c.liveRun {
		pos = 0
	}
	units := utf16.Encode([]rune(c.liveText))
	pos = max(0, min(pos, len(units)))
	return intake.LiveReply{Run: c.liveRun, From: pos, Text: string(utf16.Decode(units[pos:]))}, nil
}

// Say registers user words.
func (f *FakeConversations) Say(_ context.Context, req intake.SayRequest) (intake.Entry, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record("Say", nil, false, req); err != nil {
		return intake.Entry{}, err
	}
	if err := req.Validate(); err != nil {
		return intake.Entry{}, err
	}
	c, ok := f.convs[req.Conversation]
	if !ok {
		return intake.Entry{}, intake.ErrConversationNotFound
	}
	if no, ok := c.keys[req.Key]; ok {
		return cloneEntry(c.entries[no-1]), nil
	}
	if c.state == intake.StateDiscarding || c.state == intake.StateDiscarded {
		return intake.Entry{}, fmt.Errorf("%w: the conversation is %s", intake.ErrConversationDiscarded, c.state)
	}
	now := f.now()
	e := f.appendLocked(c, intake.Entry{
		Kind: intake.EntryUser,
		Time: now,
		Text: req.Text,
		User: &intake.UserWords{Key: req.Key, Delivery: intake.DeliveryReceived},
	})
	c.keys[req.Key] = e.No
	c.activeAt = now
	return cloneEntry(e), nil
}

// Discard discards the conversation. A conversation that is idle and has no
// reply never started a session and is discarded at once; any other one is
// discarding.
func (f *FakeConversations) Discard(_ context.Context, conv ids.ConversationID, key ids.IdempotencyKey) (intake.ConversationState, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record("Discard", nil, false, conv, key); err != nil {
		return "", err
	}
	if _, err := ids.ParseKey(string(key)); err != nil {
		return "", fmt.Errorf("%w: key: %w", intake.ErrInvalidRequest, err)
	}
	c, ok := f.convs[conv]
	if !ok {
		return "", intake.ErrConversationNotFound
	}
	if c.state == intake.StateDiscarding || c.state == intake.StateDiscarded {
		return c.state, nil
	}
	c.state = intake.StateDiscarding
	if !c.hasReply() && c.liveRun == "" {
		c.state = intake.StateDiscarded
	}
	c.starting, c.stop = false, ""
	f.bumpLocked()
	return c.state, nil
}

func (c *fakeConversation) hasReply() bool {
	for _, e := range c.entries {
		if e.Kind == intake.EntryReply {
			return true
		}
	}
	return false
}

func (f *FakeConversations) appendLocked(c *fakeConversation, e intake.Entry) intake.Entry {
	e.No = intake.EntryNo(len(c.entries) + 1)
	c.entries = append(c.entries, e)
	f.bumpLocked()
	return c.entries[len(c.entries)-1]
}

// AddEntry appends e to the conversation, assigns its number and returns it.
// A zero Time becomes the current time. It panics when the conversation does
// not exist.
func (f *FakeConversations) AddEntry(conv ids.ConversationID, e intake.Entry) intake.Entry {
	f.mu.Lock()
	defer f.mu.Unlock()
	c := f.must(conv)
	if e.Time.IsZero() {
		e.Time = f.now()
	}
	e = cloneEntry(e)
	added := f.appendLocked(c, e)
	if e.Kind == intake.EntryUser && e.User != nil && e.User.Key != "" {
		c.keys[e.User.Key] = added.No
	}
	return cloneEntry(added)
}

// UpdateEntry lets change modify entry no of the conversation in place. The
// number cannot be changed. It panics when the entry does not exist.
func (f *FakeConversations) UpdateEntry(conv ids.ConversationID, no intake.EntryNo, change func(*intake.Entry)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	c := f.must(conv)
	if no < 1 || int(no) > len(c.entries) {
		panic(fmt.Sprintf("intaketest: conversation %s has no entry %d", conv, no))
	}
	e := cloneEntry(c.entries[no-1])
	change(&e)
	e.No = no
	c.entries[no-1] = e
	f.bumpLocked()
}

// SetState sets the state of the conversation and what the summary shows with
// it.
func (f *FakeConversations) SetState(conv ids.ConversationID, state intake.ConversationState, stop intake.StopReason, starting bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	c := f.must(conv)
	c.state, c.stop, c.starting = state, stop, starting
	f.bumpLocked()
}

// SetLive sets the reply being written: the run that produces it and its text
// so far. An empty run means no run is producing output.
func (f *FakeConversations) SetLive(conv ids.ConversationID, run ids.RunID, text string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	c := f.must(conv)
	c.liveRun, c.liveText = run, text
	f.bumpLocked()
}

func (f *FakeConversations) must(conv ids.ConversationID) *fakeConversation {
	c, ok := f.convs[conv]
	if !ok {
		panic(fmt.Sprintf("intaketest: no conversation %s", conv))
	}
	return c
}

func cloneEntry(e intake.Entry) intake.Entry {
	if e.User != nil {
		v := *e.User
		e.User = &v
	}
	if e.Reply != nil {
		v := *e.Reply
		e.Reply = &v
	}
	if e.Control != nil {
		v := *e.Control
		e.Control = &v
	}
	if e.Tell != nil {
		v := *e.Tell
		e.Tell = &v
	}
	if e.Answer != nil {
		v := *e.Answer
		e.Answer = &v
	}
	return e
}
