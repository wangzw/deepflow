package dashboard

import (
	"context"
	"fmt"
	"html"
	"sort"
	"sync"
	"time"
	"unicode/utf16"

	"gorm.io/gorm"

	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
)

var (
	_ Conversations     = (*fakeConversations)(nil)
	_ BlockReader       = (*fakeReader)(nil)
	_ changeseq.Seq     = (*fakeSeq)(nil)
	_ ConversationFeeds = (*fakeFeeds)(nil)
	_ ConversationFeed  = (*fakeFeed)(nil)
	_ Markdown          = (*fakeMarkdown)(nil)
)

func requireTenant(ctx context.Context) error {
	if _, ok := tenant.FromContext(ctx); !ok {
		return tenant.ErrNoTenantInContext
	}
	return nil
}

// fakeSeq is a changeseq.Seq with a working WaitChange.
type fakeSeq struct {
	mu      sync.Mutex
	seq     uint64
	changed chan struct{}
}

func newFakeSeq() *fakeSeq { return &fakeSeq{changed: make(chan struct{})} }

func (s *fakeSeq) ChangeSeq() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.seq
}

func (s *fakeSeq) WaitChange(ctx context.Context, seen uint64) (uint64, error) {
	for {
		s.mu.Lock()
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
	s.bumpLocked()
}

func (s *fakeSeq) bumpLocked() {
	s.seq++
	close(s.changed)
	s.changed = make(chan struct{})
}

// fakeWaiters returns Waiters with one *fakeSeq per source.
func fakeWaiters() Waiters {
	w := Waiters{}
	for _, s := range Sources() {
		w[s] = newFakeSeq()
	}
	return w
}

// fakeReader is a BlockReader that returns a scripted value or error.
type fakeReader struct {
	name BlockName

	mu      sync.Mutex
	value   BlockValue
	err     error
	reads   int
	last    ReadRequest
	lastNil bool
	gate    chan struct{}
	entered chan struct{}
}

func newFakeReader(name BlockName, value BlockValue) *fakeReader {
	return &fakeReader{name: name, value: value, entered: make(chan struct{}, 64)}
}

func (r *fakeReader) Name() BlockName { return r.name }

// script sets what the next reads return.
func (r *fakeReader) script(v BlockValue, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.value, r.err = v, err
}

// hold makes every read wait until release is called.
func (r *fakeReader) hold() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.gate = make(chan struct{})
}

func (r *fakeReader) release() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.gate != nil {
		close(r.gate)
		r.gate = nil
	}
}

func (r *fakeReader) Read(ctx context.Context, tx *gorm.DB, req ReadRequest) (BlockValue, error) {
	if err := requireTenant(ctx); err != nil {
		return nil, err
	}
	r.mu.Lock()
	r.reads++
	r.last, r.lastNil = req, tx == nil
	gate, value, err := r.gate, r.value, r.err
	r.mu.Unlock()
	select {
	case r.entered <- struct{}{}:
	default:
	}
	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return value, err
}

func (r *fakeReader) readCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.reads
}

// lastRead returns the request of the latest read and whether its tx was nil.
func (r *fakeReader) lastRead() (ReadRequest, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.last, r.lastNil
}

// fakeFeeds is a ConversationFeeds with scripted conversations.
type fakeFeeds struct {
	mu    sync.Mutex
	convs map[ids.ConversationID]*OpenConversation
	feeds map[ids.ConversationID]*fakeFeed
	opens []feedOpen
	err   error
}

type feedOpen struct {
	Conversation ids.ConversationID
	NilTx        bool
}

func newFakeFeeds() *fakeFeeds {
	return &fakeFeeds{
		convs: map[ids.ConversationID]*OpenConversation{},
		feeds: map[ids.ConversationID]*fakeFeed{},
	}
}

// add scripts what Open returns for the conversation.
func (f *fakeFeeds) add(o OpenConversation) *fakeFeed {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.convs[o.ID] = &o
	feed := &fakeFeed{}
	f.feeds[o.ID] = feed
	return feed
}

func (f *fakeFeeds) failOpen(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.err = err
}

func (f *fakeFeeds) Open(ctx context.Context, tx *gorm.DB, conv ids.ConversationID) (*OpenConversation, ConversationFeed, error) {
	if err := requireTenant(ctx); err != nil {
		return nil, nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.opens = append(f.opens, feedOpen{Conversation: conv, NilTx: tx == nil})
	if f.err != nil {
		return nil, nil, f.err
	}
	o, ok := f.convs[conv]
	if !ok {
		return &OpenConversation{ID: conv, Gone: true, Entries: []ConversationEntry{}}, &fakeFeed{}, nil
	}
	c := *o
	return &c, f.feeds[conv], nil
}

func (f *fakeFeeds) openCalls() []feedOpen {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]feedOpen(nil), f.opens...)
}

// fakeFeed yields queued batches of events, one batch per Next.
type fakeFeed struct {
	mu      sync.Mutex
	batches [][]Event
	err     error
	nexts   int
}

func (f *fakeFeed) queue(events ...Event) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.batches = append(f.batches, events)
}

func (f *fakeFeed) failNext(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.err = err
}

func (f *fakeFeed) Next(ctx context.Context) ([]Event, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.nexts++
	if f.err != nil {
		err := f.err
		f.err = nil
		return nil, err
	}
	if len(f.batches) == 0 {
		return nil, nil
	}
	b := f.batches[0]
	f.batches = f.batches[1:]
	return b, nil
}

// fakeMarkdown escapes the text and wraps blocks in <p>.
type fakeMarkdown struct {
	mu     sync.Mutex
	blocks []string
	inline []string
}

func (m *fakeMarkdown) Block(text string) HTML {
	m.mu.Lock()
	m.blocks = append(m.blocks, text)
	m.mu.Unlock()
	return HTML("<p>" + html.EscapeString(text) + "</p>")
}

func (m *fakeMarkdown) Inline(text string) HTML {
	m.mu.Lock()
	m.inline = append(m.inline, text)
	m.mu.Unlock()
	return HTML(html.EscapeString(text))
}

// fakeCall is one call a fakeConversations received.
type fakeCall struct {
	Method string
	NilTx  bool
}

// fakeConversations is an in-memory Conversations with intake's rules: a
// repeated key returns the first result, a range takes one of three forms and
// may add numbers to reread, a discarding or discarded conversation refuses
// new words, List with a project also gives the global conversations, every
// call needs a tenant, and every change bumps its sequence. It has one tenant.
type fakeConversations struct {
	*fakeSeq

	mu    sync.Mutex
	convs map[ids.ConversationID]*fakeConv
	byKey map[ids.IdempotencyKey]ids.ConversationID
	order []ids.ConversationID
	log   []fakeCall
	fail  map[string]error
	now   func() time.Time
}

type fakeConv struct {
	id        ids.ConversationID
	project   ids.ProjectID
	state     ConversationState
	stop      StopReason
	starting  bool
	createdAt time.Time
	activeAt  time.Time
	entries   []Entry
	keys      map[ids.IdempotencyKey]EntryNo
	liveRun   ids.RunID
	liveText  string
}

func newFakeConversations() *fakeConversations {
	return &fakeConversations{
		fakeSeq: newFakeSeq(),
		convs:   map[ids.ConversationID]*fakeConv{},
		byKey:   map[ids.IdempotencyKey]ids.ConversationID{},
		fail:    map[string]error{},
		now:     time.Now,
	}
}

// failNext makes the next call of method return err; the call is recorded and
// changes nothing.
func (f *fakeConversations) failNext(method string, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.fail[method] = err
}

func (f *fakeConversations) calls() []fakeCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]fakeCall(nil), f.log...)
}

// begin records a call and returns the tenant error or the scripted failure.
func (f *fakeConversations) begin(ctx context.Context, method string, tx *gorm.DB, takesTx bool) error {
	if err := requireTenant(ctx); err != nil {
		return err
	}
	f.log = append(f.log, fakeCall{Method: method, NilTx: takesTx && tx == nil})
	if err, ok := f.fail[method]; ok {
		delete(f.fail, method)
		return err
	}
	return nil
}

func (f *fakeConversations) Create(ctx context.Context, req CreateRequest) (ids.ConversationID, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.begin(ctx, "Create", nil, false); err != nil {
		return "", err
	}
	if _, err := ids.ParseKey(string(req.Key)); err != nil {
		return "", fmt.Errorf("%w: key: %w", ErrInvalidRequest, err)
	}
	if id, ok := f.byKey[req.Key]; ok {
		return id, nil
	}
	now := f.now()
	c := &fakeConv{
		id: ids.New[ids.ConversationID](), project: req.Project, state: StateIdle,
		createdAt: now, activeAt: now, keys: map[ids.IdempotencyKey]EntryNo{},
	}
	f.convs[c.id] = c
	f.byKey[req.Key] = c.id
	f.order = append(f.order, c.id)
	f.Bump()
	return c.id, nil
}

func (f *fakeConversations) List(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]ConversationSummary, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.begin(ctx, "List", tx, true); err != nil {
		return nil, err
	}
	out := []ConversationSummary{}
	for _, id := range f.order {
		c := f.convs[id]
		if c.state == StateDiscarded || (project != "" && c.project != "" && c.project != project) {
			continue
		}
		out = append(out, c.summary())
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].ActiveAt.After(out[j].ActiveAt) })
	return out, nil
}

func (c *fakeConv) summary() ConversationSummary {
	s := ConversationSummary{ID: c.id, Project: c.project, State: c.state, CreatedAt: c.createdAt, ActiveAt: c.activeAt}
	for _, e := range c.entries {
		if e.Kind == EntryUser {
			r := []rune(e.Text)
			s.Title = string(r[:min(len(r), 40)])
			break
		}
	}
	if c.state == StateReplying {
		s.Starting = c.starting
	}
	if c.state == StateStopped {
		stop := c.stop
		s.Stop = &stop
	}
	return s
}

func (f *fakeConversations) ReadEntries(ctx context.Context, tx *gorm.DB, conv ids.ConversationID, r EntryRange) (EntryPage, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.begin(ctx, "ReadEntries", tx, true); err != nil {
		return EntryPage{}, err
	}
	if err := checkRange(r); err != nil {
		return EntryPage{}, err
	}
	c, ok := f.convs[conv]
	if !ok {
		return EntryPage{}, ErrConversationNotFound
	}
	var part []Entry
	switch {
	case r.Tail:
		part = c.entries[max(0, len(c.entries)-r.Limit):]
	case r.Before > 0:
		hi := min(int(r.Before)-1, len(c.entries))
		part = c.entries[max(0, hi-r.Limit):hi]
	default:
		lo := min(int(r.After), len(c.entries))
		part = c.entries[lo:min(len(c.entries), lo+r.Limit)]
	}
	page := EntryPage{Entries: []Entry{}}
	if len(part) > 0 {
		page.Earlier = part[0].No > 1
	}
	have := map[EntryNo]bool{}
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

// fakeMaxEntries is the bound intake.MaxEntries sets on Limit and on the
// length of Reread.
const fakeMaxEntries = 200

// checkRange refuses, with ErrInvalidRequest, a range with a negative bound,
// in more than one form, with a limit outside 1 to fakeMaxEntries, or with
// more than fakeMaxEntries numbers to reread.
func checkRange(r EntryRange) error {
	if r.Before < 0 || r.After < 0 {
		return fmt.Errorf("%w: before %d, after %d: negative", ErrInvalidRequest, r.Before, r.After)
	}
	forms := 0
	for _, set := range []bool{r.Tail, r.Before > 0, r.After > 0} {
		if set {
			forms++
		}
	}
	if forms > 1 {
		return fmt.Errorf("%w: tail, before and after: give one form only", ErrInvalidRequest)
	}
	if r.Limit < 1 || r.Limit > fakeMaxEntries {
		return fmt.Errorf("%w: limit %d, want 1 to %d", ErrInvalidRequest, r.Limit, fakeMaxEntries)
	}
	if len(r.Reread) > fakeMaxEntries {
		return fmt.Errorf("%w: reread: %d numbers, at most %d", ErrInvalidRequest, len(r.Reread), fakeMaxEntries)
	}
	return nil
}

func (f *fakeConversations) ReadLive(ctx context.Context, conv ids.ConversationID, from LivePosition) (LiveReply, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.begin(ctx, "ReadLive", nil, false); err != nil {
		return LiveReply{}, err
	}
	c, ok := f.convs[conv]
	if !ok {
		return LiveReply{}, ErrConversationNotFound
	}
	if c.liveRun == "" {
		return LiveReply{}, nil
	}
	pos := from.From
	if from.Run != c.liveRun {
		pos = 0
	}
	units := utf16.Encode([]rune(c.liveText))
	pos = max(0, min(pos, len(units)))
	return LiveReply{Run: c.liveRun, From: pos, Text: string(utf16.Decode(units[pos:]))}, nil
}

func (f *fakeConversations) Say(ctx context.Context, req SayRequest) (Entry, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.begin(ctx, "Say", nil, false); err != nil {
		return Entry{}, err
	}
	if _, err := ids.ParseKey(string(req.Key)); err != nil {
		return Entry{}, fmt.Errorf("%w: key: %w", ErrInvalidRequest, err)
	}
	if req.Text == "" {
		return Entry{}, fmt.Errorf("%w: text is empty", ErrInvalidRequest)
	}
	c, ok := f.convs[req.Conversation]
	if !ok {
		return Entry{}, ErrConversationNotFound
	}
	if no, ok := c.keys[req.Key]; ok {
		return cloneEntry(c.entries[no-1]), nil
	}
	if c.state == StateDiscarding || c.state == StateDiscarded {
		return Entry{}, fmt.Errorf("%w: the conversation is %s", ErrConversationDiscarded, c.state)
	}
	now := f.now()
	e := f.appendLocked(c, Entry{
		Kind: EntryUser, Time: now, Text: req.Text,
		User: &UserWords{Key: req.Key, Delivery: DeliveryReceived},
	})
	c.keys[req.Key] = e.No
	c.activeAt = now
	return cloneEntry(e), nil
}

// Discard discards at once a conversation that is idle and has no reply, and
// marks any other one discarding.
func (f *fakeConversations) Discard(ctx context.Context, conv ids.ConversationID, key ids.IdempotencyKey) (ConversationState, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.begin(ctx, "Discard", nil, false); err != nil {
		return "", err
	}
	if _, err := ids.ParseKey(string(key)); err != nil {
		return "", fmt.Errorf("%w: key: %w", ErrInvalidRequest, err)
	}
	c, ok := f.convs[conv]
	if !ok {
		return "", ErrConversationNotFound
	}
	if c.state == StateDiscarding || c.state == StateDiscarded {
		return c.state, nil
	}
	c.state = StateDiscarding
	if !c.hasReply() && c.liveRun == "" {
		c.state = StateDiscarded
	}
	c.starting, c.stop = false, ""
	f.Bump()
	return c.state, nil
}

func (c *fakeConv) hasReply() bool {
	for _, e := range c.entries {
		if e.Kind == EntryReply {
			return true
		}
	}
	return false
}

func (f *fakeConversations) appendLocked(c *fakeConv, e Entry) Entry {
	e.No = EntryNo(len(c.entries) + 1)
	c.entries = append(c.entries, e)
	f.Bump()
	return c.entries[len(c.entries)-1]
}

// addEntry appends e to the conversation, numbers it and returns it. A zero
// Time becomes the current time. It panics for an unknown conversation.
func (f *fakeConversations) addEntry(conv ids.ConversationID, e Entry) Entry {
	f.mu.Lock()
	defer f.mu.Unlock()
	c := f.must(conv)
	if e.Time.IsZero() {
		e.Time = f.now()
	}
	added := f.appendLocked(c, cloneEntry(e))
	if e.Kind == EntryUser && e.User != nil && e.User.Key != "" {
		c.keys[e.User.Key] = added.No
	}
	return cloneEntry(added)
}

// updateEntry lets change modify entry no in place; the number stays.
func (f *fakeConversations) updateEntry(conv ids.ConversationID, no EntryNo, change func(*Entry)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	c := f.must(conv)
	if no < 1 || int(no) > len(c.entries) {
		panic(fmt.Sprintf("dashboard: conversation %s has no entry %d", conv, no))
	}
	e := cloneEntry(c.entries[no-1])
	change(&e)
	e.No = no
	c.entries[no-1] = e
	f.Bump()
}

func (f *fakeConversations) setState(conv ids.ConversationID, state ConversationState, stop StopReason, starting bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	c := f.must(conv)
	c.state, c.stop, c.starting = state, stop, starting
	f.Bump()
}

// setLive sets the reply being written; an empty run means none.
func (f *fakeConversations) setLive(conv ids.ConversationID, run ids.RunID, text string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	c := f.must(conv)
	c.liveRun, c.liveText = run, text
	f.Bump()
}

func (f *fakeConversations) must(conv ids.ConversationID) *fakeConv {
	c, ok := f.convs[conv]
	if !ok {
		panic(fmt.Sprintf("dashboard: no conversation %s", conv))
	}
	return c
}

func cloneEntry(e Entry) Entry {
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
