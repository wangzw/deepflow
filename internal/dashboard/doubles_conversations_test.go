package dashboard

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"

	"github.com/wangzw/deepflow/internal/base/ids"
)

func inTenant(t *testing.T) context.Context {
	t.Helper()
	return tenanttest.Enter(t, context.Background(), "t_acme")
}

func mustCreate(t *testing.T, ctx context.Context, f *fakeConversations, key string, project ids.ProjectID) ids.ConversationID {
	t.Helper()
	id, err := f.Create(ctx, CreateRequest{Key: ids.IdempotencyKey(key), Project: project})
	if err != nil {
		t.Fatalf("Create(%q): %v", key, err)
	}
	return id
}

func entryNos(p EntryPage) []EntryNo {
	nos := []EntryNo{}
	for _, e := range p.Entries {
		nos = append(nos, e.No)
	}
	return nos
}

func sameNos(got, want []EntryNo) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range got {
		if got[i] != want[i] {
			return false
		}
	}
	return true
}

func TestFakeConversationsFollowsPort(t *testing.T) {
	ctx := inTenant(t)
	f := newFakeConversations()

	// A repeated key returns the first conversation.
	a := mustCreate(t, ctx, f, "create-a", "p1")
	if again := mustCreate(t, ctx, f, "create-a", "p2"); again != a {
		t.Errorf("repeated Create key gave %s, want %s", again, a)
	}

	// A repeated Say key returns the first entry.
	first, err := f.Say(ctx, SayRequest{Conversation: a, Key: "say-1", Text: "hello"})
	if err != nil {
		t.Fatalf("Say: %v", err)
	}
	if again, err := f.Say(ctx, SayRequest{Conversation: a, Key: "say-1", Text: "other"}); err != nil || again.No != first.No || again.Text != "hello" {
		t.Errorf("repeated Say = %+v, %v; want entry %d with the first text", again, err, first.No)
	}

	// Ranges over entries 1..6 (entry 1 is the Say above).
	for i := 2; i <= 6; i++ {
		f.addEntry(a, Entry{Kind: EntryReply, Text: "r", Reply: &ReplyRun{Run: ids.New[ids.RunID]()}})
	}
	cases := []struct {
		name        string
		r           EntryRange
		want        []EntryNo
		wantEarlier bool
	}{
		{"tail", EntryRange{Tail: true, Limit: 2}, []EntryNo{5, 6}, true},
		{"tail of all", EntryRange{Tail: true, Limit: 10}, []EntryNo{1, 2, 3, 4, 5, 6}, false},
		{"before", EntryRange{Before: 4, Limit: 2}, []EntryNo{2, 3}, true},
		{"before reaching the start", EntryRange{Before: 3, Limit: 5}, []EntryNo{1, 2}, false},
		{"after", EntryRange{After: 2, Limit: 2}, []EntryNo{3, 4}, true},
		{"after the end", EntryRange{After: 6, Limit: 2}, []EntryNo{}, false},
		{"reread", EntryRange{Tail: true, Limit: 1, Reread: []EntryNo{2, 6, 99}}, []EntryNo{2, 6}, true},
	}
	for _, c := range cases {
		page, err := f.ReadEntries(ctx, nil, a, c.r)
		if err != nil {
			t.Errorf("%s: %v", c.name, err)
			continue
		}
		if got := entryNos(page); !sameNos(got, c.want) || page.Earlier != c.wantEarlier {
			t.Errorf("%s: entries %v earlier %v, want %v %v", c.name, got, page.Earlier, c.want, c.wantEarlier)
		}
	}
	if _, err := f.ReadEntries(ctx, nil, ids.New[ids.ConversationID](), EntryRange{Tail: true, Limit: 1}); !errors.Is(err, ErrConversationNotFound) {
		t.Errorf("unknown conversation: %v, want ErrConversationNotFound", err)
	}

	// A range in more than one form, with a limit outside 1 to 200, with more
	// than 200 numbers to reread or with a negative bound is refused.
	if _, err := f.ReadEntries(ctx, nil, a, EntryRange{Tail: true, Limit: 200, Reread: make([]EntryNo, 200)}); err != nil {
		t.Errorf("limit 200 with 200 rereads: %v", err)
	}
	for _, c := range []struct {
		name string
		r    EntryRange
	}{
		{"tail and before", EntryRange{Tail: true, Before: 3, Limit: 2}},
		{"tail and after", EntryRange{Tail: true, After: 1, Limit: 2}},
		{"before and after", EntryRange{Before: 3, After: 1, Limit: 2}},
		{"limit 0", EntryRange{Tail: true}},
		{"limit 201", EntryRange{Tail: true, Limit: 201}},
		{"201 rereads", EntryRange{Tail: true, Limit: 1, Reread: make([]EntryNo, 201)}},
		{"negative before", EntryRange{Before: -1, Limit: 1}},
		{"negative after", EntryRange{After: -1, Limit: 1}},
	} {
		if page, err := f.ReadEntries(ctx, nil, a, c.r); !errors.Is(err, ErrInvalidRequest) {
			t.Errorf("%s: entries %v, %v; want ErrInvalidRequest", c.name, entryNos(page), err)
		}
	}

	// List with a project gives that project's and the global ones.
	g := mustCreate(t, ctx, f, "create-g", "")
	b := mustCreate(t, ctx, f, "create-b", "p2")
	listed := func(p ids.ProjectID) map[ids.ConversationID]bool {
		out, err := f.List(ctx, nil, p)
		if err != nil {
			t.Fatalf("List(%q): %v", p, err)
		}
		m := map[ids.ConversationID]bool{}
		for _, s := range out {
			m[s.ID] = true
		}
		return m
	}
	if m := listed("p1"); !m[a] || !m[g] || m[b] || len(m) != 2 {
		t.Errorf("List(p1) = %v, want a and g", m)
	}
	if m := listed(""); len(m) != 3 {
		t.Errorf("List(all) has %d conversations, want 3", len(m))
	}

	// Say on a discarding conversation is refused; a discarded one drops out of List.
	f.setState(a, StateReplying, "", false)
	if st, err := f.Discard(ctx, a, "discard-a"); err != nil || st != StateDiscarding {
		t.Fatalf("Discard(a) = %v, %v; want discarding", st, err)
	}
	if _, err := f.Say(ctx, SayRequest{Conversation: a, Key: "say-2", Text: "late"}); !errors.Is(err, ErrConversationDiscarded) {
		t.Errorf("Say on discarding: %v, want ErrConversationDiscarded", err)
	}
	if st, err := f.Discard(ctx, g, "discard-g"); err != nil || st != StateDiscarded {
		t.Fatalf("Discard(g) = %v, %v; want discarded", st, err)
	}
	if m := listed(""); m[g] {
		t.Errorf("a discarded conversation is still listed")
	}

	// A summary shows the stop reason only for a stopped conversation.
	f.setState(b, StateStopped, StopRateLimited, false)
	out, _ := f.List(ctx, nil, "p2")
	for _, s := range out {
		if s.ID == b && (s.Stop == nil || *s.Stop != StopRateLimited) {
			t.Errorf("stopped summary Stop = %v", s.Stop)
		}
	}

	// A live reply is read from a UTF-16 position.
	run := ids.New[ids.RunID]()
	f.setLive(b, run, "ab\U0001F600cd")
	if live, err := f.ReadLive(ctx, b, LivePosition{Run: run, From: 4}); err != nil || live.From != 4 || live.Text != "cd" {
		t.Errorf("ReadLive = %+v, %v; want from 4 text cd", live, err)
	}

	// Calls without a tenant fail.
	bare := context.Background()
	if _, err := f.List(bare, nil, ""); !errors.Is(err, tenant.ErrNoTenantInContext) {
		t.Errorf("List without tenant: %v", err)
	}
	if _, err := f.Create(bare, CreateRequest{Key: "k"}); !errors.Is(err, tenant.ErrNoTenantInContext) {
		t.Errorf("Create without tenant: %v", err)
	}
	if _, err := f.ReadEntries(bare, nil, a, EntryRange{Tail: true, Limit: 1}); !errors.Is(err, tenant.ErrNoTenantInContext) {
		t.Errorf("ReadEntries without tenant: %v", err)
	}

	// Every change raises the sequence; WaitChange returns at once for an old value.
	for _, step := range []struct {
		name   string
		change func()
	}{
		{"createPlain", func() { mustCreate(t, ctx, f, "create-seq", "") }},
		{"say", func() { _, _ = f.Say(ctx, SayRequest{Conversation: b, Key: "say-seq", Text: "x"}) }},
		{"addEntry", func() { f.addEntry(b, Entry{Kind: EntryUser, Text: "y"}) }},
		{"updateEntry", func() { f.updateEntry(b, 1, func(e *Entry) { e.Settled = true }) }},
		{"setState", func() { f.setState(b, StateIdle, "", false) }},
		{"setLive", func() { f.setLive(b, run, "z") }},
	} {
		before := f.ChangeSeq()
		step.change()
		if after := f.ChangeSeq(); after <= before {
			t.Errorf("%s: sequence %d did not rise from %d", step.name, after, before)
		}
	}
	cur := f.ChangeSeq()
	if got, err := f.WaitChange(ctx, cur-1); err != nil || got != cur {
		t.Errorf("WaitChange(old) = %d, %v; want %d at once", got, err, cur)
	}
	short, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	if _, err := f.WaitChange(short, cur); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("WaitChange(current) = %v, want the ctx error", err)
	}

	// failNext fails one call, and the calls record whether tx was nil.
	f.failNext("List", errors.New("boom"))
	if _, err := f.List(ctx, nil, ""); err == nil {
		t.Errorf("List did not fail as scripted")
	}
	if _, err := f.List(ctx, nil, ""); err != nil {
		t.Errorf("second List: %v", err)
	}
	if cs := f.calls(); len(cs) == 0 || cs[len(cs)-1] != (fakeCall{Method: "List", NilTx: true}) {
		t.Errorf("last call = %+v, want List with nil tx", cs[len(cs)-1])
	}
}

func TestFakeReaderAndWaiters(t *testing.T) {
	ctx := inTenant(t)
	r := newFakeReader(BlockProjects, &ProjectsBlock{})
	if r.Name() != BlockProjects {
		t.Fatalf("Name() = %q", r.Name())
	}
	req := ReadRequest{Project: "p1", Now: time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)}
	v, err := r.Read(ctx, nil, req)
	if err != nil || v.Block() != BlockProjects {
		t.Fatalf("Read = %v, %v", v, err)
	}
	if got, nilTx := r.lastRead(); got != req || !nilTx || r.readCount() != 1 {
		t.Errorf("recorded %+v nil tx %v after %d reads", got, nilTx, r.readCount())
	}
	if _, err := r.Read(context.Background(), nil, req); !errors.Is(err, tenant.ErrNoTenantInContext) {
		t.Errorf("Read without tenant: %v", err)
	}
	if r.readCount() != 1 {
		t.Errorf("a refused read was counted")
	}
	boom := errors.New("boom")
	r.script(nil, boom)
	if _, err := r.Read(ctx, nil, req); !errors.Is(err, boom) {
		t.Errorf("scripted error: %v", err)
	}

	// A gated read stays open until released.
	r.script(&ProjectsBlock{}, nil)
	r.hold()
	done := make(chan error, 1)
	go func() {
		_, err := r.Read(ctx, nil, req)
		done <- err
	}()
	select {
	case <-r.entered:
	case <-time.After(time.Second):
		t.Fatal("the read did not start")
	}
	for len(r.entered) > 0 {
		<-r.entered
	}
	select {
	case err := <-done:
		t.Fatalf("a gated read returned early: %v", err)
	case <-time.After(30 * time.Millisecond):
	}
	r.release()
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("released read: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("the read stayed open after release")
	}

	// A bump releases a waiting WaitChange.
	w := fakeWaiters()
	if err := w.Validate(); err != nil {
		t.Fatalf("fakeWaiters is invalid: %v", err)
	}
	seq := w[SourceTrain].(*fakeSeq)
	seen := seq.ChangeSeq()
	got := make(chan uint64, 1)
	go func() {
		n, _ := seq.WaitChange(context.Background(), seen)
		got <- n
	}()
	select {
	case n := <-got:
		t.Fatalf("WaitChange returned %d before a bump", n)
	case <-time.After(30 * time.Millisecond):
	}
	seq.Bump()
	select {
	case n := <-got:
		if n != seen+1 {
			t.Errorf("WaitChange = %d, want %d", n, seen+1)
		}
	case <-time.After(time.Second):
		t.Fatal("a bump did not release WaitChange")
	}
}

func TestFakeFeedsAndMarkdown(t *testing.T) {
	ctx := inTenant(t)
	feeds := newFakeFeeds()
	conv := ids.New[ids.ConversationID]()
	feed := feeds.add(OpenConversation{ID: conv, Entries: []ConversationEntry{}})

	o, f, err := feeds.Open(ctx, nil, conv)
	if err != nil || o.Gone || f != ConversationFeed(feed) {
		t.Fatalf("Open = %+v, %v", o, err)
	}
	gone, gf, err := feeds.Open(ctx, nil, ids.New[ids.ConversationID]())
	if err != nil || !gone.Gone {
		t.Fatalf("Open of an unknown conversation = %+v, %v; want Gone", gone, err)
	}
	if evs, err := gf.Next(ctx); err != nil || len(evs) != 0 {
		t.Errorf("a gone feed yielded %v, %v", evs, err)
	}
	if calls := feeds.openCalls(); len(calls) != 2 || !calls[0].NilTx || calls[0].Conversation != conv {
		t.Errorf("Open calls = %+v", calls)
	}
	if _, _, err := feeds.Open(context.Background(), nil, conv); !errors.Is(err, tenant.ErrNoTenantInContext) {
		t.Errorf("Open without tenant: %v", err)
	}

	feed.queue(ReplyEvent{Conversation: conv, Text: "a"}, PingEvent{})
	feed.queue(ReplyEvent{Conversation: conv, Text: "b"})
	for i, want := range []int{2, 1, 0} {
		if evs, err := f.Next(ctx); err != nil || len(evs) != want {
			t.Errorf("Next %d = %d events, %v; want %d", i, len(evs), err, want)
		}
	}
	boom := errors.New("boom")
	feed.failNext(boom)
	if _, err := f.Next(ctx); !errors.Is(err, boom) {
		t.Errorf("Next = %v, want the scripted error", err)
	}
	feeds.failOpen(boom)
	if _, _, err := feeds.Open(ctx, nil, conv); !errors.Is(err, boom) {
		t.Errorf("Open = %v, want the scripted error", err)
	}

	md := &fakeMarkdown{}
	if got := md.Block("a <b> & c"); got != "<p>a &lt;b&gt; &amp; c</p>" {
		t.Errorf("Block = %q", got)
	}
	if got := md.Inline("<i>"); got != "&lt;i&gt;" {
		t.Errorf("Inline = %q", got)
	}
	if len(md.blocks) != 1 || len(md.inline) != 1 {
		t.Errorf("recorded %v and %v", md.blocks, md.inline)
	}
}
