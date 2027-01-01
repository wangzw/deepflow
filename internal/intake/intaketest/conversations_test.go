package intaketest

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/intake"
)

func newConversation(t *testing.T, f *FakeConversations) ids.ConversationID {
	t.Helper()
	id, err := f.Create(context.Background(), intake.CreateRequest{Key: ids.IdempotencyKey(fmt.Sprintf("create-%d", len(f.Calls())))})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	return id
}

func numbers(entries []intake.Entry) []intake.EntryNo {
	var out []intake.EntryNo
	for _, e := range entries {
		out = append(out, e.No)
	}
	return out
}

func TestFakeConversationsIdempotentSay(t *testing.T) {
	ctx := context.Background()
	f := NewFakeConversations()
	conv := newConversation(t, f)

	first, err := f.Say(ctx, intake.SayRequest{Conversation: conv, Key: "k1", Text: "hello"})
	if err != nil {
		t.Fatalf("Say: %v", err)
	}
	if first.No != 1 || first.Kind != intake.EntryUser || first.User == nil || first.User.Delivery != intake.DeliveryReceived {
		t.Fatalf("first entry = %+v", first)
	}
	seq := f.ChangeSeq()

	again, err := f.Say(ctx, intake.SayRequest{Conversation: conv, Key: "k1", Text: "other words"})
	if err != nil {
		t.Fatalf("repeat Say: %v", err)
	}
	if again.No != first.No || again.Text != "hello" {
		t.Fatalf("repeat returned %+v, want the first entry", again)
	}
	if f.ChangeSeq() != seq {
		t.Fatal("a repeat bumped the sequence")
	}
	page, err := f.ReadEntries(ctx, nil, conv, intake.EntryRange{Tail: true, Limit: 10})
	if err != nil || len(page.Entries) != 1 {
		t.Fatalf("entries = %v, %v; want one", page.Entries, err)
	}

	second, err := f.Say(ctx, intake.SayRequest{Conversation: conv, Key: "k2", Text: "more"})
	if err != nil || second.No != 2 {
		t.Fatalf("second Say = %+v, %v", second, err)
	}

	_, err = f.Say(ctx, intake.SayRequest{Conversation: conv, Key: "k3", Text: "  "})
	if !errors.Is(err, intake.ErrInvalidRequest) {
		t.Fatalf("blank text: %v, want ErrInvalidRequest", err)
	}
	_, err = f.Say(ctx, intake.SayRequest{Conversation: ids.New[ids.ConversationID](), Key: "k", Text: "x"})
	if !errors.Is(err, intake.ErrConversationNotFound) {
		t.Fatalf("unknown conversation: %v, want ErrConversationNotFound", err)
	}

	f.AddEntry(conv, intake.Entry{Kind: intake.EntryReply, Reply: &intake.Reply{Run: "run-1"}})
	state, err := f.Discard(ctx, conv, "d1")
	if err != nil || state != intake.StateDiscarding {
		t.Fatalf("Discard = %v, %v; want discarding", state, err)
	}
	_, err = f.Say(ctx, intake.SayRequest{Conversation: conv, Key: "k4", Text: "late"})
	if !errors.Is(err, intake.ErrConversationDiscarded) {
		t.Fatalf("Say while discarding: %v, want ErrConversationDiscarded", err)
	}
	repeat, err := f.Say(ctx, intake.SayRequest{Conversation: conv, Key: "k1", Text: "hello"})
	if err != nil || repeat.No != 1 {
		t.Fatalf("repeat Say while discarding = %+v, %v; a known key is never an error", repeat, err)
	}
	state, err = f.Discard(ctx, conv, "d2")
	if err != nil || state != intake.StateDiscarding {
		t.Fatalf("repeat Discard = %v, %v", state, err)
	}

	never := newConversation(t, f)
	state, err = f.Discard(ctx, never, "d3")
	if err != nil || state != intake.StateDiscarded {
		t.Fatalf("Discard of a conversation without a session = %v, %v; want discarded", state, err)
	}
}

func TestFakeConversationsReadRanges(t *testing.T) {
	ctx := context.Background()
	f := NewFakeConversations()
	conv := newConversation(t, f)
	for i := 1; i <= 10; i++ {
		e := f.AddEntry(conv, intake.Entry{Kind: intake.EntryReply, Reply: &intake.Reply{Run: "r"}, Text: fmt.Sprint(i)})
		if int(e.No) != i {
			t.Fatalf("AddEntry numbered %d, want %d", e.No, i)
		}
	}

	cases := []struct {
		name    string
		r       intake.EntryRange
		want    []intake.EntryNo
		earlier bool
	}{
		{"tail", intake.EntryRange{Tail: true, Limit: 3}, []intake.EntryNo{8, 9, 10}, true},
		{"tail all", intake.EntryRange{Tail: true, Limit: 50}, []intake.EntryNo{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}, false},
		{"before", intake.EntryRange{Before: 5, Limit: 2}, []intake.EntryNo{3, 4}, true},
		{"before reaching the start", intake.EntryRange{Before: 3, Limit: 5}, []intake.EntryNo{1, 2}, false},
		{"after zero", intake.EntryRange{Limit: 3}, []intake.EntryNo{1, 2, 3}, false},
		{"after", intake.EntryRange{After: 4, Limit: 2}, []intake.EntryNo{5, 6}, true},
		{"after the end", intake.EntryRange{After: 9, Limit: 5}, []intake.EntryNo{10}, true},
		{"reread outside the range", intake.EntryRange{Tail: true, Limit: 2, Reread: []intake.EntryNo{1, 99}}, []intake.EntryNo{1, 9, 10}, true},
		{"reread inside the range", intake.EntryRange{Tail: true, Limit: 2, Reread: []intake.EntryNo{10, 9}}, []intake.EntryNo{9, 10}, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			page, err := f.ReadEntries(ctx, nil, conv, c.r)
			if err != nil {
				t.Fatalf("ReadEntries: %v", err)
			}
			got := numbers(page.Entries)
			if fmt.Sprint(got) != fmt.Sprint(c.want) || page.Earlier != c.earlier {
				t.Fatalf("got %v earlier=%v, want %v earlier=%v", got, page.Earlier, c.want, c.earlier)
			}
		})
	}

	for name, r := range map[string]intake.EntryRange{
		"no limit":     {Tail: true},
		"two forms":    {Tail: true, Before: 3, Limit: 1},
		"too large":    {Tail: true, Limit: intake.MaxEntries + 1},
		"negative":     {After: -1, Limit: 1},
		"long reread":  {Tail: true, Limit: 1, Reread: make([]intake.EntryNo, intake.MaxEntries+1)},
		"before below": {Before: -2, Limit: 1},
	} {
		if _, err := f.ReadEntries(ctx, nil, conv, r); !errors.Is(err, intake.ErrInvalidRequest) {
			t.Errorf("%s: %v, want ErrInvalidRequest", name, err)
		}
	}
	if _, err := f.ReadEntries(ctx, nil, ids.New[ids.ConversationID](), intake.EntryRange{Tail: true, Limit: 1}); !errors.Is(err, intake.ErrConversationNotFound) {
		t.Errorf("unknown conversation: %v", err)
	}

	page, _ := f.ReadEntries(ctx, nil, conv, intake.EntryRange{Tail: true, Limit: 1})
	page.Entries[0].Reply.Run = "changed"
	again, _ := f.ReadEntries(ctx, nil, conv, intake.EntryRange{Tail: true, Limit: 1})
	if again.Entries[0].Reply.Run != "r" {
		t.Fatal("a returned entry shares memory with the fake")
	}

	var nilTx []bool
	for _, c := range f.Calls() {
		if c.Method == "ReadEntries" {
			nilTx = append(nilTx, c.NilTx)
		}
	}
	if len(nilTx) == 0 || !nilTx[0] {
		t.Fatalf("Calls did not record the nil tx: %v", nilTx)
	}
}

func TestFakeConversationsWaitChange(t *testing.T) {
	ctx := context.Background()
	f := NewFakeConversations()
	if f.ChangeSeq() != 0 {
		t.Fatalf("new sequence = %d", f.ChangeSeq())
	}

	conv := newConversation(t, f)
	steps := []struct {
		name string
		do   func()
	}{
		{"Say", func() { _, _ = f.Say(ctx, intake.SayRequest{Conversation: conv, Key: "k", Text: "x"}) }},
		{"AddEntry", func() { f.AddEntry(conv, intake.Entry{Kind: intake.EntryReply, Reply: &intake.Reply{}}) }},
		{"UpdateEntry", func() { f.UpdateEntry(conv, 1, func(e *intake.Entry) { e.Settled = true }) }},
		{"SetState", func() { f.SetState(conv, intake.StateReplying, "", true) }},
		{"SetLive", func() { f.SetLive(conv, "run", "text") }},
		{"Bump", f.Bump},
		{"Discard", func() { _, _ = f.Discard(ctx, conv, "d") }},
	}
	for _, s := range steps {
		before := f.ChangeSeq()
		s.do()
		if f.ChangeSeq() <= before {
			t.Errorf("%s did not raise the sequence", s.name)
		}
	}

	cur := f.ChangeSeq()
	got, err := f.WaitChange(ctx, 0)
	if err != nil || got != cur {
		t.Fatalf("WaitChange(0) = %d, %v; want %d at once", got, err, cur)
	}

	short, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	if _, err := f.WaitChange(short, cur); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("WaitChange at the current value = %v, want deadline exceeded", err)
	}

	done := make(chan uint64, 1)
	go func() {
		v, _ := f.WaitChange(ctx, cur)
		done <- v
	}()
	time.Sleep(10 * time.Millisecond)
	f.Bump()
	select {
	case v := <-done:
		if v != cur+1 {
			t.Fatalf("woken with %d, want %d", v, cur+1)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("WaitChange not woken by Bump")
	}
}

func TestFakeConversationsFailNextAndLive(t *testing.T) {
	ctx := context.Background()
	f := NewFakeConversations()
	boom := errors.New("boom")
	f.FailNext("Create", boom)
	if _, err := f.Create(ctx, intake.CreateRequest{Key: "k"}); !errors.Is(err, boom) {
		t.Fatalf("Create = %v, want the programmed error", err)
	}
	conv, err := f.Create(ctx, intake.CreateRequest{Key: "k"})
	if err != nil {
		t.Fatalf("Create after the failure: %v", err)
	}
	if again, _ := f.Create(ctx, intake.CreateRequest{Key: "k"}); again != conv {
		t.Fatal("the same key returned another conversation")
	}

	empty, err := f.ReadLive(ctx, conv, intake.LivePosition{})
	if err != nil || empty != (intake.LiveReply{}) {
		t.Fatalf("ReadLive without a run = %+v, %v", empty, err)
	}
	f.SetLive(conv, "run-1", "a\U0001F600b")
	r, err := f.ReadLive(ctx, conv, intake.LivePosition{Run: "run-1", From: 3})
	if err != nil || r.Text != "b" || r.From != 3 || r.Run != "run-1" {
		t.Fatalf("ReadLive from 3 = %+v, %v", r, err)
	}
	r, _ = f.ReadLive(ctx, conv, intake.LivePosition{Run: "old", From: 3})
	if r.From != 0 || r.Text != "a\U0001F600b" {
		t.Fatalf("ReadLive of another run = %+v, want the current run from 0", r)
	}
}
