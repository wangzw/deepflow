package assembly

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/dashboard"
	"github.com/wangzw/deepflow/internal/intake"
	"github.com/wangzw/deepflow/internal/intake/intaketest"
)

type intakeFixture struct {
	fake *intaketest.FakeConversations
	port dashboard.Conversations
	conv ids.ConversationID
}

func newIntakeFixture(t *testing.T) intakeFixture {
	t.Helper()
	fake := intaketest.NewFakeConversations()
	conv, err := fake.Create(context.Background(), intake.CreateRequest{Key: "fixture-create"})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	return intakeFixture{fake: fake, port: newConversations(fake), conv: conv}
}

func (f intakeFixture) lastCall(t *testing.T, method string) intaketest.Call {
	t.Helper()
	calls := f.fake.Calls()
	for i := len(calls) - 1; i >= 0; i-- {
		if calls[i].Method == method {
			return calls[i]
		}
	}
	t.Fatalf("no %s call", method)
	return intaketest.Call{}
}

func (f intakeFixture) readAll(t *testing.T) ([]dashboard.Entry, error) {
	t.Helper()
	page, err := f.port.ReadEntries(context.Background(), nil, f.conv, dashboard.EntryRange{Tail: true, Limit: 50})
	return page.Entries, err
}

func TestIntakeConversationsMapping(t *testing.T) {
	ctx := context.Background()
	f := newIntakeFixture(t)
	at := time.Date(2027, 1, 2, 3, 4, 5, 0, time.UTC)
	run, sess, item, other := ids.New[ids.RunID](), ids.New[ids.SessionID](), ids.New[ids.ItemID](), ids.New[ids.ConversationID]()
	f.fake.AddEntry(f.conv, intake.Entry{
		Kind: intake.EntryUser, Time: at, Text: "hello", Settled: true,
		User: &intake.UserWords{Key: "user-key", Delivery: intake.DeliveryNextReply, FromConversation: other},
	})
	f.fake.AddEntry(f.conv, intake.Entry{
		Kind: intake.EntryReply, Time: at, Text: "**hi**",
		Reply: &intake.Reply{Run: run},
	})
	f.fake.AddEntry(f.conv, intake.Entry{
		Kind: intake.EntryControl, Time: at, Text: "pause", Settled: true,
		Control: &intake.Control{Key: "ck", Control: "pause", Target: "unit-1", Words: "please", Outcome: intake.ControlNotApplied, Reason: "busy"},
	})
	f.fake.AddEntry(f.conv, intake.Entry{
		Kind: intake.EntryTell, Time: at, Text: "tell",
		Tell: &intake.Tell{Key: "tk", Session: sess, Outcome: intake.TellHandedToEngine, Reason: "later"},
	})
	f.fake.AddEntry(f.conv, intake.Entry{
		Kind: intake.EntryTell, Time: at, Text: "tell2", Settled: true,
		Tell: &intake.Tell{Key: "tk2", Outcome: intake.TellEnded},
	})
	f.fake.AddEntry(f.conv, intake.Entry{
		Kind: intake.EntryAnswer, Time: at, Text: "42", Settled: true,
		Answer: &intake.Answer{Session: sess, Item: item, Answers: 3, Question: "why?"},
	})

	tx := &gorm.DB{}
	page, err := f.port.ReadEntries(ctx, tx, f.conv, dashboard.EntryRange{Before: 9, Limit: 7, Reread: []dashboard.EntryNo{2, 5}})
	if err != nil {
		t.Fatalf("ReadEntries: %v", err)
	}
	call := f.lastCall(t, "ReadEntries")
	wantRange := intake.EntryRange{Before: 9, Limit: 7, Reread: []intake.EntryNo{2, 5}}
	if call.NilTx || !reflect.DeepEqual(call.Args[1], wantRange) {
		t.Errorf("intake saw tx nil %v range %+v, want a kept tx and %+v", call.NilTx, call.Args[1], wantRange)
	}
	want := []dashboard.Entry{
		{
			No: 1, Kind: dashboard.EntryUser, Time: at, Text: "hello", Settled: true,
			User: &dashboard.UserWords{Key: "user-key", Delivery: dashboard.DeliveryNextReply, FromConversation: other},
		},
		{No: 2, Kind: dashboard.EntryReply, Time: at, Text: "**hi**", Reply: &dashboard.ReplyRun{Run: run}},
		{
			No: 3, Kind: dashboard.EntryControl, Time: at, Text: "pause", Settled: true,
			Control: &dashboard.Control{Key: "ck", Control: "pause", Target: "unit-1", Words: "please", Outcome: dashboard.ControlNotApplied, Reason: "busy"},
		},
		{
			No: 4, Kind: dashboard.EntryTell, Time: at, Text: "tell",
			Tell: &dashboard.Tell{Key: "tk", Session: sess, Outcome: dashboard.TellHandedToEngine, Reason: "later"},
		},
		{
			No: 5, Kind: dashboard.EntryTell, Time: at, Text: "tell2", Settled: true,
			Tell: &dashboard.Tell{Key: "tk2", Session: "", Outcome: dashboard.TellEnded},
		},
		{
			No: 6, Kind: dashboard.EntryAnswer, Time: at, Text: "42", Settled: true,
			Answer: &dashboard.Answer{Session: sess, Item: item, Answers: 3, Question: "why?"},
		},
	}
	if !reflect.DeepEqual(page.Entries, want) || page.Earlier {
		t.Errorf("entries = %+v earlier %v\nwant %+v", page.Entries, page.Earlier, want)
	}

	if _, err = f.port.ReadEntries(ctx, nil, f.conv, dashboard.EntryRange{Tail: true, Limit: 1}); err != nil {
		t.Fatalf("ReadEntries tail: %v", err)
	}
	if call = f.lastCall(t, "ReadEntries"); !call.NilTx || !reflect.DeepEqual(call.Args[1], intake.EntryRange{Tail: true, Limit: 1}) {
		t.Errorf("tail call = %+v", call)
	}
	page, err = f.port.ReadEntries(ctx, nil, f.conv, dashboard.EntryRange{Tail: true, Limit: 2})
	if err != nil || !page.Earlier || len(page.Entries) != 2 {
		t.Errorf("tail page = %+v, %v; want two entries and Earlier", page, err)
	}

	id, err := f.port.Create(ctx, dashboard.CreateRequest{Key: "create-2", Project: "proj-x"})
	if err == nil {
		t.Errorf("Create with a project the fake cannot parse gave %q", id)
	}
	if call = f.lastCall(t, "Create"); !reflect.DeepEqual(call.Args[0], intake.CreateRequest{Key: "create-2", Project: "proj-x"}) {
		t.Errorf("Create request = %+v", call.Args[0])
	}
	project := ids.New[ids.ProjectID]()
	id, err = f.port.Create(ctx, dashboard.CreateRequest{Key: "create-3", Project: project})
	if err != nil || id == "" {
		t.Fatalf("Create = %q, %v", id, err)
	}
	if call = f.lastCall(t, "Create"); !reflect.DeepEqual(call.Args[0], intake.CreateRequest{Key: "create-3", Project: project}) {
		t.Errorf("Create request = %+v", call.Args[0])
	}

	f.fake.SetState(f.conv, intake.StateStopped, intake.StopRateLimited, false)
	list, err := f.port.List(ctx, tx, project)
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	call = f.lastCall(t, "List")
	if call.NilTx || call.Args[0] != project {
		t.Errorf("List call = %+v, want a kept tx and project %q", call, project)
	}
	stop := dashboard.StopRateLimited
	var got *dashboard.ConversationSummary
	for i := range list {
		if list[i].ID == f.conv {
			got = &list[i]
		}
	}
	if got == nil {
		t.Fatalf("List = %+v lacks the conversation", list)
	}
	if got.State != dashboard.StateStopped || got.Stop == nil || *got.Stop != stop || got.Project != "" || got.Starting ||
		got.CreatedAt.IsZero() || got.ActiveAt.IsZero() {
		t.Errorf("summary = %+v", *got)
	}
	f.fake.SetState(f.conv, intake.StateReplying, "", true)
	list, _ = f.port.List(ctx, nil, "")
	for _, s := range list {
		if s.ID == f.conv && (s.Stop != nil || !s.Starting || s.State != dashboard.StateReplying) {
			t.Errorf("replying summary = %+v", s)
		}
	}

	f.fake.SetLive(f.conv, run, "héllo")
	live, err := f.port.ReadLive(ctx, f.conv, dashboard.LivePosition{Run: run, From: 2})
	if err != nil || live != (dashboard.LiveReply{Run: run, From: 2, Text: "llo"}) {
		t.Errorf("ReadLive = %+v, %v", live, err)
	}
	if call := f.lastCall(t, "ReadLive"); call.Args[1] != (intake.LivePosition{Run: run, From: 2}) {
		t.Errorf("ReadLive position = %+v", call.Args[1])
	}

	entry, err := f.port.Say(ctx, dashboard.SayRequest{Conversation: f.conv, Key: "say-1", Text: "words"})
	if err != nil {
		t.Fatalf("Say: %v", err)
	}
	if entry.Kind != dashboard.EntryUser || entry.Text != "words" || entry.User == nil ||
		entry.User.Key != "say-1" || entry.User.Delivery != dashboard.DeliveryReceived || entry.Reply != nil {
		t.Errorf("Say entry = %+v", entry)
	}
	if call := f.lastCall(t, "Say"); !reflect.DeepEqual(call.Args[0], intake.SayRequest{Conversation: f.conv, Key: "say-1", Text: "words"}) {
		t.Errorf("Say request = %+v", call.Args[0])
	}

	state, err := f.port.Discard(ctx, f.conv, "discard-1")
	if err != nil || state != dashboard.StateDiscarding {
		t.Errorf("Discard = %q, %v", state, err)
	}
	if call := f.lastCall(t, "Discard"); call.Args[0] != f.conv || call.Args[1] != ids.IdempotencyKey("discard-1") {
		t.Errorf("Discard args = %+v", call.Args)
	}
}

func TestIntakeConversationsWaiter(t *testing.T) {
	f := newIntakeFixture(t)
	seen := f.port.ChangeSeq()
	if seen != f.fake.ChangeSeq() {
		t.Fatalf("ChangeSeq = %d, want intake's %d", seen, f.fake.ChangeSeq())
	}
	f.fake.Bump()
	next, err := f.port.WaitChange(context.Background(), seen)
	if err != nil || next <= seen {
		t.Errorf("WaitChange = %d, %v; want a sequence above %d", next, err, seen)
	}
}

func TestIntakeEnumsMapped(t *testing.T) {
	ctx := context.Background()
	f := newIntakeFixture(t)
	members := map[intake.EntryKind]intake.Entry{
		intake.EntryUser:    {User: &intake.UserWords{Delivery: intake.DeliveryReceived}},
		intake.EntryReply:   {Reply: &intake.Reply{}},
		intake.EntryControl: {Control: &intake.Control{Outcome: intake.ControlPending}},
		intake.EntryTell:    {Tell: &intake.Tell{Outcome: intake.TellDelivered}},
		intake.EntryAnswer:  {Answer: &intake.Answer{}},
	}
	for kind, e := range members {
		e.Kind = kind
		f.fake.AddEntry(f.conv, e)
	}
	entries, firstErr := f.readAll(t)
	if firstErr != nil || len(entries) != len(members) {
		t.Fatalf("read = %d entries, %v", len(entries), firstErr)
	}
	for _, e := range entries {
		set := 0
		for _, present := range []bool{e.User != nil, e.Reply != nil, e.Control != nil, e.Tell != nil, e.Answer != nil} {
			if present {
				set++
			}
		}
		if set != 1 {
			t.Errorf("entry %d of kind %q has %d members set", e.No, e.Kind, set)
		}
	}
	wantKinds := map[dashboard.EntryKind]bool{dashboard.EntryUser: true, dashboard.EntryReply: true, dashboard.EntryControl: true, dashboard.EntryTell: true, dashboard.EntryAnswer: true}
	for _, e := range entries {
		delete(wantKinds, e.Kind)
	}
	if len(wantKinds) != 0 {
		t.Errorf("kinds never produced: %v", wantKinds)
	}

	for _, tc := range []struct {
		in   intake.Delivery
		want dashboard.Delivery
	}{
		{intake.DeliveryReceived, dashboard.DeliveryReceived},
		{intake.DeliveryDelivered, dashboard.DeliveryDelivered},
		{intake.DeliveryNextReply, dashboard.DeliveryNextReply},
	} {
		c := newIntakeFixture(t)
		c.fake.AddEntry(c.conv, intake.Entry{Kind: intake.EntryUser, User: &intake.UserWords{Delivery: tc.in}})
		got, readErr := c.readAll(t)
		if readErr != nil || got[0].User.Delivery != tc.want {
			t.Errorf("delivery %q = %+v, %v", tc.in, got, readErr)
		}
	}
	for _, tc := range []struct {
		in   intake.ControlOutcome
		want dashboard.ControlOutcome
	}{
		{intake.ControlPending, dashboard.ControlPending},
		{intake.ControlApplied, dashboard.ControlApplied},
		{intake.ControlNotApplied, dashboard.ControlNotApplied},
	} {
		c := newIntakeFixture(t)
		c.fake.AddEntry(c.conv, intake.Entry{Kind: intake.EntryControl, Control: &intake.Control{Outcome: tc.in}})
		got, readErr := c.readAll(t)
		if readErr != nil || got[0].Control.Outcome != tc.want {
			t.Errorf("control outcome %q = %+v, %v", tc.in, got, readErr)
		}
	}
	for _, tc := range []struct {
		in   intake.TellOutcome
		want dashboard.TellOutcome
	}{
		{intake.TellDelivered, dashboard.TellDelivered},
		{intake.TellHandedToEngine, dashboard.TellHandedToEngine},
		{intake.TellEnded, dashboard.TellEnded},
	} {
		c := newIntakeFixture(t)
		c.fake.AddEntry(c.conv, intake.Entry{Kind: intake.EntryTell, Tell: &intake.Tell{Outcome: tc.in}})
		got, readErr := c.readAll(t)
		if readErr != nil || got[0].Tell.Outcome != tc.want {
			t.Errorf("tell outcome %q = %+v, %v", tc.in, got, readErr)
		}
	}
	for _, tc := range []struct {
		in   intake.ConversationState
		want dashboard.ConversationState
	}{
		{intake.StateIdle, dashboard.StateIdle},
		{intake.StateReplying, dashboard.StateReplying},
		{intake.StateRetrying, dashboard.StateRetrying},
		{intake.StateStopped, dashboard.StateStopped},
		{intake.StateDiscarding, dashboard.StateDiscarding},
	} {
		c := newIntakeFixture(t)
		c.fake.SetState(c.conv, tc.in, "", false)
		list, err := c.port.List(ctx, nil, "")
		if err != nil || len(list) != 1 || list[0].State != tc.want {
			t.Errorf("state %q = %+v, %v", tc.in, list, err)
		}
	}
	for _, tc := range []struct {
		in   intake.StopReason
		want dashboard.StopReason
	}{
		{intake.StopLimit, dashboard.StopLimit},
		{intake.StopByUser, dashboard.StopByUser},
		{intake.StopLoginExpired, dashboard.StopLoginExpired},
		{intake.StopRateLimited, dashboard.StopRateLimited},
	} {
		c := newIntakeFixture(t)
		c.fake.SetState(c.conv, intake.StateStopped, tc.in, false)
		list, err := c.port.List(ctx, nil, "")
		if err != nil || len(list) != 1 || list[0].Stop == nil || *list[0].Stop != tc.want {
			t.Errorf("stop %q = %+v, %v", tc.in, list, err)
		}
	}
	state, err := f.port.Discard(ctx, f.conv, "discard-enum")
	if err != nil || state == "" {
		t.Errorf("Discard = %q, %v", state, err)
	}
}

func TestIntakeEnumsUnknownFailWithoutValue(t *testing.T) {
	ctx := context.Background()
	const bogus = "bogus-value-7741"
	for _, tc := range []struct {
		name string
		arm  func(f intakeFixture)
		call func(f intakeFixture) error
	}{
		{"entry kind", func(f intakeFixture) {
			f.fake.AddEntry(f.conv, intake.Entry{Kind: bogus})
		}, func(f intakeFixture) error { _, err := f.readAll(t); return err }},
		{"delivery", func(f intakeFixture) {
			f.fake.AddEntry(f.conv, intake.Entry{Kind: intake.EntryUser, User: &intake.UserWords{Delivery: bogus}})
		}, func(f intakeFixture) error { _, err := f.readAll(t); return err }},
		{"control outcome", func(f intakeFixture) {
			f.fake.AddEntry(f.conv, intake.Entry{Kind: intake.EntryControl, Control: &intake.Control{Outcome: bogus}})
		}, func(f intakeFixture) error { _, err := f.readAll(t); return err }},
		{"tell outcome", func(f intakeFixture) {
			f.fake.AddEntry(f.conv, intake.Entry{Kind: intake.EntryTell, Tell: &intake.Tell{Outcome: bogus}})
		}, func(f intakeFixture) error { _, err := f.readAll(t); return err }},
		{"missing member", func(f intakeFixture) {
			f.fake.AddEntry(f.conv, intake.Entry{Kind: intake.EntryAnswer})
		}, func(f intakeFixture) error { _, err := f.readAll(t); return err }},
		{"state", func(f intakeFixture) {
			f.fake.SetState(f.conv, bogus, "", false)
		}, func(f intakeFixture) error { _, err := f.port.List(ctx, nil, ""); return err }},
		{"stop reason", func(f intakeFixture) {
			f.fake.SetState(f.conv, intake.StateStopped, bogus, false)
		}, func(f intakeFixture) error { _, err := f.port.List(ctx, nil, ""); return err }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newIntakeFixture(t)
			tc.arm(f)
			err := tc.call(f)
			if err == nil {
				t.Fatal("the call succeeded")
			}
			if strings.Contains(err.Error(), bogus) || !strings.HasPrefix(err.Error(), "dashboard: intake: ") {
				t.Errorf("Error() = %q", err)
			}
		})
	}
}

func TestIntakeConversationsErrors(t *testing.T) {
	ctx := context.Background()
	raw := errors.New("dial tcp 10.9.8.7:5432: secret refused")
	f := newIntakeFixture(t)

	for _, tc := range []struct {
		name   string
		method string
		err    error
		want   error
		text   string
		call   func() error
	}{
		{
			"create project", "Create", fmt.Errorf("%w: pr-1", intake.ErrProjectNotRegistered), dashboard.ErrProjectNotRegistered, "dashboard: project not registered",
			func() error { _, err := f.port.Create(ctx, dashboard.CreateRequest{Key: "k-1"}); return err },
		},
		{
			"list failure", "List", raw, nil, "dashboard: intake: list conversations",
			func() error { _, err := f.port.List(ctx, nil, ""); return err },
		},
		{
			"read entries not found", "ReadEntries", intake.ErrConversationNotFound, dashboard.ErrConversationNotFound, "dashboard: conversation not found",
			func() error {
				_, err := f.port.ReadEntries(ctx, nil, f.conv, dashboard.EntryRange{Tail: true, Limit: 1})
				return err
			},
		},
		{
			"read entries failure", "ReadEntries", raw, nil, "dashboard: intake: read entries",
			func() error {
				_, err := f.port.ReadEntries(ctx, nil, f.conv, dashboard.EntryRange{Tail: true, Limit: 1})
				return err
			},
		},
		{
			"read live failure", "ReadLive", raw, nil, "dashboard: intake: read live reply",
			func() error { _, err := f.port.ReadLive(ctx, f.conv, dashboard.LivePosition{}); return err },
		},
		{
			"say discarded", "Say", fmt.Errorf("%w: the conversation is discarding", intake.ErrConversationDiscarded), dashboard.ErrConversationDiscarded, "dashboard: conversation discarded",
			func() error {
				_, err := f.port.Say(ctx, dashboard.SayRequest{Conversation: f.conv, Key: "s-1", Text: "x"})
				return err
			},
		},
		{
			"say failure", "Say", raw, nil, "dashboard: intake: say",
			func() error {
				_, err := f.port.Say(ctx, dashboard.SayRequest{Conversation: f.conv, Key: "s-2", Text: "x"})
				return err
			},
		},
		{
			"discard failure", "Discard", raw, nil, "dashboard: intake: discard conversation",
			func() error { _, err := f.port.Discard(ctx, f.conv, "d-1"); return err },
		},
		{
			"no tenant", "List", fmt.Errorf("lower: %w", tenant.ErrNoTenantInContext), tenant.ErrNoTenantInContext, "dashboard: intake: list conversations",
			func() error { _, err := f.port.List(ctx, nil, ""); return err },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f.fake.FailNext(tc.method, tc.err)
			err := tc.call()
			if err == nil {
				t.Fatal("the call succeeded")
			}
			if err.Error() != tc.text {
				t.Errorf("Error() = %q, want %q", err, tc.text)
			}
			for _, leak := range []string{"10.9.8.7", "secret", "pr-1", "discarding"} {
				if strings.Contains(err.Error(), leak) {
					t.Errorf("Error() = %q shows %q", err, leak)
				}
			}
			if tc.want != nil && !errors.Is(err, tc.want) {
				t.Errorf("%q does not match %q", err, tc.want)
			}
			if !errors.Is(err, tc.err) {
				t.Errorf("%q does not reach the cause", err)
			}
		})
	}

	t.Run("read live unknown", func(t *testing.T) {
		_, err := f.port.ReadLive(ctx, ids.New[ids.ConversationID](), dashboard.LivePosition{})
		if !errors.Is(err, dashboard.ErrConversationNotFound) || err.Error() != "dashboard: conversation not found" {
			t.Errorf("ReadLive = %v", err)
		}
	})
	t.Run("discarded conversation", func(t *testing.T) {
		g := newIntakeFixture(t)
		g.fake.SetState(g.conv, intake.StateDiscarded, "", false)
		_, err := g.port.Say(ctx, dashboard.SayRequest{Conversation: g.conv, Key: "s-3", Text: "x"})
		if !errors.Is(err, dashboard.ErrConversationDiscarded) || err.Error() != "dashboard: conversation discarded" {
			t.Errorf("Say = %v", err)
		}
	})
	t.Run("invalid names the field", func(t *testing.T) {
		_, err := f.port.Say(ctx, dashboard.SayRequest{Conversation: f.conv, Key: "s-4", Text: " "})
		if !errors.Is(err, dashboard.ErrInvalidRequest) || !errors.Is(err, intake.ErrInvalidRequest) {
			t.Fatalf("Say = %v, want both invalid-request sentinels", err)
		}
		if err.Error() != "dashboard: invalid request: text: empty" {
			t.Errorf("Error() = %q", err)
		}
		_, err = f.port.ReadEntries(ctx, nil, f.conv, dashboard.EntryRange{Limit: 0})
		if !errors.Is(err, dashboard.ErrInvalidRequest) || !strings.HasPrefix(err.Error(), "dashboard: invalid request: limit: 0") {
			t.Errorf("ReadEntries = %v", err)
		}
	})
}
