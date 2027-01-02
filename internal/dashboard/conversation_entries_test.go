package dashboard

import (
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/ids"
)

func testConversationConfig() (conversationConfig, *fakeMarkdown, *fakeSessionLabels) {
	md := &fakeMarkdown{}
	lb := &fakeSessionLabels{labels: map[ids.SessionID]SessionLabel{
		"s-known": {ID: "s-known", Kind: SessionOther, Item: &ItemLabel{}},
	}}
	return conversationConfig{Conversations: newFakeConversations(), Labels: lb, Markdown: md}, md, lb
}

func TestConversationEntryEveryKind(t *testing.T) {
	ctx := inTenant(t)
	cfg, md, _ := testConversationConfig()
	at := time.Date(2027, 1, 1, 8, 0, 0, 0, time.UTC)
	in := []Entry{
		{No: 1, Kind: EntryUser, Time: at, Text: "hi <b>", Settled: true, User: &UserWords{Key: "k1", Delivery: DeliveryDelivered}},
		{No: 2, Kind: EntryReply, Time: at, Text: "**ok** <i>", Settled: true, Reply: &ReplyRun{Run: "r1"}},
		{No: 3, Kind: EntryControl, Time: at, Text: "stop it", Control: &Control{Key: "c", Control: "stop", Target: "t", Words: "w", Outcome: ControlPending}},
		{No: 4, Kind: EntryTell, Time: at, Text: "do this", Tell: &Tell{Key: "k", Session: "s-known", Outcome: TellDelivered, Reason: "r"}},
		{No: 5, Kind: EntryAnswer, Time: at, Text: "the *answer*", Answer: &Answer{Session: "s-unknown", Item: "i1", Answers: 2, Question: "why <b>?"}},
	}
	got, err := cfg.convertEntries(ctx, nil, in)
	if err != nil {
		t.Fatalf("convertEntries: %v", err)
	}
	if len(got) != 5 {
		t.Fatalf("got %d entries, want 5", len(got))
	}
	for i, e := range got {
		if e.No != in[i].No || e.Kind != in[i].Kind || !e.Time.Equal(at) || e.Settled != in[i].Settled {
			t.Errorf("entry %d header = %+v", i, e)
		}
	}
	for _, i := range []int{0, 2, 3} {
		if got[i].Text != in[i].Text || got[i].HTML != "" {
			t.Errorf("entry %d: text %q html %q, want plain text only", i, got[i].Text, got[i].HTML)
		}
	}
	for _, i := range []int{1, 4} {
		want := (&fakeMarkdown{}).Block(in[i].Text)
		if got[i].HTML != want || got[i].Text != "" {
			t.Errorf("entry %d: text %q html %q, want html %q only", i, got[i].Text, got[i].HTML, want)
		}
	}
	if !reflect.DeepEqual(md.blocks, []string{"**ok** <i>", "the *answer*"}) || len(md.inline) != 0 {
		t.Errorf("markdown calls: blocks %q inline %q", md.blocks, md.inline)
	}

	if got[0].User == nil || *got[0].User != *in[0].User || got[0].Reply != nil || got[0].Control != nil || got[0].Tell != nil || got[0].Answer != nil {
		t.Errorf("user entry members: %+v", got[0])
	}
	if got[1].Reply == nil || *got[1].Reply != *in[1].Reply || got[1].User != nil || got[1].Tell != nil {
		t.Errorf("reply entry members: %+v", got[1])
	}
	if got[2].Control == nil || *got[2].Control != *in[2].Control || got[2].Reply != nil {
		t.Errorf("control entry members: %+v", got[2])
	}
	tell := got[3].Tell
	if tell == nil || got[3].Answer != nil || tell.Key != "k" || tell.Session != "s-known" || tell.Outcome != TellDelivered || tell.Reason != "r" {
		t.Fatalf("tell entry members: %+v", got[3])
	}
	if tell.SessionLabel == nil || tell.SessionLabel.ID != "s-known" || tell.SessionLabel.Kind != SessionOther {
		t.Errorf("tell label = %+v, want the known session's", tell.SessionLabel)
	}
	ans := got[4].Answer
	if ans == nil || got[4].Tell != nil || ans.Session != "s-unknown" || ans.Item != "i1" || ans.Answers != 2 || ans.Question != "why <b>?" {
		t.Fatalf("answer entry members: %+v", got[4])
	}
	if ans.SessionLabel != nil {
		t.Errorf("answer label = %+v, want null for an unknown session", ans.SessionLabel)
	}
}

func TestConversationEntryLabelLookup(t *testing.T) {
	ctx := inTenant(t)
	cfg, _, lb := testConversationConfig()
	tx := &gorm.DB{}
	mixed := []Entry{
		{No: 1, Kind: EntryTell, Tell: &Tell{Session: "s-known"}},
		{No: 2, Kind: EntryAnswer, Answer: &Answer{Session: "s-other"}},
		{No: 3, Kind: EntryTell, Tell: &Tell{Session: "s-known"}},
		{No: 4, Kind: EntryUser, User: &UserWords{}},
	}
	if _, err := cfg.convertEntries(ctx, tx, mixed); err != nil {
		t.Fatalf("convertEntries: %v", err)
	}
	calls := lb.calls()
	if len(calls) != 1 || calls[0].NilTx {
		t.Fatalf("calls = %+v, want one call carrying the caller's tx", calls)
	}
	seen := map[ids.SessionID]bool{}
	for _, s := range calls[0].Sessions {
		seen[s] = true
	}
	if !seen["s-known"] || !seen["s-other"] || len(seen) != 2 {
		t.Errorf("sessions asked = %v, want s-known and s-other", calls[0].Sessions)
	}

	plain := []Entry{
		{No: 1, Kind: EntryUser, User: &UserWords{}},
		{No: 2, Kind: EntryReply, Reply: &ReplyRun{}},
		{No: 3, Kind: EntryControl, Control: &Control{}},
	}
	if _, err := cfg.convertEntries(ctx, tx, plain); err != nil {
		t.Fatalf("convertEntries plain: %v", err)
	}
	if n := len(lb.calls()); n != 1 {
		t.Errorf("a batch without tell or answer entries made %d more calls", n-1)
	}

	if _, err := cfg.convertEntries(ctx, nil, mixed); err != nil || !lb.calls()[1].NilTx {
		t.Errorf("nil tx: err %v, calls %+v", err, lb.calls())
	}

	boom := errors.New("labels down")
	lb.setFail(boom)
	if _, err := cfg.convertEntries(ctx, tx, mixed); !errors.Is(err, boom) || strings.Contains(err.Error(), "labels down") {
		t.Errorf("err = %v, want a fixed text that unwraps to the Labels failure", err)
	}
}

// TestConversationEntryRefusesOtherMembers checks that an entry with a member
// besides the one of its kind fails the conversion.
func TestConversationEntryRefusesOtherMembers(t *testing.T) {
	ctx := inTenant(t)
	cfg, _, _ := testConversationConfig()
	members := map[EntryKind]func(*Entry){
		EntryUser:    func(e *Entry) { e.User = &UserWords{} },
		EntryReply:   func(e *Entry) { e.Reply = &ReplyRun{} },
		EntryControl: func(e *Entry) { e.Control = &Control{} },
		EntryTell:    func(e *Entry) { e.Tell = &Tell{Session: "s-known"} },
		EntryAnswer:  func(e *Entry) { e.Answer = &Answer{Session: "s-known"} },
	}
	for kind, own := range members {
		for other, set := range members {
			if other == kind {
				continue
			}
			e := Entry{No: 7, Kind: kind}
			own(&e)
			set(&e)
			if _, err := cfg.convertEntries(ctx, nil, []Entry{e}); err == nil {
				t.Errorf("a %s entry with the %s member converted", kind, other)
			}
		}
	}
}

func TestConversationEntryNoTenant(t *testing.T) {
	cfg, _, _ := testConversationConfig()
	in := []Entry{{No: 1, Kind: EntryTell, Tell: &Tell{Session: "s-known"}}}
	if _, err := cfg.convertEntries(t.Context(), nil, in); !errors.Is(err, tenant.ErrNoTenantInContext) {
		t.Errorf("err = %v, want ErrNoTenantInContext", err)
	}
}

func TestConversationConfigRequiresFields(t *testing.T) {
	full, _, _ := testConversationConfig()
	if err := full.check(); err != nil {
		t.Fatalf("complete config refused: %v", err)
	}
	for _, c := range []struct {
		name string
		drop func(*conversationConfig)
	}{
		{"Conversations", func(c *conversationConfig) { c.Conversations = nil }},
		{"Labels", func(c *conversationConfig) { c.Labels = nil }},
		{"Markdown", func(c *conversationConfig) { c.Markdown = nil }},
	} {
		cfg := full
		c.drop(&cfg)
		err := cfg.check()
		if err == nil || !strings.Contains(err.Error(), c.name) {
			t.Errorf("without %s: err = %v, want one naming it", c.name, err)
		}
	}
	var none conversationConfig
	err := none.check()
	for _, name := range []string{"Conversations", "Labels", "Markdown"} {
		if err == nil || !strings.Contains(err.Error(), name) {
			t.Errorf("empty config: err = %v, want it to name %s", err, name)
		}
	}
}
