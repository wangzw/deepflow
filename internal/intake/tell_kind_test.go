package intake_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/intake"
)

type tellSeeded struct {
	conv ids.ConversationID
	id   string
	no   intake.EntryNo
}

func tellSeed(t *testing.T, k *tellSeedEnv, conv ids.ConversationID, key string, session ids.SessionID, outcome intake.TellOutcome, text string) tellSeeded {
	t.Helper()
	k.tick = k.tick.Add(time.Minute)
	e, _ := appendIn(t, k.ctx, k.db, intake.NewEntry{
		Conversation: conv, Kind: intake.EntryTell, Time: k.tick, Text: text,
		Key: key, Session: session, Outcome: string(outcome), Reason: "why " + key, Settled: true,
	})
	return tellSeeded{conv: conv, id: string(conv) + ":" + key, no: e.No}
}

func tellAnswer(t *testing.T, k *tellSeedEnv, s tellSeeded, key string, session ids.SessionID, text string) {
	t.Helper()
	k.tick = k.tick.Add(time.Minute)
	appendIn(t, k.ctx, k.db, intake.NewEntry{
		Conversation: s.conv, Kind: intake.EntryAnswer, Time: k.tick, Text: text, Key: key,
		Session: session, Item: ids.New[ids.ItemID](), Answers: s.no, Settled: true,
	})
}

type tellSeedEnv struct {
	ctx  context.Context
	db   *gorm.DB
	tick time.Time
}

func TestTellsKindGetsByToolID(t *testing.T) {
	h := openIntakeDB(t)
	ctxA := inTenant(t, tenantA)
	env := &tellSeedEnv{ctx: ctxA, db: h, tick: born}
	kind := intake.TellsKind()
	if err := querykind.Validate(kind.Descriptor()); err != nil {
		t.Fatalf("descriptor: %v", err)
	}

	conv := ids.New[ids.ConversationID]()
	target := ids.New[ids.SessionID]()
	answerer := ids.New[ids.SessionID]()
	tell := tellSeed(t, env, conv, "k1", target, intake.TellHandedToEngine, "please check the build")
	tellAnswer(t, env, tell, "a1", answerer, "build is fine")
	tellAnswer(t, env, tell, "a2", answerer, "second thought")
	other := tellSeed(t, env, conv, "k2", target, intake.TellDelivered, "other")
	tellAnswer(t, env, other, "a3", answerer, "not mine")

	rec, err := kind.Get(ctxA, h.WithContext(ctxA), tell.id)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if rec["id"] != tell.id || rec["conversation"] != string(conv) || rec["session"] != string(target) ||
		rec["text"] != "please check the build" || rec["outcome"] != "handed-to-engine" || rec["reason"] != "why k1" {
		t.Fatalf("record = %+v", rec)
	}
	answers, _ := rec["answers"].([]any)
	if len(answers) != 2 {
		t.Fatalf("answers = %+v", rec["answers"])
	}
	first, _ := answers[0].(map[string]any)
	if first["text"] != "build is fine" || first["session"] != string(answerer) {
		t.Fatalf("first answer = %+v", first)
	}

	if _, err := kind.Get(ctxA, h.WithContext(ctxA), string(conv)+":nope"); !errors.Is(err, querykind.ErrNotFound) {
		t.Fatalf("unknown key = %v", err)
	}
	for _, bad := range []string{"", "nocolon", "not-a-uuid:k", string(conv) + ":"} {
		if _, err := kind.Get(ctxA, h.WithContext(ctxA), bad); !errors.Is(err, querykind.ErrInvalidFilter) {
			t.Fatalf("malformed id %q = %v", bad, err)
		}
	}

	ctxB := inTenant(t, tenantB)
	if _, err := kind.Get(ctxB, h.WithContext(ctxB), tell.id); !errors.Is(err, querykind.ErrNotFound) {
		t.Fatalf("other tenant = %v", err)
	}
}

func TestTellsKindListFilters(t *testing.T) {
	h := openIntakeDB(t)
	ctx := inTenant(t, tenantA)
	env := &tellSeedEnv{ctx: ctx, db: h, tick: born}
	kind := intake.TellsKind()

	c1, c2 := ids.New[ids.ConversationID](), ids.New[ids.ConversationID]()
	s1, s2 := ids.New[ids.SessionID](), ids.New[ids.SessionID]()
	long := strings.Repeat("word ", 30)
	t1 := tellSeed(t, env, c1, "a", s1, intake.TellDelivered, long)
	t2 := tellSeed(t, env, c1, "b", s2, intake.TellEnded, "second")
	t3 := tellSeed(t, env, c2, "c", s1, intake.TellHandedToEngine, "third")
	tellAnswer(t, env, t3, "ans", s1, "yes")
	appendIn(t, ctx, h, words(c1, "not a tell", "u"))

	list := func(filter map[string]any, cursor string, limit int) querykind.Page {
		t.Helper()
		p, err := kind.List(ctx, h.WithContext(ctx), querykind.ListRequest{Filter: filter, Cursor: cursor, Limit: limit})
		if err != nil {
			t.Fatalf("list %v: %v", filter, err)
		}
		return p
	}
	idsOf := func(p querykind.Page) []string {
		var out []string
		for _, s := range p.Items {
			out = append(out, s.ID)
		}
		return out
	}

	all := list(nil, "", 10)
	if want := []string{t3.id, t2.id, t1.id}; !slices.Equal(idsOf(all), want) || all.Total != 3 || all.Next != "" {
		t.Fatalf("all = %v total %d next %q", idsOf(all), all.Total, all.Next)
	}
	if got := all.Items[2]; got.Status != "delivered" || !strings.HasSuffix(got.Title, "...") ||
		len([]rune(got.Title)) != 63 || !got.Time.Equal(born.Add(time.Minute)) {
		t.Fatalf("summary = %+v", got)
	}

	cases := []struct {
		name   string
		filter map[string]any
		want   []string
	}{
		{"conversation", map[string]any{"conversation": string(c1)}, []string{t2.id, t1.id}},
		{"session", map[string]any{"session": string(s1)}, []string{t3.id, t1.id}},
		{"outcome", map[string]any{"outcome": "ended"}, []string{t2.id}},
		{"answered", map[string]any{"answered": true}, []string{t3.id}},
		{"unanswered", map[string]any{"answered": false}, []string{t2.id, t1.id}},
		{"combined", map[string]any{"session": string(s1), "answered": false}, []string{t1.id}},
	}
	for _, c := range cases {
		p := list(c.filter, "", 10)
		if !slices.Equal(idsOf(p), c.want) || p.Total != len(c.want) {
			t.Errorf("%s = %v total %d, want %v", c.name, idsOf(p), p.Total, c.want)
		}
	}

	p1 := list(nil, "", 2)
	if !slices.Equal(idsOf(p1), []string{t3.id, t2.id}) || p1.Total != 3 || p1.Next == "" {
		t.Fatalf("page 1 = %v total %d next %q", idsOf(p1), p1.Total, p1.Next)
	}
	p2 := list(nil, p1.Next, 2)
	if !slices.Equal(idsOf(p2), []string{t1.id}) || p2.Total != 3 || p2.Next != "" {
		t.Fatalf("page 2 = %v total %d next %q", idsOf(p2), p2.Total, p2.Next)
	}

	for _, bad := range []map[string]any{
		{"outcome": "bogus"}, {"conversation": "x"}, {"session": "x"}, {"nope": "x"},
	} {
		if _, err := kind.List(ctx, h.WithContext(ctx), querykind.ListRequest{Filter: bad, Limit: 5}); !errors.Is(err, querykind.ErrInvalidFilter) {
			t.Errorf("filter %v = %v", bad, err)
		}
	}
	if _, err := kind.List(ctx, h.WithContext(ctx), querykind.ListRequest{Cursor: "zz", Limit: 5}); !errors.Is(err, querykind.ErrInvalidFilter) {
		t.Errorf("bad cursor = %v", err)
	}

	ctxB := inTenant(t, tenantB)
	if p, err := kind.List(ctxB, h.WithContext(ctxB), querykind.ListRequest{Limit: 5}); err != nil || p.Total != 0 || len(p.Items) != 0 {
		t.Errorf("other tenant = %+v, %v", p, err)
	}
}
