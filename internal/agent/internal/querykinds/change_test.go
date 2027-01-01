package querykinds

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/internal/store"
	"github.com/wangzw/deepflow/internal/base/querykind"
)

func TestChangeKindByStream(t *testing.T) {
	f := newFixture(t)
	k := changeKind{}
	for _, ctx := range []context.Context{f.ctxA, f.ctxB} {
		s := newSession(agent.KindEngineer, "p1", "i1", t0)
		r1, r2 := newRun(s.ID, t0), newRun(s.ID, t0.Add(time.Hour))
		f.put(t, ctx, s, r1, r2)
		p1, p2 := agent.ProjectStream("p1"), agent.ProjectStream("p2")
		mk := func(stream agent.ChangeStream, seq uint64, kind agent.ChangeKind, at time.Duration, run *store.RunRow) *store.RunChangeRow {
			return &store.RunChangeRow{Stream: stream, Seq: seq, Kind: kind, At: t0.Add(at), RunID: run.ID, SessionID: s.ID}
		}
		c1 := mk(p1, 1, agent.ChangeQuestionAsked, 0, r1)
		c1.QuestionID = "q1"
		c2 := mk(p2, 1, agent.ChangeQuestionAsked, time.Minute, r1)
		c2.QuestionID = "q2"
		c3 := mk(p1, 2, agent.ChangeOutcome, 2*time.Minute, r2)
		c3.Outcome = &agent.Outcome{Kind: agent.OutcomeValidResult}
		c4 := mk(agent.AssistantStream, 1, agent.ChangeMessageConfirmed, 2*time.Minute, r2)
		c4.MessageID, c4.Purpose = "m1", agent.PurposeUser
		c5 := mk(p1, 3, agent.ChangeQuestionAnswered, 3*time.Minute, r2)
		c5.QuestionID = "q1"
		f.put(t, ctx, c1, c2, c3, c4, c5)

		// By time, then stream, then position.
		all := []string{string(p1) + "/1", string(p2) + "/1", "assistant/1", string(p1) + "/2", string(p1) + "/3"}
		if got := listIDs(t, f, ctx, k, nil); !slices.Equal(got, all) {
			t.Errorf("order: got %v want %v", got, all)
		}
		cases := []struct {
			name   string
			filter map[string]any
			want   []string
		}{
			{"stream in position order", map[string]any{"stream": string(p1)}, []string{string(p1) + "/1", string(p1) + "/2", string(p1) + "/3"}},
			{"assistant stream", map[string]any{"stream": "assistant"}, []string{"assistant/1"}},
			{"after", map[string]any{"stream": string(p1), "after": float64(1)}, []string{string(p1) + "/2", string(p1) + "/3"}},
			{"kind", map[string]any{"kind": []any{"outcome", "message_confirmed"}}, []string{"assistant/1", string(p1) + "/2"}},
			{"run", map[string]any{"run": string(r1.ID)}, []string{string(p1) + "/1", string(p2) + "/1"}},
			{"combined", map[string]any{"stream": string(p1), "kind": "question_answered", "run": string(r2.ID)}, []string{string(p1) + "/3"}},
			{"no such stream", map[string]any{"stream": "project:none"}, nil},
		}
		for _, c := range cases {
			if got := listIDs(t, f, ctx, k, c.filter); !slices.Equal(got, c.want) {
				t.Errorf("%s: got %v want %v", c.name, got, c.want)
			}
		}

		f.read(t, ctx, func(tx *gorm.DB) {
			for _, filter := range []map[string]any{nil, {"stream": string(p1)}} {
				var seen []string
				cursor := ""
				for {
					p, err := k.List(ctx, tx, querykind.ListRequest{Filter: filter, Limit: 2, Cursor: cursor})
					if err != nil {
						t.Fatal(err)
					}
					for _, it := range p.Items {
						seen = append(seen, it.ID)
					}
					if cursor = p.Next; cursor == "" {
						break
					}
				}
				want := all
				if filter != nil {
					want = []string{string(p1) + "/1", string(p1) + "/2", string(p1) + "/3"}
				}
				if !slices.Equal(seen, want) {
					t.Errorf("paged %v: got %v want %v", filter, seen, want)
				}
			}
			// A cursor from a listing of all streams does not fit one stream.
			p, err := k.List(ctx, tx, querykind.ListRequest{Limit: 1})
			if err != nil {
				t.Fatal(err)
			}
			_, err = k.List(ctx, tx, querykind.ListRequest{Filter: map[string]any{"stream": string(p1)}, Limit: 1, Cursor: p.Next})
			if !errors.Is(err, querykind.ErrInvalidFilter) {
				t.Errorf("foreign cursor: %v", err)
			}
			page, err := k.List(ctx, tx, querykind.ListRequest{Filter: map[string]any{"kind": "outcome"}, Limit: 5})
			if err != nil || page.Items[0].Status != "outcome" || !page.Items[0].Time.Equal(c3.At) {
				t.Errorf("summary: %+v %v", page, err)
			}
			if _, err := k.List(ctx, tx, querykind.ListRequest{Filter: map[string]any{"kind": "nope"}, Limit: 1}); !errors.Is(err, querykind.ErrInvalidFilter) {
				t.Errorf("bad kind: %v", err)
			}
		})

		rec, err := getRecord(t, f, ctx, k, string(p1)+"/2")
		if err != nil {
			t.Fatal(err)
		}
		if got, want := recordKeys(rec), declaredFields(k); !slices.Equal(got, want) {
			t.Errorf("record keys %v, declared %v", got, want)
		}
		if out, _ := rec["outcome"].(map[string]any); out["kind"] != "valid_result" || rec["kind"] != "outcome" || rec["run"] != string(r2.ID) {
			t.Errorf("record: %v", rec)
		}
		msg, err := getRecord(t, f, ctx, k, "assistant/1")
		if err != nil || msg["message"] != "m1" || msg["purpose"] != "user" || msg["outcome"] != nil {
			t.Errorf("message change: %v %v", msg, err)
		}
		for _, bad := range []string{"", "assistant", "assistant/", "assistant/x", "assistant/9", "/1", string(p1) + "/9"} {
			if _, err := getRecord(t, f, ctx, k, bad); !errors.Is(err, querykind.ErrNotFound) {
				t.Errorf("Get %q: want ErrNotFound, got %v", bad, err)
			}
		}
	}
}

func TestQuestionMessageChangeTenantScoped(t *testing.T) {
	f := newFixture(t)
	qk, mk, ck := questionKind{}, messageKind{}, changeKind{}
	seed := func(ctx context.Context) (string, string, string) {
		s := newSession(agent.KindEngineer, "p1", "i1", t0)
		r := newRun(s.ID, t0)
		q := &store.QuestionRow{ID: "q-" + agent.QuestionID(r.ID), RunID: r.ID, SessionID: s.ID, TargetProjectID: "p1", Text: "q", AskedAt: t0}
		m := &store.InputMessageRow{RunID: r.ID, ID: "m1", Seq: 1, Purpose: agent.PurposeUser, Text: "m"}
		c := &store.RunChangeRow{Stream: agent.ProjectStream("p1"), Seq: 1, Kind: agent.ChangeQuestionAsked, At: t0, RunID: r.ID, SessionID: s.ID}
		f.put(t, ctx, s, r, q, m, c)
		return string(q.ID), string(r.ID) + ":m1", "project:p1/1"
	}
	qa, ma, _ := seed(f.ctxA)
	qb, mb, _ := seed(f.ctxB)
	// Both tenants hold change record project:p1/1; each sees only its own.
	for _, c := range []struct {
		ctx      context.Context
		own, oth string
		ownM     string
		othM     string
	}{{f.ctxA, qa, qb, ma, mb}, {f.ctxB, qb, qa, mb, ma}} {
		if got := listIDs(t, f, c.ctx, qk, nil); !slices.Equal(got, []string{c.own}) {
			t.Errorf("questions %v, want only %s", got, c.own)
		}
		if got := listIDs(t, f, c.ctx, mk, nil); !slices.Equal(got, []string{c.ownM}) {
			t.Errorf("messages %v, want only %s", got, c.ownM)
		}
		if got := listIDs(t, f, c.ctx, ck, nil); !slices.Equal(got, []string{"project:p1/1"}) {
			t.Errorf("changes %v", got)
		}
		if _, err := getRecord(t, f, c.ctx, qk, c.oth); !errors.Is(err, querykind.ErrNotFound) {
			t.Errorf("question of the other tenant: %v", err)
		}
		if _, err := getRecord(t, f, c.ctx, mk, c.othM); !errors.Is(err, querykind.ErrNotFound) {
			t.Errorf("message of the other tenant: %v", err)
		}
		f.read(t, c.ctx, func(tx *gorm.DB) {
			p, err := ck.List(c.ctx, tx, querykind.ListRequest{Limit: 10})
			if err != nil || p.Total != 1 {
				t.Errorf("change total: %+v %v", p, err)
			}
		})
	}
	// A change record exists in one tenant only.
	f.put(t, f.ctxA, &store.RunChangeRow{Stream: agent.AssistantStream, Seq: 1, Kind: agent.ChangeSessionEnded, At: t0})
	if _, err := getRecord(t, f, f.ctxB, ck, "assistant/1"); !errors.Is(err, querykind.ErrNotFound) {
		t.Errorf("change of the other tenant: %v", err)
	}
	if _, err := getRecord(t, f, f.ctxA, ck, "assistant/1"); err != nil {
		t.Errorf("own change: %v", err)
	}
}
