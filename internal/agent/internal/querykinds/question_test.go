package querykinds

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/internal/store"
	"github.com/wangzw/deepflow/internal/base/querykind"
)

func TestQuestionKindListAndGet(t *testing.T) {
	f := newFixture(t)
	k := questionKind{}
	for _, ctx := range []context.Context{f.ctxA, f.ctxB} {
		s1 := newSession(agent.KindEngineer, "p1", "i1", t0)
		s2 := newSession(agent.KindEngineer, "p2", "i2", t0)
		r1, r2 := newRun(s1.ID, t0), newRun(s2.ID, t0)
		f.put(t, ctx, s1, s2, r1, r2)
		answeredAt := t0.Add(time.Hour)
		q1 := &store.QuestionRow{ID: "q1", RunID: r1.ID, SessionID: s1.ID, TargetItemID: "i2", TargetProjectID: "p2", Text: "first?\nmore", AskedAt: t0}
		q2 := &store.QuestionRow{
			ID: "q2", RunID: r1.ID, SessionID: s1.ID, TargetItemID: "i3", TargetProjectID: "p1", Text: "second?", AskedAt: t0.Add(time.Minute),
			AnswerText: "yes", AnswerSource: agent.AnswerFromUser, AnswerRunID: r2.ID, AnsweredAt: &answeredAt,
		}
		q3 := &store.QuestionRow{ID: "q3", RunID: r2.ID, SessionID: s2.ID, TargetProjectID: "p1", Text: strings.Repeat("x", 100), AskedAt: t0.Add(2 * time.Minute)}
		f.put(t, ctx, q1, q2, q3)

		cases := []struct {
			name   string
			filter map[string]any
			want   []string
		}{
			{"none", nil, []string{"q1", "q2", "q3"}},
			{"run", map[string]any{"run": string(r1.ID)}, []string{"q1", "q2"}},
			{"session", map[string]any{"session": []any{string(s2.ID)}}, []string{"q3"}},
			{"target", map[string]any{"target": "i2"}, []string{"q1"}},
			{"target project", map[string]any{"target_project": "p1"}, []string{"q2", "q3"}},
			{"answered", map[string]any{"answered": true}, []string{"q2"}},
			{"open", map[string]any{"answered": false}, []string{"q1", "q3"}},
			{"combined", map[string]any{"answered": false, "target_project": "p1"}, []string{"q3"}},
		}
		for _, c := range cases {
			if got := listIDs(t, f, ctx, k, c.filter); !slices.Equal(got, c.want) {
				t.Errorf("%s: got %v want %v", c.name, got, c.want)
			}
		}
		if got := k.Descriptor(); len(got.Filters) != 5 {
			t.Errorf("filters: %v", got.Filters)
		}

		f.read(t, ctx, func(tx *gorm.DB) {
			page, err := k.List(ctx, tx, querykind.ListRequest{Limit: 10})
			if err != nil {
				t.Fatal(err)
			}
			if page.Items[0].Title != "first?" || page.Items[0].Status != "open" || page.Items[1].Status != "answered" {
				t.Errorf("summaries: %+v", page.Items)
			}
			if !strings.HasSuffix(page.Items[2].Title, "...") || len(page.Items[2].Title) > 70 {
				t.Errorf("long title: %q", page.Items[2].Title)
			}
			_, err = k.List(ctx, tx, querykind.ListRequest{Filter: map[string]any{"answered": "yes"}, Limit: 1})
			if !errors.Is(err, querykind.ErrInvalidFilter) {
				t.Errorf("bad filter: %v", err)
			}
			var seen []string
			cursor := ""
			for {
				p, err := k.List(ctx, tx, querykind.ListRequest{Limit: 1, Cursor: cursor})
				if err != nil {
					t.Fatal(err)
				}
				if p.Total != 3 {
					t.Errorf("total %d", p.Total)
				}
				seen = append(seen, p.Items[0].ID)
				if cursor = p.Next; cursor == "" {
					break
				}
			}
			if !slices.Equal(seen, []string{"q1", "q2", "q3"}) {
				t.Errorf("paged %v", seen)
			}
		})

		rec, err := getRecord(t, f, ctx, k, "q2")
		if err != nil {
			t.Fatal(err)
		}
		if got, want := recordKeys(rec), declaredFields(k); !slices.Equal(got, want) {
			t.Errorf("record keys %v, declared %v", got, want)
		}
		ans, _ := rec["answer"].(map[string]any)
		if ans["text"] != "yes" || ans["source"] != "user" || ans["run"] != string(r2.ID) || ans["answered_at"] == nil {
			t.Errorf("answer: %v", rec["answer"])
		}
		if rec["run"] != string(r1.ID) || rec["target"] != "i3" || rec["target_project"] != "p1" {
			t.Errorf("record: %v", rec)
		}
		open, err := getRecord(t, f, ctx, k, "q1")
		if err != nil || open["answer"] != nil {
			t.Errorf("open record: %v %v", open, err)
		}
		if _, err := getRecord(t, f, ctx, k, "nope"); !errors.Is(err, querykind.ErrNotFound) {
			t.Errorf("Get unknown: %v", err)
		}
	}
}
