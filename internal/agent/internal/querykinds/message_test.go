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

func TestMessageKindCompositeID(t *testing.T) {
	f := newFixture(t)
	k := messageKind{}
	for _, ctx := range []context.Context{f.ctxA, f.ctxB} {
		s := newSession(agent.KindEngineer, "p1", "i1", t0)
		r1, r2 := newRun(s.ID, t0), newRun(s.ID, t0.Add(time.Hour))
		f.put(t, ctx, s, r1, r2)
		written, confirmed := t0.Add(time.Minute), t0.Add(2*time.Minute)
		// The same message identifier in two runs is two messages.
		m1 := &store.InputMessageRow{RunID: r1.ID, ID: "m1", Seq: 1, Purpose: agent.PurposeFirstInput, Text: "go", WrittenAt: &written, ConfirmedAt: &confirmed}
		m2 := &store.InputMessageRow{RunID: r1.ID, ID: "m2", Seq: 2, Purpose: agent.PurposeUser, Text: "hello", WrittenAt: &written}
		m3 := &store.InputMessageRow{RunID: r2.ID, ID: "m1", Seq: 1, Purpose: agent.PurposeStop, Text: "stop"}
		f.put(t, ctx, m1, m2, m3)
		id := func(r *store.InputMessageRow) string { return string(r.RunID) + ":" + string(r.ID) }
		all := []string{id(m1), id(m2), id(m3)}
		if r1.ID > r2.ID {
			all = []string{id(m3), id(m1), id(m2)}
		}

		if got := listIDs(t, f, ctx, k, nil); !slices.Equal(got, all) {
			t.Errorf("order: got %v want %v", got, all)
		}
		cases := []struct {
			name   string
			filter map[string]any
			want   []string
		}{
			{"run", map[string]any{"run": string(r1.ID)}, []string{id(m1), id(m2)}},
			{"runs", map[string]any{"run": []any{string(r1.ID), string(r2.ID)}}, all},
			{"purpose", map[string]any{"purpose": []any{"user", "stop"}}, []string{id(m2), id(m3)}},
			{"confirmed", map[string]any{"confirmed": true}, []string{id(m1)}},
			{"unconfirmed", map[string]any{"confirmed": false}, []string{id(m2), id(m3)}},
		}
		for _, c := range cases {
			got := listIDs(t, f, ctx, k, c.filter)
			want := c.want
			if !slices.Equal(got, want) {
				// The run order is by run identifier, which the test does not fix.
				slices.Sort(got)
				slices.Sort(want)
				if !slices.Equal(got, want) {
					t.Errorf("%s: got %v want %v", c.name, got, want)
				}
			}
		}

		f.read(t, ctx, func(tx *gorm.DB) {
			page, err := k.List(ctx, tx, querykind.ListRequest{Filter: map[string]any{"run": string(r1.ID)}, Limit: 10})
			if err != nil {
				t.Fatal(err)
			}
			if page.Items[0].Status != "confirmed" || page.Items[1].Status != "written" || !page.Items[0].Time.Equal(written) {
				t.Errorf("summaries: %+v", page.Items)
			}
			page, err = k.List(ctx, tx, querykind.ListRequest{Filter: map[string]any{"run": string(r2.ID)}, Limit: 10})
			if err != nil || page.Items[0].Status != "registered" || !page.Items[0].Time.IsZero() {
				t.Errorf("registered summary: %+v %v", page, err)
			}
			var seen []string
			cursor := ""
			for {
				p, err := k.List(ctx, tx, querykind.ListRequest{Limit: 1, Cursor: cursor})
				if err != nil {
					t.Fatal(err)
				}
				seen = append(seen, p.Items[0].ID)
				if cursor = p.Next; cursor == "" {
					break
				}
			}
			if !slices.Equal(seen, all) {
				t.Errorf("paged %v want %v", seen, all)
			}
		})

		rec, err := getRecord(t, f, ctx, k, id(m1))
		if err != nil {
			t.Fatal(err)
		}
		if got, want := recordKeys(rec), declaredFields(k); !slices.Equal(got, want) {
			t.Errorf("record keys %v, declared %v", got, want)
		}
		if rec["run"] != string(r1.ID) || rec["message"] != "m1" || rec["purpose"] != "first_input" || rec["confirmed_at"] == nil {
			t.Errorf("record: %v", rec)
		}
		other, err := getRecord(t, f, ctx, k, id(m3))
		if err != nil || other["run"] != string(r2.ID) || other["written_at"] != nil || other["purpose"] != "stop" {
			t.Errorf("same message id in another run: %v %v", other, err)
		}
		for _, bad := range []string{"", "m1", string(r1.ID) + ":", ":m1", string(r1.ID) + ":m9", string(r1.ID) + ":m1:x"} {
			if _, err := getRecord(t, f, ctx, k, bad); !errors.Is(err, querykind.ErrNotFound) {
				t.Errorf("Get %q: want ErrNotFound, got %v", bad, err)
			}
		}
	}
}
