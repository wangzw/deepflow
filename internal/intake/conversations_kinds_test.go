package intake_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/intake"
)

var intakeTables = []string{"intake_conversations", "intake_entries", "intake_positions", "intake_runs"}

func convKind(t *testing.T, f *convFixture, name string) querykind.Kind {
	t.Helper()
	for _, k := range intake.ConversationsKinds(f.svc) {
		if k.Descriptor().Name == name {
			return k
		}
	}
	t.Fatalf("no kind %q", name)
	return nil
}

func kindList(t *testing.T, ctx context.Context, k querykind.Kind, filter map[string]any, cursor string, limit int) querykind.Page {
	t.Helper()
	page, err := k.List(ctx, nil, querykind.ListRequest{Filter: filter, Cursor: cursor, Limit: limit})
	if err != nil {
		t.Fatalf("List(%v, %q, %d): %v", filter, cursor, limit, err)
	}
	return page
}

// kindIDs pages through every match of filter and returns the identifiers in
// order and the total of the first page.
func kindIDs(t *testing.T, ctx context.Context, k querykind.Kind, filter map[string]any, limit int) ([]string, int) {
	t.Helper()
	var got []string
	cursor, total := "", -1
	for range 20 {
		page := kindList(t, ctx, k, filter, cursor, limit)
		if total < 0 {
			total = page.Total
		}
		if len(page.Items) > limit {
			t.Fatalf("page of %d items over the limit %d", len(page.Items), limit)
		}
		for _, it := range page.Items {
			got = append(got, it.ID)
		}
		if page.Next == "" {
			return got, total
		}
		cursor = page.Next
	}
	t.Fatal("paging did not end")
	return nil, 0
}

func TestIntakeKindsDescriptors(t *testing.T) {
	f := newConvFixture(t)
	kinds := intake.ConversationsKinds(f.svc)
	var names []string
	for _, k := range kinds {
		d := k.Descriptor()
		names = append(names, d.Name)
		if err := querykind.Validate(d); err != nil {
			t.Errorf("descriptor %s: %v", d.Name, err)
		}
		if d.Module != intake.ModuleName || d.OwnTransaction {
			t.Errorf("descriptor %s: module %q, own transaction %v; want intake and false", d.Name, d.Module, d.OwnTransaction)
		}
	}
	slices.Sort(names)
	want := []string{"intake.conversations", "intake.entries", "intake.positions", "intake.runs"}
	if !slices.Equal(names, want) {
		t.Errorf("kind names = %v, want %v", names, want)
	}
	if err := querykind.Coverage(intakeTables, kinds); err != nil {
		t.Errorf("coverage of intake's tables: %v", err)
	}
}

func TestIntakeKindsListAndGet(t *testing.T) {
	ctx := inTenant(t, tenantA)
	at := func(m int) time.Time { return born.Add(time.Duration(m) * time.Minute) }
	ok := func(t *testing.T, got, want []string, total, wantTotal int, label string) {
		t.Helper()
		if !slices.Equal(got, want) || total != wantTotal {
			t.Errorf("%s: ids = %v total %d; want %v total %d", label, got, total, want, wantTotal)
		}
	}
	notFound := ids.New[ids.ConversationID]()

	t.Run("conversations", func(t *testing.T) {
		f := newConvFixture(t)
		k := convKind(t, f, "intake.conversations")
		pA, pB := string(ids.New[ids.ProjectID]()), string(ids.New[ids.ProjectID]())
		c1 := convSeed(t, ctx, f.db, intake.ConversationRow{ProjectID: pA, ActiveAt: at(1)})
		c2 := convSeed(t, ctx, f.db, intake.ConversationRow{ActiveAt: at(2), DiscardRequestedAt: convPtr(born)})
		c3 := convSeed(t, ctx, f.db, intake.ConversationRow{ProjectID: pB, ActiveAt: at(3), DiscardRequestedAt: convPtr(born), DiscardedAt: convPtr(born)})
		c4 := convSeed(t, ctx, f.db, intake.ConversationRow{ProjectID: pA, ActiveAt: at(4)})
		convSeedEntry(t, ctx, f.db, intake.EntryRow{ConversationID: c4.ID, Text: "  first\n words "})
		convSeedEntry(t, ctx, f.db, intake.EntryRow{ConversationID: c4.ID, Text: "second"})

		for name, tc := range map[string]struct {
			filter map[string]any
			limit  int
			want   []string
		}{
			"all, newest first, discarded included": {nil, 10, []string{c4.ID, c3.ID, c2.ID, c1.ID}},
			"paged by two":                          {nil, 2, []string{c4.ID, c3.ID, c2.ID, c1.ID}},
			"paged by one":                          {nil, 1, []string{c4.ID, c3.ID, c2.ID, c1.ID}},
			"project":                               {map[string]any{"project": pA}, 10, []string{c4.ID, c1.ID}},
			"global":                                {map[string]any{"global": true}, 10, []string{c2.ID}},
			"not global":                            {map[string]any{"global": false}, 10, []string{c4.ID, c3.ID, c1.ID}},
			"state discarded":                       {map[string]any{"state": "discarded"}, 10, []string{c3.ID}},
			"state discarding":                      {map[string]any{"state": "discarding"}, 10, []string{c2.ID}},
			"state idle paged":                      {map[string]any{"state": "idle"}, 1, []string{c4.ID, c1.ID}},
			"state replying":                        {map[string]any{"state": "replying"}, 10, nil},
		} {
			got, total := kindIDs(t, ctx, k, tc.filter, tc.limit)
			if !slices.Equal(got, tc.want) || total != len(tc.want) {
				t.Errorf("%s: ids %v total %d; want %v total %d", name, got, total, tc.want, len(tc.want))
			}
		}

		page := kindList(t, ctx, k, map[string]any{"project": pA}, "", 10)
		if it := page.Items[0]; it.ID != c4.ID || it.Title != "first words" || it.Status != "idle" || !it.Time.Equal(at(4)) {
			t.Errorf("summary = %+v, want the first words, idle and active_at", it)
		}
		rec, err := k.Get(ctx, nil, c4.ID)
		if err != nil || rec["id"] != c4.ID || rec["entries"] != 2 || rec["state"] != "idle" || rec["title"] != "first words" {
			t.Errorf("Get = %v, %v; want the conversation with 2 entries", rec, err)
		}
		if rec, err := k.Get(ctx, nil, c3.ID); err != nil || rec["state"] != "discarded" {
			t.Errorf("Get discarded = %v, %v; want it readable", rec, err)
		}
		if _, err := k.Get(ctx, nil, string(notFound)); !errors.Is(err, querykind.ErrNotFound) {
			t.Errorf("Get unknown = %v, want ErrNotFound", err)
		}
		if _, err := k.Get(ctx, nil, "nope"); !errors.Is(err, querykind.ErrInvalidFilter) {
			t.Errorf("Get malformed = %v, want ErrInvalidFilter", err)
		}
		for name, filter := range map[string]map[string]any{
			"unknown key":       {"colour": "red"},
			"malformed project": {"project": "p1"},
			"unknown state":     {"state": "asleep"},
			"wrong type":        {"global": "yes"},
		} {
			if _, err := k.List(ctx, nil, querykind.ListRequest{Filter: filter, Limit: 5}); !errors.Is(err, querykind.ErrInvalidFilter) {
				t.Errorf("%s: err = %v, want ErrInvalidFilter", name, err)
			}
		}
	})

	t.Run("runs", func(t *testing.T) {
		f := newConvFixture(t)
		k := convKind(t, f, "intake.runs")
		c := convSeed(t, ctx, f.db, intake.ConversationRow{})
		other := convSeed(t, ctx, f.db, intake.ConversationRow{})
		r1 := convSeedRun(t, ctx, f.db, intake.RunRow{ConversationID: c.ID, Entries: "[1,2]", PlannedAt: at(1), Outcome: "no-result", EndedAt: convPtr(at(2))})
		r2 := convSeedRun(t, ctx, f.db, intake.RunRow{ConversationID: c.ID, PlannedAt: at(3), Outcome: "valid-result", EndedAt: convPtr(at(4))})
		r3 := convSeedRun(t, ctx, f.db, intake.RunRow{ConversationID: c.ID, PlannedAt: at(5)})
		r4 := convSeedRun(t, ctx, f.db, intake.RunRow{ConversationID: other.ID, PlannedAt: at(6)})

		for name, tc := range map[string]struct {
			filter map[string]any
			limit  int
			want   []string
		}{
			"all, newest first": {nil, 10, []string{r4.Key, r3.Key, r2.Key, r1.Key}},
			"paged":             {nil, 3, []string{r4.Key, r3.Key, r2.Key, r1.Key}},
			"conversation":      {map[string]any{"conversation": c.ID}, 10, []string{r3.Key, r2.Key, r1.Key}},
			"outcome":           {map[string]any{"outcome": "no-result"}, 10, []string{r1.Key}},
			"open":              {map[string]any{"open": true}, 10, []string{r4.Key, r3.Key}},
			"ended":             {map[string]any{"open": false}, 10, []string{r2.Key, r1.Key}},
		} {
			got, total := kindIDs(t, ctx, k, tc.filter, tc.limit)
			ok(t, got, tc.want, total, len(tc.want), name)
		}
		rec, err := k.Get(ctx, nil, r1.Key)
		if err != nil || rec["entries"] == nil || fmt.Sprint(rec["entries"]) != "[1 2]" || rec["outcome"] != "no-result" {
			t.Errorf("Get = %v, %v; want the run with entries [1 2]", rec, err)
		}
		if _, err := k.Get(ctx, nil, fmt.Sprintf("intake:%s:9", c.ID)); !errors.Is(err, querykind.ErrNotFound) {
			t.Errorf("Get unknown = %v, want ErrNotFound", err)
		}
		for _, bad := range []string{"", "run-1", "intake:x:1", fmt.Sprintf("intake:%s:0", c.ID), fmt.Sprintf("intake:%s:a", c.ID)} {
			if _, err := k.Get(ctx, nil, bad); !errors.Is(err, querykind.ErrInvalidFilter) {
				t.Errorf("Get(%q) = %v, want ErrInvalidFilter", bad, err)
			}
		}
		for _, filter := range []map[string]any{{"conversation": "c"}, {"outcome": "gone"}, {"open": 1.0}} {
			if _, err := k.List(ctx, nil, querykind.ListRequest{Filter: filter, Limit: 5}); !errors.Is(err, querykind.ErrInvalidFilter) {
				t.Errorf("List(%v) = %v, want ErrInvalidFilter", filter, err)
			}
		}
	})

	t.Run("entries", func(t *testing.T) {
		f := newConvFixture(t)
		k := convKind(t, f, "intake.entries")
		c := convSeed(t, ctx, f.db, intake.ConversationRow{})
		other := convSeed(t, ctx, f.db, intake.ConversationRow{})
		e1 := convSeedEntry(t, ctx, f.db, intake.EntryRow{ConversationID: c.ID, Text: "hello"})
		e2 := convSeedEntry(t, ctx, f.db, intake.EntryRow{ConversationID: c.ID, Kind: string(intake.EntryReply), Text: "hi", Settled: true})
		e3 := convSeedEntry(t, ctx, f.db, intake.EntryRow{ConversationID: other.ID, Text: "elsewhere"})
		id := func(e intake.EntryRow) string { return fmt.Sprintf("%s:%d", e.ConversationID, e.No) }

		for name, tc := range map[string]struct {
			filter map[string]any
			limit  int
			want   []string
		}{
			"all, newest first": {nil, 10, []string{id(e3), id(e2), id(e1)}},
			"paged":             {nil, 2, []string{id(e3), id(e2), id(e1)}},
			"conversation":      {map[string]any{"conversation": c.ID}, 10, []string{id(e2), id(e1)}},
			"kind":              {map[string]any{"kind": "reply"}, 10, []string{id(e2)}},
			"settled":           {map[string]any{"settled": true}, 10, []string{id(e2)}},
			"unsettled":         {map[string]any{"settled": false}, 10, []string{id(e3), id(e1)}},
		} {
			got, total := kindIDs(t, ctx, k, tc.filter, tc.limit)
			ok(t, got, tc.want, total, len(tc.want), name)
		}
		rec, err := k.Get(ctx, nil, id(e2))
		if err != nil || rec["text"] != "hi" || rec["kind"] != "reply" || rec["settled"] != true || rec["no"] != e2.No {
			t.Errorf("Get = %v, %v; want the reply entry", rec, err)
		}
		if _, err := k.Get(ctx, nil, fmt.Sprintf("%s:99", c.ID)); !errors.Is(err, querykind.ErrNotFound) {
			t.Errorf("Get unknown = %v, want ErrNotFound", err)
		}
		for _, bad := range []string{"", c.ID, "x:1", c.ID + ":0", c.ID + ":one"} {
			if _, err := k.Get(ctx, nil, bad); !errors.Is(err, querykind.ErrInvalidFilter) {
				t.Errorf("Get(%q) = %v, want ErrInvalidFilter", bad, err)
			}
		}
		for _, filter := range []map[string]any{{"conversation": "c"}, {"kind": "poem"}, {"settled": "no"}} {
			if _, err := k.List(ctx, nil, querykind.ListRequest{Filter: filter, Limit: 5}); !errors.Is(err, querykind.ErrInvalidFilter) {
				t.Errorf("List(%v) = %v, want ErrInvalidFilter", filter, err)
			}
		}
	})

	t.Run("positions", func(t *testing.T) {
		f := newConvFixture(t)
		k := convKind(t, f, "intake.positions")
		for i, src := range []string{"digest", "flow-replies", "results"} {
			row := intake.PositionRow{Source: src, Position: "p-" + src, UpdatedAt: at(i)}
			commit(t, ctx, f.db, func(tx *gorm.DB) error { return tx.Create(&row).Error })
		}
		got, total := kindIDs(t, ctx, k, nil, 2)
		ok(t, got, []string{"results", "flow-replies", "digest"}, total, 3, "positions")
		rec, err := k.Get(ctx, nil, "digest")
		if err != nil || rec["position"] != "p-digest" {
			t.Errorf("Get = %v, %v; want the digest position", rec, err)
		}
		if _, err := k.Get(ctx, nil, "missing"); !errors.Is(err, querykind.ErrNotFound) {
			t.Errorf("Get unknown = %v, want ErrNotFound", err)
		}
		if _, err := k.Get(ctx, nil, ""); !errors.Is(err, querykind.ErrInvalidFilter) {
			t.Errorf("Get empty = %v, want ErrInvalidFilter", err)
		}
	})

	t.Run("cursors", func(t *testing.T) {
		f := newConvFixture(t)
		for _, k := range intake.ConversationsKinds(f.svc) {
			for _, cursor := range []string{"%%%", "bm90LWEtY3Vyc29y", "djE6LTE"} {
				if _, err := k.List(ctx, nil, querykind.ListRequest{Cursor: cursor, Limit: 5}); !errors.Is(err, querykind.ErrInvalidFilter) {
					t.Errorf("%s: cursor %q gave %v, want ErrInvalidFilter", k.Descriptor().Name, cursor, err)
				}
			}
		}
	})
}

func TestIntakeKindsExposeStoredColumns(t *testing.T) {
	ctx := inTenant(t, tenantA)
	f := newConvFixture(t)
	conv := convSeed(t, ctx, f.db, intake.ConversationRow{
		ProjectID: string(ids.New[ids.ProjectID]()), SessionID: "s", DigestPosition: "d", Failures: 2, StuckRaised: true,
		DiscardKey: "k", DiscardRequestedAt: convPtr(born), DiscardedAt: convPtr(born),
	})
	run := convSeedRun(t, ctx, f.db, intake.RunRow{ConversationID: conv.ID, Entries: "[1]", Note: "n"})
	entry := convSeedEntry(t, ctx, f.db, intake.EntryRow{ConversationID: conv.ID, Text: "t"})
	commit(t, ctx, f.db, func(tx *gorm.DB) error {
		return tx.Create(&intake.PositionRow{Source: "src", Position: "p", UpdatedAt: born}).Error
	})

	tests := []struct {
		kind, id string
		columns  []string
		derived  []string
	}{
		{"intake.conversations", conv.ID, []string{
			"id", "create_key", "project_id", "session_id", "digest_position", "failures", "stuck_raised",
			"stuck_run_id", "discard_key", "created_at", "active_at", "discard_requested_at", "discarded_at",
		}, []string{"title", "state", "stop", "starting", "entries"}},
		{"intake.runs", run.Key, []string{
			"key", "conversation_id", "session_id", "run_id", "entries", "digest_to", "note", "planned_at",
			"dispatched_at", "outcome", "outcome_reason", "ended_at",
		}, nil},
		{"intake.entries", fmt.Sprintf("%s:%d", conv.ID, entry.No), []string{
			"conversation_id", "no", "seq", "kind", "created_at", "updated_at", "text", "key", "delivery",
			"from_conversation_id", "run_id", "control", "target", "words", "outcome", "reason", "session_id",
			"item_id", "answers_no", "settled",
		}, nil},
		{"intake.positions", "src", []string{"source", "position", "updated_at"}, nil},
	}
	for _, tc := range tests {
		t.Run(tc.kind, func(t *testing.T) {
			k := convKind(t, f, tc.kind)
			rec, err := k.Get(ctx, nil, tc.id)
			if err != nil {
				t.Fatalf("Get: %v", err)
			}
			declared := map[string]bool{}
			for _, fd := range k.Descriptor().Fields {
				declared[fd.Name] = true
			}
			want := append(slices.Clone(tc.columns), tc.derived...)
			for _, name := range want {
				if _, ok := rec[name]; !ok {
					t.Errorf("record has no field %q", name)
				}
				if !declared[name] {
					t.Errorf("descriptor declares no field %q", name)
				}
			}
			if len(rec) != len(want) || len(declared) != len(want) {
				t.Errorf("record has %d fields and the descriptor %d; want %d", len(rec), len(declared), len(want))
			}
			if _, ok := rec["tenant_id"]; ok {
				t.Error("record exposes tenant_id")
			}
		})
	}
}

func TestConversationKindStateMatchesList(t *testing.T) {
	ctx := inTenant(t, tenantA)
	f := newConvFixture(t)
	k := convKind(t, f, "intake.conversations")

	ended := func(outcome, runID string) intake.RunRow {
		return intake.RunRow{Outcome: outcome, RunID: runID, DispatchedAt: convPtr(born), EndedAt: convPtr(born)}
	}
	open := func(marked bool, runID string) intake.RunRow {
		r := intake.RunRow{RunID: runID}
		if marked {
			r.DispatchedAt = convPtr(born)
		}
		return r
	}
	cases := []struct {
		conv    intake.ConversationRow
		runs    []intake.RunRow
		entries []intake.EntryRow
		live    string
	}{
		{},
		{runs: []intake.RunRow{ended("no-result", "r1"), open(false, "")}},
		{runs: []intake.RunRow{open(true, "")}},
		{runs: []intake.RunRow{open(true, "live-1")}},
		{runs: []intake.RunRow{open(true, "live-2")}, live: "text"},
		{conv: intake.ConversationRow{StuckRaised: true}, runs: []intake.RunRow{ended("no-result", "r2")}},
		{runs: []intake.RunRow{ended("rate-limited", "r3")}},
		{runs: []intake.RunRow{ended("stopped", "r4")}, entries: []intake.EntryRow{{Text: "  a   long\n\tline  ", RunID: "r4"}}},
		{conv: intake.ConversationRow{DiscardRequestedAt: convPtr(born)}},
	}
	for _, tc := range cases {
		conv := convSeed(t, ctx, f.db, tc.conv)
		for j, r := range tc.runs {
			r.ConversationID = conv.ID
			r.PlannedAt = born.Add(time.Duration(j) * time.Minute)
			convSeedRun(t, ctx, f.db, r)
		}
		for _, e := range tc.entries {
			e.ConversationID = conv.ID
			convSeedEntry(t, ctx, f.db, e)
		}
		if tc.live != "" {
			intake.ConversationsSetLive(f.live, "live-2", tc.live)
		}
	}

	listed, err := f.svc.List(ctx, nil, "")
	if err != nil || len(listed) != len(cases) {
		t.Fatalf("List = %d summaries, %v; want %d", len(listed), err, len(cases))
	}
	states := map[intake.ConversationState]bool{}
	for _, want := range listed {
		rec, err := k.Get(ctx, nil, string(want.ID))
		if err != nil {
			t.Fatalf("Get %s: %v", want.ID, err)
		}
		if rec["state"] != string(want.State) || rec["stop"] != string(want.Stop) || rec["starting"] != want.Starting || rec["title"] != want.Title {
			t.Errorf("Get %s = state %v stop %v starting %v title %q; List says %q %q %v %q",
				want.ID, rec["state"], rec["stop"], rec["starting"], rec["title"], want.State, want.Stop, want.Starting, want.Title)
		}
		states[want.State] = true
	}
	for _, s := range []intake.ConversationState{intake.StateIdle, intake.StateReplying, intake.StateRetrying, intake.StateStopped, intake.StateDiscarding} {
		if !states[s] {
			t.Errorf("no seeded conversation is %q", s)
		}
	}

	page := kindList(t, ctx, k, nil, "", 20)
	byID := map[string]querykind.Summary{}
	for _, it := range page.Items {
		byID[it.ID] = it
	}
	for _, want := range listed {
		if it := byID[string(want.ID)]; it.Status != string(want.State) || it.Title != want.Title || !it.Time.Equal(want.ActiveAt) {
			t.Errorf("summary of %s = %+v; List says %q %q %v", want.ID, it, want.State, want.Title, want.ActiveAt)
		}
	}
	for state, wantN := range map[intake.ConversationState]int{intake.StateIdle: 1, intake.StateReplying: 3, intake.StateRetrying: 1, intake.StateStopped: 3, intake.StateDiscarding: 1} {
		if got := kindList(t, ctx, k, map[string]any{"state": string(state)}, "", 20); got.Total != wantN || len(got.Items) != wantN {
			t.Errorf("state filter %q: total %d items %d, want %d", state, got.Total, len(got.Items), wantN)
		}
	}
}

func TestIntakeKindsTenantScoped(t *testing.T) {
	f := newConvFixture(t)
	ctxA, ctxB := inTenant(t, tenantA), inTenant(t, tenantB)
	ids2 := map[tenant.ID]map[string]string{}
	for _, tn := range []tenant.ID{tenantA, tenantB} {
		ctx := inTenant(t, tn)
		conv := convSeed(t, ctx, f.db, intake.ConversationRow{})
		run := convSeedRun(t, ctx, f.db, intake.RunRow{ConversationID: conv.ID})
		entry := convSeedEntry(t, ctx, f.db, intake.EntryRow{ConversationID: conv.ID})
		src := "src-" + string(tn)
		commit(t, ctx, f.db, func(tx *gorm.DB) error {
			return tx.Create(&intake.PositionRow{Source: src, Position: "p", UpdatedAt: born}).Error
		})
		ids2[tn] = map[string]string{
			"intake.conversations": conv.ID,
			"intake.runs":          run.Key,
			"intake.entries":       fmt.Sprintf("%s:%d", conv.ID, entry.No),
			"intake.positions":     src,
		}
	}
	for _, k := range intake.ConversationsKinds(f.svc) {
		name := k.Descriptor().Name
		for _, tc := range []struct {
			ctx         context.Context
			mine, else_ tenant.ID
		}{{ctxA, tenantA, tenantB}, {ctxB, tenantB, tenantA}} {
			page := kindList(t, tc.ctx, k, nil, "", 10)
			if len(page.Items) != 1 || page.Total != 1 || page.Items[0].ID != ids2[tc.mine][name] {
				t.Errorf("%s as %s: list = %+v, want only its own record", name, tc.mine, page)
			}
			if _, err := k.Get(tc.ctx, nil, ids2[tc.mine][name]); err != nil {
				t.Errorf("%s as %s: Get own: %v", name, tc.mine, err)
			}
			if _, err := k.Get(tc.ctx, nil, ids2[tc.else_][name]); !errors.Is(err, querykind.ErrNotFound) {
				t.Errorf("%s as %s: Get other tenant's = %v, want ErrNotFound", name, tc.mine, err)
			}
		}
		if _, err := k.List(context.Background(), nil, querykind.ListRequest{Limit: 5}); !errors.Is(err, tenant.ErrNoTenantInContext) {
			t.Errorf("%s: List without a tenant = %v, want %v", name, err, tenant.ErrNoTenantInContext)
		}
		if _, err := k.Get(context.Background(), nil, ids2[tenantA][name]); !errors.Is(err, tenant.ErrNoTenantInContext) {
			t.Errorf("%s: Get without a tenant = %v, want %v", name, err, tenant.ErrNoTenantInContext)
		}
	}
}

// TestConversationsKindShowsStuckRun checks that intake.conversations gives
// the run a stuck report was made for, and nothing when none was.
func TestConversationsKindShowsStuckRun(t *testing.T) {
	ctx := inTenant(t, tenantA)
	f := newConvFixture(t)
	stuck := convSeed(t, ctx, f.db, intake.ConversationRow{Failures: 3, StuckRaised: true})
	plain := convSeed(t, ctx, f.db, intake.ConversationRow{})
	commit(t, ctx, f.db, func(tx *gorm.DB) error {
		return tx.Model(&intake.ConversationRow{}).Where("id = ?", stuck.ID).Update("stuck_run_id", "run-7").Error
	})
	k := convKind(t, f, "intake.conversations")
	for id, want := range map[string]string{stuck.ID: "run-7", plain.ID: ""} {
		if rec, err := k.Get(ctx, nil, id); err != nil || rec["stuck_run_id"] != want {
			t.Errorf("Get(%s) = %v, %v; want stuck_run_id %q", id, rec, err, want)
		}
	}
}

// TestIdentifierFiltersAreNameNeutral checks that the project and
// conversation filters each take an identifier and name themselves when
// refusing one.
func TestIdentifierFiltersAreNameNeutral(t *testing.T) {
	ctx := inTenant(t, tenantA)
	f := newConvFixture(t)
	conv := convSeed(t, ctx, f.db, intake.ConversationRow{ProjectID: string(ids.New[ids.ProjectID]())})
	convSeedRun(t, ctx, f.db, intake.RunRow{ConversationID: conv.ID})
	for kind, filter := range map[string]map[string]any{
		"intake.conversations": {"project": conv.ProjectID},
		"intake.runs":          {"conversation": conv.ID},
	} {
		k := convKind(t, f, kind)
		if page := kindList(t, ctx, k, filter, "", 10); page.Total != 1 {
			t.Errorf("%s with %v: total %d, want 1", kind, filter, page.Total)
		}
		for name := range filter {
			_, err := k.List(ctx, nil, querykind.ListRequest{Filter: map[string]any{name: "p-1"}, Limit: 10})
			if !errors.Is(err, querykind.ErrInvalidFilter) || !strings.Contains(err.Error(), fmt.Sprintf("%q", name)) {
				t.Errorf("%s with %s p-1: %v, want an invalid filter naming it", kind, name, err)
			}
		}
	}
}
