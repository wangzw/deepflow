package intake_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/intake"
)

func convPtr(t time.Time) *time.Time { return &t }

// convSeedEntry writes row, an entry of row.ConversationID, in the tenant of
// ctx. A zero No is the next number of the conversation, a zero Seq the next
// of the tenant, an empty Kind a user entry and zero times born.
func convSeedEntry(t *testing.T, ctx context.Context, h *gorm.DB, row intake.EntryRow) intake.EntryRow {
	t.Helper()
	if row.Kind == "" {
		row.Kind = string(intake.EntryUser)
	}
	if row.CreatedAt.IsZero() {
		row.CreatedAt = born
	}
	if row.UpdatedAt.IsZero() {
		row.UpdatedAt = row.CreatedAt
	}
	commit(t, ctx, h, func(tx *gorm.DB) error {
		if row.No == 0 {
			if err := tx.Model(&intake.EntryRow{}).Where("conversation_id = ?", row.ConversationID).
				Select("COALESCE(MAX(no), 0) + 1").Scan(&row.No).Error; err != nil {
				return err
			}
		}
		if row.Seq == 0 {
			if err := tx.Model(&intake.EntryRow{}).Select("COALESCE(MAX(seq), 0) + 1").Scan(&row.Seq).Error; err != nil {
				return err
			}
		}
		return tx.Create(&row).Error
	})
	return row
}

// convListed returns the summary of conv in the list of the tenant of ctx.
func convListed(t *testing.T, ctx context.Context, f *convFixture, conv string) (intake.ConversationSummary, bool) {
	t.Helper()
	list, err := f.svc.List(ctx, nil, "")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	for _, s := range list {
		if string(s.ID) == conv {
			return s, true
		}
	}
	return intake.ConversationSummary{}, false
}

func TestListStateDerivation(t *testing.T) {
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
	user := func(runID string) intake.EntryRow { return intake.EntryRow{Text: "words", RunID: runID} }
	reply := func(runID string) intake.EntryRow {
		return intake.EntryRow{Kind: string(intake.EntryReply), Text: "answer", RunID: runID, Settled: true}
	}

	tests := []struct {
		name     string
		conv     intake.ConversationRow
		runs     []intake.RunRow
		entries  []intake.EntryRow
		live     map[string]string
		absent   bool
		state    intake.ConversationState
		stop     intake.StopReason
		starting bool
	}{
		{name: "discarded", conv: intake.ConversationRow{DiscardRequestedAt: convPtr(born), DiscardedAt: convPtr(born)}, absent: true},
		{name: "discarding", conv: intake.ConversationRow{DiscardRequestedAt: convPtr(born)}, runs: []intake.RunRow{open(true, "r1")}, state: intake.StateDiscarding},
		{name: "retrying after no-result", runs: []intake.RunRow{ended("no-result", "r1"), open(false, "")}, state: intake.StateRetrying},
		{name: "retrying after invalid-result", runs: []intake.RunRow{ended("invalid-result", "r1"), open(false, "")}, state: intake.StateRetrying},
		{name: "retrying after lost", runs: []intake.RunRow{ended("lost", "r1"), open(false, "")}, state: intake.StateRetrying},
		{name: "retrying after server-error", runs: []intake.RunRow{ended("server-error", "r1"), open(false, "")}, state: intake.StateRetrying},
		{name: "retrying after not-started", runs: []intake.RunRow{ended("not-started", ""), open(false, "")}, state: intake.StateRetrying},
		{name: "replying after a valid result, unmarked", runs: []intake.RunRow{ended("valid-result", "r1"), open(false, "")}, state: intake.StateReplying, starting: true},
		{name: "replying, marked after a failure", runs: []intake.RunRow{ended("no-result", "r1"), open(true, "r2")}, live: map[string]string{"r2": "Hel"}, state: intake.StateReplying},
		{name: "starting without a run identifier", runs: []intake.RunRow{open(true, "")}, state: intake.StateReplying, starting: true},
		{name: "starting with a run identifier and no live text", runs: []intake.RunRow{open(true, "r1")}, state: intake.StateReplying, starting: true},
		{name: "not starting once live text exists", runs: []intake.RunRow{open(true, "r1")}, live: map[string]string{"r1": "Hello"}, state: intake.StateReplying},
		{name: "stopped by limit", conv: intake.ConversationRow{StuckRaised: true}, runs: []intake.RunRow{ended("no-result", "r1")}, state: intake.StateStopped, stop: intake.StopLimit},
		{name: "stopped by login expired", runs: []intake.RunRow{ended("login-expired", "r1")}, state: intake.StateStopped, stop: intake.StopLoginExpired},
		{name: "stopped by rate limit", runs: []intake.RunRow{ended("rate-limited", "r1")}, state: intake.StateStopped, stop: intake.StopRateLimited},
		{name: "stopped by the user with unanswered words", runs: []intake.RunRow{ended("stopped", "r1")}, entries: []intake.EntryRow{user("r1")}, state: intake.StateStopped, stop: intake.StopByUser},
		{name: "stopped by the user with words nobody received", runs: []intake.RunRow{ended("stopped", "r1")}, entries: []intake.EntryRow{user("r1"), user("")}, state: intake.StateStopped, stop: intake.StopByUser},
		{name: "idle after a stop answered by a reply of that run", runs: []intake.RunRow{ended("stopped", "r1")}, entries: []intake.EntryRow{user("r1"), reply("r1")}, state: intake.StateIdle},
		{name: "idle after a valid result", runs: []intake.RunRow{ended("valid-result", "r1")}, entries: []intake.EntryRow{user("r1"), reply("r1")}, state: intake.StateIdle},
		{name: "idle without runs", state: intake.StateIdle},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newConvFixture(t)
			ctx := inTenant(t, tenantA)
			conv := convSeed(t, ctx, f.db, tc.conv)
			for i, r := range tc.runs {
				r.ConversationID = conv.ID
				r.PlannedAt = born.Add(time.Duration(i) * time.Minute)
				convSeedRun(t, ctx, f.db, r)
			}
			for _, e := range tc.entries {
				e.ConversationID = conv.ID
				convSeedEntry(t, ctx, f.db, e)
			}
			for run, text := range tc.live {
				intake.ConversationsSetLive(f.live, ids.RunID(run), text)
			}

			got, ok := convListed(t, ctx, f, conv.ID)
			if tc.absent {
				if ok {
					t.Fatalf("conversation listed as %+v, want it left out", got)
				}
				return
			}
			if !ok {
				t.Fatal("conversation not listed")
			}
			if got.State != tc.state || got.Stop != tc.stop || got.Starting != tc.starting {
				t.Errorf("state %q stop %q starting %v; want %q %q %v", got.State, got.Stop, got.Starting, tc.state, tc.stop, tc.starting)
			}
		})
	}
}

func TestListOrderAndScope(t *testing.T) {
	f := newConvFixture(t)
	ctx := inTenant(t, tenantA)
	p1, p2 := ids.New[ids.ProjectID](), ids.New[ids.ProjectID]()
	at := func(m int) time.Time { return born.Add(time.Duration(m) * time.Minute) }

	oldest := convSeed(t, ctx, f.db, intake.ConversationRow{ID: "c-a", ProjectID: string(p1), CreatedAt: at(0), ActiveAt: at(1)})
	tieOlderCreate := convSeed(t, ctx, f.db, intake.ConversationRow{ID: "c-b", ProjectID: string(p2), CreatedAt: at(1), ActiveAt: at(5)})
	tieNewerCreate := convSeed(t, ctx, f.db, intake.ConversationRow{ID: "c-c", CreatedAt: at(2), ActiveAt: at(5)})
	tieIDLow := convSeed(t, ctx, f.db, intake.ConversationRow{ID: "c-d", ProjectID: string(p1), CreatedAt: at(3), ActiveAt: at(7)})
	tieIDHigh := convSeed(t, ctx, f.db, intake.ConversationRow{ID: "c-e", ProjectID: string(p1), CreatedAt: at(3), ActiveAt: at(7)})
	discarding := convSeed(t, ctx, f.db, intake.ConversationRow{ID: "c-f", ProjectID: string(p1), ActiveAt: at(3), DiscardRequestedAt: convPtr(at(3))})
	convSeed(t, ctx, f.db, intake.ConversationRow{ID: "c-g", ProjectID: string(p1), ActiveAt: at(9), DiscardRequestedAt: convPtr(at(9)), DiscardedAt: convPtr(at(9))})

	idsOf := func(list []intake.ConversationSummary) []string {
		var out []string
		for _, s := range list {
			out = append(out, string(s.ID))
		}
		return out
	}

	all, err := f.svc.List(ctx, nil, "")
	if err != nil {
		t.Fatalf("List all: %v", err)
	}
	wantAll := []string{tieIDHigh.ID, tieIDLow.ID, tieNewerCreate.ID, tieOlderCreate.ID, discarding.ID, oldest.ID}
	if got := idsOf(all); !slices.Equal(got, wantAll) {
		t.Errorf("all = %v, want %v", got, wantAll)
	}

	scoped, err := f.svc.List(ctx, nil, p1)
	if err != nil {
		t.Fatalf("List project: %v", err)
	}
	wantScoped := []string{tieIDHigh.ID, tieIDLow.ID, tieNewerCreate.ID, discarding.ID, oldest.ID}
	if got := idsOf(scoped); !slices.Equal(got, wantScoped) {
		t.Errorf("project = %v, want %v (its own and the global one)", got, wantScoped)
	}
	for _, s := range scoped {
		if s.ID == "c-c" && s.Project != "" {
			t.Errorf("global conversation shows project %q", s.Project)
		}
		if s.ID == "c-a" && s.Project != p1 {
			t.Errorf("project conversation shows project %q, want %q", s.Project, p1)
		}
	}
	for _, s := range all {
		if s.ID == "c-f" && s.State != intake.StateDiscarding {
			t.Errorf("discarding conversation listed as %q", s.State)
		}
	}
	if !all[0].ActiveAt.Equal(at(7)) || !all[0].CreatedAt.Equal(at(3)) {
		t.Errorf("first summary times = %v, %v", all[0].CreatedAt, all[0].ActiveAt)
	}
}

func TestListTitleFromFirstWords(t *testing.T) {
	f := newConvFixture(t)
	ctx := inTenant(t, tenantA)
	titleOf := func(conv string) string {
		s, ok := convListed(t, ctx, f, conv)
		if !ok {
			t.Fatalf("conversation %s not listed", conv)
		}
		return s.Title
	}
	words := func(conv string, no int64, text string) {
		convSeedEntry(t, ctx, f.db, intake.EntryRow{ConversationID: conv, No: no, Text: text})
	}

	empty := convSeed(t, ctx, f.db, intake.ConversationRow{})
	if got := titleOf(empty.ID); got != "" {
		t.Errorf("title before the first words = %q, want empty", got)
	}
	convSeedEntry(t, ctx, f.db, intake.EntryRow{ConversationID: empty.ID, Kind: string(intake.EntryReply), Text: "hello"})
	if got := titleOf(empty.ID); got != "" {
		t.Errorf("title with only a reply = %q, want empty", got)
	}

	folded := convSeed(t, ctx, f.db, intake.ConversationRow{})
	words(folded.ID, 2, "  cancel\n\n unit\t  U  \r\n now  ")
	if got := titleOf(folded.ID); got != "cancel unit U now" {
		t.Errorf("folded title = %q", got)
	}
	words(folded.ID, 3, "something else")
	convSeedEntry(t, ctx, f.db, intake.EntryRow{ConversationID: folded.ID, No: 1, Kind: string(intake.EntryReply), Text: "reply first"})
	if got := titleOf(folded.ID); got != "cancel unit U now" {
		t.Errorf("title after later entries = %q, want the lowest-numbered user entry's", got)
	}

	exact := convSeed(t, ctx, f.db, intake.ConversationRow{})
	words(exact.ID, 1, strings.Repeat("é", 80))
	if got := titleOf(exact.ID); got != strings.Repeat("é", 80) {
		t.Errorf("80-rune title = %q, want it whole", got)
	}

	long := convSeed(t, ctx, f.db, intake.ConversationRow{})
	words(long.ID, 1, strings.Repeat("字", 81))
	want := strings.Repeat("字", 80) + "…"
	if got := titleOf(long.ID); got != want || len([]rune(got)) != 81 {
		t.Errorf("81-rune title = %q, want %q", got, want)
	}

	spaced := convSeed(t, ctx, f.db, intake.ConversationRow{})
	words(spaced.ID, 1, strings.Repeat("a ", 60))
	if got := titleOf(spaced.ID); got != strings.Repeat("a ", 40)+"…" {
		t.Errorf("spaced title = %q, want the folded text cut at 80 characters", got)
	}
}

func TestListUsesCallerTx(t *testing.T) {
	f := newConvFixture(t)
	ctx := inTenant(t, tenantA)
	committed := convSeed(t, ctx, f.db, intake.ConversationRow{ID: "c-committed"})

	err := db.Transact(ctx, f.db, func(_ context.Context, tx *gorm.DB) error {
		pending := intake.ConversationRow{ID: "c-pending", CreateKey: "k", CreatedAt: born, ActiveAt: born.Add(time.Hour)}
		if err := tx.Create(&pending).Error; err != nil {
			return err
		}
		list, err := f.svc.List(ctx, tx, "")
		if err != nil {
			t.Errorf("List in the caller's transaction: %v", err)
			return nil
		}
		if len(list) != 2 || list[0].ID != "c-pending" || list[1].ID != ids.ConversationID(committed.ID) {
			t.Errorf("list in the caller's transaction = %+v, want the uncommitted row and the committed one", list)
		}
		return errors.New("roll back")
	})
	if err == nil || err.Error() != "roll back" {
		t.Fatalf("transaction = %v", err)
	}
	list, err := f.svc.List(ctx, nil, "")
	if err != nil || len(list) != 1 || string(list[0].ID) != committed.ID {
		t.Errorf("List with no transaction = %+v, %v; want the committed row only", list, err)
	}
	if _, err := f.svc.List(ctx, f.db, ""); !errors.Is(err, dbtx.ErrNotTransaction) {
		t.Errorf("List with a handle that is no transaction = %v, want %v", err, dbtx.ErrNotTransaction)
	}
}

func TestListTenantScoped(t *testing.T) {
	f := newConvFixture(t)
	ctxA, ctxB := inTenant(t, tenantA), inTenant(t, tenantB)
	mine := convSeed(t, ctxA, f.db, intake.ConversationRow{})
	theirs := convSeed(t, ctxB, f.db, intake.ConversationRow{})

	list, err := f.svc.List(ctxA, nil, "")
	if err != nil || len(list) != 1 || string(list[0].ID) != mine.ID {
		t.Errorf("tenant A list = %+v, %v; want its own conversation only", list, err)
	}
	list, err = f.svc.List(ctxB, nil, "")
	if err != nil || len(list) != 1 || string(list[0].ID) != theirs.ID {
		t.Errorf("tenant B list = %+v, %v; want its own conversation only", list, err)
	}
	if _, err := f.svc.List(context.Background(), nil, ""); !errors.Is(err, tenant.ErrNoTenantInContext) {
		t.Errorf("List without a tenant = %v, want %v", err, tenant.ErrNoTenantInContext)
	}
}
