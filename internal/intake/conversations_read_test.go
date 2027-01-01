package intake_test

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/intake"
)

func convEntryNos(page intake.EntryPage) []intake.EntryNo {
	nos := []intake.EntryNo{}
	for _, e := range page.Entries {
		nos = append(nos, e.No)
	}
	return nos
}

// convSeedEntries writes n user entries numbered 1 to n into a new
// conversation of the tenant of ctx and returns it.
func convSeedEntries(t *testing.T, ctx context.Context, h *gorm.DB, n int) intake.ConversationRow {
	t.Helper()
	conv := convSeed(t, ctx, h, intake.ConversationRow{})
	for i := 1; i <= n; i++ {
		kind := intake.EntryUser
		if i%3 == 0 {
			kind = intake.EntryReply
		}
		convSeedEntry(t, ctx, h, intake.EntryRow{ConversationID: conv.ID, Kind: string(kind), Text: "entry"})
	}
	return conv
}

func TestReadEntriesRanges(t *testing.T) {
	f := newConvFixture(t)
	ctx := inTenant(t, tenantA)
	conv := convSeedEntries(t, ctx, f.db, 10)
	empty := convSeed(t, ctx, f.db, intake.ConversationRow{})

	type nos = []intake.EntryNo
	tests := []struct {
		name    string
		conv    string
		r       intake.EntryRange
		want    nos
		earlier bool
	}{
		{"tail", conv.ID, intake.EntryRange{Tail: true, Limit: 3}, nos{8, 9, 10}, true},
		{"tail of one", conv.ID, intake.EntryRange{Tail: true, Limit: 1}, nos{10}, true},
		{"tail exactly everything", conv.ID, intake.EntryRange{Tail: true, Limit: 10}, nos{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}, false},
		{"tail at the largest limit", conv.ID, intake.EntryRange{Tail: true, Limit: intake.MaxEntries}, nos{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}, false},
		{"tail of an empty conversation", empty.ID, intake.EntryRange{Tail: true, Limit: 5}, nos{}, false},
		{"before", conv.ID, intake.EntryRange{Before: 5, Limit: 2}, nos{3, 4}, true},
		{"before reaching the first", conv.ID, intake.EntryRange{Before: 5, Limit: 4}, nos{1, 2, 3, 4}, false},
		{"before with a larger limit", conv.ID, intake.EntryRange{Before: 5, Limit: 50}, nos{1, 2, 3, 4}, false},
		{"before the first", conv.ID, intake.EntryRange{Before: 1, Limit: 5}, nos{}, false},
		{"before the second", conv.ID, intake.EntryRange{Before: 2, Limit: 5}, nos{1}, false},
		{"before past the end", conv.ID, intake.EntryRange{Before: 99, Limit: 2}, nos{9, 10}, true},
		{"before in an empty conversation", empty.ID, intake.EntryRange{Before: 3, Limit: 5}, nos{}, false},
		{"after from the start", conv.ID, intake.EntryRange{After: 0, Limit: 3}, nos{1, 2, 3}, false},
		{"after from the middle", conv.ID, intake.EntryRange{After: 4, Limit: 3}, nos{5, 6, 7}, true},
		{"after up to the end", conv.ID, intake.EntryRange{After: 8, Limit: 5}, nos{9, 10}, true},
		{"after the last", conv.ID, intake.EntryRange{After: 10, Limit: 5}, nos{}, true},
		{"after past the end", conv.ID, intake.EntryRange{After: 50, Limit: 5}, nos{}, true},
		{"after from the start of an empty conversation", empty.ID, intake.EntryRange{After: 0, Limit: 5}, nos{}, false},
		{"after in an empty conversation", empty.ID, intake.EntryRange{After: 3, Limit: 5}, nos{}, false},
		{"reread outside the tail", conv.ID, intake.EntryRange{Tail: true, Limit: 2, Reread: []intake.EntryNo{3, 1}}, nos{1, 3, 9, 10}, true},
		{"reread inside the range", conv.ID, intake.EntryRange{Tail: true, Limit: 3, Reread: []intake.EntryNo{9, 10, 9}}, nos{8, 9, 10}, true},
		{"reread repeats and unknown numbers", conv.ID, intake.EntryRange{Before: 4, Limit: 1, Reread: []intake.EntryNo{7, 7, 99, 0, -2}}, nos{3, 7}, true},
		{"reread with an empty range part", conv.ID, intake.EntryRange{After: 10, Limit: 5, Reread: []intake.EntryNo{2}}, nos{2}, true},
		{"reread in an empty conversation", empty.ID, intake.EntryRange{Tail: true, Limit: 5, Reread: []intake.EntryNo{1}}, nos{}, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			page, err := f.svc.ReadEntries(ctx, nil, ids.ConversationID(tc.conv), tc.r)
			if err != nil {
				t.Fatalf("ReadEntries: %v", err)
			}
			if got := convEntryNos(page); !slices.Equal(got, tc.want) {
				t.Errorf("entries = %v, want %v", got, tc.want)
			}
			if page.Earlier != tc.earlier {
				t.Errorf("Earlier = %v, want %v", page.Earlier, tc.earlier)
			}
		})
	}

	t.Run("entries are converted and reread fresh", func(t *testing.T) {
		page, err := f.svc.ReadEntries(ctx, nil, ids.ConversationID(conv.ID), intake.EntryRange{After: 2, Limit: 1, Reread: []intake.EntryNo{1}})
		if err != nil || len(page.Entries) != 2 {
			t.Fatalf("ReadEntries = %+v, %v", page, err)
		}
		if e := page.Entries[0]; e.Kind != intake.EntryUser || e.User == nil || e.Settled {
			t.Errorf("entry 1 = %+v, want an unsettled user entry", e)
		}
		if e := page.Entries[1]; e.Kind != intake.EntryReply || e.Reply == nil {
			t.Errorf("entry 3 = %+v, want a reply", e)
		}
		settled := true
		commit(t, ctx, f.db, func(tx *gorm.DB) error {
			_, updateErr := intake.UpdateEntry(ctx, tx, ids.ConversationID(conv.ID), 1, intake.EntryChange{Settled: &settled})
			return updateErr
		})
		page, err = f.svc.ReadEntries(ctx, nil, ids.ConversationID(conv.ID), intake.EntryRange{Tail: true, Limit: 1, Reread: []intake.EntryNo{1}})
		if err != nil || len(page.Entries) != 2 || !page.Entries[0].Settled {
			t.Errorf("reread after the update = %+v, %v; want entry 1 settled", page, err)
		}
	})
}

func TestReadEntriesValidatesRange(t *testing.T) {
	f := newConvFixture(t)
	ctx := inTenant(t, tenantA)
	conv := ids.ConversationID(convSeedEntries(t, ctx, f.db, 2).ID)
	tooMany := make([]intake.EntryNo, intake.MaxEntries+1)

	for name, r := range map[string]intake.EntryRange{
		"no limit":       {Tail: true},
		"limit too big":  {Tail: true, Limit: intake.MaxEntries + 1},
		"two forms":      {Tail: true, Before: 2, Limit: 1},
		"negative after": {After: -1, Limit: 1},
		"too many":       {Tail: true, Limit: 1, Reread: tooMany},
	} {
		t.Run(name, func(t *testing.T) {
			// A handle that is no transaction is refused by the read path,
			// so an error that is not that one proves nothing was read.
			_, err := f.svc.ReadEntries(ctx, f.db, conv, r)
			if !errors.Is(err, intake.ErrInvalidRequest) {
				t.Errorf("error = %v, want one wrapping %v", err, intake.ErrInvalidRequest)
			}
			if errors.Is(err, dbtx.ErrNotTransaction) {
				t.Error("the transaction was used before the range was validated")
			}
		})
	}
}

func TestReadEntriesUnknownConversation(t *testing.T) {
	f := newConvFixture(t)
	ctx := inTenant(t, tenantA)
	r := intake.EntryRange{Tail: true, Limit: 5}

	if _, err := f.svc.ReadEntries(ctx, nil, ids.New[ids.ConversationID](), r); !errors.Is(err, intake.ErrConversationNotFound) {
		t.Errorf("unknown conversation: %v, want %v", err, intake.ErrConversationNotFound)
	}

	discarded := convSeedEntries(t, ctx, f.db, 3)
	commit(t, ctx, f.db, func(tx *gorm.DB) error {
		return tx.Model(&intake.ConversationRow{}).Where("id = ?", discarded.ID).
			Updates(map[string]any{"discard_requested_at": born, "discarded_at": born}).Error
	})
	page, err := f.svc.ReadEntries(ctx, nil, ids.ConversationID(discarded.ID), r)
	if err != nil || len(page.Entries) != 3 {
		t.Errorf("discarded conversation = %+v, %v; want its three entries", page, err)
	}
}

func TestReadEntriesTenantScoped(t *testing.T) {
	f := newConvFixture(t)
	ctxA, ctxB := inTenant(t, tenantA), inTenant(t, tenantB)
	mine := ids.ConversationID(convSeedEntries(t, ctxA, f.db, 2).ID)
	theirs := ids.ConversationID(convSeedEntries(t, ctxB, f.db, 2).ID)
	r := intake.EntryRange{Tail: true, Limit: 5}

	if page, err := f.svc.ReadEntries(ctxA, nil, mine, r); err != nil || len(page.Entries) != 2 {
		t.Errorf("own conversation = %+v, %v", page, err)
	}
	if _, err := f.svc.ReadEntries(ctxA, nil, theirs, r); !errors.Is(err, intake.ErrConversationNotFound) {
		t.Errorf("another tenant's conversation: %v, want %v", err, intake.ErrConversationNotFound)
	}
	if _, err := f.svc.ReadEntries(ctxB, nil, mine, r); !errors.Is(err, intake.ErrConversationNotFound) {
		t.Errorf("read from the other tenant: %v, want %v", err, intake.ErrConversationNotFound)
	}
	if _, err := f.svc.ReadEntries(context.Background(), nil, mine, r); !errors.Is(err, tenant.ErrNoTenantInContext) {
		t.Errorf("no tenant: %v, want %v", err, tenant.ErrNoTenantInContext)
	}
}

func TestReadLiveChecksConversationFirst(t *testing.T) {
	f := newConvFixture(t)
	ctxA, ctxB := inTenant(t, tenantA), inTenant(t, tenantB)
	known := ids.ConversationID(convSeed(t, ctxA, f.db, intake.ConversationRow{}).ID)
	other := ids.ConversationID(convSeed(t, ctxB, f.db, intake.ConversationRow{}).ID)
	run := ids.New[ids.RunID]()
	intake.ConversationsSetLive(f.live, run, "Hello")

	for name, conv := range map[string]ids.ConversationID{"unknown": ids.New[ids.ConversationID](), "another tenant's": other} {
		if _, err := f.svc.ReadLive(ctxA, conv, intake.LivePosition{Run: run}); !errors.Is(err, intake.ErrConversationNotFound) {
			t.Errorf("%s conversation: %v, want %v", name, err, intake.ErrConversationNotFound)
		}
	}
	if reads := intake.ConversationsLiveReads(f.live); len(reads) != 0 {
		t.Fatalf("live replies were asked %+v for a conversation the tenant does not have", reads)
	}

	got, err := f.svc.ReadLive(ctxA, known, intake.LivePosition{Run: run, From: 2})
	want := intake.LiveReply{Run: run, From: 2, Text: "Hello"}
	if err != nil || got != want {
		t.Errorf("ReadLive = %+v, %v; want %+v", got, err, want)
	}
	if reads := intake.ConversationsLiveReads(f.live); len(reads) != 1 || reads[0].Conv != known || reads[0].From != (intake.LivePosition{Run: run, From: 2}) {
		t.Errorf("live reads = %+v, want one for the conversation and position asked", reads)
	}

	down := errors.New("live reader down")
	intake.ConversationsFailLive(f.live, down)
	if got, err := f.svc.ReadLive(ctxA, known, intake.LivePosition{Run: run}); !errors.Is(err, down) || got != (intake.LiveReply{}) {
		t.Errorf("failing reader: %+v, %v; want its error unchanged", got, err)
	}

	if _, err := f.svc.ReadLive(context.Background(), known, intake.LivePosition{}); !errors.Is(err, tenant.ErrNoTenantInContext) {
		t.Errorf("no tenant: %v, want %v", err, tenant.ErrNoTenantInContext)
	}
}
