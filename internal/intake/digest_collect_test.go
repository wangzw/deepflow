package intake_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/catalog"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtest"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/intake"
	"github.com/wangzw/deepflow/internal/intake/migrations"
)

func digestPos(ledger, anomalies, controls, entries uint64) intake.DigestPosition {
	return intake.EncodeDigestPosition(intake.DigestVector{Ledger: ledger, Anomalies: anomalies, Controls: controls, Entries: entries})
}

func digestCollectIn(t *testing.T, ctx context.Context, h *gorm.DB, r digestTailRig, req intake.DigestRequest) intake.DigestItems {
	t.Helper()
	var items intake.DigestItems
	commit(t, ctx, h, func(tx *gorm.DB) error {
		var err error
		items, err = intake.DigestCollect(ctx, r.svc, tx, req)
		return err
	})
	return items
}

func digestCollectErr(ctx context.Context, h *gorm.DB, r digestTailRig, req intake.DigestRequest) error {
	return db.Transact(ctx, h, func(ctx context.Context, tx *gorm.DB) error {
		_, err := intake.DigestCollect(ctx, r.svc, tx, req)
		return err
	})
}

func digestWantIDs(t *testing.T, what string, c intake.DigestCategory, want ...string) {
	t.Helper()
	var got []string
	for _, it := range c.Items {
		got = append(got, it.ID)
	}
	if !slices.Equal(got, want) {
		t.Errorf("%s = %q, want %q", what, got, want)
	}
}

func digestAnswerEntry(conv ids.ConversationID, session ids.SessionID, answers intake.EntryNo) intake.NewEntry {
	return intake.NewEntry{Conversation: conv, Kind: intake.EntryAnswer, Time: born, Text: "which unit?", Session: session, Answers: answers, Settled: true}
}

func digestEntryID(e intake.Entry) string { return strconv.FormatInt(int64(e.No), 10) }

// TestDigestScopeFiltering checks that a project conversation lists its
// project's pending items, the anomalies of its project and of the service and
// other conversations' controls on its project, that a global one lists every
// project's, and that a conversation's own answers and later control results
// are listed whatever their project.
func TestDigestScopeFiltering(t *testing.T) {
	h := openIntakeDB(t)
	ctx := inTenant(t, tenantA)
	r := newDigestTailRig(t)
	const p1, p2 ids.ProjectID = "p_one", "p_two"
	const proj, glob ids.ConversationID = "c_proj", "c_glob"
	r.ledger.add(
		intake.PendingChange{Pos: 1, Kind: intake.PendingRaised, Pending: "pd_one", Project: p1, Open: true},
		intake.PendingChange{Pos: 2, Kind: intake.PendingRaised, Pending: "pd_two", Project: p2, Open: true},
	)
	r.anomalies.add(
		intake.AnomalyChange{Pos: 1, Kind: intake.AnomalyAppeared, Key: "an_one", Projects: []ids.ProjectID{p1}},
		intake.AnomalyChange{Pos: 2, Kind: intake.AnomalyAppeared, Key: "an_two", Projects: []ids.ProjectID{p2}},
		intake.AnomalyChange{Pos: 3, Kind: intake.AnomalyAppeared, Key: "an_service"},
		intake.AnomalyChange{Pos: 4, Kind: intake.AnomalyCleared, Key: "an_both", Projects: []ids.ProjectID{p2, p1}},
	)
	r.controls.add(
		intake.ControlChange{Pos: 1, Kind: intake.ControlRecorded, Key: "c_other:k1", Conversation: "c_other", Project: p1},
		intake.ControlChange{Pos: 2, Kind: intake.ControlRecorded, Key: "c_other:k2", Conversation: "c_other", Project: p2},
		intake.ControlChange{Pos: 3, Kind: intake.ControlRecorded, Key: "c_other:k3", Conversation: "c_other"},
		intake.ControlChange{Pos: 4, Kind: intake.ControlResulted, Key: "c_proj:k4", Conversation: proj, Project: p2},
		intake.ControlChange{Pos: 5, Kind: intake.ControlRecorded, Key: "c_proj:k5", Conversation: proj, Project: p2},
		intake.ControlChange{Pos: 6, Kind: intake.ControlResulted, Key: "c_glob:k6", Conversation: glob, Project: p2},
	)
	projAnswer, _ := appendIn(t, ctx, h, digestAnswerEntry(proj, "s_two", 1))
	globAnswer, _ := appendIn(t, ctx, h, digestAnswerEntry(glob, "s_two", 1))
	to := digestPos(2, 4, 6, 2)

	got := digestCollectIn(t, ctx, h, r, intake.DigestRequest{Conversation: proj, Project: p1, To: to})
	digestWantIDs(t, "project pending", got.Pending, "pd_one")
	digestWantIDs(t, "project anomalies", got.Anomalies, "an_one", "an_service", "an_both")
	digestWantIDs(t, "project other controls", got.OtherControls, "c_other:k1")
	digestWantIDs(t, "project own controls", got.OwnControls, "c_proj:k4")
	digestWantIDs(t, "project answers", got.Answers, digestEntryID(projAnswer))

	got = digestCollectIn(t, ctx, h, r, intake.DigestRequest{Conversation: glob, To: to})
	digestWantIDs(t, "global pending", got.Pending, "pd_one", "pd_two")
	digestWantIDs(t, "global anomalies", got.Anomalies, "an_one", "an_two", "an_service", "an_both")
	digestWantIDs(t, "global other controls", got.OtherControls, "c_other:k1", "c_other:k2", "c_other:k3", "c_proj:k5")
	digestWantIDs(t, "global own controls", got.OwnControls, "c_glob:k6")
	digestWantIDs(t, "global answers", got.Answers, digestEntryID(globAnswer))

	var projects []ids.ProjectID
	for _, c := range r.ledger.calls() {
		projects = append(projects, c.Project)
	}
	if got := slices.Compact(projects); !slices.Equal(got, []ids.ProjectID{p1, ""}) {
		t.Errorf("ledger call projects = %q, want the project conversation's project, then none", got)
	}
}

// TestDigestReadsOnlyBetweenPositions checks that every source is read in
// (From, To] only and in the caller's transaction, also for intake components
// beyond any stored seq, that an empty From is the start of every source, and
// that an empty To, a malformed position or From after To is a position error.
func TestDigestReadsOnlyBetweenPositions(t *testing.T) {
	h := openIntakeDB(t)
	ctx := inTenant(t, tenantA)
	r := newDigestTailRig(t)
	const conv ids.ConversationID = "c_me"
	var answers []string
	for i := uint64(1); i <= 4; i++ {
		n := strconv.FormatUint(i, 10)
		r.ledger.add(intake.PendingChange{Pos: i, Kind: intake.PendingRaised, Pending: "pd" + n})
		r.anomalies.add(intake.AnomalyChange{Pos: i, Kind: intake.AnomalyAppeared, Key: "an" + n})
		r.controls.add(intake.ControlChange{Pos: i, Kind: intake.ControlRecorded, Key: "c_you:k" + n, Conversation: "c_you"})
		e, _ := appendIn(t, ctx, h, digestAnswerEntry(conv, "s_arch", 1))
		answers = append(answers, digestEntryID(e))
	}

	var (
		tx0 *gorm.DB
		got intake.DigestItems
	)
	commit(t, ctx, h, func(tx *gorm.DB) error {
		tx0 = tx
		var err error
		got, err = intake.DigestCollect(ctx, r.svc, tx, intake.DigestRequest{Conversation: conv, From: digestPos(1, 1, 1, 1), To: digestPos(3, 3, 3, 3)})
		return err
	})
	digestWantIDs(t, "pending", got.Pending, "pd2", "pd3")
	digestWantIDs(t, "anomalies", got.Anomalies, "an2", "an3")
	digestWantIDs(t, "other controls", got.OtherControls, "c_you:k2", "c_you:k3")
	digestWantIDs(t, "answers", got.Answers, answers[1:3]...)
	for _, c := range slices.Concat(r.ledger.calls(), r.anomalies.calls(), r.controls.calls()) {
		if c.Tx != tx0 || c.After != 1 || c.UpTo != 3 {
			t.Errorf("%s call %+v, want the caller's tx over (1, 3]", c.Method, c)
		}
	}

	all := digestCollectIn(t, ctx, h, r, intake.DigestRequest{Conversation: conv, To: digestPos(4, 4, 4, 4)})
	digestWantIDs(t, "pending from the start", all.Pending, "pd1", "pd2", "pd3", "pd4")
	digestWantIDs(t, "anomalies from the start", all.Anomalies, "an1", "an2", "an3", "an4")
	digestWantIDs(t, "other controls from the start", all.OtherControls, "c_you:k1", "c_you:k2", "c_you:k3", "c_you:k4")
	digestWantIDs(t, "answers from the start", all.Answers, answers...)

	wide := digestCollectIn(t, ctx, h, r, intake.DigestRequest{Conversation: conv, From: digestPos(4, 4, 4, 0), To: digestPos(4, 4, 4, math.MaxUint64)})
	digestWantIDs(t, "answers up to the largest position", wide.Answers, answers...)
	wide = digestCollectIn(t, ctx, h, r, intake.DigestRequest{Conversation: conv, From: digestPos(4, 4, 4, math.MaxInt64+1), To: digestPos(4, 4, 4, math.MaxUint64)})
	digestWantIDs(t, "answers beyond every stored seq", wide.Answers)

	for name, req := range map[string]intake.DigestRequest{
		"empty To":       {Conversation: conv},
		"malformed From": {Conversation: conv, From: "v1:1,1,1", To: digestPos(3, 3, 3, 3)},
		"malformed To":   {Conversation: conv, To: "v0:3,3,3,3"},
		"From after To":  {Conversation: conv, From: digestPos(1, 1, 1, 4), To: digestPos(3, 3, 3, 3)},
	} {
		if err := digestCollectErr(ctx, h, r, req); !errors.Is(err, intake.ErrDigestPosition) {
			t.Errorf("%s: error %v, want %v", name, err, intake.ErrDigestPosition)
		}
	}
}

// TestDigestOwnControlsOnlyLaterResults checks that the conversation's own
// controls are listed only by their later results and other conversations'
// controls only by their record, with the outcome each change carries.
func TestDigestOwnControlsOnlyLaterResults(t *testing.T) {
	h := openIntakeDB(t)
	ctx := inTenant(t, tenantA)
	r := newDigestTailRig(t)
	const p1 ids.ProjectID = "p_one"
	r.controls.add(
		intake.ControlChange{Pos: 1, Kind: intake.ControlRecorded, Key: "c_me:k1", Conversation: "c_me", Project: p1, Control: "pause-project", Target: "p_one", Outcome: intake.ControlPending},
		intake.ControlChange{Pos: 2, Kind: intake.ControlResulted, Key: "c_me:k1", Conversation: "c_me", Project: p1, Control: "pause-project", Target: "p_one", Outcome: intake.ControlApplied},
		intake.ControlChange{Pos: 3, Kind: intake.ControlRecorded, Key: "c_you:k2", Conversation: "c_you", Project: p1, Control: "retry-unit", Target: "u_7", Outcome: intake.ControlPending},
		intake.ControlChange{Pos: 4, Kind: intake.ControlResulted, Key: "c_you:k2", Conversation: "c_you", Project: p1, Control: "retry-unit", Target: "u_7", Outcome: intake.ControlNotApplied},
	)

	got := digestCollectIn(t, ctx, h, r, intake.DigestRequest{Conversation: "c_me", Project: p1, To: digestPos(0, 0, 4, 0)})
	if want := []intake.DigestItem{{ID: "c_me:k1", Title: "pause-project on p_one: applied"}}; !slices.Equal(got.OwnControls.Items, want) {
		t.Errorf("own controls = %+v, want %+v", got.OwnControls.Items, want)
	}
	if want := []intake.DigestItem{{ID: "c_you:k2", Title: "retry-unit on u_7: pending, by conversation c_you"}}; !slices.Equal(got.OtherControls.Items, want) {
		t.Errorf("other controls = %+v, want %+v", got.OtherControls.Items, want)
	}
}

// TestDigestAnswersOfThisConversation checks that only the answer entries of
// the request's conversation are listed, titled with the answering session and
// the entry they answer.
func TestDigestAnswersOfThisConversation(t *testing.T) {
	h := openIntakeDB(t)
	ctx := inTenant(t, tenantA)
	r := newDigestTailRig(t)
	const me, you ids.ConversationID = "c_me", "c_you"
	appendIn(t, ctx, h, words(me, "ask the architect", ""))
	tell, _ := appendIn(t, ctx, h, intake.NewEntry{Conversation: me, Kind: intake.EntryTell, Time: born, Text: "which unit?", Key: "t1", Session: "s_arch", Outcome: string(intake.TellDelivered)})
	answer, _ := appendIn(t, ctx, h, digestAnswerEntry(me, "s_arch", tell.No))
	appendIn(t, ctx, h, digestAnswerEntry(you, "s_arch", 1))
	appendIn(t, ctx, h, words(me, "thanks", ""))

	got := digestCollectIn(t, ctx, h, r, intake.DigestRequest{Conversation: me, To: digestPos(0, 0, 0, 5)})
	want := []intake.DigestItem{{ID: digestEntryID(answer), Title: fmt.Sprintf("answer from session s_arch to entry %d", tell.No)}}
	if !slices.Equal(got.Answers.Items, want) {
		t.Errorf("answers = %+v, want %+v", got.Answers.Items, want)
	}
}

// TestDigestSourceFailureNamesModule checks that a failing port fails the read
// with an error that wraps the cause and names the port's module.
func TestDigestSourceFailureNamesModule(t *testing.T) {
	h := openIntakeDB(t)
	ctx := inTenant(t, tenantA)
	boom := errors.New("boom")
	for _, name := range []string{"ledger", "reconcile", "flow"} {
		r := newDigestTailRig(t)
		switch name {
		case "ledger":
			r.ledger.fail(boom)
		case "reconcile":
			r.anomalies.fail(boom)
		default:
			r.controls.fail(boom)
		}
		err := digestCollectErr(ctx, h, r, intake.DigestRequest{Conversation: "c_me", To: digestPos(1, 1, 1, 0)})
		if !errors.Is(err, boom) || !strings.Contains(err.Error(), name) {
			t.Errorf("failing %s: error %v, want it to wrap the cause and name the module", name, err)
		}
	}
}

// TestDigestCollectTenantScoped checks that the answers read are the context
// tenant's only and that a read without a tenant fails.
func TestDigestCollectTenantScoped(t *testing.T) {
	declared := core.Module{Name: intake.ModuleName, Resources: []any{db.Migrations{FS: migrations.FS}}}
	h := dbtest.OpenWith(t, sqlitetest.Options{DeclarationsOnly: true, Log: t}, catalog.Module(), declared).DB()
	ctxA, ctxB := inTenant(t, tenantA), inTenant(t, tenantB)
	r := newDigestTailRig(t)
	const conv ids.ConversationID = "c_same"
	a1, _ := appendIn(t, ctxA, h, digestAnswerEntry(conv, "s_a", 1))
	a2, _ := appendIn(t, ctxA, h, digestAnswerEntry(conv, "s_a", 1))
	b1, _ := appendIn(t, ctxB, h, digestAnswerEntry(conv, "s_b", 1))
	req := intake.DigestRequest{Conversation: conv, To: digestPos(0, 0, 0, 2)}

	wantA := []intake.DigestItem{
		{ID: digestEntryID(a1), Title: "answer from session s_a to entry 1"},
		{ID: digestEntryID(a2), Title: "answer from session s_a to entry 1"},
	}
	if got := digestCollectIn(t, ctxA, h, r, req).Answers.Items; !slices.Equal(got, wantA) {
		t.Errorf("tenant A answers = %+v, want %+v", got, wantA)
	}
	wantB := []intake.DigestItem{{ID: digestEntryID(b1), Title: "answer from session s_b to entry 1"}}
	if got := digestCollectIn(t, ctxB, h, r, req).Answers.Items; !slices.Equal(got, wantB) {
		t.Errorf("tenant B answers = %+v, want %+v", got, wantB)
	}
	if err := digestCollectErr(context.Background(), h, r, req); !errors.Is(err, tenant.ErrNoTenantInContext) {
		t.Errorf("collect without a tenant: error %v, want %v", err, tenant.ErrNoTenantInContext)
	}
}

// TestDigestCollectKeepsReadingShortPages checks that a source whose pages are
// shorter than the limit, as the ports allow, is read until an empty page, so
// every change in the range is seen exactly once.
func TestDigestCollectKeepsReadingShortPages(t *testing.T) {
	h := openIntakeDB(t)
	ctx := inTenant(t, tenantA)
	r := newDigestTailRig(t)
	var wantPending, wantAnomalies []string
	for i := uint64(1); i <= 10; i++ {
		n := strconv.FormatUint(i, 10)
		r.ledger.add(intake.PendingChange{Pos: i, Kind: intake.PendingRaised, Pending: "pd" + n})
		r.anomalies.add(intake.AnomalyChange{Pos: i, Kind: intake.AnomalyAppeared, Key: "an" + n})
		wantPending = append(wantPending, "pd"+n)
		wantAnomalies = append(wantAnomalies, "an"+n)
	}
	r.ledger.shortPages(3)
	r.anomalies.shortPages(1)

	got := digestCollectIn(t, ctx, h, r, intake.DigestRequest{Conversation: "c_me", To: digestPos(10, 10, 0, 0)})
	digestWantIDs(t, "pending over short pages", got.Pending, wantPending...)
	digestWantIDs(t, "anomalies over short pages", got.Anomalies, wantAnomalies...)
	if got.Pending.Capped || got.Anomalies.Capped {
		t.Errorf("capped %t, %t; want neither", got.Pending.Capped, got.Anomalies.Capped)
	}
}

// TestDigestCollectPagesToCap checks that a source is read in consecutive
// pages up to the cap, and that only a source read to the cap is capped.
func TestDigestCollectPagesToCap(t *testing.T) {
	h := openIntakeDB(t)
	ctx := inTenant(t, tenantA)
	r := newDigestTailRig(t)
	const n = intake.DigestSourceCap + 5
	changes := make([]intake.PendingChange, 0, n)
	for i := uint64(1); i <= n; i++ {
		changes = append(changes, intake.PendingChange{Pos: i, Kind: intake.PendingRaised, Pending: "pd" + strconv.FormatUint(i, 10)})
	}
	r.ledger.add(changes...)
	r.anomalies.add(intake.AnomalyChange{Pos: 1, Kind: intake.AnomalyAppeared, Key: "an1"})

	got := digestCollectIn(t, ctx, h, r, intake.DigestRequest{Conversation: "c_me", To: digestPos(n, 1, 0, 0)})
	if items := got.Pending.Items; len(items) != intake.DigestSourceCap || !got.Pending.Capped || items[len(items)-1].ID != "pd"+strconv.Itoa(intake.DigestSourceCap) {
		t.Errorf("pending: %d items, capped %t; want the first %d, capped", len(items), got.Pending.Capped, intake.DigestSourceCap)
	}
	if len(got.Anomalies.Items) != 1 || got.Anomalies.Capped {
		t.Errorf("anomalies: %d items, capped %t; want 1, not capped", len(got.Anomalies.Items), got.Anomalies.Capped)
	}
	calls := r.ledger.calls()
	var after uint64
	total := 0
	for _, c := range calls {
		if c.After != after || c.UpTo != n {
			t.Errorf("page %+v, want it to follow position %d up to %d", c, after, n)
		}
		after += uint64(c.Limit)
		total += c.Limit
	}
	if len(calls) < 2 || total != intake.DigestSourceCap {
		t.Errorf("%d pages reading %d changes, want several reading %d", len(calls), total, intake.DigestSourceCap)
	}
}
