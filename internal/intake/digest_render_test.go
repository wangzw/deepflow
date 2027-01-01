package intake_test

import (
	"context"
	"strconv"
	"strings"
	"testing"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/intake"
)

func digestRenderIn(t *testing.T, ctx context.Context, h *gorm.DB, r digestTailRig, req intake.DigestRequest) intake.Digest {
	t.Helper()
	var d intake.Digest
	commit(t, ctx, h, func(tx *gorm.DB) error {
		var err error
		d, err = intake.DigestRender(ctx, r.svc, tx, req)
		return err
	})
	return d
}

// TestDigestTruncation checks that a digest over 16 KiB lists still-open
// pending items and anomalies and counts everything else, says a capped source
// has at least 1,000 changes, points to query_list and stays within the limit,
// and that a digest under the limit is complete and not truncated.
func TestDigestTruncation(t *testing.T) {
	h := openIntakeDB(t)
	ctx := inTenant(t, tenantA)
	r := newDigestTailRig(t)
	const n = intake.DigestSourceCap + 5
	title := strings.Repeat("x", 60)
	for i := uint64(1); i <= n; i++ {
		id := strconv.FormatUint(i, 10)
		c := intake.PendingChange{Pos: i, Kind: intake.PendingRaised, Pending: "pd" + id, Title: "open " + id + title, Open: true}
		if i%10 == 0 {
			c.Kind, c.Title, c.Open = intake.PendingWithdrawn, "withdrawn "+id, false
		}
		r.ledger.add(c)
	}
	r.anomalies.add(
		intake.AnomalyChange{Pos: 1, Kind: intake.AnomalyAppeared, Key: "an_open", Title: "still broken " + strings.Repeat("y", 20000), Present: true},
		intake.AnomalyChange{Pos: 2, Kind: intake.AnomalyCleared, Key: "an_gone", Title: "was broken"},
	)
	r.controls.add(intake.ControlChange{Pos: 1, Kind: intake.ControlRecorded, Key: "k1", Conversation: "c_other", Control: "pause", Target: "u1"})
	req := intake.DigestRequest{Conversation: "c_me", To: digestPos(n, 2, 1, 0)}

	got := digestRenderIn(t, ctx, h, r, req)
	if !got.Truncated || len(got.Text) > 16<<10 {
		t.Fatalf("truncated %t, %d bytes; want truncated within 16 KiB", got.Truncated, len(got.Text))
	}
	for _, want := range []string{"query_list", "at least 1,000", "(pd1)", "(an_open)", "Pending items: at least 1,000 changes", "Controls of other conversations: 1"} {
		if !strings.Contains(got.Text, want) {
			t.Errorf("text lacks %q:\n%s", want, got.Text)
		}
	}
	for _, unwanted := range []string{"withdrawn 10", "was broken", "by conversation c_other"} {
		if strings.Contains(got.Text, unwanted) {
			t.Errorf("text lists %q, want only a count:\n%s", unwanted, got.Text)
		}
	}

	small := newDigestTailRig(t)
	small.ledger.add(intake.PendingChange{Pos: 1, Kind: intake.PendingRaised, Pending: "pd1", Title: "decide", Open: true})
	got = digestRenderIn(t, ctx, h, small, intake.DigestRequest{Conversation: "c_me", To: digestPos(1, 0, 0, 0)})
	if got.Truncated || !strings.Contains(got.Text, "- decide (pd1): raised, still open") {
		t.Errorf("small digest: truncated %t, text %q", got.Truncated, got.Text)
	}
}

// TestDigestRenderRepeatable checks that rendering one range twice gives one
// text and leaves intake's entries as they were.
func TestDigestRenderRepeatable(t *testing.T) {
	h := openIntakeDB(t)
	ctx := inTenant(t, tenantA)
	r := newDigestTailRig(t)
	r.ledger.add(intake.PendingChange{Pos: 1, Kind: intake.PendingRaised, Pending: "pd1", Title: "decide", Open: true})
	r.anomalies.add(intake.AnomalyChange{Pos: 1, Kind: intake.AnomalyAppeared, Key: "an1", Title: "login expired", Present: true})
	appendIn(t, ctx, h, digestAnswerEntry("c_me", "s_arch", 1))
	req := intake.DigestRequest{Conversation: "c_me", To: digestPos(1, 1, 0, 1)}
	before := countRows(t, ctx, h, &intake.EntryRow{})

	first := digestRenderIn(t, ctx, h, r, req)
	second := digestRenderIn(t, ctx, h, r, req)
	if first != second || first.Text == "" {
		t.Errorf("renders differ: %+v vs %+v", first, second)
	}
	if after := countRows(t, ctx, h, &intake.EntryRow{}); after != before {
		t.Errorf("entries %d -> %d, render must not write", before, after)
	}
}

// TestDigestNothingChanged checks that an empty range gives a short text.
func TestDigestNothingChanged(t *testing.T) {
	h := openIntakeDB(t)
	ctx := inTenant(t, tenantA)
	r := newDigestTailRig(t)
	pos := digestPos(3, 2, 1, 0)
	got := digestRenderIn(t, ctx, h, r, intake.DigestRequest{Conversation: "c_me", From: pos, To: pos})
	if got.Truncated || len(got.Text) == 0 || len(got.Text) > 200 || !strings.Contains(got.Text, "Nothing has changed") {
		t.Errorf("digest of an empty range = %+v", got)
	}
}
