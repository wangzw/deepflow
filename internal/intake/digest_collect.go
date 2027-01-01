package intake

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strconv"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

const (
	digestSourceCap = 1000
	digestPageSize  = 200
)

// digestItem is one change the digest lists.
type digestItem struct {
	ID    string
	Title string
	// Change is what happened, set for pending items and anomalies only.
	Change string
	// Open is whether a pending item is open, or an anomaly present, now.
	Open bool
}

// digestCategory is the changes of one category, in source order.
type digestCategory struct {
	Items []digestItem
	// Capped is true when the category's source was read to digestSourceCap
	// changes, so more may follow.
	Capped bool
}

// digestItems is what the digest of one conversation lists between two
// positions.
type digestItems struct {
	Pending       digestCategory
	Anomalies     digestCategory
	Answers       digestCategory
	OwnControls   digestCategory
	OtherControls digestCategory
}

// digestAnswerRow is the part of an answer entry the digest reads.
type digestAnswerRow struct {
	No        int64
	Seq       uint64
	SessionID string
	AnswersNo int64
}

// collect reads every source in (req.From, req.To] in tx and returns what the
// digest of req.Conversation lists; it writes nothing. An empty From is the
// start of every source. An empty or malformed To, a malformed From, or From
// after To is an errDigestPosition. A failing source fails the call, with an
// error naming its module.
func (d *digestService) collect(ctx context.Context, tx *gorm.DB, req digestRequest) (digestItems, error) {
	from, to, err := digestRange(req)
	if err != nil {
		return digestItems{}, err
	}
	var out digestItems

	pending, capped, err := readDigestPages(digestSources[0], from.Ledger, to.Ledger,
		func(c PendingChange) uint64 { return c.Pos },
		func(after uint64, limit int) ([]PendingChange, error) {
			return d.cfg.Ledger.PendingChanges(ctx, tx, after, to.Ledger, req.Project, limit)
		})
	if err != nil {
		return digestItems{}, err
	}
	out.Pending.Capped = capped
	for _, c := range pending {
		out.Pending.Items = append(out.Pending.Items, digestItem{ID: c.Pending, Title: c.Title, Change: string(c.Kind), Open: c.Open})
	}

	anomalies, capped, err := readDigestPages(digestSources[1], from.Anomalies, to.Anomalies,
		func(c AnomalyChange) uint64 { return c.Pos },
		func(after uint64, limit int) ([]AnomalyChange, error) {
			return d.cfg.Anomalies.AnomalyChanges(ctx, tx, after, to.Anomalies, limit)
		})
	if err != nil {
		return digestItems{}, err
	}
	out.Anomalies.Capped = capped
	for _, c := range anomalies {
		if req.Project == "" || len(c.Projects) == 0 || slices.Contains(c.Projects, req.Project) {
			out.Anomalies.Items = append(out.Anomalies.Items, digestItem{ID: c.Key, Title: c.Title, Change: string(c.Kind), Open: c.Present})
		}
	}

	controls, capped, err := readDigestPages(digestSources[2], from.Controls, to.Controls,
		func(c ControlChange) uint64 { return c.Pos },
		func(after uint64, limit int) ([]ControlChange, error) {
			return d.cfg.Controls.ControlChanges(ctx, tx, after, to.Controls, limit)
		})
	if err != nil {
		return digestItems{}, err
	}
	out.OwnControls.Capped, out.OtherControls.Capped = capped, capped
	for _, c := range controls {
		own := req.Conversation != "" && c.Conversation == req.Conversation
		title := fmt.Sprintf("%s on %s: %s", c.Control, c.Target, c.Outcome)
		switch {
		case own && c.Kind == ControlResulted:
			out.OwnControls.Items = append(out.OwnControls.Items, digestItem{ID: c.Key, Title: title})
		case !own && c.Kind == ControlRecorded && (req.Project == "" || c.Project == req.Project):
			if c.Conversation != "" {
				title += ", by conversation " + string(c.Conversation)
			}
			out.OtherControls.Items = append(out.OtherControls.Items, digestItem{ID: c.Key, Title: title})
		}
	}

	answers, capped, err := readDigestPages(digestSources[3], from.Entries, to.Entries,
		func(r digestAnswerRow) uint64 { return r.Seq },
		func(after uint64, limit int) ([]digestAnswerRow, error) {
			return digestAnswers(ctx, tx, req.Conversation, after, to.Entries, limit)
		})
	if err != nil {
		return digestItems{}, err
	}
	out.Answers.Capped = capped
	for _, r := range answers {
		title := fmt.Sprintf("answer from session %s to entry %d", r.SessionID, r.AnswersNo)
		out.Answers.Items = append(out.Answers.Items, digestItem{ID: strconv.FormatInt(r.No, 10), Title: title})
	}
	return out, nil
}

// digestRange decodes and checks the two positions of req.
func digestRange(req digestRequest) (digestVector, digestVector, error) {
	if req.To == "" {
		return digestVector{}, digestVector{}, fmt.Errorf("%w: To is empty", errDigestPosition)
	}
	from, err := decodeDigestPosition(req.From)
	if err != nil {
		return digestVector{}, digestVector{}, err
	}
	to, err := decodeDigestPosition(req.To)
	if err != nil {
		return digestVector{}, digestVector{}, err
	}
	return from, to, checkDigestRange(from, to)
}

// readDigestPages reads the changes of one source positioned in (after, upTo]
// in pages, at most digestSourceCap of them, and reports whether it read that
// many. A page may be shorter than its limit, so it reads on until a page is
// empty or its last change is upTo. A read error, or a change out of order or
// outside the range, fails it with an error naming the source.
func readDigestPages[C any](source string, after, upTo uint64, pos func(C) uint64, read func(after uint64, limit int) ([]C, error)) ([]C, bool, error) {
	var out []C
	for len(out) < digestSourceCap && after < upTo {
		limit := min(digestPageSize, digestSourceCap-len(out))
		page, err := read(after, limit)
		if err != nil {
			return nil, false, fmt.Errorf("intake: digest: %s: %w", source, err)
		}
		if len(page) > limit {
			return nil, false, fmt.Errorf("intake: digest: %s: %d changes returned for limit %d", source, len(page), limit)
		}
		for _, c := range page {
			p := pos(c)
			if p <= after || p > upTo {
				return nil, false, fmt.Errorf("intake: digest: %s: change %d returned after %d up to %d", source, p, after, upTo)
			}
			after = p
		}
		out = append(out, page...)
		if len(page) == 0 {
			break
		}
	}
	return out, len(out) == digestSourceCap, nil
}

// digestAnswers returns the answer entries of conv with seq in (after, upTo],
// ascending, at most limit, of the tenant of ctx.
func digestAnswers(ctx context.Context, tx *gorm.DB, conv ids.ConversationID, after, upTo uint64, limit int) ([]digestAnswerRow, error) {
	var rows []digestAnswerRow
	// seq is a signed column and database/sql refuses a uint64 above MaxInt64.
	err := tx.WithContext(ctx).Model(&entryRow{}).
		Select("no", "seq", "session_id", "answers_no").
		Where("conversation_id = ? AND kind = ? AND seq > ? AND seq <= ?",
			string(conv), string(EntryAnswer), min(after, math.MaxInt64), min(upTo, math.MaxInt64)).
		Order("seq").Limit(limit).Find(&rows).Error
	return rows, err
}
