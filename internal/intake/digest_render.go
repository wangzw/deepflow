package intake

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"gorm.io/gorm"
)

const (
	digestMaxBytes = 16 << 10
	// digestFooterReserve is what the shortened digest keeps free for its
	// counts, which are short lines of fixed wording.
	digestFooterReserve = 2 << 10
	digestTitleRunes    = 200
)

var _ digester = (*digestService)(nil)

// digestCategoryView is how the digest names and words one category.
type digestCategoryView struct {
	heading string
	items   digestCategory
	// listHeading heads the still-open items of the shortened digest, and
	// open and closed word the state of an item; all three are empty for a
	// category without a state.
	listHeading, open, closed string
}

// render returns the digest of req between its two positions, read in tx. It
// writes nothing, so the same range over unchanged data gives the same text.
func (d *digestService) render(ctx context.Context, tx *gorm.DB, req digestRequest) (digest, error) {
	items, err := d.collect(ctx, tx, req)
	if err != nil {
		return digest{}, err
	}
	views := []digestCategoryView{
		{"Pending items", items.Pending, "Open pending items", "still open", "no longer open"},
		{"Anomalies", items.Anomalies, "Present anomalies", "still present", "gone"},
		{"Answers to your tells", items.Answers, "", "", ""},
		{"Results of your controls", items.OwnControls, "", "", ""},
		{"Controls of other conversations", items.OtherControls, "", "", ""},
	}
	if text, ok := fullDigest(views); ok {
		return digest{Text: text, Truncated: digestCapped(views)}, nil
	}
	return digest{Text: shortDigest(views), Truncated: true}, nil
}

// digestCapped reports whether any category's source was read to the cap.
func digestCapped(views []digestCategoryView) bool {
	return slices.ContainsFunc(views, func(v digestCategoryView) bool { return v.items.Capped })
}

// fullDigest lays out every item, with a pointer to query_list when a source
// was read to the cap. It reports false when the text would exceed
// digestMaxBytes.
func fullDigest(views []digestCategoryView) (string, bool) {
	var b strings.Builder
	b.WriteString("## Recent changes\n")
	listed := false
	for _, v := range views {
		if len(v.items.Items) == 0 {
			continue
		}
		listed = true
		fmt.Fprintf(&b, "\n### %s (%s)\n", v.heading, digestCount(v.items, len(v.items.Items)))
		for _, it := range v.items.Items {
			b.WriteString(digestLine(it, v, math.MaxInt))
		}
		if b.Len() > digestMaxBytes {
			return "", false
		}
	}
	if !listed {
		b.WriteString("\nNothing has changed since your last message.\n")
	}
	if digestCapped(views) {
		b.WriteString("\nA source has more changes than the digest reads; use the query_list tool for the rest.\n")
	}
	return b.String(), b.Len() <= digestMaxBytes
}

// shortDigest lists the still-open pending items and anomalies, as many as
// fit, and gives every other category as a count. Pending items may use half
// of the room, anomalies the rest.
func shortDigest(views []digestCategoryView) string {
	var b strings.Builder
	b.WriteString("## Recent changes (shortened)\n\n")
	b.WriteString("The changes did not fit in 16 KiB. Open pending items and anomalies are listed first; use the query_list tool for the rest.\n")
	room := digestMaxBytes - digestFooterReserve - b.Len()
	var notes []string
	for i, v := range views[:2] {
		var open, rest []digestItem
		for _, it := range v.items.Items {
			if it.Open {
				open = append(open, it)
			} else {
				rest = append(rest, it)
			}
		}
		share := room
		if i == 0 {
			share = room / 2
		}
		var section strings.Builder
		n := 0
		for _, it := range open {
			line := digestLine(it, v, digestTitleRunes)
			if section.Len()+len(line) > share {
				break
			}
			section.WriteString(line)
			n++
		}
		if n > 0 {
			fmt.Fprintf(&b, "\n### %s\n%s", v.listHeading, section.String())
		}
		room -= section.Len()
		if len(v.items.Items) > 0 {
			notes = append(notes, fmt.Sprintf("%s: %s changes, %d listed, %d %s not listed, %d %s",
				v.heading, digestCount(v.items, len(v.items.Items)), n, len(open)-n, v.open, len(rest), v.closed))
		}
	}
	for _, v := range views[2:] {
		if len(v.items.Items) > 0 {
			notes = append(notes, fmt.Sprintf("%s: %s", v.heading, digestCount(v.items, len(v.items.Items))))
		}
	}
	b.WriteString("\n### Not listed\n")
	for _, n := range notes {
		b.WriteString("- " + n + "\n")
	}
	return b.String()
}

// digestLine is one item as one line, its title cut to maxRunes.
func digestLine(it digestItem, v digestCategoryView, maxRunes int) string {
	line := "- " + cutRunes(strings.Join(strings.Fields(it.Title), " "), maxRunes) + " (" + it.ID + ")"
	if it.Change != "" {
		state := v.closed
		if it.Open {
			state = v.open
		}
		line += ": " + it.Change + ", " + state
	}
	return line + "\n"
}

// digestCount words n changes of c, "at least" when its source was read to
// the cap.
func digestCount(c digestCategory, n int) string {
	s := strconv.Itoa(n)
	if n >= 1000 {
		s = s[:len(s)-3] + "," + s[len(s)-3:]
	}
	if c.Capped {
		return "at least " + s
	}
	return s
}

// cutRunes returns s cut to at most n runes, marking a cut with "...".
func cutRunes(s string, n int) string {
	if utf8.RuneCountInString(s) <= n {
		return s
	}
	return string([]rune(s)[:n]) + "..."
}
