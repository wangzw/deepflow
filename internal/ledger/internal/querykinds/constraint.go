package querykinds

import (
	"cmp"
	"context"
	"slices"
	"strings"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/ledger"
)

const (
	constraintKindName = ledger.ModuleName + ".constraint"

	// emptyPart stands for an empty part of a constraint identifier.
	emptyPart = "-"
)

// constraintKind is the kind over dependencies and waits, read through
// Reader.Constraints. The Reader gives the whole ordered list, which the kind
// pages in memory.
type constraintKind struct{ r ledger.Reader }

func (constraintKind) Descriptor() querykind.Descriptor {
	return querykind.Descriptor{
		Name:        constraintKindName,
		Module:      ledger.ModuleName,
		Description: "Dependencies and waits with their value, removed and cancelled ones included unless filtered out.",
		Fields: []querykind.Field{
			{Name: "id", Type: querykind.FieldString, Description: "kind/waiting/counterpart/until/blocks/registered_at, - for an empty part"},
			{Name: "kind", Type: querykind.FieldString, Description: "dependency or wait"},
			{Name: "waiting", Type: querykind.FieldID, Description: "item that waits"},
			{Name: "counterpart", Type: querykind.FieldID, Description: "item waited on, null for none"},
			{Name: "until", Type: querykind.FieldString, Description: "step waited for, null for none"},
			{Name: "blocks", Type: querykind.FieldString, Description: "step of the waiting item that is held back, null for none"},
			{Name: "reason", Type: querykind.FieldText, Description: "why the constraint was registered"},
			{Name: "registered_at", Type: querykind.FieldTime, Description: "time the constraint was registered"},
			{Name: "registrant", Type: querykind.FieldObject, Description: "who registered the constraint"},
			{Name: "removed", Type: querykind.FieldObject, Description: "when, by whom and why it was removed or cancelled, null for none"},
			{Name: "value", Type: querykind.FieldString, Description: "met, not-met or never-met, null when removed"},
		},
		Filters: []querykind.Filter{
			{Name: "waiting", Type: querykind.FieldID, Description: "items that wait", Multiple: true},
			{Name: "counterpart", Type: querykind.FieldID, Description: "items waited on", Multiple: true},
			{Name: "project", Type: querykind.FieldID, Description: "project, its items included"},
			{Name: "kind", Type: querykind.FieldString, Description: "dependency or wait", Values: texts(ledger.ConstraintKind("").Values())},
			{Name: "value", Type: querykind.FieldString, Description: "derived value", Values: texts(ledger.ConstraintValue("").Values()), Multiple: true},
			{Name: "open_waiting", Type: querykind.FieldBoolean, Description: "true keeps constraints whose waiting item has not ended"},
			{Name: "removed", Type: querykind.FieldBoolean, Description: "true for removed or cancelled constraints, false for live ones, absent for both"},
		},
		Tables: []string{"ledger_constraints"},
	}
}

func (k constraintKind) List(ctx context.Context, tx *gorm.DB, req querykind.ListRequest) (querykind.Page, error) {
	if err := querykind.CheckFilter(k.Descriptor(), req.Filter); err != nil {
		return querykind.Page{}, err
	}
	in := req.Filter
	var (
		f             ledger.ConstraintFilter
		kinds         []ledger.ConstraintKind
		values        []ledger.ConstraintValue
		removed, open *bool
	)
	var err error
	for _, read := range []func() error{
		func() (e error) { f.Waiting, e = idValues[ids.ItemID](in, "waiting"); return },
		func() (e error) { f.Counterparts, e = idValues[ids.ItemID](in, "counterpart"); return },
		func() (e error) { f.Project, e = idValue[ids.ProjectID](in, "project"); return },
		func() (e error) { kinds, e = enumValues(in, "kind", ledger.ConstraintKind("").Values()); return },
		func() (e error) { values, e = enumValues(in, "value", ledger.ConstraintValue("").Values()); return },
		func() (e error) { open, e = boolValue(in, "open_waiting"); return },
		func() (e error) { removed, e = boolValue(in, "removed"); return },
	} {
		if err = read(); err != nil {
			return querykind.Page{}, err
		}
	}
	f.OpenWaiting = open != nil && *open
	f.IncludeRemoved = removed == nil || *removed
	pos, err := decodeConstraintCursor(req.Cursor)
	if err != nil {
		return querykind.Page{}, err
	}
	all, err := k.r.Constraints(ctx, tx, f)
	if err != nil {
		return querykind.Page{}, readError(err)
	}
	all = slices.DeleteFunc(all, func(c ledger.Constraint) bool {
		return len(kinds) > 0 && !slices.Contains(kinds, c.Key.Kind) ||
			len(values) > 0 && !slices.Contains(values, c.Value) ||
			removed != nil && *removed != (c.Removed != nil)
	})
	page, total, next, err := window(constraintKindName, all, 6, req.Cursor, req.Limit,
		func(c ledger.Constraint) []string { return constraintPosition(c) },
		func(c ledger.Constraint, _ []string) bool { return comparePosition(c, pos) > 0 })
	if err != nil {
		return querykind.Page{}, err
	}
	out := make([]querykind.Summary, len(page))
	for i, c := range page {
		out[i] = querykind.Summary{ID: constraintID(c), Title: constraintTitle(c), Status: constraintStatus(c), Time: c.RegisteredAt}
	}
	return querykind.Page{Items: out, Total: total, Next: next}, nil
}

func constraintTitle(c ledger.Constraint) string {
	title := string(c.Key.Kind) + " of " + string(c.Key.Waiting)
	if c.Key.Counterpart != "" {
		title += " on " + string(c.Key.Counterpart)
	}
	return title
}

func constraintStatus(c ledger.Constraint) string {
	switch {
	case c.Removed == nil:
		return string(c.Value)
	case c.Key.Kind == ledger.ConstraintWait:
		return "cancelled"
	}
	return "removed"
}

func (k constraintKind) Get(ctx context.Context, tx *gorm.DB, id string) (querykind.Record, error) {
	f, ok := constraintLookup(id)
	if !ok {
		return nil, querykind.ErrNotFound
	}
	all, err := k.r.Constraints(ctx, tx, f)
	if err != nil {
		return nil, getError(err)
	}
	for _, c := range all {
		if constraintID(c) != id {
			continue
		}
		return querykind.Record{
			"id":            id,
			"kind":          string(c.Key.Kind),
			"waiting":       string(c.Key.Waiting),
			"counterpart":   textOrNull(c.Key.Counterpart),
			"until":         textOrNull(c.Key.Until),
			"blocks":        textOrNull(c.Key.Blocks),
			"reason":        c.Reason,
			"registered_at": timeText(c.RegisteredAt),
			"registrant":    encodeValue(c.RegisteredBy),
			"removed":       encodeValue(c.Removed),
			"value":         textOrNull(c.Value),
		}, nil
	}
	return nil, querykind.ErrNotFound
}

// constraintID writes "<kind>/<waiting>/<counterpart>/<until>/<blocks>/<at>"
// with the registration time in RFC 3339 with nanoseconds, UTC, and "-" for an
// empty part.
func constraintID(c ledger.Constraint) string {
	parts := []string{
		string(c.Key.Kind), string(c.Key.Waiting), string(c.Key.Counterpart),
		string(c.Key.Until), string(c.Key.Blocks), c.RegisteredAt.UTC().Format(time.RFC3339Nano),
	}
	for i, p := range parts {
		if p == "" {
			parts[i] = emptyPart
		}
	}
	return strings.Join(parts, "/")
}

// constraintLookup returns the Reader filter that finds the constraint an
// identifier names, removed ones included; ok is false for a malformed one.
func constraintLookup(id string) (f ledger.ConstraintFilter, ok bool) {
	parts := strings.Split(id, "/")
	if len(parts) != 6 || parts[1] == emptyPart {
		return f, false
	}
	waiting, err := ids.Parse[ids.ItemID](parts[1])
	if err != nil {
		return f, false
	}
	f = ledger.ConstraintFilter{Waiting: []ids.ItemID{waiting}, IncludeRemoved: true}
	if parts[2] != emptyPart {
		counterpart, err := ids.Parse[ids.ItemID](parts[2])
		if err != nil {
			return f, false
		}
		f.Counterparts = []ids.ItemID{counterpart}
	}
	return f, true
}

// constraintPosition is the cursor key of a constraint: the parts of the
// Reader's order.
func constraintPosition(c ledger.Constraint) []string {
	return []string{
		string(c.Key.Waiting), string(c.Key.Counterpart), string(c.Key.Kind),
		string(c.Key.Until), string(c.Key.Blocks), c.RegisteredAt.UTC().Format(time.RFC3339Nano),
	}
}

// decodeConstraintCursor reads the position of a cursor, nil for the first
// page. A cursor whose time is not RFC 3339 wraps querykind.ErrInvalidFilter.
func decodeConstraintCursor(cursor string) ([]string, error) {
	key, err := decodeCursor(constraintKindName, cursor, 6)
	if err != nil || key == nil {
		return nil, err
	}
	if _, err := time.Parse(time.RFC3339Nano, key[5]); err != nil {
		return nil, invalidCursor()
	}
	return key, nil
}

// comparePosition orders c against a cursor position in the Reader's order.
func comparePosition(c ledger.Constraint, pos []string) int {
	if pos == nil {
		return 1
	}
	at, _ := time.Parse(time.RFC3339Nano, pos[5])
	return cmp.Or(
		cmp.Compare(string(c.Key.Waiting), pos[0]), cmp.Compare(string(c.Key.Counterpart), pos[1]),
		cmp.Compare(string(c.Key.Kind), pos[2]), cmp.Compare(string(c.Key.Until), pos[3]),
		cmp.Compare(string(c.Key.Blocks), pos[4]), c.RegisteredAt.Compare(at),
	)
}
