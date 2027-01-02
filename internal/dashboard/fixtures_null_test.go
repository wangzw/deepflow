package dashboard

import (
	"fmt"
	"reflect"
	"strings"
	"testing"
)

// valueRoot returns the golden-style path of a decoded fixture value: the
// event name for an event and "blocks.<name>" for a block.
func valueRoot(v any) string {
	if e, ok := v.(Event); ok {
		return e.EventName()
	}
	for _, n := range BlockNames() {
		if b, _ := NewBlockValue(n); reflect.TypeOf(b) == reflect.TypeOf(v) {
			return "blocks." + string(n)
		}
	}
	return ""
}

// nullPaths records the golden-style path of every pointer member inside the
// fixture values that is null. A block's paths are written as
// "<event>.blocks.<name>", so a snapshot and an update that hold the same
// block count for the same paths.
func nullPaths(values []any, seen map[string]bool) {
	for _, v := range values {
		walk(reflect.ValueOf(v), valueRoot(v), func(_ reflect.Type, _, path string, m reflect.Value) {
			if m.Kind() == reflect.Pointer && m.IsNil() {
				seen[nullKey(path)] = true
			}
		})
	}
}

// nullKey maps a member path to the key under which the fixtures are
// compared: a block counts the same in a snapshot and in an update, and a
// conversation entry the same in a snapshot and in a message.
func nullKey(p string) string {
	for _, e := range []string{"snapshot", "update"} {
		if rest, ok := strings.CutPrefix(p, e+".blocks."); ok {
			return "blocks." + rest
		}
	}
	if rest, ok := strings.CutPrefix(p, "message.entry"); ok {
		return "snapshot.conversation.entries[]" + rest
	}
	return p
}

// identity returns what tells a record of a list apart from the other
// records of the list: its id, its entry number, the id of its unit, or its
// target branch.
func identity(v reflect.Value) (string, bool) {
	if v.Kind() != reflect.Struct {
		return "", false
	}
	for _, name := range []string{"ID", "No"} {
		if f := v.FieldByName(name); f.IsValid() {
			return fmt.Sprint(f.Interface()), true
		}
	}
	if f := v.FieldByName("Unit"); f.IsValid() {
		if u, ok := f.Interface().(ItemLabel); ok {
			return string(u.ID), true
		}
	}
	if f := v.FieldByName("Target"); f.IsValid() && f.Kind() == reflect.String {
		return f.String(), true
	}
	return "", false
}

// checkKindMember fails for a conversation entry whose member of its kind is
// null.
func checkKindMember(t *testing.T, where string, e ConversationEntry) {
	t.Helper()
	set := map[EntryKind]bool{
		EntryUser:    e.User != nil,
		EntryReply:   e.Reply != nil,
		EntryControl: e.Control != nil,
		EntryTell:    e.Tell != nil,
		EntryAnswer:  e.Answer != nil,
	}
	if !set[e.Kind] {
		t.Errorf("%s: entry %d of kind %s has no %s member", where, e.No, e.Kind, e.Kind)
	}
}

// checkRecords fails for two records of one list in a fixture value that
// have the same identity, and for a conversation entry without the member of
// its kind: a view keys its rows by the identity and reads the member the
// kind names.
func checkRecords(t *testing.T, fixture string, v any) {
	t.Helper()
	walk(reflect.ValueOf(v), valueRoot(v), func(_ reflect.Type, _, path string, m reflect.Value) {
		where := fixture + ": " + path
		if e, ok := m.Interface().(ConversationEntry); ok {
			checkKindMember(t, where, e)
		}
		if m.Kind() != reflect.Slice {
			return
		}
		seen := map[string]bool{}
		for i := range m.Len() {
			if e, ok := m.Index(i).Interface().(ConversationEntry); ok {
				checkKindMember(t, where, e)
			}
			if id, ok := identity(m.Index(i)); ok {
				if seen[id] {
					t.Errorf("%s: two records have the identity %q", where, id)
				}
				seen[id] = true
			}
		}
	})
}

// TestFixturesCoverEveryNull checks that the event fixtures together hold
// every nullable member path of the event and block types as null at least
// once. A nullable member is a pointer member; an empty list or string is not
// a null. The records a fixture holds stay valid for the views: the records of
// a list have distinct identities, and a conversation entry sets the member
// of its kind.
func TestFixturesCoverEveryNull(t *testing.T) {
	seen := map[string]bool{}
	for _, p := range eventFixtures(t) {
		values := decodeEventFixture(t, p)
		nullPaths(values, seen)
		for _, v := range values {
			checkRecords(t, p, v)
		}
	}
	reported := map[string]bool{}
	roots := map[string]bool{}
	for _, e := range eventRoots() {
		roots[strings.ToLower(strings.TrimSuffix(e.Name(), "Event"))] = true
	}
	for _, line := range fieldPaths() {
		path, kind, _ := strings.Cut(line, " ")
		root, _, _ := strings.Cut(path, ".")
		if !roots[root] || !strings.HasPrefix(kind, "nullable ") {
			continue
		}
		if key := nullKey(path); !seen[key] && !reported[key] {
			reported[key] = true
			t.Errorf("no event fixture gives %s null", key)
		}
	}
}
