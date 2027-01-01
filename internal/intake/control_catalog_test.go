package intake

import (
	"maps"
	"slices"
	"strings"
	"testing"
)

// TestControlCatalogWellFormed checks that the catalogue holds the 26
// controls with unique well-formed IDs, names and paths, and exactly the six
// that cannot be undone.
func TestControlCatalogWellFormed(t *testing.T) {
	if len(controlCatalog) != 26 {
		t.Fatalf("catalogue has %d entries, want 26", len(controlCatalog))
	}
	seenIDs := map[string]bool{}
	names := map[string]bool{}
	paths := map[string]bool{}
	irreversible := map[string]bool{}
	for _, s := range controlCatalog {
		if !toolID.MatchString(s.ID) || !strings.HasPrefix(s.ID, "control_") {
			t.Errorf("id %q is not a control tool id", s.ID)
		}
		if seenIDs[s.ID] {
			t.Errorf("id %q repeats", s.ID)
		}
		seenIDs[s.ID] = true
		if strings.TrimSpace(s.BriefName) == "" {
			t.Errorf("id %q has a blank brief name", s.ID)
		}
		if names[s.BriefName] {
			t.Errorf("brief name %q repeats", s.BriefName)
		}
		names[s.BriefName] = true
		p := controlPath(s.ID)
		if paths[p] {
			t.Errorf("path %q repeats", p)
		}
		paths[p] = true
		if !s.Undoable {
			irreversible[s.BriefName] = true
		}
		if got, ok := controlByID(s.ID); !ok || got != s {
			t.Errorf("controlByID(%q) = %+v, %v", s.ID, got, ok)
		}
	}
	want := []string{
		"cancel a unit",
		"delete a ledger event",
		"discard a session",
		"take a unit off the merge train",
		"terminate a run",
		"withdraw a requirement",
	}
	if got := slices.Sorted(maps.Keys(irreversible)); !slices.Equal(got, want) {
		t.Errorf("cannot be undone: %q, want %q", got, want)
	}
	if got := controlPath(controlIDRegisterProject); got != "/api/tools/intake/control/register_project" {
		t.Errorf("path of %s = %q", controlIDRegisterProject, got)
	}
	if _, ok := controlByID("control_unknown"); ok {
		t.Error("controlByID found an unknown id")
	}
}
