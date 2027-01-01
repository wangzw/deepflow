package dashboard

import (
	"maps"
	"slices"
	"strings"
	"testing"
)

// frontendAPIPaths returns the string literals of a module that start with
// /api/, sorted and without repeats.
func frontendAPIPaths(toks []jsToken) []string {
	var paths []string
	for _, t := range toks {
		if t.kind == 's' && strings.HasPrefix(t.text, "/api/") {
			paths = append(paths, t.text)
		}
	}
	slices.Sort(paths)
	return slices.Compact(paths)
}

// TestFrontendPathsMatchRoutes checks that the paths the page requests are
// the route constants under the API root, with :id written as in the
// constants, and that no other module of web/ names a path under /api/.
func TestFrontendPathsMatchRoutes(t *testing.T) {
	root := "/" + APIPrefix + "/" + APIVersion
	want := map[string][]string{
		"skeleton/api.js":        {root + PathConversations, root + PathConversationMessages, root + PathConversationDiscard},
		"skeleton/connection.js": {root + PathStream},
	}
	mods, problems := readFrontend(staticAssets().base)
	for _, p := range problems {
		t.Error(p)
	}
	for _, name := range slices.Sorted(maps.Keys(want)) {
		if mods[name] == nil {
			t.Errorf("web/%s is missing", name)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(mods)) {
		got, paths := frontendAPIPaths(mods[name].tokens), slices.Sorted(slices.Values(want[name]))
		if !slices.Equal(got, paths) {
			t.Errorf("web/%s names the paths %q, want %q", name, got, paths)
		}
	}
}
