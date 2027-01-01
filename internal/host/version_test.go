package host

import "testing"

// TestVersionString reads the version through the build information seam.
func TestVersionString(t *testing.T) {
	cases := []struct {
		name string
		info buildInfo
		ok   bool
		want string
	}{
		{"module version", buildInfo{moduleVersion: "v0.0.0-20270101-abc", revision: "abc"}, true, "v0.0.0-20270101-abc"},
		{"devel module uses the revision", buildInfo{moduleVersion: "(devel)", revision: "abc123"}, true, "abc123"},
		{"empty module uses the revision", buildInfo{revision: "abc123"}, true, "abc123"},
		{"neither", buildInfo{moduleVersion: "(devel)"}, true, "devel"},
		{"no build information", buildInfo{}, false, "devel"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			old := readBuildInfo
			readBuildInfo = func() (buildInfo, bool) { return tc.info, tc.ok }
			t.Cleanup(func() { readBuildInfo = old })
			if got := Version(); got != tc.want {
				t.Errorf("Version() = %q, want %q", got, tc.want)
			}
		})
	}
}
