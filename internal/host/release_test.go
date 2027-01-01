package host

import (
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"

	externalassembly "github.com/wangzw/deepflow/internal/external/assembly"
)

// makefileList returns the entries of the one-line assignment name := ... in
// the repository's Makefile.
func makefileList(t *testing.T, makefile, name string) []string {
	t.Helper()
	re := regexp.MustCompile(`(?m)^` + name + ` :=[ \t]*(.*)$`)
	m := re.FindStringSubmatch(makefile)
	if m == nil {
		t.Fatalf("Makefile has no assignment %s := ...", name)
	}
	return strings.Fields(m[1])
}

// TestRequiredProgramsInRelease checks that what host requires of the program
// directory is what the release builds and verifies.
func TestRequiredProgramsInRelease(t *testing.T) {
	raw, err := os.ReadFile("../../Makefile")
	if err != nil {
		t.Fatal(err)
	}
	makefile := string(raw)
	goPrograms := makefileList(t, makefile, "DIST_PROGRAMS")
	bundled := makefileList(t, makefile, "DIST_BUNDLED")
	files := makefileList(t, makefile, "DIST_FILES")

	for _, name := range requiredProgramPaths() {
		if !slices.Contains(goPrograms, name) && !slices.Contains(bundled, name) {
			t.Errorf("host requires %s, which is in neither DIST_PROGRAMS nor DIST_BUNDLED", name)
		}
	}
	for _, cli := range externalassembly.ForgeCLINames() {
		if name := "bin/" + cli; !slices.Contains(bundled, name) {
			t.Errorf("a forge's command-line wrapper %s is not in DIST_BUNDLED", name)
		}
	}
	for _, name := range requiredDataFiles {
		if !slices.Contains(files, name) {
			t.Errorf("host requires %s, which is not in DIST_FILES", name)
		}
	}
	for _, name := range goPrograms {
		if strings.HasPrefix(name, "bin/") && !slices.Contains(requiredPrograms, name) {
			t.Errorf("DIST_PROGRAMS has %s, which host does not require", name)
		}
	}
}
