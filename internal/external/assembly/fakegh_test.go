package assembly_test

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// ghTokenFileEnv names the file whose content the fake gh prints as the token
// of github.com. A test logs gh in and out by writing and removing that file,
// never the executable.
const ghTokenFileEnv = "DEEPFLOW_TEST_GH_TOKEN_FILE"

// TestMain runs the package's tests, or is the fake gh when the test binary
// starts through a link named gh.
func TestMain(m *testing.M) {
	if filepath.Base(os.Args[0]) == "gh" {
		os.Exit(fakeGH(os.Args[1:]))
	}
	os.Exit(m.Run())
}

// fakeGH answers "auth token --hostname github.com" with the content of the
// token file, or exits 1 as gh does when no one is logged in; other arguments
// exit 2.
func fakeGH(args []string) int {
	if !slices.Equal(args, []string{"auth", "token", "--hostname", "github.com"}) {
		fmt.Fprintln(os.Stderr, "fake gh: unsupported arguments")
		return 2
	}
	token, err := os.ReadFile(os.Getenv(ghTokenFileEnv))
	if err != nil {
		fmt.Fprintln(os.Stderr, "no oauth token found for github.com")
		return 1
	}
	if _, err = os.Stdout.Write(token); err != nil {
		return 1
	}
	return 0
}

// installFakeGH makes a directory holding only a link named gh to the test
// binary the whole PATH and returns the token file the fake gh reads, which
// does not exist yet.
func installFakeGH(t *testing.T) string {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("locate the test binary: %v", err)
	}
	bin := t.TempDir()
	if err = os.Symlink(exe, filepath.Join(bin, "gh")); err != nil {
		t.Fatalf("link the fake gh: %v", err)
	}
	t.Setenv("PATH", bin)
	// A race-enabled binary otherwise sleeps a second on exit, on every gh run.
	t.Setenv("GORACE", strings.TrimSpace(os.Getenv("GORACE")+" atexit_sleep_ms=0"))
	file := filepath.Join(t.TempDir(), "gh-token")
	t.Setenv(ghTokenFileEnv, file)
	return file
}
