package host

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func runMain(t *testing.T, args ...string) (code int, stdout, stderr string) {
	t.Helper()
	var out, errOut bytes.Buffer
	code = Main(context.Background(), args, &out, &errOut)
	return code, out.String(), errOut.String()
}

// TestCommandLine runs the command line in process.
func TestCommandLine(t *testing.T) {
	t.Run("version prints one line", func(t *testing.T) {
		old := readBuildInfo
		readBuildInfo = func() (buildInfo, bool) { return buildInfo{moduleVersion: "v1.2.3"}, true }
		t.Cleanup(func() { readBuildInfo = old })
		code, out, errOut := runMain(t, "version")
		if code != 0 || out != "deepflow v1.2.3\n" || errOut != "" {
			t.Fatalf("got code %d, stdout %q, stderr %q", code, out, errOut)
		}
	})

	t.Run("help lists the commands", func(t *testing.T) {
		for _, args := range [][]string{{"--help"}, {"help"}} {
			code, out, errOut := runMain(t, args...)
			if code != 0 || errOut != "" {
				t.Fatalf("%v: code %d, stderr %q", args, code, errOut)
			}
			if !strings.Contains(out, "serve") || !strings.Contains(out, "version") {
				t.Errorf("%v: help lacks a command:\n%s", args, out)
			}
		}
	})

	t.Run("usage errors exit 2", func(t *testing.T) {
		for _, args := range [][]string{
			nil,
			{"bogus"},
			{"completion"},
			{"completion", "bash"},
			{"serve", "extra"},
			{"serve", "--bogus"},
			{"serve", "--config", ""},
			{"serve", "--config="},
			{"version", "extra"},
		} {
			code, out, errOut := runMain(t, args...)
			if code != 2 {
				t.Errorf("%q: code %d, want 2 (stderr %q)", args, code, errOut)
			}
			if out != "" || errOut == "" {
				t.Errorf("%q: stdout %q, stderr %q; want a reason on stderr only", args, out, errOut)
			}
		}
		_, _, errOut := runMain(t)
		if !strings.Contains(errOut, "serve") || !strings.Contains(errOut, "version") {
			t.Errorf("no command: stderr lacks the usage:\n%s", errOut)
		}
		_, _, errOut = runMain(t, "serve", "--bogus")
		if !strings.Contains(errOut, "--bogus") || !strings.Contains(errOut, "--config") {
			t.Errorf("unknown flag: stderr lacks the reason or the usage:\n%s", errOut)
		}
	})

	t.Run("missing file", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "missing.yaml")
		code, out, errOut := runMain(t, "serve", "--config", path)
		if code != 1 || out != "" || !strings.Contains(errOut, path) {
			t.Fatalf("got code %d, stdout %q, stderr %q", code, out, errOut)
		}
	})

	t.Run("every problem is listed", func(t *testing.T) {
		p := prepareHost(t)
		setting(p.tree, keyLogLevel, "verbose")
		setting(p.tree, keyDataDir, "relative/data")
		path := writeConfig(t, document(t, p.tree))
		code, out, errOut := runMain(t, "serve", "--config", path)
		if code != 1 || out != "" {
			t.Fatalf("got code %d, stdout %q", code, out)
		}
		for _, want := range []string{path, keyLogLevel + ": verbose", keyDataDir + ": relative/data"} {
			if !strings.Contains(errOut, want) {
				t.Errorf("stderr lacks %q:\n%s", want, errOut)
			}
		}
		if n := strings.Count(errOut, "\n"); n != 3 {
			t.Errorf("stderr has %d lines, want the file line and two problems:\n%s", n, errOut)
		}
	})

	t.Run("valid file reaches the service", func(t *testing.T) {
		p := prepareHost(t)
		setting(p.tree, keyListenAddress, "192.0.2.1:7400")
		path := writeConfig(t, document(t, p.tree))
		code, out, errOut := runMain(t, "serve", "--config", path)
		if code != 1 || out != "" || !strings.Contains(errOut, keyListenAddress+" 192.0.2.1:7400") {
			t.Fatalf("got code %d, stdout %q, stderr %q", code, out, errOut)
		}
	})

	t.Run("default file is under the home directory", func(t *testing.T) {
		home := t.TempDir()
		t.Setenv("HOME", home)
		code, _, errOut := runMain(t, "serve")
		want := filepath.Join(home, ".config", "deepflow", "config.yaml")
		if code != 1 || !strings.Contains(errOut, want) {
			t.Fatalf("got code %d, stderr %q, want the file %s named", code, errOut, want)
		}
	})

	t.Run("unknown home directory", func(t *testing.T) {
		t.Setenv("HOME", "")
		if _, err := os.UserHomeDir(); err == nil {
			t.Skip("the home directory is known without HOME")
		}
		code, _, errOut := runMain(t, "serve")
		if code != 1 || !strings.Contains(errOut, "home directory") {
			t.Fatalf("got code %d, stderr %q", code, errOut)
		}
	})
}
