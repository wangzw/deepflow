package main

import (
	"bytes"
	"debug/elf"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/agent/results"
)

const (
	validResult   = `{"kind":"assistant.reply","replies":[{"to":"user","text":"hello"}]}`
	expectAnyone  = `{"kinds":["assistant.reply"]}`
	expectOther   = `{"kinds":["architect.reply_only"]}`
	expectBadJSON = `{"kinds":[]}`
)

// runDir writes the given files (empty content means no file) into a new
// directory and returns it.
func runDir(t *testing.T, expect, result string) string {
	t.Helper()
	dir := t.TempDir()
	if expect != "" {
		if err := os.WriteFile(filepath.Join(dir, results.ExpectFile), []byte(expect), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if result != "" {
		if err := os.WriteFile(filepath.Join(dir, results.ResultFile), []byte(result), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

func invoke(args []string, dir string) (code int, stdout, stderr string) {
	getenv := func(name string) string {
		if name == results.RunDirEnv {
			return dir
		}
		return ""
	}
	var out, errOut bytes.Buffer
	code = run(args, getenv, &out, &errOut)
	return code, out.String(), errOut.String()
}

func TestCheckResultExitCodes(t *testing.T) {
	tests := []struct {
		name       string
		args       []string
		dir        string
		code       int
		stdout     string
		stderrHas  []string
		stderrNone bool
	}{
		{name: "valid", dir: runDir(t, expectAnyone, validResult), code: results.ExitValid, stdout: "ok assistant.reply\n", stderrNone: true},
		{
			name: "missing required field", dir: runDir(t, expectAnyone, `{"kind":"assistant.reply"}`),
			code: results.ExitInvalid, stderrHas: []string{"replies"},
		},
		{
			name: "wrong type and unknown field", dir: runDir(t, expectAnyone, `{"kind":"assistant.reply","replies":[{"to":1,"text":"x","extra":true}]}`),
			code: results.ExitInvalid, stderrHas: []string{"/replies/0/to: ", "/replies/0/extra: "},
		},
		{
			name: "kind not allowed", dir: runDir(t, expectOther, validResult),
			code: results.ExitInvalid, stderrHas: []string{"/kind: ", "not allowed", "architect.reply_only"},
		},
		{name: "not JSON", dir: runDir(t, expectAnyone, `{"kind":`), code: results.ExitInvalid, stderrHas: []string{"/: "}},
		{name: "empty result", dir: runDir(t, expectAnyone, " \n"), code: results.ExitInvalid, stderrHas: []string{"/: "}},
		{name: "result missing", dir: runDir(t, expectAnyone, ""), code: results.ExitInvalid, stderrHas: []string{"/: the result file result.json does not exist"}},
		{name: "variable unset", dir: "", code: results.ExitCannotCheck, stderrHas: []string{results.RunDirEnv + " is not set"}},
		{name: "run directory missing", dir: filepath.Join(t.TempDir(), "absent"), code: results.ExitCannotCheck, stderrHas: []string{"run directory"}},
		{name: "expect missing", dir: runDir(t, "", validResult), code: results.ExitCannotCheck, stderrHas: []string{"expect.json cannot be read"}},
		{name: "expect invalid", dir: runDir(t, expectBadJSON, validResult), code: results.ExitCannotCheck, stderrHas: []string{"expect.json"}},
		{name: "expect not JSON", dir: runDir(t, "kinds", validResult), code: results.ExitCannotCheck, stderrHas: []string{"expect.json"}},
		{name: "help", args: []string{"--help"}, code: results.ExitValid, stdout: usage, stderrNone: true},
		{name: "short help", args: []string{"-h"}, code: results.ExitValid, stdout: usage, stderrNone: true},
		{name: "argument", args: []string{"x"}, dir: runDir(t, expectAnyone, validResult), code: results.ExitCannotCheck, stderrHas: []string{"takes no arguments"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			code, stdout, stderr := invoke(tt.args, tt.dir)
			if code != tt.code {
				t.Fatalf("exit code = %d, want %d; stderr: %s", code, tt.code, stderr)
			}
			if stdout != tt.stdout {
				t.Errorf("stdout = %q, want %q", stdout, tt.stdout)
			}
			if tt.stderrNone && stderr != "" {
				t.Errorf("stderr = %q, want empty", stderr)
			}
			for _, want := range tt.stderrHas {
				if !strings.Contains(stderr, want) {
					t.Errorf("stderr %q lacks %q", stderr, want)
				}
			}
			if code == results.ExitInvalid {
				for _, line := range strings.Split(strings.TrimSuffix(stderr, "\n"), "\n") {
					if !strings.Contains(line, ": ") {
						t.Errorf("problem line %q is not <path>: <message>", line)
					}
				}
			}
		})
	}
}

func TestCheckResultStaticBuild(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("the shipped program is a static Linux executable; this host is " + runtime.GOOS)
	}
	bin := filepath.Join(t.TempDir(), "deepflow-check-result")
	build := exec.Command("go", "build", "-trimpath", "-o", bin, ".")
	build.Env = append(os.Environ(), "CGO_ENABLED=0", "GOOS=linux")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("go build: %v\n%s", err, out)
	}
	f, err := elf.Open(bin)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	for _, p := range f.Progs {
		if p.Type == elf.PT_INTERP {
			t.Error("the program has a PT_INTERP segment: it is not static")
		}
	}
	if libs, err := f.ImportedLibraries(); err != nil || len(libs) > 0 {
		t.Errorf("needed libraries = %v (err %v), want none", libs, err)
	}
	if s := f.Section(".dynamic"); s != nil {
		t.Error("the program has a .dynamic section")
	}

	for _, c := range []struct {
		name   string
		result string
		code   int
		stdout string
	}{
		{"valid", validResult, results.ExitValid, "ok assistant.reply\n"},
		{"invalid", `{"kind":"assistant.reply"}`, results.ExitInvalid, ""},
	} {
		dir := runDir(t, expectAnyone, c.result)
		cmd := exec.Command(bin)
		cmd.Env = []string{results.RunDirEnv + "=" + dir}
		var stdout bytes.Buffer
		cmd.Stdout = &stdout
		err := cmd.Run()
		code := 0
		var ee *exec.ExitError
		if errors.As(err, &ee) {
			code = ee.ExitCode()
		} else if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if code != c.code || stdout.String() != c.stdout {
			t.Errorf("%s: exit %d stdout %q, want exit %d stdout %q", c.name, code, stdout.String(), c.code, c.stdout)
		}
	}
}

// TestCheckResultDependencies lists what the command must not link. It runs
// in the sandbox, where speed's configuration and logging stack changes none
// of its behaviour and only makes the binary larger. Dropping that stack
// entirely needs internal/base/ids to stop importing speed's event package,
// which is done separately. Third-party packages are not listed, so the test
// does not change whenever a dependency moves.
func TestCheckResultDependencies(t *testing.T) {
	out, err := exec.Command("go", "list", "-deps", "-f", "{{if not .Standard}}{{.ImportPath}}{{end}}", ".").Output()
	if err != nil {
		t.Fatalf("go list: %v", err)
	}
	const module = "github.com/wangzw/deepflow/"
	const speed = "github.com/vislake/speed/pkg/"
	allowedInternal := func(pkg string) bool {
		return pkg == module+"internal/agent" ||
			pkg == module+"internal/agent/results" ||
			strings.HasPrefix(pkg, module+"internal/agent/results/") ||
			strings.HasPrefix(pkg, module+"internal/base/")
	}
	forbiddenPrefixes := []string{
		"gorm.io/",
		"github.com/mattn/go-sqlite3",
		"github.com/glebarez/",
		"modernc.org/sqlite",
		speed + "db",
		speed + "http",
		speed + "mcp",
		speed + "sandbox",
		speed + "credential",
	}
	for _, pkg := range strings.Fields(string(out)) {
		if strings.HasPrefix(pkg, module+"internal/") && !allowedInternal(pkg) {
			t.Errorf("the command depends on %s, an internal package outside agent/results, agent and base", pkg)
		}
		for _, prefix := range forbiddenPrefixes {
			if strings.HasPrefix(pkg, prefix) {
				t.Errorf("the command depends on %s, which it must not link", pkg)
			}
		}
	}
}
