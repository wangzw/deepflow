package main

import (
	"bytes"
	"debug/buildinfo"
	"debug/elf"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/stepkit"
)

func TestStepBinaryListsSubcommands(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("the step program is built for linux only")
	}
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	bin := filepath.Join(t.TempDir(), "deepflow-step")
	build := exec.Command("make", "-C", root, "build-step", "STEP_OUT="+bin)
	if out, buildErr := build.CombinedOutput(); buildErr != nil {
		t.Fatalf("make build-step: %v\n%s", buildErr, out)
	}

	f, err := elf.Open(bin)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	for _, p := range f.Progs {
		if p.Type == elf.PT_INTERP {
			t.Errorf("the program has an interpreter segment: it is not statically linked")
		}
	}
	libs, err := f.ImportedLibraries()
	if err != nil {
		t.Fatal(err)
	}
	if len(libs) != 0 {
		t.Errorf("the program needs libraries %v", libs)
	}
	info, err := buildinfo.ReadFile(bin)
	if err != nil {
		t.Fatal(err)
	}
	cgo := ""
	for _, s := range info.Settings {
		if s.Key == "CGO_ENABLED" {
			cgo = s.Value
		}
	}
	if cgo != "0" {
		t.Errorf("build information records CGO_ENABLED=%q, want 0", cgo)
	}

	run := func(args ...string) (int, string, string) {
		t.Helper()
		var stdout, stderr bytes.Buffer
		cmd := exec.Command(bin, args...)
		cmd.Stdout, cmd.Stderr = &stdout, &stderr
		cmd.Env = []string{"PATH=" + os.Getenv("PATH")}
		err := cmd.Run()
		code := 0
		if err != nil {
			var exitErr *exec.ExitError
			if !errors.As(err, &exitErr) {
				t.Fatalf("run %v: %v", args, err)
			}
			code = exitErr.ExitCode()
		}
		return code, stdout.String(), stderr.String()
	}

	if code, stdout, stderr := run("list"); code != int(stepkit.ExitOK) || stdout != "" {
		t.Errorf("list: code %d, stdout %q, stderr %q; want 0 and empty output", code, stdout, stderr)
	}
	if code, stdout, stderr := run("--help"); code != int(stepkit.ExitOK) || !strings.Contains(stdout+stderr, "list") {
		t.Errorf("--help: code %d, stdout %q, stderr %q; want 0 naming list", code, stdout, stderr)
	}
	code, _, stderr := run("no-such-step")
	if code != int(stepkit.ExitStepError) || strings.TrimSpace(stderr) == "" {
		t.Errorf("unknown subcommand: code %d, stderr %q; want %d and a message", code, stderr, stepkit.ExitStepError)
	}
}
