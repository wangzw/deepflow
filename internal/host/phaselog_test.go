package host

import (
	"bytes"
	"context"
	"fmt"
	"io/fs"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/log"
)

// phaseNames returns "<phase> <module>" of each phase record and fails the
// test where a record has no elapsed time.
func phaseNames(t *testing.T, records []map[string]any) []string {
	t.Helper()
	out := make([]string, 0, len(records))
	for _, r := range records {
		if _, err := time.ParseDuration(fmt.Sprint(r["elapsed"])); err != nil {
			t.Errorf("a phase record has no elapsed time: %v", r)
		}
		out = append(out, fmt.Sprint(r["phase"], " ", r["phase-module"]))
	}
	return out
}

// TestPhaseRecordsFollowDrive checks that a start and stop write one record
// per module callback in the order the drive called them, through the service
// log until the log module's Close begins and to stderr from then on.
func TestPhaseRecordsFollowDrive(t *testing.T) {
	cfg := asmConfig(t)
	var stderr bytes.Buffer
	_, tr := orderStart(t, cfg, serveEntries(newAsmVerifier()), &stderr)
	logged := asmHostRecords(t, cfg, msgPhaseEnded)
	late := asmRecords(t, stderr.String(), msgPhaseEnded)
	for _, r := range append(slices.Clone(logged), late...) {
		if _, failed := r["error"]; failed {
			t.Errorf("a phase record of a healthy start has an error: %v", r)
		}
	}
	want := slices.DeleteFunc(slices.Clone(tr.events), func(e string) bool { return e == "Open "+orderListeners })
	got := append(phaseNames(t, logged), phaseNames(t, late)...)
	if !slices.Equal(got, want) {
		t.Errorf("phase records:\n%s\nwant the callbacks:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	if names := phaseNames(t, late); len(names) == 0 || names[0] != "Close "+log.ModuleName {
		t.Errorf("phase records on stderr %v, want those from the Close of %s on", names, log.ModuleName)
	}
}

// TestPhaseRecordOfFailure checks that a failed callback gets one record with
// the class of its failure, and that no phase record carries a configured
// path, not even when the failure's text names one.
func TestPhaseRecordOfFailure(t *testing.T) {
	const failing = "asmtest.failing"
	for _, c := range []struct {
		name, class string
		fail        func(dir string) error
	}{
		{"error", phaseFailed, func(dir string) error { return fmt.Errorf("asmtest: reading %s: %w", dir, fs.ErrPermission) }},
		{"panic", phasePanicked, func(dir string) error { panic("asmtest: reading " + dir) }},
	} {
		t.Run(c.name, func(t *testing.T) {
			cfg := asmConfig(t)
			a, err := asmAssemble(t, cfg, asmEntry("asmtest-failing", core.Module{
				Name: failing,
				Init: func(context.Context, *core.Registry, any) error { return c.fail(cfg.Paths.DataDir) },
			}))
			if err != nil {
				t.Fatalf("building the assembly: %v", err)
			}
			var stderr bytes.Buffer
			a.stderr = &stderr
			if err := a.drive(t.Context(), core.StageStart, func(context.Context, *core.Registry) error { return nil }); err == nil {
				t.Fatal("the start with a failing Init succeeded")
			}
			p := cfg.Paths
			paths := []string{p.DataDir, p.ProgramDir, p.ServiceDir, p.MemoryRoot, p.ClaudeConfigDir, p.CredentialsDir, p.KnownHosts, p.EncryptionKeyFile}
			var ended []string
			for _, r := range append(asmHostRecords(t, cfg, msgPhaseEnded), asmRecords(t, stderr.String(), msgPhaseEnded)...) {
				if r["phase-module"] == failing {
					ended = append(ended, fmt.Sprint(r["phase"], " ", r["error"]))
				}
				for _, path := range paths {
					if strings.Contains(fmt.Sprint(r), path) {
						t.Errorf("a phase record carries the configured path %s: %v", path, r)
					}
				}
			}
			if want := []string{"Init " + c.class}; !slices.Equal(ended, want) {
				t.Errorf("phase records of %s: %v, want %v", failing, ended, want)
			}
		})
	}
}
