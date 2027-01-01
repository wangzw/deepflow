package host

import (
	"bytes"
	"context"
	"errors"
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
// log until the log module's Close begins, and that a normal run writes
// nothing to stderr.
func TestPhaseRecordsFollowDrive(t *testing.T) {
	cfg := asmConfig(t)
	var stderr bytes.Buffer
	_, tr := orderStart(t, cfg, serveEntries(newAsmVerifier()), &stderr)
	logged := asmHostRecords(t, cfg, msgPhaseEnded)
	for _, r := range logged {
		if _, failed := r["error"]; failed {
			t.Errorf("a phase record of a healthy start has an error: %v", r)
		}
	}
	events := slices.DeleteFunc(slices.Clone(tr.events), func(e string) bool { return e == "Open "+orderListeners })
	end := slices.Index(events, "Close "+log.ModuleName)
	if end < 0 {
		t.Fatalf("the drive never closed %s: %v", log.ModuleName, events)
	}
	want, got := events[:end], phaseNames(t, logged)
	if !slices.Equal(got, want) {
		t.Errorf("phase records:\n%s\nwant the callbacks before the Close of %s:\n%s", strings.Join(got, "\n"), log.ModuleName, strings.Join(want, "\n"))
	}
	if stderr.Len() != 0 {
		t.Errorf("stderr of a normal run:\n%s", stderr.String())
	}
}

// TestPhaseRecordsAfterLogClose checks that records still held when the log
// module's Close has begun go to the writer only when one of them records a
// failure, and are dropped otherwise.
func TestPhaseRecordsAfterLogClose(t *testing.T) {
	ended := func(module string, phase core.Phase, err error) core.PhaseEvent {
		return core.PhaseEvent{Module: module, Phase: phase, Done: true, Err: err}
	}
	run := func(events ...core.PhaseEvent) string {
		p := &phaseLog{reg: core.New()}
		p.observe(core.PhaseEvent{Module: log.ModuleName, Phase: core.PhaseClose})
		for _, e := range events {
			p.observe(e)
		}
		var w bytes.Buffer
		p.flush(&w)
		return w.String()
	}
	t.Run("healthy", func(t *testing.T) {
		text := run(ended(log.ModuleName, core.PhaseClose, nil), ended("asmtest.late", core.PhaseClose, nil))
		if text != "" {
			t.Errorf("records of healthy phases after the Close of %s were written:\n%s", log.ModuleName, text)
		}
	})
	t.Run("failure", func(t *testing.T) {
		text := run(ended(log.ModuleName, core.PhaseClose, nil), ended("asmtest.late", core.PhaseClose, errors.New("asmtest: closing")))
		records := asmRecords(t, text, msgPhaseEnded)
		if len(records) != 2 {
			t.Fatalf("records written after a failure after the Close of %s:\n%s", log.ModuleName, text)
		}
		if last := records[1]; last["phase-module"] != "asmtest.late" || last["error"] != phaseFailed {
			t.Errorf("the failing phase is recorded as %v, want module asmtest.late with class %s", last, phaseFailed)
		}
	})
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
