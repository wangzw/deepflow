package claudecode

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

// sample is one entry of testdata/manifest.json.
type sample struct {
	File        string         `json:"file"`
	CommandLine []string       `json:"command_line"`
	Actions     []sampleAction `json:"stdin_and_signals"`
	Exit        sampleExit     `json:"exit"`
	StdoutLines int            `json:"stdout_lines"`
}

// sampleAction is a write to standard input, its close or a signal.
// AfterStdoutLine is the zero-based index of the last stdout line printed
// before the action, -1 when none was.
type sampleAction struct {
	AfterStdoutLine int    `json:"after_stdout_line"`
	Action          string `json:"action"`
	Kind            string `json:"kind"`
	Bytes           string `json:"bytes"`
	Signal          string `json:"signal"`
}

const (
	actionWrite  = "write"
	actionClose  = "close"
	actionSignal = "signal"

	writeMessage   = "message"
	writeMalformed = "malformed"
	writeInterrupt = "interrupt"
)

// Malformed reports a write that deliberately broke the line framing or the
// message shape.
func (a sampleAction) Malformed() bool { return a.Kind == writeMalformed }

type sampleExit struct {
	Code  *int   `json:"code"`
	Cause string `json:"cause"`
}

func loadManifest(t *testing.T) []sample {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("testdata", "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	var m struct {
		Files []sample `json:"files"`
	}
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	return m.Files
}

func sampleEntry(t *testing.T, file string) sample {
	t.Helper()
	for _, s := range loadManifest(t) {
		if s.File == file {
			return s
		}
	}
	t.Fatalf("%s is not in the manifest", file)
	return sample{}
}

// sampleLines returns the stdout lines of a sample file without their
// newlines.
func sampleLines(t *testing.T, file string) [][]byte {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("testdata", file))
	if err != nil {
		t.Fatal(err)
	}
	if len(raw) > 0 && raw[len(raw)-1] != '\n' {
		t.Fatalf("%s does not end in a newline", file)
	}
	return bytes.Split(bytes.TrimSuffix(raw, []byte("\n")), []byte("\n"))
}

func sampleFiles(t *testing.T) []string {
	t.Helper()
	files, err := filepath.Glob(filepath.Join("testdata", "*.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	for i, f := range files {
		files[i] = filepath.Base(f)
	}
	slices.Sort(files)
	return files
}

// TestManifestCoversSamples checks that the manifest and the sample files
// match one to one and that each entry's stdout line count is right.
func TestManifestCoversSamples(t *testing.T) {
	entries := loadManifest(t)
	listed := map[string]bool{}
	for _, s := range entries {
		if listed[s.File] {
			t.Errorf("%s is listed twice", s.File)
		}
		listed[s.File] = true
		if got := len(sampleLines(t, s.File)); got != s.StdoutLines {
			t.Errorf("%s has %d lines, manifest says %d", s.File, got, s.StdoutLines)
		}
		if s.Exit.Code == nil {
			t.Errorf("%s has no exit code", s.File)
		}
		for i, a := range s.Actions {
			if !slices.Contains([]string{actionWrite, actionClose, actionSignal}, a.Action) {
				t.Errorf("%s action %d: unknown action %q", s.File, i, a.Action)
			}
			if a.Action == actionWrite && !slices.Contains([]string{writeMessage, writeMalformed, writeInterrupt}, a.Kind) {
				t.Errorf("%s action %d: unknown write kind %q", s.File, i, a.Kind)
			}
			if a.AfterStdoutLine < -1 || a.AfterStdoutLine >= s.StdoutLines {
				t.Errorf("%s action %d: after_stdout_line %d outside the %d lines", s.File, i, a.AfterStdoutLine, s.StdoutLines)
			}
		}
	}
	files := sampleFiles(t)
	for _, f := range files {
		if !listed[f] {
			t.Errorf("%s is not in the manifest", f)
		}
	}
	if len(files) != len(entries) {
		t.Errorf("%d sample files, %d manifest entries", len(files), len(entries))
	}

	var malformed []string
	for _, s := range entries {
		if slices.ContainsFunc(s.Actions, sampleAction.Malformed) {
			malformed = append(malformed, s.File)
		}
	}
	slices.Sort(malformed)
	want := []string{
		"stdin-partial-line-mid-turn-then-close.jsonl",
		"stdin-partial-line-then-full-line.jsonl",
		"stdin-unparsable-line.jsonl",
		"stdin-wrong-shape-object.jsonl",
	}
	if !slices.Equal(malformed, want) {
		t.Errorf("samples with a malformed write = %q, want %q", malformed, want)
	}
	for _, f := range want {
		if a := sampleEntry(t, f).Actions; len(a) == 0 || a[0].Action != actionWrite || a[0].Kind != writeMessage {
			t.Errorf("%s does not start with a well-formed first input", f)
		}
	}
}
