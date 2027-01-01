package steps

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/wangzw/deepflow/internal/stepkit"
)

// sampleDocument returns a document of step n with outcome o (and reason for
// OutcomeError) whose result fields are all set where the outcome has them.
func sampleDocument(n Name, o Outcome, reason Reason) Document {
	d := Document{Schema: 1, Step: n, Outcome: o, Build: "b-1"}
	if o == OutcomeError {
		d.Reason, d.Detail = reason, "what went wrong: <a & b>"
		if reason != ReasonCommandNotRun && reason != ReasonCommandKilled {
			return d
		}
	}
	conflict := &Conflict{
		Order: "order3", Source: commitE, Subject: "Change a", PathsTotal: 2,
		Paths: []ConflictPath{{Path: "a.txt", Stages: "123", Kind: "content"}, {Path: "d/ü b.txt", Stages: "13", Kind: "deleted-on-base"}},
	}
	switch n {
	case Fetch:
		d.Fetch = &FetchResult{Ref: "refs/remotes/origin/main", Commit: commitA, Previous: commitB, Changed: true}
	case Replay:
		r := &ReplayResult{Base: commitA, Range: CommitRange{Start: commitB, End: commitC}}
		switch o {
		case OutcomeOK:
			r.Tip, r.Order = commitD, "order2"
			r.Replayed = []ReplayedCommit{{Role: "approved", Source: commitC, Commit: commitD, Merge: true}, {Role: "fix", Source: commitE, Commit: commitD, Empty: true}}
			r.ReplayedTotal = 2
			r.Dropped, r.DroppedTotal = []DroppedCommit{{Source: commitB, Reason: "empty"}}, 1
			r.DroppedFixes, r.DroppedFixesTotal = []DroppedCommit{{Source: commitE, Reason: "empty"}}, 3
			r.Files = []string{"a.txt", "d/ü b.txt"}
			r.Ref = &RefUpdate{Name: BuildRef("b-1"), Old: commitA, New: commitD}
			r.Attempts = []Attempt{
				{Order: "order1", Outcome: "skipped", Reason: "fixed base differs from the base"},
				{Order: "order2", Outcome: "ok", Tip: commitD, ReplayedTotal: 2, DroppedTotal: 1, DroppedFixesTotal: 3},
			}
		case OutcomeConflict:
			r.Replayed, r.ReplayedTotal = []ReplayedCommit{{Role: "segment", Source: commitB, Commit: commitC}}, 1
			r.Conflict = conflict
			r.Attempts = []Attempt{{Order: "order2", Outcome: "conflict", Conflict: conflict}, {Order: "order3", Outcome: "conflict", Conflict: conflict}}
		case OutcomeNoChange:
			r.Tip, r.Order = commitA, "approved"
			r.Dropped, r.DroppedTotal = []DroppedCommit{{Source: commitC, Reason: "empty"}}, 1
		}
		d.Replay = r
	case BasicCheck:
		exit := map[Outcome]int{OutcomeOK: 0, OutcomeCheckFailed: 3}[o]
		switch reason {
		case ReasonCommandNotRun:
			exit = 127
		case ReasonCommandKilled:
			exit = 137
		}
		d.BasicCheck = &BasicCheckResult{CommandExit: exit, RecoveredPrevious: true}
	case Restore:
		d.Restore = &RestoreResult{Restored: true}
	case Push:
		d.Push = &PushResult{Branch: SegmentBranch("b-1"), Commit: commitD, AlreadyPresent: true}
	case Hold:
		d.Refs = &RefsResult{Ref: &RefUpdate{Name: FixedRef("e-1"), New: commitD}}
	case Drop:
		d.Refs = &RefsResult{Deleted: []string{BuildRef("b-1"), FixedRef("e-1")}, DeletedTotal: 2}
	case Sweep:
		d.Refs = &RefsResult{Deleted: []string{BuildRef("b-2")}, DeletedTotal: 1, KeptTotal: 4}
	}
	return d
}

// emitted writes d through the runner and returns the standard output and exit code.
func emitted(t *testing.T, d Document) ([]byte, int) {
	t.Helper()
	var stdout, stderr bytes.Buffer
	err := (&runner{stdout: &stdout, stderr: &stderr}).emit(d)
	if stderr.Len() != 0 {
		t.Fatalf("emit wrote to stderr: %q", stderr.String())
	}
	return stdout.Bytes(), int(stepkit.ExitCodeOf(err))
}

type noResultCase struct {
	name   string
	step   Name
	code   int
	stdout []byte
}

// TestDecodeResult checks that every document of the table goes through the writer and
// Decode unchanged with its outcome's exit code, and that Decode reads anything else as
// no result.
func TestDecodeResult(t *testing.T) {
	t.Parallel()
	wantCode := map[Outcome]int{OutcomeOK: 0, OutcomeError: 1, OutcomeConflict: 10, OutcomeNoChange: 11, OutcomeCheckFailed: 12}

	t.Run("table", func(t *testing.T) {
		t.Parallel()
		for _, n := range slices.Sorted(maps.Keys(columns)) {
			cols := columns[n]
			var docs []Document
			for _, o := range cols.outcomes {
				docs = append(docs, sampleDocument(n, o, ""))
			}
			for _, reason := range cols.reasons {
				docs = append(docs, sampleDocument(n, OutcomeError, reason))
			}
			for _, d := range docs {
				name := fmt.Sprintf("%s %s %s", n, d.Outcome, d.Reason)
				out, code := emitted(t, d)
				if code != wantCode[d.Outcome] {
					t.Errorf("%s: exit %d, want %d", name, code, wantCode[d.Outcome])
				}
				if !bytes.HasSuffix(out, []byte("}\n")) || bytes.Count(out, []byte("\n")) != 1 {
					t.Errorf("%s: output %q is not one JSON object and a newline", name, out)
				}
				got, err := Decode(n, code, out)
				if err != nil {
					t.Errorf("%s: %v\n%s", name, err, out)
					continue
				}
				if !reflect.DeepEqual(got, d) {
					t.Errorf("%s: decoded %+v\nwant %+v", name, got, d)
				}
				if d.Outcome == OutcomeError && !bytes.Contains(out, []byte("<a & b>")) {
					t.Errorf("%s: detail escaped in %s", name, out)
				}
			}
		}
	})

	t.Run("wire names", func(t *testing.T) {
		t.Parallel()
		out, _ := emitted(t, sampleDocument(Replay, OutcomeOK, ""))
		for _, key := range []string{
			`"schema":1`, `"step":"train-replay"`, `"range":{"start"`, `"replayed_total":2`, `"dropped_fixes":[`,
			`"dropped_fixes_total":3`, `"files":[`, `"ref":{"name":"refs/deepflow/train/build/b-1"`, `"attempts":[`,
		} {
			if !bytes.Contains(out, []byte(key)) {
				t.Errorf("%s lacks %s", out, key)
			}
		}
		var top map[string]any
		if err := json.Unmarshal(out, &top); err != nil {
			t.Fatal(err)
		}
		for _, key := range []string{"files_total", "reason", "detail", "fetch", "replay"} {
			if _, ok := top[key]; ok {
				t.Errorf("%s has the field %q", out, key)
			}
		}
		out, _ = emitted(t, sampleDocument(BasicCheck, OutcomeError, ReasonCommandKilled))
		for _, key := range []string{`"reason":"command-killed"`, `"command_exit":137`, `"recovered_previous":true`} {
			if !bytes.Contains(out, []byte(key)) {
				t.Errorf("%s lacks %s", out, key)
			}
		}
	})

	fetchOK, _ := emitted(t, sampleDocument(Fetch, OutcomeOK, ""))
	fetchUsage, _ := emitted(t, sampleDocument(Fetch, OutcomeError, ReasonUsage))
	replayConflict, _ := emitted(t, sampleDocument(Replay, OutcomeConflict, ""))
	killed, _ := emitted(t, sampleDocument(BasicCheck, OutcomeError, ReasonCommandKilled))
	replace := func(doc []byte, old, repl string) []byte {
		if !bytes.Contains(doc, []byte(old)) {
			t.Fatalf("%s lacks %s", doc, old)
		}
		return bytes.Replace(doc, []byte(old), []byte(repl), 1)
	}

	noResult := []noResultCase{
		{"empty stdout", Fetch, 0, nil},
		{"white space only", Fetch, 0, []byte(" \n\t\n")},
		{"partial document", Fetch, 0, fetchOK[:len(fetchOK)/2]},
		{"two documents", Fetch, 0, slices.Concat(fetchOK, fetchOK)},
		{"trailing text", Fetch, 0, slices.Concat(fetchOK, []byte("done\n"))},
		{"schema 2", Fetch, 0, replace(fetchOK, `"schema":1`, `"schema":2`)},
		{"no schema", Fetch, 0, replace(fetchOK, `"schema":1,`, ``)},
		{"another step's name", Push, 1, fetchUsage},
		{"outcome the exit code does not give", Replay, 0, replayConflict},
		{"error outcome with exit 0", Fetch, 0, fetchUsage},
		{"unknown reason", Fetch, 1, replace(fetchUsage, `"usage"`, `"nonsense"`)},
		{"reason of another step", Fetch, 1, replace(fetchUsage, `"usage"`, `"object-error"`)},
		{"unknown field", Fetch, 0, replace(fetchOK, `"schema":1`, `"schema":1,"extra":true`)},
		{"ok without its result", Fetch, 0, []byte(`{"schema":1,"step":"train-fetch","outcome":"ok","build":""}`)},
		{"plain error with a result", Fetch, 1, replace(fetchUsage, `"schema":1`, `"schema":1,"changed":true`)},
		{"ok with a reason", Fetch, 0, replace(fetchOK, `"schema":1`, `"schema":1,"reason":"usage"`)},
		{"killed without its result", BasicCheck, 1, []byte(`{"schema":1,"step":"train-basic-check","outcome":"error","build":"","reason":"command-killed"}`)},
		{"array", Fetch, 0, slices.Concat([]byte("["), fetchOK[:len(fetchOK)-1], []byte("]"))},
		{"null", Fetch, 0, []byte("null")},
		{"unknown step", "train-nope", 0, fetchOK},
	}
	for _, code := range []int{2, 10, 11, 12, 75, 126, 127, 128, 137, 255, -1} {
		noResult = append(noResult, noResultCase{fmt.Sprintf("exit %d", code), Fetch, code, fetchOK})
	}
	noResult = append(noResult,
		noResultCase{"exit 12 of a replay", Replay, 12, replayConflict},
		noResultCase{"exit 10 of a basic check", BasicCheck, 10, killed},
	)
	for _, c := range noResult {
		t.Run("no result "+c.name, func(t *testing.T) {
			t.Parallel()
			if d, err := Decode(c.step, c.code, c.stdout); !errors.Is(err, ErrNoResult) {
				t.Fatalf("Decode = %+v, %v; want ErrNoResult", d, err)
			}
		})
	}

	t.Run("controls", func(t *testing.T) {
		t.Parallel()
		for _, c := range []struct {
			step   Name
			code   int
			stdout []byte
		}{
			{Fetch, 0, fetchOK},
			{Fetch, 1, fetchUsage},
			{Replay, 10, replayConflict},
			{BasicCheck, 1, killed},
			{Fetch, 0, slices.Concat([]byte(" \n"), fetchOK, []byte("\n\t "))},
		} {
			if _, err := Decode(c.step, c.code, c.stdout); err != nil {
				t.Errorf("%s %d: %v", c.step, c.code, err)
			}
		}
	})

	t.Run("detail bound", func(t *testing.T) {
		t.Parallel()
		d := sampleDocument(Restore, OutcomeError, ReasonRestoreFailed)
		d.Detail = strings.Repeat("é", maxDetail)
		out, code := emitted(t, d)
		got, err := Decode(Restore, code, out)
		if err != nil {
			t.Fatal(err)
		}
		if len(got.Detail) > maxDetail || len(got.Detail) < maxDetail-1 || !utf8.ValidString(got.Detail) || !strings.HasPrefix(d.Detail, got.Detail) {
			t.Fatalf("detail of %d bytes is not the original cut at a character boundary within %d bytes", len(got.Detail), maxDetail)
		}
	})

	t.Run("bytes that are not UTF-8", func(t *testing.T) {
		t.Parallel()
		d := sampleDocument(Replay, OutcomeConflict, "")
		d.Replay.Conflict.Paths[0].Path = "a\xffb"
		out, code := emitted(t, d)
		got, err := Decode(Replay, code, out)
		if err != nil {
			t.Fatal(err)
		}
		if p := got.Replay.Conflict.Paths[0].Path; p != "a\uFFFDb" {
			t.Fatalf("path %q, want the byte replaced by U+FFFD", p)
		}
	})
}
