package planprep_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant/tenanttest"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/internal/line"
	"github.com/wangzw/deepflow/internal/flow/internal/planprep"
	"github.com/wangzw/deepflow/internal/flow/port"
	"github.com/wangzw/deepflow/internal/flow/port/porttest"
)

const (
	testProject = ids.ProjectID("0190a0b2-0000-7000-8000-000000000001")
	leakyDetail = "/srv/secret/host/path"
)

var (
	_ line.Preparer = (*planprep.Prep)(nil)
	_ line.Checker  = (*planprep.Prep)(nil)
)

// memFiles is an in-memory planprep.Files that records its writes and can
// fail reads or writes of chosen paths.
type memFiles struct {
	mu       sync.Mutex
	data     map[string][]byte
	readErr  map[string]error
	writeErr error
	writes   []string
	reads    []string
}

func newFiles(data map[string]string) *memFiles {
	f := &memFiles{data: map[string][]byte{}, readErr: map[string]error{}}
	for p, c := range data {
		f.data[p] = []byte(c)
	}
	return f
}

func (f *memFiles) ReadFile(_ context.Context, ref port.FileRef) ([]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reads = append(f.reads, ref.Path)
	if err := f.readErr[ref.Path]; err != nil {
		return nil, err
	}
	d, ok := f.data[ref.Path]
	if !ok {
		return nil, port.ErrFileNotFound
	}
	return slices.Clone(d), nil
}

func (f *memFiles) WriteFile(_ context.Context, ref port.FileRef, data []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.writeErr != nil {
		return f.writeErr
	}
	f.writes = append(f.writes, ref.Path)
	f.data[ref.Path] = slices.Clone(data)
	return nil
}

func (f *memFiles) writeCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.writes)
}

func digestOf(content string) string {
	sum := sha256.Sum256([]byte(content))
	return hex.EncodeToString(sum[:])
}

func copyPathOf(content, base string) string {
	return ".workflow/versions/" + digestOf(content) + "/" + base
}

func architectInput(res *kinds.ArchitectResult) core.Input {
	p := core.RunInput{
		Run: "0190a0b2-0000-7000-8000-000000000004", Session: "0190a0b2-0000-7000-8000-000000000005", Result: res,
		Outcome: port.Outcome{Kind: port.OutcomeValidResult, Result: &port.Result{Kind: string(kinds.KindArchitectResult), Raw: json.RawMessage(`{}`)}},
	}
	return core.Input{
		Kind: core.InputRunOutcome, Identity: p.Identity(), Project: testProject,
		At: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC), Payload: p,
	}
}

func newPrep(t *testing.T, files planprep.Files, ledger port.LedgerReader, rules *core.Rules) *planprep.Prep {
	t.Helper()
	if rules == nil {
		rules = &core.Rules{}
	}
	p, err := planprep.New(files, ledger, rules)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

// TestPrepareCopiesMentionedFiles checks that every plan file and the
// interface list of an architect result get a copy named by the digest.
func TestPrepareCopiesMentionedFiles(t *testing.T) {
	files := newFiles(map[string]string{
		".workflow/plan-a.md":    "plan a",
		".workflow/plan-b.md":    "plan b",
		".workflow/interface.md": "interfaces",
	})
	in := architectInput(&kinds.ArchitectResult{
		Plans: []kinds.PlanFile{
			{Unit: "unit-a", Path: ".workflow/plan-a.md"},
			{Unit: "unit-b", Path: ".workflow/plan-b.md"},
			{Unit: "unit-c", Path: ".workflow/plan-a.md"},
		},
		InterfaceList: &kinds.InterfaceList{Path: ".workflow/interface.md"},
	})
	got, err := newPrep(t, files, &porttest.Ledger{}, nil).Prepare(t.Context(), in)
	if err != nil {
		t.Fatal(err)
	}
	want := []core.PlanCopy{
		{Path: ".workflow/plan-a.md", Found: true, Digest: digestOf("plan a"), CopyPath: copyPathOf("plan a", "plan-a.md")},
		{Path: ".workflow/plan-b.md", Found: true, Digest: digestOf("plan b"), CopyPath: copyPathOf("plan b", "plan-b.md")},
		{Path: ".workflow/interface.md", Found: true, Digest: digestOf("interfaces"), CopyPath: copyPathOf("interfaces", "interface.md")},
	}
	if got.Prepared == nil || !slices.Equal(got.Prepared.Copies, want) {
		t.Fatalf("copies = %+v, want %+v", got.Prepared, want)
	}
	for _, c := range want {
		if string(files.data[c.CopyPath]) != string(files.data[c.Path]) {
			t.Errorf("copy %s holds %q, want the content of %s", c.CopyPath, files.data[c.CopyPath], c.Path)
		}
	}
	if err := got.Validate(); err != nil {
		t.Fatalf("prepared input does not validate: %v", err)
	}
}

// TestPrepareIsIdempotent checks that preparing the same input again writes
// nothing and answers the same copies, and that a copy with other content is
// replaced.
func TestPrepareIsIdempotent(t *testing.T) {
	files := newFiles(map[string]string{".workflow/plan.md": "plan"})
	prep := newPrep(t, files, &porttest.Ledger{}, nil)
	in := architectInput(&kinds.ArchitectResult{Plans: []kinds.PlanFile{{Unit: "unit-a", Path: ".workflow/plan.md"}}})
	first, err := prep.Prepare(t.Context(), in)
	if err != nil {
		t.Fatal(err)
	}
	if n := files.writeCount(); n != 1 {
		t.Fatalf("first run wrote %d files, want 1", n)
	}
	second, err := prep.Prepare(t.Context(), in)
	if err != nil {
		t.Fatal(err)
	}
	if n := files.writeCount(); n != 1 {
		t.Errorf("second run wrote %d files in total, want 1", n)
	}
	if !slices.Equal(first.Prepared.Copies, second.Prepared.Copies) {
		t.Errorf("second run copies = %+v, want %+v", second.Prepared.Copies, first.Prepared.Copies)
	}

	files.data[copyPathOf("plan", "plan.md")] = []byte("tampered")
	if _, err := prep.Prepare(t.Context(), in); err != nil {
		t.Fatal(err)
	}
	if got := string(files.data[copyPathOf("plan", "plan.md")]); got != "plan" {
		t.Errorf("copy holds %q after a run over a tampered copy, want it rewritten", got)
	}
}

// TestPrepareMissingFileNotFound checks that a file the engine cannot read
// for a reason about the file gets a copy with Found false and nothing is
// written.
func TestPrepareMissingFileNotFound(t *testing.T) {
	for name, readErr := range map[string]error{
		"not found":   port.ErrFileNotFound,
		"not allowed": port.ErrPathNotAllowed,
		"symlink":     port.ErrSymlink,
	} {
		t.Run(name, func(t *testing.T) {
			files := newFiles(nil)
			files.readErr[".workflow/plan.md"] = readErr
			in := architectInput(&kinds.ArchitectResult{Plans: []kinds.PlanFile{{Unit: "unit-a", Path: ".workflow/plan.md"}}})
			got, err := newPrep(t, files, &porttest.Ledger{}, nil).Prepare(t.Context(), in)
			if err != nil {
				t.Fatal(err)
			}
			want := []core.PlanCopy{{Path: ".workflow/plan.md"}}
			if got.Prepared == nil || !slices.Equal(got.Prepared.Copies, want) {
				t.Errorf("copies = %+v, want %+v", got.Prepared, want)
			}
			if n := files.writeCount(); n != 0 {
				t.Errorf("wrote %d files for a file that is not there", n)
			}
			if err := got.Validate(); err != nil {
				t.Errorf("prepared input does not validate: %v", err)
			}
		})
	}
}

// TestPrepareFailsOnOtherReadErrors checks that any other read error, and a
// write error, fails the input with the class of the error and none of its
// text.
func TestPrepareFailsOnOtherReadErrors(t *testing.T) {
	in := architectInput(&kinds.ArchitectResult{Plans: []kinds.PlanFile{{Unit: "unit-a", Path: ".workflow/plan.md"}}})
	t.Run("read", func(t *testing.T) {
		files := newFiles(nil)
		files.readErr[".workflow/plan.md"] = errors.New("sandbox failed at " + leakyDetail)
		_, err := newPrep(t, files, &porttest.Ledger{}, nil).Prepare(t.Context(), in)
		if err == nil {
			t.Fatal("Prepare succeeded on a read error")
		}
		if strings.Contains(err.Error(), leakyDetail) {
			t.Errorf("error carries the text of the read error: %v", err)
		}
	})
	t.Run("write", func(t *testing.T) {
		files := newFiles(map[string]string{".workflow/plan.md": "plan"})
		files.writeErr = errors.New("disk failed at " + leakyDetail)
		_, err := newPrep(t, files, &porttest.Ledger{}, nil).Prepare(t.Context(), in)
		if err == nil {
			t.Fatal("Prepare succeeded on a write error")
		}
		if strings.Contains(err.Error(), leakyDetail) {
			t.Errorf("error carries the text of the write error: %v", err)
		}
	})
	t.Run("copy read", func(t *testing.T) {
		files := newFiles(map[string]string{".workflow/plan.md": "plan"})
		files.readErr[copyPathOf("plan", "plan.md")] = errors.New("sandbox failed at " + leakyDetail)
		_, err := newPrep(t, files, &porttest.Ledger{}, nil).Prepare(t.Context(), in)
		if err == nil {
			t.Fatal("Prepare succeeded when the copy could not be read")
		}
		if strings.Contains(err.Error(), leakyDetail) {
			t.Errorf("error carries the text of the read error: %v", err)
		}
	})
	t.Run("canceled", func(t *testing.T) {
		files := newFiles(nil)
		files.readErr[".workflow/plan.md"] = context.Canceled
		_, err := newPrep(t, files, &porttest.Ledger{}, nil).Prepare(t.Context(), in)
		if !errors.Is(err, context.Canceled) {
			t.Errorf("error = %v, want one matching context.Canceled", err)
		}
	})
}

// TestPrepareLeavesOtherInputs checks that an input that is not an
// architect result with files is returned as it is, touching no file.
func TestPrepareLeavesOtherInputs(t *testing.T) {
	control := core.Input{Kind: core.InputTimerRevisit, Project: testProject, At: time.Unix(1, 0), Payload: core.TimerInput{}}
	cases := map[string]core.Input{
		"timer":                      control,
		"run without result":         architectInput(nil),
		"other result":               {Kind: core.InputRunOutcome, Project: testProject, Payload: core.RunInput{Result: &kinds.EngineerWait{}}},
		"architect result, no files": architectInput(&kinds.ArchitectResult{KeepPlans: []ids.ItemID{"unit-a"}}),
	}
	for name, in := range cases {
		t.Run(name, func(t *testing.T) {
			files := newFiles(nil)
			got, err := newPrep(t, files, &porttest.Ledger{}, nil).Prepare(t.Context(), in)
			if err != nil {
				t.Fatal(err)
			}
			if got.Prepared != nil {
				t.Errorf("Prepared = %+v, want nil", got.Prepared)
			}
			if got.Kind != in.Kind || got.Identity != in.Identity || got.Project != in.Project {
				t.Errorf("input changed: %+v", got)
			}
			if len(files.reads) != 0 || files.writeCount() != 0 {
				t.Errorf("touched files: reads %v, writes %d", files.reads, files.writeCount())
			}
		})
	}
}

// TestPrepSatisfiesLineSeams checks that Prep is built from its parts and is a
// line.Preparer and a line.Checker.
func TestPrepSatisfiesLineSeams(t *testing.T) {
	p := newPrep(t, newFiles(nil), &porttest.Ledger{}, nil)
	var _ line.Preparer = p
	var _ line.Checker = p
	for name, args := range map[string]struct {
		files  planprep.Files
		ledger port.LedgerReader
		rules  *core.Rules
	}{
		"no files":  {nil, &porttest.Ledger{}, &core.Rules{}},
		"no ledger": {newFiles(nil), nil, &core.Rules{}},
		"no rules":  {newFiles(nil), &porttest.Ledger{}, nil},
	} {
		if _, err := planprep.New(args.files, args.ledger, args.rules); !errors.Is(err, core.ErrInvalid) {
			t.Errorf("%s: error = %v, want core.ErrInvalid", name, err)
		}
	}
}

func enterTenant(t *testing.T) context.Context {
	t.Helper()
	return tenanttest.Enter(t, t.Context(), "tenant-a")
}
