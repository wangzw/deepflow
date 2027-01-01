package assembly

import (
	"context"
	"errors"
	"fmt"
	"io"
	"reflect"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/exectest"
)

// recordFiles marks one name as a symbolic link in every listing and, when
// readErr is set, hands out records whose reads fail with it.
type recordFiles struct {
	exec.Files
	symlink string
	readErr error
}

func (r recordFiles) ListSessionRecords(ctx context.Context, rel string) ([]exec.DirEntry, error) {
	entries, err := r.Files.ListSessionRecords(ctx, rel)
	for i := range entries {
		entries[i].Symlink = entries[i].Name == r.symlink
	}
	return entries, err
}

func (r recordFiles) ReadSessionRecord(ctx context.Context, rel string) (io.ReadCloser, error) {
	if r.readErr != nil {
		return io.NopCloser(iotest.ErrReader(r.readErr)), nil
	}
	return r.Files.ReadSessionRecord(ctx, rel)
}

// TestSessionRecordsAdapter checks reading and listing session records,
// symbolic links left out, and that failures carry classes only.
func TestSessionRecordsAdapter(t *testing.T) {
	ctx := t.Context()
	f := exectest.New(exectest.WithClock(func() time.Time { return fakeNow }))
	f.SeedSessionRecord("proj/s1.jsonl", []byte("line\n"))
	f.SeedSessionRecord("proj/elsewhere.jsonl", []byte("other\n"))
	a := recordsAdapter{files: recordFiles{Files: f.Files(), symlink: "elsewhere.jsonl"}}

	rc, openErr := a.ReadSessionRecord(ctx, "proj/s1.jsonl")
	if openErr != nil {
		t.Fatalf("ReadSessionRecord: %v", openErr)
	}
	if data, err := io.ReadAll(rc); err != nil || string(data) != "line\n" {
		t.Errorf("record = %q, %v", data, err)
	}
	if err := rc.Close(); err != nil {
		t.Errorf("Close: %v", err)
	}
	for rel, want := range map[string][]port.DirEntry{
		"":     {{Name: "proj", Dir: true, ModTime: fakeNow}},
		"proj": {{Name: "s1.jsonl", Size: 5, ModTime: fakeNow}},
	} {
		if got, err := a.ListSessionRecords(ctx, rel); err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("ListSessionRecords(%q) = %+v, %v; want %+v", rel, got, err, want)
		}
	}
	if _, err := a.ReadSessionRecord(ctx, "none/s.jsonl"); !errors.Is(err, port.ErrFileNotFound) {
		t.Errorf("ReadSessionRecord of a missing record: error = %v", err)
	}
	if _, err := a.ListSessionRecords(ctx, "none"); !errors.Is(err, port.ErrFileNotFound) {
		t.Errorf("ListSessionRecords of a missing directory: error = %v", err)
	}

	const hidden = "/home/u/.claude/projects/p"
	f.FailNext(exectest.MethodListSessionRecords, fmt.Errorf("list %s: %w", hidden, exec.ErrSymlink))
	_, listErr := a.ListSessionRecords(ctx, "proj")
	broken := recordsAdapter{files: recordFiles{Files: f.Files(), readErr: fmt.Errorf("read %s: input/output error", hidden)}}
	rc, openErr = broken.ReadSessionRecord(ctx, "proj/s1.jsonl")
	if openErr != nil {
		t.Fatalf("ReadSessionRecord: %v", openErr)
	}
	_, readErr := io.ReadAll(rc)
	for name, err := range map[string]error{"list": listErr, "read": readErr} {
		if err == nil || errors.Is(err, port.ErrFileNotFound) || strings.Contains(err.Error(), hidden) || strings.Contains(err.Error(), "exec:") {
			t.Errorf("%s: error %v is not a class text", name, err)
		}
	}
}
