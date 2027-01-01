package assembly

import (
	"context"
	"errors"
	"io"

	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/exec"
)

// recordsAdapter is port.SessionRecords over exec's files. Its errors, those
// of reads included, carry classes only.
type recordsAdapter struct{ files exec.Files }

var _ port.SessionRecords = recordsAdapter{}

func (a recordsAdapter) ReadSessionRecord(ctx context.Context, rel string) (io.ReadCloser, error) {
	rc, err := a.files.ReadSessionRecord(ctx, rel)
	if err != nil {
		return nil, execError("read session record", err)
	}
	return recordReader{rc: rc}, nil
}

func (a recordsAdapter) ListSessionRecords(ctx context.Context, rel string) ([]port.DirEntry, error) {
	entries, err := a.files.ListSessionRecords(ctx, rel)
	if err != nil {
		return nil, execError("list session records", err)
	}
	out := make([]port.DirEntry, 0, len(entries))
	for _, e := range entries {
		if !e.Symlink {
			out = append(out, dirEntry(e))
		}
	}
	return out, nil
}

type recordReader struct{ rc io.ReadCloser }

func (r recordReader) Read(p []byte) (int, error) {
	n, err := r.rc.Read(p)
	switch {
	case err == nil:
		return n, nil
	case errors.Is(err, io.EOF):
		return n, io.EOF
	}
	return n, execError("read session record", err)
}

func (r recordReader) Close() error { return execError("close session record", r.rc.Close()) }
