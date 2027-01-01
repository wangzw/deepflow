package port

import (
	"context"
	"io"
)

// SessionRecords is agent's view of the session-record directory inside
// Claude Code's configuration directory.
//
// rel is slash-separated, clean and relative to that directory; it is never
// absolute and never contains "..". An absent file or directory gives an
// error matching ErrFileNotFound.
type SessionRecords interface {
	// ReadSessionRecord opens a file; the caller closes it.
	ReadSessionRecord(ctx context.Context, rel string) (io.ReadCloser, error)

	// ListSessionRecords lists a directory, sorted by name. An empty rel lists
	// the session-record directory itself.
	ListSessionRecords(ctx context.Context, rel string) ([]DirEntry, error)
}
