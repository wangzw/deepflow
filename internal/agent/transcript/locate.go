package transcript

import (
	"context"
	"errors"
	"fmt"
	"path"
	"strings"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// Dir returns the session-record directory inside Claude Code's
// configuration directory configDir.
func Dir(configDir string) string {
	return agent.SessionRecordDir(configDir)
}

// Path returns where a session started in workDir keeps its main record,
// relative to Dir: the encoded workDir, a slash, the session and ".jsonl". The
// encoding replaces every character of workDir that is not an ASCII letter or
// digit with "-". Path checks neither argument.
func Path(workDir string, session ids.SessionID) string {
	encoded := strings.Map(func(r rune) rune {
		if r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' {
			return r
		}
		return '-'
	}, workDir)
	return encoded + "/" + string(session) + ".jsonl"
}

// Location is where a session's main record lies. Rel is relative to the
// session-record directory and empty when Found is false. Elsewhere means the
// record was not at Path and was found in another subdirectory of the
// session-record directory.
type Location struct {
	Rel       string
	Found     bool
	Elsewhere bool
}

// Locate finds the main record of session, started in workDir. When there is
// nothing at Path, it lists the session-record directory and tries the same
// file name once in every other subdirectory, in name order; Found is false
// when no subdirectory has it or the directory does not exist. workDir must be
// absolute and clean and session a valid identifier, or the error wraps
// agent.ErrInvalidRequest. Other errors are the source's, wrapped, except that
// a missing file or directory is no error.
func Locate(ctx context.Context, src port.SessionRecords, workDir string, session ids.SessionID) (Location, error) {
	if err := checkArgs(workDir, session); err != nil {
		return Location{}, err
	}
	rel := Path(workDir, session)
	found, err := exists(ctx, src, rel)
	if err != nil {
		return Location{}, err
	}
	if found {
		return Location{Rel: rel, Found: true}, nil
	}
	dirs, err := src.ListSessionRecords(ctx, "")
	if errors.Is(err, port.ErrFileNotFound) {
		return Location{}, nil
	}
	if err != nil {
		return Location{}, fmt.Errorf("list the session-record directory: %w", err)
	}
	home, name := path.Split(rel)
	for _, d := range dirs {
		if !d.Dir || d.Name+"/" == home {
			continue
		}
		other := d.Name + "/" + name
		found, err = exists(ctx, src, other)
		if err != nil {
			return Location{}, err
		}
		if found {
			return Location{Rel: other, Found: true, Elsewhere: true}, nil
		}
	}
	return Location{}, nil
}

func checkArgs(workDir string, session ids.SessionID) error {
	if !path.IsAbs(workDir) || path.Clean(workDir) != workDir {
		return fmt.Errorf("%w: workDir %q is not an absolute clean path", agent.ErrInvalidRequest, workDir)
	}
	if _, err := ids.Parse[ids.SessionID](string(session)); err != nil {
		return fmt.Errorf("%w: session: %w", agent.ErrInvalidRequest, err)
	}
	return nil
}

func exists(ctx context.Context, src port.SessionRecords, rel string) (bool, error) {
	rc, err := src.ReadSessionRecord(ctx, rel)
	if errors.Is(err, port.ErrFileNotFound) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("read %s: %w", rel, err)
	}
	_ = rc.Close()
	return true, nil
}
