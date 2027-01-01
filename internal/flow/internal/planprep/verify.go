package planprep

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"

	"github.com/wangzw/deepflow/internal/base/errclass"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// ErrCopyMismatch is wrapped by the error of a copy that does not exist or
// whose content is not the one the ledger names.
var ErrCopyMismatch = errors.New("planprep: plan copy does not match its digest")

// CauseCopyMismatch is the cause of a start or resume that did not execute
// because of ErrCopyMismatch.
const CauseCopyMismatch = string(flow.StallPlanCopyMismatch)

// VerifyCopy reads the copy of v and compares the SHA-256 of its content with
// v.Digest. A copy that does not exist or differs wraps ErrCopyMismatch; any
// other read error, a cancellation included, is returned with its own class
// and never as ErrCopyMismatch.
func VerifyCopy(ctx context.Context, files Files, project ids.ProjectID, v port.PlanVersion) error {
	data, err := files.ReadFile(ctx, port.FileRef{Project: project, Path: v.CopyPath})
	if err != nil {
		if errors.Is(err, port.ErrFileNotFound) {
			return fmt.Errorf("%w: version %d is missing", ErrCopyMismatch, v.Version)
		}
		return classedError{
			class: errclass.Of(err), cause: err,
			text: fmt.Sprintf("planprep: plan copy version %d unreadable", v.Version),
		}
	}
	sum := sha256.Sum256(data)
	if hex.EncodeToString(sum[:]) != v.Digest {
		return fmt.Errorf("%w: version %d", ErrCopyMismatch, v.Version)
	}
	return nil
}

// classedError carries the class of a read error and matches it with
// errors.Is, without the text of the error.
type classedError struct {
	class string
	cause error
	text  string
}

func (e classedError) Error() string { return e.text + ": " + e.class }

func (e classedError) Unwrap() error { return e.cause }
