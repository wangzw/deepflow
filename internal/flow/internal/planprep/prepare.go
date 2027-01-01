package planprep

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	pathpkg "path"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/errclass"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// versionsDir is where the copies are, under the project root.
const versionsDir = ".workflow/versions"

// Files reads and writes files under a project's root; port.Exec satisfies
// it.
type Files interface {
	ReadFile(ctx context.Context, ref port.FileRef) ([]byte, error)
	WriteFile(ctx context.Context, ref port.FileRef, data []byte) error
}

// Prep makes the copies and answers the checks of an input. It is a
// line.Preparer and a line.Checker.
type Prep struct {
	files  Files
	ledger port.LedgerReader
	rules  *core.Rules
}

// New returns a Prep reading the proposals registered on rules; a nil
// argument is core.ErrInvalid.
func New(files Files, ledger port.LedgerReader, rules *core.Rules) (*Prep, error) {
	switch {
	case files == nil:
		return nil, fmt.Errorf("%w: planprep needs files", core.ErrInvalid)
	case ledger == nil:
		return nil, fmt.Errorf("%w: planprep needs a ledger reader", core.ErrInvalid)
	case rules == nil:
		return nil, fmt.Errorf("%w: planprep needs rules", core.ErrInvalid)
	}
	return &Prep{files: files, ledger: ledger, rules: rules}, nil
}

// Prepare copies every file an architect result mentions as a plan or the
// interface list to .workflow/versions/<digest>/<base name>, writing nothing
// when that copy exists with the same content, and returns in with the
// copies in its Prepared. A file that is not found, not allowed or behind a
// symlink has a copy with Found false; any other read or write error fails
// the input. Every other input is returned unchanged.
func (p *Prep) Prepare(ctx context.Context, in core.Input) (core.Input, error) {
	paths := mentionedPaths(in)
	if len(paths) == 0 {
		return in, nil
	}
	prepared := core.Prepared{Copies: make([]core.PlanCopy, 0, len(paths))}
	if in.Prepared != nil {
		prepared.Checks = in.Prepared.Checks
	}
	for _, path := range paths {
		c, err := p.copyFile(ctx, in.Project, path)
		if err != nil {
			return core.Input{}, err
		}
		prepared.Copies = append(prepared.Copies, c)
	}
	in.Prepared = &prepared
	return in, nil
}

func mentionedPaths(in core.Input) []string {
	run, ok := in.Payload.(core.RunInput)
	if !ok {
		return nil
	}
	res, ok := run.Result.(*kinds.ArchitectResult)
	if !ok || res == nil {
		return nil
	}
	var paths []string
	add := func(p kinds.Path) {
		for _, have := range paths {
			if have == string(p) {
				return
			}
		}
		paths = append(paths, string(p))
	}
	for _, f := range res.Plans {
		add(f.Path)
	}
	if res.InterfaceList != nil {
		add(res.InterfaceList.Path)
	}
	return paths
}

func (p *Prep) copyFile(ctx context.Context, project ids.ProjectID, path string) (core.PlanCopy, error) {
	data, err := p.files.ReadFile(ctx, port.FileRef{Project: project, Path: path})
	switch {
	case errors.Is(err, port.ErrFileNotFound), errors.Is(err, port.ErrPathNotAllowed), errors.Is(err, port.ErrSymlink):
		return core.PlanCopy{Path: path}, nil
	case err != nil:
		return core.PlanCopy{}, failure("read a plan file", err)
	}
	sum := sha256.Sum256(data)
	digest := hex.EncodeToString(sum[:])
	copyPath := versionsDir + "/" + digest + "/" + pathpkg.Base(path)
	ref := port.FileRef{Project: project, Path: copyPath}
	have, err := p.files.ReadFile(ctx, ref)
	switch {
	case err == nil && bytes.Equal(have, data):
	case err == nil || errors.Is(err, port.ErrFileNotFound):
		if err = p.files.WriteFile(ctx, ref, data); err != nil {
			return core.PlanCopy{}, failure("write a plan copy", err)
		}
	default:
		return core.PlanCopy{}, failure("read a plan copy", err)
	}
	return core.PlanCopy{Path: path, Found: true, Digest: digest, CopyPath: copyPath}, nil
}

// failure is err reduced to its class, for an error that leaves the package.
func failure(op string, err error) error {
	switch class := errclass.Of(err); class {
	case "canceled":
		return fmt.Errorf("planprep: %s: %w", op, context.Canceled)
	case "deadline":
		return fmt.Errorf("planprep: %s: %w", op, context.DeadlineExceeded)
	default:
		return fmt.Errorf("planprep: %s: %s", op, class)
	}
}
