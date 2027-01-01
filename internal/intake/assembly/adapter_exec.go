package assembly

import (
	"context"
	"errors"
	"io"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/intake"
)

type queryCommandOutputs struct{ commands exec.Commands }

func newQueryCommandOutputs(c exec.Commands) intake.QueryCommandOutputs {
	return queryCommandOutputs{commands: c}
}

func (a queryCommandOutputs) ReadCommand(ctx context.Context, id ids.CommandID, stream intake.QueryStream, from int64, limit int) (intake.QueryOutputChunk, error) {
	s := exec.Stream(stream)
	r, err := a.commands.ReadOutput(ctx, id, s, from, false)
	if err != nil {
		return intake.QueryOutputChunk{}, commandError("read output", err)
	}
	defer func() { _ = r.Close() }()
	chunk := intake.QueryOutputChunk{Next: from}
	for left := limit; left > 0; {
		it, err := r.Next(ctx)
		switch {
		case errors.Is(err, io.EOF):
			if chunk.Ended, err = a.ended(ctx, id, s, chunk.Next); err != nil {
				return intake.QueryOutputChunk{}, err
			}
			return chunk, nil
		case err != nil:
			return intake.QueryOutputChunk{}, failure("exec", "read output", err)
		case it.Gap != nil:
			chunk.Items = append(chunk.Items, intake.QueryOutputItem{Offset: it.Gap.From, Gap: &intake.QueryGap{From: it.Gap.From, To: it.Gap.To}})
			chunk.Next = it.Gap.To
		default:
			d := it.Chunk.Data[:min(len(it.Chunk.Data), left)]
			chunk.Items = append(chunk.Items, intake.QueryOutputItem{Offset: it.Chunk.Offset, Data: d})
			chunk.Next = it.Chunk.Offset + int64(len(d))
			left -= len(d)
		}
	}
	return chunk, nil
}

// ended reports whether next is the end of the stream. Get must come after
// the read, and next must be compared with the end it reports: output saved
// between the two is not in the chunk, and exec marks a command finished only
// once all of its output is saved.
func (a queryCommandOutputs) ended(ctx context.Context, id ids.CommandID, s exec.Stream, next int64) (bool, error) {
	info, err := a.commands.Get(ctx, id)
	if err != nil {
		return false, commandError("get command", err)
	}
	end := info.Stdout.End
	if s == exec.Stderr {
		end = info.Stderr.End
	}
	return info.State == exec.CommandFinished && next >= end, nil
}

func commandError(op string, err error) error {
	switch {
	case errors.Is(err, exec.ErrNoSuchCommand):
		return mapped(intake.ErrQueryNoSuchTarget, err)
	case errors.Is(err, exec.ErrInvalidRequest):
		return mapped(intake.ErrQueryBadOffset, err)
	}
	return failure("exec", op, err)
}

type queryProjectFiles struct{ files exec.Files }

func newQueryProjectFiles(f exec.Files) intake.QueryProjectFiles {
	return queryProjectFiles{files: f}
}

// ListDir and ReadFile refuse the empty project, which exec reads as the
// service-level fixed directory.
func (a queryProjectFiles) ListDir(ctx context.Context, project ids.ProjectID, dir string) ([]intake.QueryFileEntry, error) {
	if project == "" {
		return nil, intake.ErrQueryPathRefused
	}
	list, err := a.files.ListDir(ctx, exec.FileRef{Project: project, Path: dir})
	if err != nil {
		return nil, filesError("list directory", err)
	}
	entries := make([]intake.QueryFileEntry, 0, len(list))
	for _, e := range list {
		kind := intake.QueryFileRegular
		switch {
		case e.Symlink:
			kind = intake.QueryFileSymlink
		case e.Dir:
			kind = intake.QueryFileDir
		}
		entries = append(entries, intake.QueryFileEntry{Name: e.Name, Kind: kind, ModTime: e.ModTime})
	}
	return entries, nil
}

func (a queryProjectFiles) ReadFile(ctx context.Context, project ids.ProjectID, file string) ([]byte, error) {
	if project == "" {
		return nil, intake.ErrQueryPathRefused
	}
	data, err := a.files.ReadFile(ctx, exec.FileRef{Project: project, Path: file})
	if err != nil {
		return nil, filesError("read file", err)
	}
	return data, nil
}

func filesError(op string, err error) error {
	switch {
	case errors.Is(err, exec.ErrNoSuchProject), errors.Is(err, exec.ErrFileNotFound):
		return mapped(intake.ErrQueryFileNotFound, err)
	case errors.Is(err, exec.ErrPathNotAllowed), errors.Is(err, exec.ErrSymlink), errors.Is(err, exec.ErrInvalidRequest):
		return mapped(intake.ErrQueryPathRefused, err)
	}
	return failure("exec", op, err)
}
