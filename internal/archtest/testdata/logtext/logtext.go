// Package logtext holds the log calls that the log text guard reports and the
// ones it allows.
package logtext

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"

	"github.com/wangzw/deepflow/internal/base/errclass"
)

func reported(ctx context.Context, logger *slog.Logger, err, readErr, werr error, f failure) {
	logger.Debug("debug", "error", err)
	logger.Info("info", "error", readErr)
	logger.Warn("warn", "error", werr)
	logger.Error("error", "error", err.Error())
	logger.DebugContext(ctx, "debug", "error", err)
	logger.InfoContext(ctx, "info", "error", err)
	logger.WarnContext(ctx, "warn", "error", err)
	logger.ErrorContext(ctx, "error", "error", err)
	logger.Log(ctx, slog.LevelWarn, "log", "error", err)
	logger.LogAttrs(ctx, slog.LevelWarn, "any", slog.Any("error", err))
	logger.LogAttrs(ctx, slog.LevelWarn, "string", slog.String("error", err.Error()))
	logger.LogAttrs(ctx, slog.LevelWarn, "group", slog.Group("cause", "error", err))
	slog.Warn("package", "error", err)
	logger.
		Warn("split", "error", err)
	logger.With("error", err).Info("with")
	slog.With("error", err)
	logger.Warn("field", "error", f.err)
	logger.Warn("exported field", "error", f.Err)
	logger.Warn("nested field", "error", f.step.lastErr)
}

type failure struct {
	err  error
	Err  error
	step struct{ lastErr error }
	path string
}

type runner struct{ log *slog.Logger }

func (r *runner) run(err error) {
	r.log.Warn("run", "error", err)
}

func (r runner) each(errs []error) {
	for _, stepErr := range errs {
		func() { r.log.Warn("step", "error", stepErr) }()
	}
}

type queue[T any] struct{ log *slog.Logger }

func (q *queue[T]) put(err error) {
	q.log.Warn("put", "error", err)
}

var top = func(err error) { slog.Warn("top", "error", err) }

func allowed(ctx context.Context, logger *slog.Logger, err error, path string, errs []error, f failure) error {
	logger.Warn("class", "class", errclass.Of(err))
	logger.With("class", errclass.Of(f.err)).Warn("with class")
	logger.Warn("field", "file", f.path)
	logger.Warn("class", "class", errorClass(err))
	logger.Warn("missing", "missing", errors.Is(err, fs.ErrNotExist))
	logger.Info("snapshot", "file", path, "errors", len(errs))
	logger.Error("error without its text")
	logger.LogAttrs(ctx, slog.LevelWarn, "attrs", slog.String("class", errorClass(err)))
	_ = err.Error()
	return fmt.Errorf("allowed: %w", err)
}

func errorClass(err error) string {
	if errors.Is(err, context.Canceled) {
		return "canceled"
	}
	return "failed"
}
