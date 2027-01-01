package logtext

import "log/slog"

func skipped(err error) {
	slog.Warn("test file", "error", err)
}
