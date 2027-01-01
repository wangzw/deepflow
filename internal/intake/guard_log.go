package intake

import (
	"context"
	"errors"
	"log/slog"

	"github.com/vislake/speed/pkg/log"
)

// guardLogMessage is the message of the one record written per tool call.
const guardLogMessage = "intake tool call"

// Values of the record's result attribute.
const (
	guardResultOK      = "ok"
	guardResultFailed  = "failed"
	guardResultRefused = "refused"
)

// finish implements toolGuard: it writes the record of an admitted call.
func (g *guard) finish(ctx context.Context, c Caller, toolID string, err error) {
	guardLog(ctx, &c, toolID, err, true)
}

// guardLog writes the record of a call to toolID through the request's logger.
// c is nil when the caller is unknown; admitted says whether err is the
// handler's or admit's. Nothing of the call's input is written.
func guardLog(ctx context.Context, c *Caller, toolID string, err error, admitted bool) {
	result, level := guardOutcome(err, admitted)
	attrs := []slog.Attr{slog.String("tool", toolID)}
	if c != nil {
		attrs = append(attrs,
			slog.String("run", string(c.Run)),
			slog.String("session", string(c.Session)),
			slog.String("session_kind", string(c.Kind)),
			slog.String("project", string(c.Project)),
		)
		if c.Assistant() {
			attrs = append(attrs, slog.String("conversation", string(c.Conversation)))
		}
	}
	attrs = append(attrs, slog.String("result", result))
	if err != nil {
		attrs = append(attrs, slog.String("class", errClass(err)))
	}
	log.FromContext(ctx).LogAttrs(ctx, level, guardLogMessage, attrs...)
}

// guardOutcome returns the result attribute and the level of a call's record.
func guardOutcome(err error, admitted bool) (string, slog.Level) {
	switch {
	case err == nil:
		return guardResultOK, slog.LevelInfo
	case admitted:
		return guardResultFailed, slog.LevelWarn
	case errors.Is(err, ErrNoCaller):
		return guardResultRefused, slog.LevelError
	case errors.Is(err, ErrNotAssistant), errors.Is(err, ErrConversationDiscarded):
		return guardResultRefused, slog.LevelWarn
	default:
		return guardResultFailed, slog.LevelError
	}
}
