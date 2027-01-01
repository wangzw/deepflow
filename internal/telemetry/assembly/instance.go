package assembly

import (
	"context"
	"errors"
	"net/http"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/telemetry"
	"github.com/wangzw/deepflow/internal/telemetry/complete"
	"github.com/wangzw/deepflow/internal/telemetry/read"
	"github.com/wangzw/deepflow/internal/telemetry/receive"
	"github.com/wangzw/deepflow/internal/telemetry/writer"
)

var (
	_ telemetry.Reads    = (*instance)(nil)
	_ telemetry.Receiver = (*instance)(nil)
	_ querykind.Source   = (*instance)(nil)
	_ read.Completer     = (*complete.Completer)(nil)
)

// instance is the module's instance. The reader answers telemetry.Reads but
// CommandRecords, which the completer answers.
type instance struct {
	*read.Reader
	completer *complete.Completer
	writer    *writer.Writer
	receiver  *receive.Receiver
}

// CommandRecords completes the runs that ended, then reads their commands.
func (i *instance) CommandRecords(ctx context.Context, runs []ids.RunID) (map[ids.RunID]telemetry.RunCommands, error) {
	return i.completer.CommandRecords(ctx, runs)
}

// Handler returns the receiver's handler.
func (i *instance) Handler() http.Handler { return i.receiver.Handler() }

// Kinds returns telemetry's four query kinds; the command kind completes
// through the completer before it reads.
func (i *instance) Kinds() []querykind.Kind { return read.Kinds(i.Reader, i.completer) }

// start marks the runs possibly incomplete, then starts the writer and the
// completion's triggers; a failed marking starts neither.
func (i *instance) start(ctx context.Context) error {
	// The marking writes alone: it precedes the writer.
	if err := i.completer.Mark(ctx); err != nil {
		return err
	}
	i.writer.Start(ctx)
	i.completer.Start(ctx)
	return nil
}

// stop stops the completion's triggers, then the writer, which writes what
// its queue holds; it attempts both and joins their errors.
func (i *instance) stop(ctx context.Context) error {
	// The completion writes through the writer, so it stops first.
	cerr := i.completer.Stop(ctx)
	werr := i.writer.Stop(ctx)
	return errors.Join(cerr, werr)
}
