package assembly

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/vislake/speed/pkg/tenant/tenanttest"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/internal/command"
	"github.com/wangzw/deepflow/internal/exec/internal/port"
	"github.com/wangzw/deepflow/internal/exec/internal/sandboxfake"
	"github.com/wangzw/deepflow/internal/exec/output"
)

// unknownRecords knows no command; the other methods of command.Records are
// not used.
type unknownRecords struct{ command.Records }

func (unknownRecords) Command(context.Context, ids.CommandID) (command.Record, error) {
	return command.Record{}, exec.ErrNoSuchCommand
}

// outputProbe closes the output store and notes whether the command service
// had closed by then: an open service looks the command up and answers
// exec.ErrNoSuchCommand, a closed one answers that it is closed.
type outputProbe struct {
	ctx      context.Context
	store    *output.Store
	commands *command.Service

	closes               int
	commandsClosedBefore bool
}

func (p *outputProbe) Close() error {
	p.closes++
	err := p.commands.TakeOver(p.ctx, "cmd-probe")
	p.commandsClosedBefore = err != nil && strings.Contains(err.Error(), "service closed")
	return p.store.Close()
}

// TestStopClosesCommandsThenOutput checks that stop closes the command
// service first and then releases the output store, whose Writer and Reader
// fail afterwards with an error matching os.ErrClosed.
func TestStopClosesCommandsThenOutput(t *testing.T) {
	store, err := output.NewStore(filepath.Join(t.TempDir(), "output"))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	boxes := sandboxfake.New()
	commands, err := command.New(command.Options{
		Sandboxes: boxes, Pinger: boxes, Records: unknownRecords{}, Output: store,
		Delivery: struct{ port.Delivery }{}, Tools: &toolsHolder{}, Signer: struct{ port.Signer }{},
	})
	if err != nil {
		t.Fatalf("command.New: %v", err)
	}
	probe := &outputProbe{ctx: tenanttest.Enter(t, t.Context(), "tenant-a"), store: store, commands: commands}
	m := &module{commands: commands, output: probe}

	if err := m.stop(probe.ctx); err != nil {
		t.Fatalf("stop: %v", err)
	}
	if probe.closes != 1 || !probe.commandsClosedBefore {
		t.Errorf("output store closed %d times, command service closed before: %v; want once, after the service",
			probe.closes, probe.commandsClosedBefore)
	}
	key := output.Key{Tenant: "tenant-a", Command: "cmd-1", Stream: "stdout"}
	if w, err := store.Writer(key); !errors.Is(err, os.ErrClosed) {
		if w != nil {
			_ = w.Close()
		}
		t.Errorf("output Writer after stop: %v, want os.ErrClosed", err)
	}
	if r, err := store.Reader(key, 0, false); !errors.Is(err, os.ErrClosed) {
		if r != nil {
			_ = r.Close()
		}
		t.Errorf("output Reader after stop: %v, want os.ErrClosed", err)
	}
}
