package assembly

import (
	"context"
	"fmt"
	"sync"

	speedhttp "github.com/vislake/speed/pkg/http"
	"github.com/vislake/speed/pkg/log"

	"github.com/wangzw/deepflow/internal/base/errclass"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/intake"
)

var (
	_ intake.Conversations = (*instance)(nil)
	_ intake.KindCatalog   = (*instance)(nil)
)

const dispatchFailedMessage = "intake: starting the dispatch after the listeners opened failed"

// instance is intake's assembly, whose conversation service it embeds, and
// the wait for the listeners to open.
type instance struct {
	intake.Conversations
	asm       *intake.Assembly
	router    speedhttp.Router
	listeners <-chan struct{}

	stopping chan struct{}
	stopOnce sync.Once
	waiting  sync.WaitGroup
}

func newInstance(asm *intake.Assembly, router speedhttp.Router, listeners <-chan struct{}) *instance {
	return &instance{
		Conversations: asm.Conversations(), asm: asm, router: router, listeners: listeners,
		stopping: make(chan struct{}),
	}
}

// Kinds returns every query kind intake reaches.
func (i *instance) Kinds() []querykind.Kind { return i.asm.Kinds() }

func (i *instance) mount(endpoint string) error {
	ep, err := i.router.Endpoint(endpoint)
	if err != nil {
		return fmt.Errorf("intake/assembly: endpoint %q: %w", endpoint, err)
	}
	for _, t := range i.asm.Tools() {
		ep.Route(t.Method, t.Path, t.Handler)
	}
	return nil
}

// start starts intake, then waits in the background for the listeners to
// open, or for stop, and starts the dispatch. The dispatch keeps the values
// of ctx but not its cancellation.
func (i *instance) start(ctx context.Context) error {
	if err := i.asm.Start(ctx); err != nil {
		return err
	}
	ctx = context.WithoutCancel(ctx)
	i.waiting.Go(func() {
		select {
		case <-i.listeners:
		case <-i.stopping:
			return
		}
		if err := i.asm.StartDispatch(ctx); err != nil {
			log.FromContext(ctx).ErrorContext(ctx, dispatchFailedMessage, "class", errclass.Of(err))
		}
	})
	return nil
}

// stop ends the wait for the listeners before it stops intake, so that no
// dispatch starts after intake stopped.
func (i *instance) stop(ctx context.Context) error {
	i.stopOnce.Do(func() { close(i.stopping) })
	i.waiting.Wait()
	return i.asm.Stop(ctx)
}
