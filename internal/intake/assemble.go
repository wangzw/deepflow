package intake

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"

	"github.com/gin-gonic/gin"
	"github.com/vislake/speed/pkg/clock"
	speedhttp "github.com/vislake/speed/pkg/http"
	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/querykind"
)

// resumeFailedMessage is the message of the record a failed hand-over of the
// discarding conversations at Start leaves.
const resumeFailedMessage = "intake: handing discarding conversations to flow again failed"

// errorClass names the class of err for a log record. The text of err may
// hold a host path or a lower module's raw text, and sessions read the
// service log.
func errorClass(err error) string {
	switch {
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "deadline exceeded"
	}
	return "failed"
}

// Options holds intake's settings.
type Options struct {
	// GlobalLimit is the number of consecutive runs of the global assistant
	// without a valid result after which automatic resuming stops; positive.
	GlobalLimit int
}

// Validate returns an error naming the option when one is invalid.
func (o Options) Validate() error {
	if o.GlobalLimit <= 0 {
		return fmt.Errorf("intake: GlobalLimit %d is not positive", o.GlobalLimit)
	}
	return nil
}

// Deps holds what Assemble builds intake from: the database, the clock, the
// tenant roster and one implementation per port. Every field but Log and
// Kinds is required.
type Deps struct {
	// DB is the handle intake opens its own transactions on; it must not be a
	// transaction.
	DB           *gorm.DB
	Clock        clock.Clock
	TenantRoster TenantRoster
	// Log receives what following live replies cannot report to a caller;
	// nil discards it.
	Log *slog.Logger

	RegisteredProjects     RegisteredProjects
	DiscardFlow            DiscardFlow
	AssistantRuns          AssistantRuns
	AssistantFlow          AssistantFlow
	LiveOutputs            LiveOutputs
	CallerSource           CallerSource
	DigestLedger           DigestLedger
	DigestAnomalies        DigestAnomalies
	DigestControls         DigestControls
	TellFlow               TellFlow
	FlowControls           FlowControls
	FlowItemControls       FlowItemControls
	ReconcileControls      ReconcileControls
	ControlResultFeed      ControlResultFeed
	QueryCommandOutputs    QueryCommandOutputs
	QueryRunOutputs        QueryRunOutputs
	QueryProjectFiles      QueryProjectFiles
	ServiceLog             ServiceLog
	QueryLedgerOverview    QueryLedgerOverview
	QueryReconcileOverview QueryReconcileOverview
	QueryFlowOverview      QueryFlowOverview

	// Kinds are the query kinds of every other module and of host.
	Kinds []querykind.Kind
}

// validate returns one error naming every missing field, and DB when it is a
// transaction.
func (d Deps) validate() error {
	var errs []error
	for _, f := range []struct {
		name    string
		missing bool
	}{
		{"DB", d.DB == nil},
		{"Clock", d.Clock == nil},
		{"TenantRoster", d.TenantRoster == nil},
		{"RegisteredProjects", d.RegisteredProjects == nil},
		{"DiscardFlow", d.DiscardFlow == nil},
		{"AssistantRuns", d.AssistantRuns == nil},
		{"AssistantFlow", d.AssistantFlow == nil},
		{"LiveOutputs", d.LiveOutputs == nil},
		{"CallerSource", d.CallerSource == nil},
		{"DigestLedger", d.DigestLedger == nil},
		{"DigestAnomalies", d.DigestAnomalies == nil},
		{"DigestControls", d.DigestControls == nil},
		{"TellFlow", d.TellFlow == nil},
		{"FlowControls", d.FlowControls == nil},
		{"FlowItemControls", d.FlowItemControls == nil},
		{"ReconcileControls", d.ReconcileControls == nil},
		{"ControlResultFeed", d.ControlResultFeed == nil},
		{"QueryCommandOutputs", d.QueryCommandOutputs == nil},
		{"QueryRunOutputs", d.QueryRunOutputs == nil},
		{"QueryProjectFiles", d.QueryProjectFiles == nil},
		{"ServiceLog", d.ServiceLog == nil},
		{"QueryLedgerOverview", d.QueryLedgerOverview == nil},
		{"QueryReconcileOverview", d.QueryReconcileOverview == nil},
		{"QueryFlowOverview", d.QueryFlowOverview == nil},
	} {
		if f.missing {
			errs = append(errs, fmt.Errorf("intake: %s is required", f.name))
		}
	}
	if d.DB != nil {
		if _, ok := d.DB.Statement.ConnPool.(gorm.TxCommitter); ok {
			errs = append(errs, fmt.Errorf("intake: DB: %w", dbtx.ErrInTransaction))
		}
	}
	return errors.Join(errs...)
}

// KindCatalog gives every query kind intake reaches. *Assembly implements
// it.
type KindCatalog interface {
	Kinds() []querykind.Kind
}

var _ KindCatalog = (*Assembly)(nil)

// Tool is one MCP tool as it is routed: the ID, method and path of its
// operation, the path relative to the API root, and its handler.
type Tool struct {
	ID, Method, Path string
	Handler          gin.HandlerFunc
}

// Assembly is intake built from its Deps. It owns the background work that
// Start, StartDispatch and Stop control. Safe for concurrent use.
type Assembly struct {
	conv     *conversationService
	dispatch *assistantDispatcher
	live     *liveService
	tells    *tellReplyReader
	results  *controlResultReader
	roster   TenantRoster
	kinds    *queryKindRegistry
	tools    []tool

	mu      sync.Mutex
	life    lifecycle
	cancels []context.CancelFunc
	readers sync.WaitGroup
}

// Assemble builds every part of intake over d and starts nothing. Its error
// names every invalid option and missing dependency at once; a DB that is a
// transaction, a kind that is invalid or registered twice, and a failure to
// build the tools are errors too.
func Assemble(o Options, d Deps) (*Assembly, error) {
	if err := errors.Join(o.Validate(), d.validate()); err != nil {
		return nil, err
	}
	seq := changeseq.New()
	digest, err := newDigester(digestConfig{Ledger: d.DigestLedger, Anomalies: d.DigestAnomalies, Controls: d.DigestControls})
	if err != nil {
		return nil, err
	}
	live, err := newLiveReplies(liveConfig{DB: d.DB, Agent: d.LiveOutputs, Seq: seq, Clock: d.Clock, Log: d.Log})
	if err != nil {
		return nil, err
	}
	dispatch, err := newDispatcher(dispatchConfig{
		DB: d.DB, Agent: d.AssistantRuns, Flow: d.AssistantFlow, Tenants: d.TenantRoster, Digest: digest,
		Live: live, Relay: tellAnswers{}, Seq: seq, Clock: d.Clock, GlobalLimit: o.GlobalLimit,
	})
	if err != nil {
		return nil, err
	}
	conv, err := newConversations(conversationsConfig{
		DB: d.DB, Projects: d.RegisteredProjects, Flow: d.DiscardFlow, Dispatch: dispatch, Digest: digest,
		Live: live, Seq: seq, Clock: d.Clock,
	})
	if err != nil {
		return nil, err
	}
	guard, err := newGuard(guardConfig{DB: d.DB, Callers: d.CallerSource})
	if err != nil {
		return nil, err
	}
	kinds, err := newQueryKindRegistry(slices.Concat(conv.kinds(),
		[]querykind.Kind{tellsKind(), queryProjectFilesKind(d.QueryProjectFiles)}, d.Kinds)...)
	if err != nil {
		return nil, err
	}
	controls, err := controlTools(controlDeps{
		Guard: guard, Runner: newControlRunner(d.DB, seq, d.Clock, tellRunWords),
		Flow: d.FlowControls, Items: d.FlowItemControls, Reconcile: d.ReconcileControls,
	})
	if err != nil {
		return nil, err
	}
	tell := tellDeps{DB: d.DB, Dispatcher: dispatch, Flow: d.TellFlow, Seq: seq, Now: d.Clock.Now}
	var reg toolRegistry
	for _, group := range [][]tool{
		queryTools(guard, queryDeps{
			DB: d.DB, Kinds: kinds, Commands: d.QueryCommandOutputs, Runs: d.QueryRunOutputs, Log: d.ServiceLog,
			Ledger: d.QueryLedgerOverview, Reconcile: d.QueryReconcileOverview, Flow: d.QueryFlowOverview,
		}),
		tellTools(guard, tell),
		controls,
	} {
		if err := reg.add(group...); err != nil {
			return nil, err
		}
	}
	return &Assembly{
		conv: conv, dispatch: dispatch, live: live, tells: newTellReplyReader(tell),
		results: newControlResultReader(d.DB, d.ControlResultFeed, d.TenantRoster, seq, d.Clock),
		roster:  d.TenantRoster, kinds: kinds, tools: reg.all(),
	}, nil
}

// Conversations returns the conversation service.
func (a *Assembly) Conversations() Conversations { return a.conv }

// Kinds returns every registered kind, intake's own and those of Deps.Kinds,
// sorted by name.
func (a *Assembly) Kinds() []querykind.Kind {
	out := make([]querykind.Kind, len(a.kinds.sorted))
	for i, rk := range a.kinds.sorted {
		out[i] = rk.kind
	}
	return out
}

// Tools returns every tool, sorted by ID.
func (a *Assembly) Tools() []Tool {
	out := make([]Tool, len(a.tools))
	for i, t := range a.tools {
		desc := t.Operation.Descriptor()
		out[i] = Tool{ID: t.ID, Method: desc.Method, Path: desc.Path, Handler: t.Handler}
	}
	return out
}

// Operations returns the operation of every tool, in the order of Tools.
func (a *Assembly) Operations() speedhttp.Operations {
	out := make(speedhttp.Operations, len(a.tools))
	for i, t := range a.tools {
		out[i] = t.Operation
	}
	return out
}

// Instructions returns the usage text of the tools, declared as the
// instructions of the MCP server.
func (*Assembly) Instructions() string { return queryInstructions }

// Start hands the discarding conversations of every tenant of the roster
// that is not deleted to flow again, then starts in the background one reader
// of flow's replies and tell results per such tenant and the reader of
// control results. A failed hand-over is logged with the class of its error,
// not returned. A roster that cannot be listed or entered fails Start, which
// then starts nothing. The readers keep the values of ctx but not its
// cancellation. Start fails when called a second time or after Stop.
func (a *Assembly) Start(ctx context.Context) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.life != lifeNew {
		return errors.New("intake: already started or stopped")
	}
	list, err := a.roster.List(ctx)
	if err != nil {
		return fmt.Errorf("intake: list the tenants: %w", err)
	}
	var entered []context.Context
	for _, tn := range list {
		if tn.Status == tenant.StatusDeleted {
			continue
		}
		tctx, err := a.roster.EnterRegistered(ctx, tn.ID)
		if err != nil {
			return fmt.Errorf("intake: enter tenant %s: %w", tn.ID, err)
		}
		entered = append(entered, tctx)
	}
	a.life = lifeRunning
	for _, tctx := range entered {
		if err := a.conv.resumeDiscards(tctx); err != nil {
			log.FromContext(tctx).WarnContext(tctx, resumeFailedMessage, "error", errorClass(err))
		}
		a.background(tctx, a.tells.run)
	}
	a.background(ctx, func(ctx context.Context) { _ = a.results.run(ctx) })
	return nil
}

// background runs fn in a goroutine on a context that keeps the values of
// ctx and that Stop cancels. a.mu must be held.
func (a *Assembly) background(ctx context.Context, fn func(context.Context)) {
	ctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	a.cancels = append(a.cancels, cancel)
	a.readers.Go(func() { fn(ctx) })
}

// StartDispatch starts the dispatcher in the background: its resends, its
// planned runs and the reading of agent's assistant stream. The work keeps
// the values of ctx but not its cancellation. StartDispatch fails before
// Start, after Stop and when called a second time.
func (a *Assembly) StartDispatch(ctx context.Context) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.life != lifeRunning {
		return errors.New("intake: dispatch starts only between Start and Stop")
	}
	return a.dispatch.start(ctx)
}

// Stop ends the readers and waits for them, then stops the dispatcher and the
// live-reply service, each wait within ctx, and returns the errors joined; a
// wait that ctx ends first gives an error wrapping ctx.Err(). Stop may be
// called before Start and more than once.
func (a *Assembly) Stop(ctx context.Context) error {
	a.mu.Lock()
	a.life = lifeStopped
	for _, cancel := range a.cancels {
		cancel()
	}
	a.mu.Unlock()
	done := make(chan struct{})
	go func() {
		a.readers.Wait()
		close(done)
	}()
	var errs []error
	select {
	case <-done:
	case <-ctx.Done():
		errs = append(errs, fmt.Errorf("intake: stop the readers: %w", ctx.Err()))
	}
	return errors.Join(append(errs, a.dispatch.stop(ctx), a.live.stop(ctx))...)
}
