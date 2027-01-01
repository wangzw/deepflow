package tools

import (
	"context"
	"fmt"
	"net/http"
	"slices"

	"github.com/gin-gonic/gin"
	speedhttp "github.com/vislake/speed/pkg/http"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// The tool IDs. Each is also the name the MCP server registers the tool under.
const (
	IDAskQuestion     = "agent_ask_question"
	IDCorrectDecision = "agent_correct_decision"
	IDRecordDecision  = "agent_record_decision"
	IDReportWorkItem  = "agent_report_work_item"
)

// Entry is one tool as the catalog lists it: its ID, the path of its POST
// operation relative to the API root, and the session kinds that may call it.
type Entry struct {
	ID    string
	Path  string
	Kinds []agent.SessionKind
}

var askers = []agent.SessionKind{agent.KindArchitect, agent.KindEngineer}

var catalog = []Entry{
	{ID: IDAskQuestion, Path: "/api/tools/agent/ask_question", Kinds: askers},
	{ID: IDCorrectDecision, Path: "/api/tools/agent/correct_decision", Kinds: askers},
	{ID: IDRecordDecision, Path: "/api/tools/agent/record_decision", Kinds: askers},
	{ID: IDReportWorkItem, Path: "/api/tools/agent/report_work_item", Kinds: []agent.SessionKind{agent.KindEngineer}},
}

// Catalog returns every tool agent offers sessions, sorted by ID. The result
// is a copy the caller may change.
func Catalog() []Entry {
	out := make([]Entry, len(catalog))
	for i, e := range catalog {
		out[i] = Entry{ID: e.ID, Path: e.Path, Kinds: slices.Clone(e.Kinds)}
	}
	return out
}

func entryOf(id string) Entry {
	for _, e := range catalog {
		if e.ID == id {
			return e
		}
	}
	panic(fmt.Sprintf("tools: %q is not in the catalog", id))
}

// Tool is one built tool: its ID, the operation exported to
// agent.MCPServerName, the handler that serves it and the session kinds that
// may call it. The assembly routes Handler at the operation's method and path
// on the tools endpoint.
type Tool struct {
	ID        string
	Operation speedhttp.Declared
	Handler   gin.HandlerFunc
	Kinds     []agent.SessionKind
}

// Deps is what the tools need; the assembly fills it in.
type Deps struct {
	// DB is the database a tool that writes the ledger opens its write
	// transaction on.
	DB      *gorm.DB
	Store   Store
	Ledger  port.Ledger
	Callers Callers
}

// Callers gives the caller of the current request; agent.Callers satisfies it.
type Callers interface {
	// CallerOf returns the run behind the request in ctx. Error: an error
	// wrapping agent.ErrNoCaller when the request carries none.
	CallerOf(ctx context.Context) (agent.Caller, error)
}

// Store is the part of agent's store the tools use; port.Store satisfies it.
// A read's tx is the caller's transaction; nil opens a read-only one.
type Store interface {
	// Session returns one session. Error: agent.ErrUnknownSession.
	Session(ctx context.Context, tx *gorm.DB, id ids.SessionID) (agent.SessionRecord, error)

	// Run returns one run. Error: agent.ErrUnknownRun.
	Run(ctx context.Context, tx *gorm.DB, id ids.RunID) (agent.RunRecord, error)

	// RecordQuestion records a question in a transaction of its own. When
	// q.ID is already recorded it returns the stored question with the bool
	// true.
	RecordQuestion(ctx context.Context, q port.QuestionInput) (agent.QuestionRecord, bool, error)
}

// Tools builds the tools, sorted by ID. Every handler first takes the caller
// from d.Callers and refuses a session kind outside the tool's catalog entry
// before it calls d.Store or d.Ledger.
func Tools(d Deps) []Tool {
	return []Tool{
		newTool(d, askQuestionOperation(), askQuestion(d)),
		newTool(d, correctDecisionOperation(), correctDecision(d)),
		newTool(d, recordDecisionOperation(), recordDecision(d)),
		newTool(d, reportWorkItemOperation(), reportWorkItem(d)),
	}
}

// newOperation declares the POST operation of the catalog entry id, exported
// to agent.MCPServerName alone as an idempotent tool that is neither read-only
// nor destructive. Its problems are commonProblems merged with problems.
func newOperation[In, Out any](id, summary, description, body string, problems ...speedhttp.Response) speedhttp.Operation[In, Out] {
	responses := speedhttp.Failures(commonProblems(), problems...)
	responses = append(responses, speedhttp.Response{
		Status: http.StatusOK, Description: "The tool's answer.",
		Body: &speedhttp.Body{MediaType: "application/json"},
	})
	return speedhttp.NewOperation[In, Out](
		id, http.MethodPost, entryOf(id).Path, summary, description,
		&speedhttp.RequestBody{MediaType: "application/json", Description: body, Required: true},
		responses,
		speedhttp.ExportTool(speedhttp.Tool{
			Servers:     []string{agent.MCPServerName},
			Description: description,
			ReadOnly:    new(false),
			Destructive: new(false),
			Idempotent:  new(true),
		}),
	)
}

// newTool builds the tool of op. Its handler takes the caller from
// d.Callers, refuses a kind outside the entry of op.ID with
// agent.ErrKindNotAllowed, then calls handle; every error leaves through
// failure.
func newTool[In, Out any](d Deps, op speedhttp.Operation[In, Out], handle func(context.Context, agent.Caller, In) (Out, error)) Tool {
	e := entryOf(op.ID)
	handler := op.Handle(func(ctx context.Context, in In) (Out, error) {
		var zero Out
		c, err := d.Callers.CallerOf(ctx)
		if err != nil {
			return zero, failure(err)
		}
		if !slices.Contains(e.Kinds, c.Kind) {
			return zero, failure(fmt.Errorf("%w: a %s session may not call %s", agent.ErrKindNotAllowed, c.Kind, e.ID))
		}
		out, err := handle(ctx, c, in)
		if err != nil {
			return zero, failure(err)
		}
		return out, nil
	})
	return Tool{ID: e.ID, Operation: op, Handler: handler, Kinds: slices.Clone(e.Kinds)}
}
