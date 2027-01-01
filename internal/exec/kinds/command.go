package kinds

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/internal/store"
)

// CommandTables are the tables the kind "exec.command" covers.
var CommandTables = []string{"exec_commands"}

const commandKindName = exec.ModuleName + ".command"

type commandKind struct {
	handle *gorm.DB
}

// NewCommandKind returns the query kind "exec.command" over exec's command
// records, newest first. It returns no output. handle is used only when a
// call gets no transaction.
func NewCommandKind(handle *gorm.DB) querykind.Kind {
	return &commandKind{handle: handle}
}

func (*commandKind) Descriptor() querykind.Descriptor {
	return querykind.Descriptor{
		Name:        commandKindName,
		Module:      exec.ModuleName,
		Description: "Commands exec ran in sandboxes, with their command line, state and end, newest first. A record holds the names of the credentials taken, never a value, and no output.",
		Tables:      slices.Clone(CommandTables),
		Fields: []querykind.Field{
			{Name: "id", Type: querykind.FieldID, Description: "Command id."},
			{Name: "sandbox", Type: querykind.FieldID, Description: "Sandbox the command ran in."},
			{Name: "project", Type: querykind.FieldID, Description: "Project of the sandbox, empty for a service-level sandbox."},
			{Name: "key", Type: querykind.FieldString, Description: "Idempotency key the command was started with."},
			{Name: "origin", Type: querykind.FieldString, Description: "Origin that asked for the command."},
			{Name: "argv", Type: querykind.FieldList, Description: "Command line, one entry per argument."},
			{Name: "dir", Type: querykind.FieldString, Description: "Working directory."},
			{Name: "env", Type: querykind.FieldObject, Description: "Variables set for the command."},
			{Name: "credentials", Type: querykind.FieldList, Description: "Names of the credentials taken for the command."},
			{Name: "keep_stdin", Type: querykind.FieldBoolean, Description: "Whether standard input was kept open."},
			{Name: "timeout", Type: querykind.FieldString, Description: "Time limit, as a duration text."},
			{Name: "main_clone", Type: querykind.FieldString, Description: "Main clone the command belongs to, empty for none."},
			{Name: "state", Type: querykind.FieldString, Description: "State of the command."},
			{Name: "created_at", Type: querykind.FieldTime, Description: "When the command was recorded."},
			{Name: "started_at", Type: querykind.FieldTime, Description: "When it started, empty before that."},
			{Name: "finished_at", Type: querykind.FieldTime, Description: "When it finished, empty before that."},
			{Name: "reason", Type: querykind.FieldString, Description: "Why it ended, empty before that."},
			{Name: "exit_code", Type: querykind.FieldInteger, Description: "Exit code, absent unless it exited."},
			{Name: "confirmed_started", Type: querykind.FieldBoolean, Description: "Whether the sandbox module confirmed the start."},
			{Name: "last_output_at", Type: querykind.FieldTime, Description: "When output last arrived, empty if none."},
			{Name: "backend_sandbox_id", Type: querykind.FieldString, Description: "Sandbox id in the sandbox module the start went to."},
			{Name: "backend_command_id", Type: querykind.FieldString, Description: "Command id in the sandbox module, empty until it gave one."},
		},
		Filters: []querykind.Filter{
			{Name: "sandbox", Type: querykind.FieldID, Description: "Commands of this sandbox."},
			{Name: "project", Type: querykind.FieldID, Description: "Commands of this project."},
			{Name: "state", Type: querykind.FieldString, Description: "Commands in this state.", Values: []string{
				string(exec.CommandQueued), string(exec.CommandStarting), string(exec.CommandRunning), string(exec.CommandFinished),
			}},
			{Name: "origin", Type: querykind.FieldString, Description: "Commands of this origin."},
			{Name: "main_clone", Type: querykind.FieldString, Description: "Commands of this main clone."},
			{Name: "from", Type: querykind.FieldTime, Description: "Commands recorded at or after this time."},
			{Name: "to", Type: querykind.FieldTime, Description: "Commands recorded before this time."},
		},
	}
}

func (k *commandKind) List(ctx context.Context, tx *gorm.DB, req querykind.ListRequest) (querykind.Page, error) {
	if err := querykind.CheckFilter(k.Descriptor(), req.Filter); err != nil {
		return querykind.Page{}, err
	}
	filter, err := commandFilter(req.Filter)
	if err != nil {
		return querykind.Page{}, err
	}
	var after *store.CommandPosition
	if req.Cursor != "" {
		at, id, cerr := decodeCursor(commandKindName, req.Cursor)
		if cerr != nil {
			return querykind.Page{}, cerr
		}
		after = &store.CommandPosition{At: at, ID: ids.CommandID(id)}
	}
	var page querykind.Page
	err = dbtx.ReadOnly(ctx, k.handle, tx, func(tx *gorm.DB) error {
		var qerr error
		if page.Total, qerr = store.CountCommands(ctx, tx, filter); qerr != nil {
			return qerr
		}
		rows, qerr := store.ListCommandsBy(ctx, tx, filter, after, req.Limit+1)
		if qerr != nil {
			return qerr
		}
		if len(rows) > req.Limit {
			rows = rows[:req.Limit]
			last := rows[len(rows)-1]
			page.Next = encodeCursor(commandKindName, last.CreatedAt, string(last.ID))
		}
		for _, c := range rows {
			page.Items = append(page.Items, commandSummary(c))
		}
		return nil
	})
	if err != nil {
		return querykind.Page{}, err
	}
	return page, nil
}

func (k *commandKind) Get(ctx context.Context, tx *gorm.DB, id string) (querykind.Record, error) {
	var c store.Command
	err := dbtx.ReadOnly(ctx, k.handle, tx, func(tx *gorm.DB) error {
		var err error
		c, err = store.GetCommand(ctx, tx, ids.CommandID(id))
		return err
	})
	if errors.Is(err, exec.ErrNoSuchCommand) {
		return nil, fmt.Errorf("%w: command %q", querykind.ErrNotFound, id)
	}
	if err != nil {
		return nil, err
	}
	rec := querykind.Record{
		"id":                 string(c.ID),
		"sandbox":            string(c.Sandbox),
		"project":            string(c.Project),
		"key":                string(c.Key),
		"origin":             string(c.Origin),
		"argv":               slices.Clone(c.Argv),
		"dir":                c.Dir,
		"env":                copyMap(c.Env),
		"credentials":        slices.Clone(c.Credentials),
		"keep_stdin":         c.KeepStdin,
		"timeout":            c.Timeout.String(),
		"main_clone":         c.MainClone,
		"state":              string(c.State),
		"created_at":         timeText(&c.CreatedAt),
		"started_at":         timeText(c.StartedAt),
		"finished_at":        timeText(c.FinishedAt),
		"reason":             string(c.Reason),
		"confirmed_started":  c.ConfirmedStarted,
		"last_output_at":     timeText(c.LastOutputAt),
		"backend_sandbox_id": c.BackendSandboxID,
		"backend_command_id": c.BackendCommandID,
	}
	if c.ExitCode != nil {
		rec["exit_code"] = *c.ExitCode
	}
	return rec, nil
}

// commandSummary titles a command by its first argument and reports its end
// reason once it has ended, its state before.
func commandSummary(c store.Command) querykind.Summary {
	title := ""
	if len(c.Argv) > 0 {
		title = c.Argv[0]
	}
	status := string(c.State)
	if c.State == exec.CommandFinished && c.Reason != "" {
		status = string(c.Reason)
	}
	return querykind.Summary{ID: string(c.ID), Title: title, Status: status, Time: c.CreatedAt}
}

// commandFilter converts a filter CheckFilter accepted.
func commandFilter(in map[string]any) (store.CommandFilter, error) {
	var f store.CommandFilter
	for _, key := range []string{"sandbox", "project", "origin", "main_clone"} {
		if s, ok := in[key].(string); ok && s == "" {
			return f, fmt.Errorf("%w: key %q is empty", querykind.ErrInvalidFilter, key)
		}
	}
	if s, ok := in["sandbox"].(string); ok {
		f.Sandbox = ids.SandboxID(s)
	}
	if s, ok := in["project"].(string); ok {
		f.Project = ids.ProjectID(s)
	}
	if s, ok := in["state"].(string); ok {
		f.State = exec.CommandState(s)
	}
	if s, ok := in["origin"].(string); ok {
		f.Origin = exec.OriginID(s)
	}
	if s, ok := in["main_clone"].(string); ok {
		f.MainClone = s
	}
	for key, dst := range map[string]*time.Time{"from": &f.From, "to": &f.To} {
		s, ok := in[key].(string)
		if !ok {
			continue
		}
		t, err := time.Parse(time.RFC3339, s)
		if err != nil {
			return f, fmt.Errorf("%w: key %q: want RFC 3339 text", querykind.ErrInvalidFilter, key)
		}
		*dst = t.UTC()
	}
	return f, nil
}
