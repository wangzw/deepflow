package kinds

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/internal/store"
)

// SandboxTables are the tables the kind "exec.sandbox" covers.
var SandboxTables = []string{"exec_sandboxes", "exec_sandbox_backends"}

const sandboxKindName = exec.ModuleName + ".sandbox"

type sandboxKind struct {
	handle *gorm.DB
}

// NewSandboxKind returns the query kind "exec.sandbox" over exec's sandbox
// records and the ids the sandbox module gave them, newest first. handle is
// used only when a call gets no transaction.
func NewSandboxKind(handle *gorm.DB) querykind.Kind {
	return &sandboxKind{handle: handle}
}

func (*sandboxKind) Descriptor() querykind.Descriptor {
	return querykind.Descriptor{
		Name:        sandboxKindName,
		Module:      exec.ModuleName,
		Description: "Sandboxes exec created, with their declaration, state and every id the sandbox module gave them, newest first. A record holds the names of the credentials delivered, never an id, alias or value.",
		Tables:      slices.Clone(SandboxTables),
		Fields: []querykind.Field{
			{Name: "id", Type: querykind.FieldID, Description: "Sandbox id."},
			{Name: "key", Type: querykind.FieldString, Description: "Idempotency key the sandbox was created with."},
			{Name: "project", Type: querykind.FieldID, Description: "Project of the sandbox, empty for a service-level sandbox."},
			{Name: "kind", Type: querykind.FieldString, Description: "Sandbox kind: session or dedicated."},
			{Name: "labels", Type: querykind.FieldObject, Description: "Labels of the sandbox."},
			{Name: "declaration", Type: querykind.FieldObject, Description: "Image, mounts (host_path, read_only) and variables (env) fixed at creation."},
			{Name: "state", Type: querykind.FieldString, Description: "State of the sandbox."},
			{Name: "created_at", Type: querykind.FieldTime, Description: "When the sandbox was recorded."},
			{Name: "running_since", Type: querykind.FieldTime, Description: "When it last became running, empty before that."},
			{Name: "suspended_at", Type: querykind.FieldTime, Description: "When it was suspended, empty if not."},
			{Name: "destroyed_at", Type: querykind.FieldTime, Description: "When it was destroyed, empty if not."},
			{Name: "backend_id", Type: querykind.FieldString, Description: "Current id in the sandbox module, empty until it has one."},
			{Name: "backends", Type: querykind.FieldList, Description: "Every id the sandbox module gave the sandbox, oldest first, each with id, created_at and retired_at (empty for the current one)."},
			{Name: "signer_command_id", Type: querykind.FieldString, Description: "Signing helper's command id in the sandbox module, empty without one."},
			{Name: "credentials", Type: querykind.FieldList, Description: "Names of the credentials delivered to the sandbox, sorted."},
		},
		Filters: []querykind.Filter{
			{Name: "project", Type: querykind.FieldID, Description: "Sandboxes of this project."},
			{Name: "kind", Type: querykind.FieldString, Description: "Sandboxes of this kind.", Values: []string{string(exec.KindSession), string(exec.KindDedicated)}},
			{Name: "state", Type: querykind.FieldString, Description: "Sandboxes in this state.", Values: []string{
				string(store.SandboxCreating), string(store.SandboxRunning), string(store.SandboxSuspending),
				string(store.SandboxSuspended), string(store.SandboxDestroyed),
			}},
		},
	}
}

func (k *sandboxKind) List(ctx context.Context, tx *gorm.DB, req querykind.ListRequest) (querykind.Page, error) {
	if err := querykind.CheckFilter(k.Descriptor(), req.Filter); err != nil {
		return querykind.Page{}, err
	}
	filter, err := sandboxFilter(req.Filter)
	if err != nil {
		return querykind.Page{}, err
	}
	var after *store.SandboxPosition
	if req.Cursor != "" {
		at, id, cerr := decodeCursor(sandboxKindName, req.Cursor)
		if cerr != nil {
			return querykind.Page{}, cerr
		}
		after = &store.SandboxPosition{At: at, ID: ids.SandboxID(id)}
	}
	var page querykind.Page
	err = dbtx.ReadOnly(ctx, k.handle, tx, func(tx *gorm.DB) error {
		var qerr error
		if page.Total, qerr = store.CountSandboxes(ctx, tx, filter); qerr != nil {
			return qerr
		}
		rows, qerr := store.ListSandboxes(ctx, tx, filter, after, req.Limit+1)
		if qerr != nil {
			return qerr
		}
		if len(rows) > req.Limit {
			rows = rows[:req.Limit]
			last := rows[len(rows)-1]
			page.Next = encodeCursor(sandboxKindName, last.CreatedAt, string(last.ID))
		}
		for _, s := range rows {
			page.Items = append(page.Items, sandboxSummary(s))
		}
		return nil
	})
	if err != nil {
		return querykind.Page{}, err
	}
	return page, nil
}

func (k *sandboxKind) Get(ctx context.Context, tx *gorm.DB, id string) (querykind.Record, error) {
	var (
		s        store.Sandbox
		backends []store.Backend
	)
	err := dbtx.ReadOnly(ctx, k.handle, tx, func(tx *gorm.DB) error {
		var err error
		if s, err = store.GetSandbox(ctx, tx, ids.SandboxID(id)); err != nil {
			return err
		}
		backends, err = store.Backends(ctx, tx, s.ID)
		return err
	})
	if errors.Is(err, exec.ErrNoSuchSandbox) {
		return nil, fmt.Errorf("%w: sandbox %q", querykind.ErrNotFound, id)
	}
	if err != nil {
		return nil, err
	}
	mounts := make([]map[string]any, len(s.Declaration.Mounts))
	for i, m := range s.Declaration.Mounts {
		mounts[i] = map[string]any{"host_path": m.HostPath, "read_only": m.ReadOnly}
	}
	history := make([]map[string]any, len(backends))
	for i, b := range backends {
		history[i] = map[string]any{"id": b.BackendID, "created_at": timeText(&b.CreatedAt), "retired_at": timeText(b.RetiredAt)}
	}
	return querykind.Record{
		"id":      string(s.ID),
		"key":     string(s.Key),
		"project": string(s.Project),
		"kind":    string(s.Kind),
		"labels":  copyMap(s.Labels),
		"declaration": map[string]any{
			"image":  s.Declaration.Image,
			"mounts": mounts,
			"env":    copyMap(s.Declaration.Env),
		},
		"state":             string(s.State),
		"created_at":        timeText(&s.CreatedAt),
		"running_since":     timeText(s.RunningSince),
		"suspended_at":      timeText(s.SuspendedAt),
		"destroyed_at":      timeText(s.DestroyedAt),
		"backend_id":        s.BackendID,
		"backends":          history,
		"signer_command_id": s.SignerCommandID,
		"credentials":       planNames(s.Plan),
	}, nil
}

func sandboxSummary(s store.Sandbox) querykind.Summary {
	where := "service"
	if s.Project != "" {
		where = string(s.Project)
	}
	return querykind.Summary{ID: string(s.ID), Title: string(s.Kind) + " " + where, Status: string(s.State), Time: s.CreatedAt}
}

// sandboxFilter converts a filter CheckFilter accepted.
func sandboxFilter(in map[string]any) (store.SandboxFilter, error) {
	var f store.SandboxFilter
	if s, ok := in["project"].(string); ok {
		if s == "" {
			return f, fmt.Errorf("%w: key \"project\" is empty", querykind.ErrInvalidFilter)
		}
		f.Project = ids.ProjectID(s)
	}
	if s, ok := in["kind"].(string); ok {
		f.Kind = exec.SandboxKind(s)
	}
	if s, ok := in["state"].(string); ok {
		f.State = store.SandboxState(s)
	}
	return f, nil
}

// planNames returns the sorted names of the named credentials in a stored
// delivery plan record; an unreadable record has none. Credential ids,
// aliases and the digest are not read.
func planNames(plan []byte) []string {
	names := []string{}
	var record struct {
		Named map[string]json.RawMessage `json:"named"`
	}
	if json.Unmarshal(plan, &record) != nil {
		return names
	}
	for name := range record.Named {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

func copyMap(in map[string]string) map[string]string {
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func timeText(t *time.Time) string {
	if t == nil {
		return ""
	}
	return t.UTC().Format(time.RFC3339Nano)
}

// encodeCursor and decodeCursor carry the keyset position (time, id) of the
// sandbox and command kinds, with the name of the kind that made the cursor,
// so one kind refuses the other's; the cursor never carries a sequence number.
func encodeCursor(kind string, at time.Time, id string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(kind + "\n" + at.UTC().Format(time.RFC3339Nano) + "\n" + id))
}

func decodeCursor(kind, text string) (time.Time, string, error) {
	bad := fmt.Errorf("%w: malformed cursor", querykind.ErrInvalidFilter)
	raw, err := base64.RawURLEncoding.DecodeString(text)
	if err != nil {
		return time.Time{}, "", bad
	}
	parts := strings.Split(string(raw), "\n")
	if len(parts) != 3 || parts[0] != kind || parts[2] == "" {
		return time.Time{}, "", bad
	}
	t, err := time.Parse(time.RFC3339Nano, parts[1])
	if err != nil {
		return time.Time{}, "", bad
	}
	return t.UTC(), parts[2], nil
}
