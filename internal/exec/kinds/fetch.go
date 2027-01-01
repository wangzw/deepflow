package kinds

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/internal/store"
)

// FetchTable is the table the kind "exec.credential_fetch" covers.
const FetchTable = "exec_credential_fetches"

const fetchKindName = exec.ModuleName + ".credential_fetch"

type fetchKind struct {
	handle *gorm.DB
}

// NewFetchKind returns the query kind "exec.credential_fetch" over exec's
// records of taking named credentials for a command, newest first. handle is
// used only when a call gets no transaction.
func NewFetchKind(handle *gorm.DB) querykind.Kind {
	return &fetchKind{handle: handle}
}

func (*fetchKind) Descriptor() querykind.Descriptor {
	return querykind.Descriptor{
		Name:        fetchKindName,
		Module:      exec.ModuleName,
		Description: "Records of taking named credentials for a command before it starts, newest first. A record holds names and reasons, never a credential value.",
		Tables:      []string{FetchTable},
		Fields: []querykind.Field{
			{Name: "id", Type: querykind.FieldID, Description: "Command id and sequence number, joined by a colon."},
			{Name: "command", Type: querykind.FieldID, Description: "The command the credentials were taken for."},
			{Name: "seq", Type: querykind.FieldInteger, Description: "Order of the record among the command's records."},
			{Name: "project", Type: querykind.FieldID, Description: "Project of the command's sandbox, empty for a service-level sandbox."},
			{Name: "origin", Type: querykind.FieldString, Description: "Who asked for the command."},
			{Name: "at", Type: querykind.FieldTime, Description: "When the credentials were taken."},
			{Name: "names", Type: querykind.FieldList, Description: "Names of the credentials asked for."},
			{Name: "ok", Type: querykind.FieldBoolean, Description: "Whether every credential was available."},
			{Name: "missing", Type: querykind.FieldList, Description: "Credentials that were not available, each with its name and reason."},
		},
		Filters: []querykind.Filter{
			{Name: "command", Type: querykind.FieldID, Description: "Records of this command."},
			{Name: "project", Type: querykind.FieldID, Description: "Records of commands in this project."},
			{Name: "origin", Type: querykind.FieldString, Description: "Records of commands asked for by this origin."},
			{Name: "ok", Type: querykind.FieldBoolean, Description: "Records that did (true) or did not (false) find every credential."},
			{Name: "from", Type: querykind.FieldTime, Description: "Records at or after this time."},
			{Name: "to", Type: querykind.FieldTime, Description: "Records before this time."},
		},
	}
}

func (k *fetchKind) List(ctx context.Context, tx *gorm.DB, req querykind.ListRequest) (querykind.Page, error) {
	if err := querykind.CheckFilter(k.Descriptor(), req.Filter); err != nil {
		return querykind.Page{}, err
	}
	filter, err := fetchFilter(req.Filter)
	if err != nil {
		return querykind.Page{}, err
	}
	var after *store.FetchPosition
	if req.Cursor != "" {
		p, cerr := decodeFetchCursor(req.Cursor)
		if cerr != nil {
			return querykind.Page{}, cerr
		}
		after = &p
	}
	var page querykind.Page
	err = dbtx.ReadOnly(ctx, k.handle, tx, func(tx *gorm.DB) error {
		var qerr error
		if page.Total, qerr = store.CountFetches(ctx, tx, filter); qerr != nil {
			return qerr
		}
		rows, qerr := store.ListFetches(ctx, tx, filter, after, req.Limit+1)
		if qerr != nil {
			return qerr
		}
		if len(rows) > req.Limit {
			rows = rows[:req.Limit]
			last := rows[len(rows)-1]
			page.Next = encodeFetchCursor(store.FetchPosition{At: last.At, Command: last.Command, Seq: last.Seq})
		}
		for _, f := range rows {
			page.Items = append(page.Items, fetchSummary(f))
		}
		return nil
	})
	if err != nil {
		return querykind.Page{}, err
	}
	return page, nil
}

func (k *fetchKind) Get(ctx context.Context, tx *gorm.DB, id string) (querykind.Record, error) {
	command, seq, ok := parseFetchID(id)
	if !ok {
		return nil, fmt.Errorf("%w: credential fetch %q", querykind.ErrNotFound, id)
	}
	var f store.Fetch
	err := dbtx.ReadOnly(ctx, k.handle, tx, func(tx *gorm.DB) error {
		var err error
		f, err = store.FetchByKey(ctx, tx, command, seq)
		return err
	})
	if errors.Is(err, store.ErrNoFetch) {
		return nil, fmt.Errorf("%w: credential fetch %q", querykind.ErrNotFound, id)
	}
	if err != nil {
		return nil, err
	}
	missing := make([]map[string]string, len(f.Missing))
	for i, m := range f.Missing {
		missing[i] = map[string]string{"name": m.Name, "reason": string(m.Reason)}
	}
	return querykind.Record{
		"id":      fetchID(f),
		"command": string(f.Command),
		"seq":     f.Seq,
		"project": string(f.Project),
		"origin":  string(f.Origin),
		"at":      f.At.UTC().Format(time.RFC3339Nano),
		"names":   append([]string{}, f.Names...),
		"ok":      f.OK,
		"missing": missing,
	}, nil
}

func fetchID(f store.Fetch) string {
	return string(f.Command) + ":" + strconv.Itoa(f.Seq)
}

// parseFetchID splits "<command id>:<seq>"; a command id has no colon.
func parseFetchID(id string) (ids.CommandID, int, bool) {
	command, text, ok := strings.Cut(id, ":")
	if !ok || command == "" {
		return "", 0, false
	}
	seq, ok := canonicalSeq(text)
	return ids.CommandID(command), seq, ok
}

func canonicalSeq(text string) (int, bool) {
	seq, err := strconv.Atoi(text)
	if err != nil || seq < 1 || strconv.Itoa(seq) != text {
		return 0, false
	}
	return seq, true
}

func fetchSummary(f store.Fetch) querykind.Summary {
	status := "ok"
	if !f.OK {
		status = "missing"
	}
	return querykind.Summary{ID: fetchID(f), Title: strings.Join(f.Names, ", "), Status: status, Time: f.At}
}

// fetchFilter converts a filter CheckFilter accepted.
func fetchFilter(in map[string]any) (store.FetchFilter, error) {
	var f store.FetchFilter
	for _, key := range []string{"command", "project", "origin"} {
		if s, ok := in[key].(string); ok && s == "" {
			return f, fmt.Errorf("%w: key %q is empty", querykind.ErrInvalidFilter, key)
		}
	}
	if s, ok := in["command"].(string); ok {
		f.Command = ids.CommandID(s)
	}
	if s, ok := in["project"].(string); ok {
		f.Project = ids.ProjectID(s)
	}
	if s, ok := in["origin"].(string); ok {
		f.Origin = exec.OriginID(s)
	}
	if b, ok := in["ok"].(bool); ok {
		f.OK = &b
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

func encodeFetchCursor(p store.FetchPosition) string {
	text := p.At.UTC().Format(time.RFC3339Nano) + "\n" + string(p.Command) + "\n" + strconv.Itoa(p.Seq)
	return base64.RawURLEncoding.EncodeToString([]byte(text))
}

func decodeFetchCursor(text string) (store.FetchPosition, error) {
	bad := fmt.Errorf("%w: malformed cursor", querykind.ErrInvalidFilter)
	raw, err := base64.RawURLEncoding.DecodeString(text)
	if err != nil {
		return store.FetchPosition{}, bad
	}
	parts := strings.Split(string(raw), "\n")
	if len(parts) != 3 || parts[1] == "" {
		return store.FetchPosition{}, bad
	}
	at, err := time.Parse(time.RFC3339Nano, parts[0])
	if err != nil {
		return store.FetchPosition{}, bad
	}
	seq, ok := canonicalSeq(parts[2])
	if !ok {
		return store.FetchPosition{}, bad
	}
	return store.FetchPosition{At: at.UTC(), Command: ids.CommandID(parts[1]), Seq: seq}, nil
}
