package store

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/external"
)

// Kinds returns one query kind for each of external's tables, named
// "external.<kind>". The kinds read in the caller's transaction and need no
// store state; a call without a transaction is an error.
func Kinds() []querykind.Kind {
	return []querykind.Kind{
		projectsKind(),
		pendingKind(),
		targetBranchesKind(),
		issuesKind(),
		commentsKind(),
		progressKind(),
		changesKind(),
		writeRecordsKind(),
		tokenStatesKind(),
		forgeCredentialsKind(),
	}
}

// tableKind is a query kind over the rows R of one table.
type tableKind[R any] struct {
	desc querykind.Descriptor
	// order is the ORDER BY clause; it ends in the primary key, so pages are
	// stable.
	order string
	// columns maps a filter name to the column it tests for equality.
	columns map[string]string
	// where turns an id into a condition on the primary key; ok is false for
	// an id that names no row.
	where   func(id string) (cond string, args []any, ok bool)
	summary func(R) querykind.Summary
	record  func(R) querykind.Record
}

func (k *tableKind[R]) Descriptor() querykind.Descriptor { return k.desc }

func (k *tableKind[R]) List(ctx context.Context, tx *gorm.DB, req querykind.ListRequest) (querykind.Page, error) {
	if err := querykind.CheckFilter(k.desc, req.Filter); err != nil {
		return querykind.Page{}, err
	}
	offset, err := decodeOffset(req.Cursor)
	if err != nil {
		return querykind.Page{}, err
	}
	var page querykind.Page
	err = k.read(ctx, tx, func(tx *gorm.DB) error {
		filtered := func() *gorm.DB {
			q := tx.Model(new(R))
			for name, value := range req.Filter {
				q = q.Where(k.columns[name]+" = ?", value)
			}
			return q
		}
		var total int64
		if cerr := filtered().Count(&total).Error; cerr != nil {
			return fmt.Errorf("external: counting %s: %w", k.desc.Name, cerr)
		}
		page.Total = int(total)
		var rows []R
		if lerr := filtered().Order(k.order).Offset(offset).Limit(req.Limit).Find(&rows).Error; lerr != nil {
			return fmt.Errorf("external: listing %s: %w", k.desc.Name, lerr)
		}
		for _, r := range rows {
			page.Items = append(page.Items, k.summary(r))
		}
		if offset+len(rows) < page.Total {
			page.Next = "o" + strconv.Itoa(offset+len(rows))
		}
		return nil
	})
	if err != nil {
		return querykind.Page{}, err
	}
	return page, nil
}

func (k *tableKind[R]) Get(ctx context.Context, tx *gorm.DB, id string) (querykind.Record, error) {
	cond, args, ok := k.where(id)
	if !ok {
		return nil, fmt.Errorf("%w: %s %q", querykind.ErrNotFound, k.desc.Name, id)
	}
	var row R
	err := k.read(ctx, tx, func(tx *gorm.DB) error {
		return tx.Where(cond, args...).Take(&row).Error
	})
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, fmt.Errorf("%w: %s %q", querykind.ErrNotFound, k.desc.Name, id)
	}
	if err != nil {
		return nil, fmt.Errorf("external: reading %s %q: %w", k.desc.Name, id, err)
	}
	return k.record(row), nil
}

func (k *tableKind[R]) read(ctx context.Context, tx *gorm.DB, fn func(tx *gorm.DB) error) error {
	if tx == nil {
		return fmt.Errorf("external: %s needs the caller's transaction", k.desc.Name)
	}
	return dbtx.ReadOnly(ctx, nil, tx, fn)
}

func decodeOffset(cursor string) (int, error) {
	if cursor == "" {
		return 0, nil
	}
	n, err := strconv.Atoi(strings.TrimPrefix(cursor, "o"))
	if err != nil || !strings.HasPrefix(cursor, "o") || n < 0 {
		return 0, fmt.Errorf("%w: malformed cursor", querykind.ErrInvalidFilter)
	}
	return n, nil
}

func stamp(t time.Time) string { return t.UTC().Format(time.RFC3339Nano) }

// stampPtr is nil for an instant that has not happened.
func stampPtr(t *time.Time) any {
	if t == nil {
		return nil
	}
	return stamp(*t)
}

// stampSet is nil for the zero time, which a NOT NULL column holds for an
// instant that has not happened.
func stampSet(t time.Time) any {
	if t.IsZero() {
		return nil
	}
	return stamp(t)
}

func orZero(t *time.Time) time.Time {
	if t == nil {
		return time.Time{}
	}
	return *t
}

// byKey conditions on one primary key column.
func byKey(column string) func(string) (string, []any, bool) {
	return func(id string) (string, []any, bool) { return column + " = ?", []any{id}, id != "" }
}

// byPair conditions on two primary key columns; the id is the first column's
// value, a slash, and the second's. A first value holds no slash.
func byPair(first, second string) func(string) (string, []any, bool) {
	return func(id string) (string, []any, bool) {
		a, b, ok := strings.Cut(id, "/")
		return first + " = ? AND " + second + " = ?", []any{a, b}, ok && a != "" && b != ""
	}
}

func field(name string, t querykind.FieldType, description string) querykind.Field {
	return querykind.Field{Name: name, Type: t, Description: description}
}

func filter(name string, t querykind.FieldType, description string, values ...string) querykind.Filter {
	return querykind.Filter{Name: name, Type: t, Description: description, Values: values}
}

var (
	projectFilter = filter("project", querykind.FieldID, "Project id.")
	forgeFilter   = filter("forge", querykind.FieldString, "Forge URL.")
)

func projectsKind() querykind.Kind {
	return &tableKind[ProjectRow]{
		desc: querykind.Descriptor{
			Name:        "external.projects",
			Module:      external.ModuleName,
			Description: "Confirmed projects, by name. The id is the project id.",
			Tables:      []string{ProjectRow{}.TableName()},
			Fields: []querykind.Field{
				field("id", querykind.FieldID, "Project id."),
				field("name", querykind.FieldString, "Project name."),
				field("root", querykind.FieldString, "Repository root."),
				field("memory_dir", querykind.FieldString, "Memory directory."),
				field("remote_url", querykind.FieldString, "Remote URL."),
				field("forge_url", querykind.FieldString, "Forge URL."),
				field("repo_id", querykind.FieldString, "Repository id on the forge."),
				field("repo_path", querykind.FieldString, "Repository path on the forge."),
				field("default_branch", querykind.FieldString, "Default branch."),
				field("observe_interval", querykind.FieldInteger, "Observation interval in nanoseconds; 0 means the default."),
				field("registered_at", querykind.FieldTime, "When the registration in effect was saved."),
				field("confirmed_at", querykind.FieldTime, "When the first registration was confirmed."),
			},
			Filters: []querykind.Filter{
				filter("project", querykind.FieldID, "Project id."), forgeFilter,
				filter("name", querykind.FieldString, "Project name."),
			},
		},
		order:   "name, id",
		columns: map[string]string{"project": "id", "forge": "forge_url", "name": "name"},
		where:   byKey("id"),
		summary: func(r ProjectRow) querykind.Summary {
			return querykind.Summary{ID: r.ID, Title: r.Name, Status: "confirmed", Time: r.ConfirmedAt}
		},
		record: func(r ProjectRow) querykind.Record {
			return querykind.Record{
				"id": r.ID, "name": r.Name, "root": r.Root, "memory_dir": r.MemoryDir,
				"remote_url": r.RemoteURL, "forge_url": r.ForgeURL, "repo_id": r.RepoID,
				"repo_path": r.RepoPath, "default_branch": r.DefaultBranch,
				"observe_interval": int64(r.ObserveInterval),
				"registered_at":    stamp(r.RegisteredAt), "confirmed_at": stamp(r.ConfirmedAt),
			}
		},
	}
}

func pendingKind() querykind.Kind {
	return &tableKind[PendingRegistrationRow]{
		desc: querykind.Descriptor{
			Name:        "external.pending_registrations",
			Module:      external.ModuleName,
			Description: "Saved registrations not yet confirmed, newest first. The id is the project id.",
			Tables:      []string{PendingRegistrationRow{}.TableName()},
			Fields: []querykind.Field{
				field("project", querykind.FieldID, "Project id."),
				field("name", querykind.FieldString, "Project name."),
				field("root", querykind.FieldString, "Repository root."),
				field("memory_dir", querykind.FieldString, "Memory directory."),
				field("remote_url", querykind.FieldString, "Remote URL."),
				field("forge_url", querykind.FieldString, "Forge URL."),
				field("repo_id", querykind.FieldString, "Repository id on the forge."),
				field("repo_path", querykind.FieldString, "Repository path on the forge."),
				field("default_branch", querykind.FieldString, "Default branch."),
				field("observe_interval", querykind.FieldInteger, "Observation interval in nanoseconds; 0 means the default."),
				field("is_new", querykind.FieldBoolean, "True for a first registration, false for an update."),
				field("created_at", querykind.FieldTime, "When the registration was saved."),
			},
			Filters: []querykind.Filter{projectFilter, forgeFilter},
		},
		order:   "created_at DESC, project_id",
		columns: map[string]string{"project": "project_id", "forge": "forge_url"},
		where:   byKey("project_id"),
		summary: func(r PendingRegistrationRow) querykind.Summary {
			status := "update"
			if r.IsNew {
				status = "new"
			}
			return querykind.Summary{ID: r.ProjectID, Title: r.Name, Status: status, Time: r.CreatedAt}
		},
		record: func(r PendingRegistrationRow) querykind.Record {
			return querykind.Record{
				"project": r.ProjectID, "name": r.Name, "root": r.Root, "memory_dir": r.MemoryDir,
				"remote_url": r.RemoteURL, "forge_url": r.ForgeURL, "repo_id": r.RepoID,
				"repo_path": r.RepoPath, "default_branch": r.DefaultBranch,
				"observe_interval": int64(r.ObserveInterval),
				"is_new":           r.IsNew, "created_at": stamp(r.CreatedAt),
			}
		},
	}
}

func targetBranchesKind() querykind.Kind {
	return &tableKind[TargetBranchRow]{
		desc: querykind.Descriptor{
			Name:        "external.target_branches",
			Module:      external.ModuleName,
			Description: "Target branches of projects and their state when last observed, most recently observed first. The id is <project>/<branch>.",
			Tables:      []string{TargetBranchRow{}.TableName()},
			Fields: []querykind.Field{
				field("project", querykind.FieldID, "Project id."),
				field("branch", querykind.FieldString, "Branch name."),
				field("observed", querykind.FieldBoolean, "Whether an observation stored the head and the check state."),
				field("head", querykind.FieldString, "Head commit when last observed."),
				field("branch_exists", querykind.FieldBoolean, "Whether the branch existed when last observed."),
				field("check_state", querykind.FieldString, "Check state of the head."),
				field("check_url", querykind.FieldString, "Link to the checks."),
				field("recorded_at", querykind.FieldTime, "When the branch was first recorded."),
				field("observed_at", querykind.FieldTime, "When the branch was last observed."),
			},
			Filters: []querykind.Filter{
				projectFilter, filter("branch", querykind.FieldString, "Branch name."),
				filter("check_state", querykind.FieldString, "Check state."),
			},
		},
		order:   "observed_at DESC, project_id, branch",
		columns: map[string]string{"project": "project_id", "branch": "branch", "check_state": "check_state"},
		where:   byPair("project_id", "branch"),
		summary: func(r TargetBranchRow) querykind.Summary {
			return querykind.Summary{ID: r.ProjectID + "/" + r.Branch, Title: r.Branch, Status: r.CheckState, Time: orZero(r.ObservedAt)}
		},
		record: func(r TargetBranchRow) querykind.Record {
			return querykind.Record{
				"project": r.ProjectID, "branch": r.Branch, "observed": r.Observed, "head": r.Head,
				"branch_exists": r.BranchExists, "check_state": r.CheckState, "check_url": r.CheckURL,
				"recorded_at": stampPtr(r.RecordedAt), "observed_at": stampPtr(r.ObservedAt),
			}
		},
	}
}

func issuesKind() querykind.Kind {
	return &tableKind[IssueRow]{
		desc: querykind.Descriptor{
			Name:        "external.issues",
			Module:      external.ModuleName,
			Description: "Issues the service opened for items, by project and item. The id is <project>/<item>.",
			Tables:      []string{IssueRow{}.TableName()},
			Fields: []querykind.Field{
				field("project", querykind.FieldID, "Project id."),
				field("item", querykind.FieldID, "Item id."),
				field("issue_ref", querykind.FieldString, "Issue reference on the forge."),
				field("issue_url", querykind.FieldString, "Issue link."),
				field("open", querykind.FieldBoolean, "Whether the issue was open when last observed."),
			},
			Filters: []querykind.Filter{
				projectFilter, filter("item", querykind.FieldID, "Item id."),
				filter("open", querykind.FieldBoolean, "Whether the issue is open."),
			},
		},
		order:   "project_id, item_id",
		columns: map[string]string{"project": "project_id", "item": "item_id", "open": "open"},
		where:   byPair("project_id", "item_id"),
		summary: func(r IssueRow) querykind.Summary {
			status := "closed"
			if r.Open {
				status = "open"
			}
			return querykind.Summary{ID: r.ProjectID + "/" + r.ItemID, Title: r.IssueRef, Status: status}
		},
		record: func(r IssueRow) querykind.Record {
			return querykind.Record{
				"project": r.ProjectID, "item": r.ItemID, "issue_ref": r.IssueRef,
				"issue_url": r.IssueURL, "open": r.Open,
			}
		},
	}
}

func commentsKind() querykind.Kind {
	return &tableKind[CommentRow]{
		desc: querykind.Descriptor{
			Name:        "external.comments",
			Module:      external.ModuleName,
			Description: "Comments seen on issues, without their text, newest first. The id is <project>/<comment id>.",
			Tables:      []string{CommentRow{}.TableName()},
			Fields: []querykind.Field{
				field("project", querykind.FieldID, "Project id."),
				field("comment_id", querykind.FieldString, "Comment id on the forge."),
				field("issue_ref", querykind.FieldString, "Issue reference the comment is on."),
				field("url", querykind.FieldString, "Comment link."),
				field("author", querykind.FieldString, "Author's forge login."),
				field("written_at", querykind.FieldTime, "When the comment was written."),
			},
			Filters: []querykind.Filter{projectFilter, filter("issue_ref", querykind.FieldString, "Issue reference.")},
		},
		order:   "written_at DESC, project_id, comment_id",
		columns: map[string]string{"project": "project_id", "issue_ref": "issue_ref"},
		where:   byPair("project_id", "comment_id"),
		summary: func(r CommentRow) querykind.Summary {
			return querykind.Summary{ID: r.ProjectID + "/" + r.CommentID, Title: r.Author + " on " + r.IssueRef, Time: r.WrittenAt}
		},
		record: func(r CommentRow) querykind.Record {
			return querykind.Record{
				"project": r.ProjectID, "comment_id": r.CommentID, "issue_ref": r.IssueRef,
				"url": r.URL, "author": r.Author, "written_at": stamp(r.WrittenAt),
			}
		},
	}
}

func progressKind() querykind.Kind {
	return &tableKind[ObservationProgressRow]{
		desc: querykind.Descriptor{
			Name:        "external.observation_progress",
			Module:      external.ModuleName,
			Description: "How far observation of each project has read and how its latest round ended, latest round first. The id is the project id.",
			Tables:      []string{ObservationProgressRow{}.TableName()},
			Fields: []querykind.Field{
				field("project", querykind.FieldID, "Project id."),
				field("issue_position", querykind.FieldTime, "Issue read position."),
				field("comment_position", querykind.FieldTime, "Comment read position."),
				field("last_success_at", querykind.FieldTime, "When a round last succeeded."),
				field("last_round_started_at", querykind.FieldTime, "When the latest round started."),
				field("last_round_succeeded", querykind.FieldBoolean, "Whether the latest round succeeded."),
				field("last_round_cause", querykind.FieldString, "Why the latest round failed."),
				field("last_round_text", querykind.FieldText, "Failure text of the latest round."),
				field("last_round_resume_at", querykind.FieldTime, "When observation resumes after the latest failure."),
			},
			Filters: []querykind.Filter{projectFilter},
		},
		order:   "last_round_started_at DESC, project_id",
		columns: map[string]string{"project": "project_id"},
		where:   byKey("project_id"),
		summary: func(r ObservationProgressRow) querykind.Summary {
			status := "failed"
			switch {
			case r.LastRoundStartedAt == nil:
				status = "none"
			case r.LastRoundSucceeded:
				status = "succeeded"
			}
			return querykind.Summary{ID: r.ProjectID, Title: r.ProjectID, Status: status, Time: orZero(r.LastRoundStartedAt)}
		},
		record: func(r ObservationProgressRow) querykind.Record {
			return querykind.Record{
				"project": r.ProjectID, "issue_position": stampPtr(r.IssuePosition),
				"comment_position": stampPtr(r.CommentPosition), "last_success_at": stampPtr(r.LastSuccessAt),
				"last_round_started_at": stampPtr(r.LastRoundStartedAt), "last_round_succeeded": r.LastRoundSucceeded,
				"last_round_cause": r.LastRoundCause, "last_round_text": r.LastRoundText,
				"last_round_resume_at": stampPtr(r.LastRoundResumeAt),
			}
		},
	}
}

func changesKind() querykind.Kind {
	kinds := []string{
		string(external.ChangeIssueCommented), string(external.ChangeIssueClosed),
		string(external.ChangeIssueReopened), string(external.ChangeBranchMoved),
		string(external.ChangeTokenInvalid), string(external.ChangeTokenRestored),
	}
	return &tableKind[ChangeRow]{
		desc: querykind.Descriptor{
			Name:        "external.changes",
			Module:      external.ModuleName,
			Description: "External changes by number, oldest first. The id is the change number.",
			Tables:      []string{ChangeRow{}.TableName()},
			Fields: []querykind.Field{
				field("number", querykind.FieldInteger, "Change number, increasing within the tenant."),
				field("project", querykind.FieldID, "Project id."),
				field("kind", querykind.FieldString, "Kind of change."),
				field("at", querykind.FieldTime, "When the change was appended."),
				field("content", querykind.FieldText, "Fields of the kind as JSON text."),
			},
			Filters: []querykind.Filter{projectFilter, filter("kind", querykind.FieldString, "Kind of change.", kinds...)},
		},
		order:   "number",
		columns: map[string]string{"project": "project_id", "kind": "kind"},
		where: func(id string) (string, []any, bool) {
			n, err := strconv.ParseInt(id, 10, 64)
			return "number = ?", []any{n}, err == nil
		},
		summary: func(r ChangeRow) querykind.Summary {
			return querykind.Summary{ID: strconv.FormatInt(r.Number, 10), Title: r.Kind + " " + r.ProjectID, Status: r.Kind, Time: r.AppendedAt}
		},
		record: func(r ChangeRow) querykind.Record {
			return querykind.Record{
				"number": r.Number, "project": r.ProjectID, "kind": r.Kind,
				"at": stamp(r.AppendedAt), "content": r.Content,
			}
		},
	}
}

func writeRecordsKind() querykind.Kind {
	return &tableKind[WriteRecordRow]{
		desc: querykind.Descriptor{
			Name:        "external.write_records",
			Module:      external.ModuleName,
			Description: "Write operations by idempotency key, newest first, without the operation's content. The id is the idempotency key.",
			Tables:      []string{WriteRecordRow{}.TableName()},
			Fields: []querykind.Field{
				field("idempotency_key", querykind.FieldID, "Idempotency key."),
				field("project", querykind.FieldID, "Project id."),
				field("op_kind", querykind.FieldString, "Kind of operation."),
				field("item", querykind.FieldID, "Item id, for opening an issue."),
				field("request_ref", querykind.FieldString, "Check request reference."),
				field("digest", querykind.FieldString, "Digest of the operation's content."),
				field("state", querykind.FieldString, "sent, succeeded or failed."),
				field("sent_at", querykind.FieldTime, "When the intent was committed; absent when the operation succeeded without a send."),
				field("reruns", querykind.FieldInteger, "Re-run count read before the send."),
				field("outcome", querykind.FieldText, "Outcome as JSON text; empty until the operation succeeded."),
				field("failure_cause", querykind.FieldString, "Why the operation failed."),
				field("failure_text", querykind.FieldText, "Failure text."),
				field("finished_at", querykind.FieldTime, "When the operation finished."),
				field("updated_at", querykind.FieldTime, "When the record last changed."),
			},
			Filters: []querykind.Filter{
				projectFilter, filter("op_kind", querykind.FieldString, "Kind of operation."),
				filter("state", querykind.FieldString, "Record state.", "sent", "succeeded", "failed"),
			},
		},
		order:   "sent_at DESC, idempotency_key",
		columns: map[string]string{"project": "project_id", "op_kind": "op_kind", "state": "state"},
		where:   byKey("idempotency_key"),
		summary: func(r WriteRecordRow) querykind.Summary {
			return querykind.Summary{ID: r.IdempotencyKey, Title: r.OpKind + " " + r.ProjectID, Status: r.State, Time: r.SentAt}
		},
		record: func(r WriteRecordRow) querykind.Record {
			return querykind.Record{
				"idempotency_key": r.IdempotencyKey, "project": r.ProjectID, "op_kind": r.OpKind,
				"item": r.ItemID, "request_ref": r.RequestRef, "digest": r.Digest, "state": r.State,
				"sent_at": stampSet(r.SentAt), "reruns": int64(r.Reruns), "outcome": r.Outcome,
				"failure_cause": r.FailureCause, "failure_text": r.FailureText,
				"finished_at": stampPtr(r.FinishedAt), "updated_at": stampPtr(r.UpdatedAt),
			}
		},
	}
}

func tokenStatesKind() querykind.Kind {
	return &tableKind[TokenStateRow]{
		desc: querykind.Descriptor{
			Name:        "external.token_states",
			Module:      external.ModuleName,
			Description: "Whether each forge's token is invalid, newest change first. The id is the forge URL.",
			Tables:      []string{TokenStateRow{}.TableName()},
			Fields: []querykind.Field{
				field("forge_url", querykind.FieldString, "Forge URL."),
				field("invalid", querykind.FieldBoolean, "Whether the token is invalid."),
				field("failure", querykind.FieldString, "Why the token became invalid."),
				field("since", querykind.FieldTime, "Since when the state holds."),
			},
			Filters: []querykind.Filter{forgeFilter, filter("invalid", querykind.FieldBoolean, "Whether the token is invalid.")},
		},
		order:   "since DESC, forge_url",
		columns: map[string]string{"forge": "forge_url", "invalid": "invalid"},
		where:   byKey("forge_url"),
		summary: func(r TokenStateRow) querykind.Summary {
			status := "valid"
			if r.Invalid {
				status = "invalid"
			}
			return querykind.Summary{ID: r.ForgeURL, Title: r.ForgeURL, Status: status, Time: r.Since}
		},
		record: func(r TokenStateRow) querykind.Record {
			return querykind.Record{"forge_url": r.ForgeURL, "invalid": r.Invalid, "failure": r.Failure, "since": stamp(r.Since)}
		},
	}
}

func forgeCredentialsKind() querykind.Kind {
	return &tableKind[ForgeCredentialRow]{
		desc: querykind.Descriptor{
			Name:        "external.forge_credentials",
			Module:      external.ModuleName,
			Description: "The id of each forge's token credential in the credential module, never the token. The id is the forge URL.",
			Tables:      []string{ForgeCredentialRow{}.TableName()},
			Fields: []querykind.Field{
				field("forge_url", querykind.FieldString, "Forge URL."),
				field("credential_id", querykind.FieldString, "Credential id."),
			},
			Filters: []querykind.Filter{forgeFilter},
		},
		order:   "forge_url",
		columns: map[string]string{"forge": "forge_url"},
		where:   byKey("forge_url"),
		summary: func(r ForgeCredentialRow) querykind.Summary {
			return querykind.Summary{ID: r.ForgeURL, Title: r.ForgeURL}
		},
		record: func(r ForgeCredentialRow) querykind.Record {
			return querykind.Record{"forge_url": r.ForgeURL, "credential_id": r.CredentialID}
		},
	}
}
