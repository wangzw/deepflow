package querykinds

import (
	"context"
	"fmt"
	"strings"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/internal/store"
)

const (
	baseCheckKindName = train.ModuleName + ".base_check"
	baseChecksTable   = "train_base_checks"
)

// baseCheckKind is the query kind over the results of the basic check on a
// base, in project, base and command digest order.
type baseCheckKind struct{ s store.ReadRepository }

func (baseCheckKind) Descriptor() querykind.Descriptor {
	return querykind.Descriptor{
		Name:        baseCheckKindName,
		Module:      train.ModuleName,
		Description: "Results of the basic check on a base commit: whether it passed and, if not, the failure summary, in project, base and command digest order.",
		Tables:      []string{baseChecksTable},
		Fields: []querykind.Field{
			{Name: "project", Type: querykind.FieldID, Description: "The project."},
			{Name: "base", Type: querykind.FieldString, Description: "The base commit that was checked."},
			{Name: "command_digest", Type: querykind.FieldString, Description: "Identifies the basic check command that ran."},
			{Name: "passed", Type: querykind.FieldBoolean, Description: "True when the check passed."},
			{Name: "failure_summary", Type: querykind.FieldString, Description: "Why the check failed, cut when long; empty when it passed."},
			{Name: "recorded_at", Type: querykind.FieldTime, Description: "When the result was recorded."},
		},
		Filters: []querykind.Filter{
			{Name: "project", Type: querykind.FieldID, Description: "The project.", Multiple: true},
			{Name: "passed", Type: querykind.FieldBoolean, Description: "True keeps the results that passed, false those that failed."},
		},
	}
}

func (k baseCheckKind) List(ctx context.Context, tx *gorm.DB, req querykind.ListRequest) (querykind.Page, error) {
	d := k.Descriptor()
	if err := checkLimit(req.Limit); err != nil {
		return querykind.Page{}, err
	}
	if err := querykind.CheckFilter(d, req.Filter); err != nil {
		return querykind.Page{}, err
	}
	after, err := decodeCursor(d.Name, req.Cursor)
	if err != nil {
		return querykind.Page{}, err
	}
	var f store.BaseCheckFilter
	if f.Projects, err = filterIDs[ids.ProjectID](req.Filter, "project"); err != nil {
		return querykind.Page{}, err
	}
	if f.Passed, err = filterBool(req.Filter, "passed"); err != nil {
		return querykind.Page{}, err
	}
	var page querykind.Page
	err = inTx(ctx, k.s, tx, func(tx *gorm.DB) error {
		checks, total, readErr := k.s.BaseCheckPage(ctx, tx, f, after, req.Limit+1)
		if readErr != nil {
			return fmt.Errorf("train: listing base checks: %w", readErr)
		}
		page.Total = total
		if len(checks) > req.Limit {
			checks = checks[:req.Limit]
			last := checks[len(checks)-1]
			page.Next = encodeCursor(d.Name, store.Position{Project: last.Project, Base: last.Base, Digest: last.CommandDigest})
		}
		for _, c := range checks {
			status := "failed"
			if c.Passed {
				status = "passed"
			}
			page.Items = append(page.Items, querykind.Summary{
				ID: recordID(c.Project, string(c.Base), c.CommandDigest), Title: string(c.Base), Status: status, Time: c.RecordedAt.UTC(),
			})
		}
		return nil
	})
	if err != nil {
		return querykind.Page{}, err
	}
	return page, nil
}

func (k baseCheckKind) Get(ctx context.Context, tx *gorm.DB, id string) (querykind.Record, error) {
	project, rest, err := splitRecordID(id)
	if err != nil {
		return nil, err
	}
	base, digest, found := strings.Cut(rest, "/")
	if !found || base == "" || digest == "" {
		return nil, missing("base check", id)
	}
	var rec querykind.Record
	err = inTx(ctx, k.s, tx, func(tx *gorm.DB) error {
		c, exists, readErr := k.s.BaseCheck(ctx, tx, project, train.Commit(base), digest)
		if readErr != nil {
			return fmt.Errorf("train: reading a base check: %w", readErr)
		}
		if !exists {
			return missing("base check", id)
		}
		rec = querykind.Record{
			"project": string(c.Project), "base": string(c.Base), "command_digest": cutText(c.CommandDigest, entryTextLimit),
			"passed": c.Passed, "failure_summary": cutText(c.FailureSummary, detailTextLimit), "recorded_at": timeText(c.RecordedAt),
		}
		return nil
	})
	return rec, err
}
