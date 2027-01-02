package querykinds

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/internal/store"
)

const (
	projectKindName = train.ModuleName + ".project"
	projectsTable   = "train_projects"
	targetsTable    = "train_targets"
	// itemListBudget bounds a list field inside an object of a list field.
	itemListBudget = 1 << 10
)

// projectKind is the query kind over the projects, in project id order.
type projectKind struct{ s store.ReadRepository }

func (projectKind) Descriptor() querykind.Descriptor {
	return querykind.Descriptor{
		Name:        projectKindName,
		Module:      train.ModuleName,
		Description: "Projects with a train: its params, pause, counters, sandbox condition and target branches, in project id order.",
		Tables:      []string{projectsTable, targetsTable},
		Fields: []querykind.Field{
			{Name: "project", Type: querykind.FieldID, Description: "The project."},
			{Name: "params", Type: querykind.FieldObject, Description: "Train params: basic check command, build credential names, segment and retry limits, and the poll interval and timeouts as duration text."},
			{Name: "paused", Type: querykind.FieldBoolean, Description: "True while the project's train is paused."},
			{Name: "paused_since", Type: querykind.FieldTime, Description: "When the pause began; null when not paused."},
			{Name: "sandbox", Type: querykind.FieldObject, Description: "Why the project sandbox cannot be used (cause, directory, credential names); null when it can."},
			{Name: "counters", Type: querykind.FieldObject, Description: "The next entry sequence number, report number, segment number and event sequence number."},
			{Name: "targets", Type: querykind.FieldList, Description: "Records of the target branches, with each one's tip, breakage, rollback walk and yield preparation; cut to a size budget."},
			{Name: "targets_total", Type: querykind.FieldInteger, Description: "Number of target branches, cut or not."},
		},
		Filters: projectFilters(),
	}
}

func (k projectKind) List(ctx context.Context, tx *gorm.DB, req querykind.ListRequest) (querykind.Page, error) {
	return listProjects(ctx, k.s, tx, k.Descriptor(), req)
}

func (k projectKind) Get(ctx context.Context, tx *gorm.DB, id string) (querykind.Record, error) {
	project, err := projectIDOf(id)
	if err != nil {
		return nil, err
	}
	var rec querykind.Record
	err = inTx(ctx, k.s, tx, func(tx *gorm.DB) error {
		p, readErr := readProject(ctx, k.s, tx, project)
		if readErr != nil {
			return readErr
		}
		targets, readErr := k.s.Targets(ctx, tx, store.TargetFilter{Projects: []ids.ProjectID{project}})
		if readErr != nil {
			return fmt.Errorf("train: reading the targets of a project: %w", readErr)
		}
		rec, readErr = projectRecord(p, targets)
		return readErr
	})
	return rec, err
}

// projectFilters are the filters of the kinds that list projects.
func projectFilters() []querykind.Filter {
	return []querykind.Filter{
		{Name: "project", Type: querykind.FieldID, Description: "The project.", Multiple: true},
		{Name: "paused", Type: querykind.FieldBoolean, Description: "True for paused projects, false for the others."},
	}
}

// readProject returns the record of a project that has a row, or an error
// wrapping querykind.ErrNotFound.
func readProject(ctx context.Context, s store.ReadRepository, tx *gorm.DB, project ids.ProjectID) (store.ProjectRecord, error) {
	p, err := s.Project(ctx, tx, project)
	if err != nil {
		return store.ProjectRecord{}, fmt.Errorf("train: reading a project: %w", err)
	}
	if !p.Known {
		return store.ProjectRecord{}, fmt.Errorf("%w: project %q", querykind.ErrNotFound, project)
	}
	return p, nil
}

// listProjects lists the projects as the kind described by d, in project id
// order, paging in memory since a project has one row.
func listProjects(ctx context.Context, s store.ReadRepository, tx *gorm.DB, d querykind.Descriptor, req querykind.ListRequest) (querykind.Page, error) {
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
	projects, err := filterIDs[ids.ProjectID](req.Filter, "project")
	if err != nil {
		return querykind.Page{}, err
	}
	paused, err := filterBool(req.Filter, "paused")
	if err != nil {
		return querykind.Page{}, err
	}

	var page querykind.Page
	err = inTx(ctx, s, tx, func(tx *gorm.DB) error {
		all, readErr := s.Projects(ctx, tx)
		if readErr != nil {
			return fmt.Errorf("train: listing projects: %w", readErr)
		}
		slices.SortFunc(all, func(a, b store.ProjectRecord) int { return strings.Compare(string(a.Project), string(b.Project)) })
		more := false
		for _, p := range all {
			if projects != nil && !slices.Contains(projects, p.Project) {
				continue
			}
			isPaused := !p.PausedSince.IsZero()
			if paused != nil && *paused != isPaused {
				continue
			}
			page.Total++
			if after != nil && p.Project <= after.Project {
				continue
			}
			if len(page.Items) == req.Limit {
				more = true
				continue
			}
			status := "active"
			if isPaused {
				status = "paused"
			}
			page.Items = append(page.Items, querykind.Summary{ID: string(p.Project), Title: string(p.Project), Status: status, Time: p.PausedSince.UTC()})
		}
		if more {
			page.Next = encodeCursor(d.Name, store.Position{Project: ids.ProjectID(page.Items[len(page.Items)-1].ID)})
		}
		return nil
	})
	return page, err
}

// timeText is the text of t in UTC.
func timeText(t time.Time) string { return t.UTC().Format(time.RFC3339Nano) }

// optTime is the text of t, or nil for the zero time.
func optTime(t time.Time) any {
	if t.IsZero() {
		return nil
	}
	return timeText(t)
}

// setBounded stores the longest prefix of list that fits budget under key in
// m, and the length of list under key+"_total".
func setBounded[T any](m map[string]any, key string, list []T, budget int) error {
	kept, total, err := boundList(list, budget)
	if err != nil {
		return fmt.Errorf("train: encoding %s: %w", key, err)
	}
	m[key] = kept
	m[key+"_total"] = total
	return nil
}

// setTexts is setBounded for texts, each cut to entryTextLimit.
func setTexts[T ~string](m map[string]any, key string, list []T, budget int) error {
	cut := make([]string, len(list))
	for i, s := range list {
		cut[i] = cutText(string(s), entryTextLimit)
	}
	return setBounded(m, key, cut, budget)
}

func projectRecord(p store.ProjectRecord, targets []store.TargetRecord) (querykind.Record, error) {
	params := map[string]any{
		"basic_check_command": cutText(p.Params.BasicCheckCommand, detailTextLimit),
		"max_segments":        p.Params.MaxSegments,
		"check_poll_interval": p.Params.CheckPollInterval.String(),
		"max_check_retries":   p.Params.MaxCheckRetries,
		"max_local_failures":  p.Params.MaxLocalFailures,
		"step_timeout":        p.Params.StepTimeout.String(),
		"failure_deadline":    p.Params.FailureDeadline.String(),
	}
	if err := setTexts(params, "build_credentials", p.Params.BuildCredentials, itemListBudget); err != nil {
		return nil, err
	}
	var sandbox any
	if c := p.Sandbox; c != nil {
		m := map[string]any{"cause": c.Cause, "directory": c.Directory}
		if err := setTexts(m, "credentials", c.Credentials, itemListBudget); err != nil {
			return nil, err
		}
		sandbox = m
	}
	rec := querykind.Record{
		"project":      string(p.Project),
		"params":       params,
		"paused":       !p.PausedSince.IsZero(),
		"paused_since": optTime(p.PausedSince),
		"sandbox":      sandbox,
		"counters": map[string]any{
			"next_entry_seq":      p.Counters.NextEntrySeq,
			"next_report_number":  p.Counters.NextReportNumber,
			"next_segment_number": p.Counters.NextSegmentNumber,
			"next_event_seq":      p.Counters.NextEventSeq,
		},
	}
	records := make([]map[string]any, len(targets))
	for i, t := range targets {
		var err error
		if records[i], err = targetRecord(t); err != nil {
			return nil, err
		}
	}
	if err := setBounded(rec, "targets", records, listBudget); err != nil {
		return nil, err
	}
	return rec, nil
}

func targetRecord(t store.TargetRecord) (map[string]any, error) {
	m := map[string]any{
		"target":              cutText(t.Target, entryTextLimit),
		"tip":                 t.Tip,
		"target_exists":       t.TargetExists,
		"broken":              t.Broken,
		"failing_commit":      t.FailingCommit,
		"last_passing_commit": t.LastPassingCommit,
		"tip_check_retries":   t.TipCheckRetries,
		"waive_refused":       t.WaiveRefused,
		"tip_read_key":        t.TipReadKey,
		"tip_updates":         t.TipUpdates,
		"check_usage":         t.CheckUsage,
		"landed_while_broken": t.LandedWhileBroken,
		"fetched_tip":         t.FetchedTip,
		"fetched_against":     t.FetchedAgainst,
		"rollback_walk":       nil,
		"yield_preparation":   nil,
	}
	if err := setTexts(m, "tip_failed_checks", t.TipFailedChecks, itemListBudget); err != nil {
		return nil, err
	}
	if err := setTexts(m, "landed_since_pass", t.LandedSincePass, itemListBudget); err != nil {
		return nil, err
	}
	if w := t.RollbackWalk; w != nil {
		walk := map[string]any{"from": w.From, "tip": w.Tip, "start": w.Start, "below": w.Below, "first": w.First}
		gone := make([]map[string]any, len(w.Gone))
		for i, g := range w.Gone {
			gone[i] = map[string]any{"entry": g.Entry, "unit": g.Unit, "approval": g.Approval, "landed_tip": g.LandedTip, "as_landed": g.AsLanded}
		}
		if err := setBounded(walk, "gone", gone, itemListBudget); err != nil {
			return nil, err
		}
		m["rollback_walk"] = walk
	}
	if y := t.YieldPreparation; y != nil {
		m["yield_preparation"] = map[string]any{
			"entry": y.Entry, "segment": y.Segment, "resume_key": y.ResumeKey, "resumed": y.Resumed,
			"credentials_key": y.CredentialsKey, "credentials_checked": y.CredentialsChecked,
		}
	}
	return m, nil
}
