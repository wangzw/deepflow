package reads

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/wangzw/deepflow/internal/external"
)

// RequiredCheck is a check that a branch requires.
type RequiredCheck struct {
	// Context is the name the check reports under: a check run's name or a
	// commit status's context.
	Context string
	// AppID is the GitHub App that must report the check; 0 means any source.
	AppID int64
}

const adminRequired = "reading the required checks of a protected branch needs admin permission on the repository"

// requiredChecks reads the required checks of branch in the repository at
// path, merged from classic branch protection and the rulesets in force,
// sorted and without duplicates; an empty result means none are declared.
// Classic protection that may be on is read only with admin permission on
// the repository, and without it the error wraps a *external.RejectedError.
// Transport errors, not found for an absent branch included, are returned
// unchanged.
func (r *Reader) requiredChecks(ctx context.Context, path, branch string) ([]RequiredCheck, error) {
	branchPath := path + "/branches/" + escapeBranch(branch)
	var reply struct {
		Protected  *bool `json:"protected"`
		Protection *struct {
			Enabled *bool `json:"enabled"`
		} `json:"protection"`
	}
	if err := r.get(ctx, branchPath, nil, &reply); err != nil {
		return nil, err
	}
	if reply.Protected == nil {
		return nil, fmt.Errorf("reads: GET %s: reply lacks protected", branchPath)
	}
	if !*reply.Protected {
		return nil, nil
	}
	checks, err := r.rulesetChecks(ctx, path, branch)
	if err != nil {
		return nil, err
	}
	if p := reply.Protection; p == nil || p.Enabled == nil || *p.Enabled {
		classic, err := r.classicChecks(ctx, path, branchPath, branch)
		if err != nil {
			return nil, err
		}
		checks = append(checks, classic...)
	}
	slices.SortFunc(checks, func(a, b RequiredCheck) int {
		return cmp.Or(cmp.Compare(a.Context, b.Context), cmp.Compare(a.AppID, b.AppID))
	})
	return slices.Compact(checks), nil
}

// rulesetChecks reads the required status checks of the rulesets in force on
// branch.
func (r *Reader) rulesetChecks(ctx context.Context, path, branch string) ([]RequiredCheck, error) {
	type rule struct {
		Type       string `json:"type"`
		Parameters struct {
			RequiredStatusChecks []struct {
				Context       string `json:"context"`
				IntegrationID *int64 `json:"integration_id"`
			} `json:"required_status_checks"`
		} `json:"parameters"`
	}
	list := fmt.Sprintf("rules of branch %q", branch)
	rules, err := readPages(ctx, r, list, path+"/rules/branches/"+escapeBranch(branch), nil,
		func(p *[]rule) []rule { return *p })
	if err != nil {
		return nil, err
	}
	var checks []RequiredCheck
	for _, rl := range rules {
		if rl.Type != "required_status_checks" {
			continue
		}
		for _, c := range rl.Parameters.RequiredStatusChecks {
			checks = append(checks, RequiredCheck{Context: c.Context, AppID: source(c.IntegrationID)})
		}
	}
	return checks, nil
}

// classicChecks reads the required status checks of the classic protection
// of the branch at branchPath, refusing without admin permission on the
// repository. A not-found reply means the protection requires no checks.
func (r *Reader) classicChecks(ctx context.Context, path, branchPath, branch string) ([]RequiredCheck, error) {
	var repo struct {
		Permissions struct {
			Admin bool `json:"admin"`
		} `json:"permissions"`
	}
	if err := r.get(ctx, path, nil, &repo); err != nil {
		return nil, err
	}
	if !repo.Permissions.Admin {
		return nil, fmt.Errorf("reads: branch %q: %w", branch, &external.RejectedError{Text: adminRequired})
	}
	var reply struct {
		Contexts []string `json:"contexts"`
		Checks   []struct {
			Context string `json:"context"`
			AppID   *int64 `json:"app_id"`
		} `json:"checks"`
	}
	err := r.get(ctx, branchPath+"/protection/required_status_checks", nil, &reply)
	if errors.Is(err, external.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var checks []RequiredCheck
	listed := map[string]bool{}
	for _, c := range reply.Checks {
		checks = append(checks, RequiredCheck{Context: c.Context, AppID: source(c.AppID)})
		listed[c.Context] = true
	}
	for _, name := range reply.Contexts {
		if !listed[name] {
			checks = append(checks, RequiredCheck{Context: name})
		}
	}
	return checks, nil
}

// source maps an app or integration id of a reply to RequiredCheck.AppID:
// absent, null or negative means any source.
func source(id *int64) int64 {
	if id == nil || *id < 0 {
		return 0
	}
	return *id
}
