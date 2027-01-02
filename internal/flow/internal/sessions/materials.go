package sessions

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"slices"
	"strings"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/internal/planprep"
	"github.com/wangzw/deepflow/internal/flow/internal/steprun"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
	"github.com/wangzw/deepflow/internal/flow/port"
	"github.com/wangzw/deepflow/internal/flow/steps"
)

// StartHook prepares a start of its purpose before anything else is taken.
// It is called with no transaction open.
type StartHook interface {
	BeforeStart(ctx context.Context, a core.Action, execKey string, b core.SessionBrief) (Prepared, error)
}

// Prepared is what a StartHook returns: a non-nil Outcome ends the execution
// with it and no session starts, a failure saying itself whether anything
// started under the key; otherwise Start and StartCommit go into the start's
// data and Lines into the message. A hook's error means it started nothing.
type Prepared struct {
	Outcome     *core.ActionOutcome
	Start       *core.BranchStart
	StartCommit port.Commit
	Lines       []string
}

// MaterialSource supplies the materials of its purpose when the start runs.
// It is called with no transaction open and reads with none or a read-only
// one of its own. An error wrapping planprep.ErrCopyMismatch means a plan
// copy does not match the ledger. A source may return port.ErrSymlink or
// port.ErrPathNotAllowed only when it reads the plan copy.
type MaterialSource interface {
	Materials(ctx context.Context, a core.Action, b core.SessionBrief) (Materials, error)
}

// Materials are what a MaterialSource supplies: Files are written as files,
// Named are files that exist, with what each is, and Lines are facts for the
// message.
type Materials struct {
	Files []core.Material
	Named []NamedFile
	Lines []string
}

// NamedFile is a file that exists, its Path relative to the project's root or
// absolute.
type NamedFile struct {
	Path, What string
}

// CredentialSource compares the credentials the current plan of unit names
// with the grants in force at at: hand are the names to give the engineer's
// run and withheld those no grant carries. It gives names, never values.
type CredentialSource interface {
	Credentials(ctx context.Context, project ids.ProjectID, unit ids.ItemID, at time.Time) (hand, withheld []string, err error)
}

// Projects gives what is known of a project and its remote address;
// port.External satisfies it.
type Projects interface {
	Project(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (port.ProjectInfo, error)
	RemoteURL(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (string, error)
}

// Records are the reads of flow's records a start makes; *store.Store
// satisfies it.
type Records interface {
	Grants(ctx context.Context, tx *gorm.DB, f store.GrantFilter) ([]store.Grant, error)
	Directives(ctx context.Context, tx *gorm.DB, f store.DirectiveFilter) ([]store.Directive, error)
	Policies(ctx context.Context, tx *gorm.DB, projects []ids.ProjectID) ([]store.Policy, error)
	Worktrees(ctx context.Context, tx *gorm.DB, f store.UnitFilter) ([]store.Worktree, error)
	PlanBatches(ctx context.Context, tx *gorm.DB, f store.BatchFilter) ([]store.PlanBatch, error)
	DispatchEntries(ctx context.Context, tx *gorm.DB, f store.DispatchFilter) ([]store.DispatchEntry, error)
}

var (
	_ Projects = port.External(nil)
	_ Records  = (*store.Store)(nil)
)

// section is a part of a message taken when the start runs: a lead paragraph
// and a list.
type section struct {
	title, lead string
	items       []string
}

// The places under the project's root of the shared checkouts and of the
// material files (design-flow "启动、恢复和结束会话").
const (
	checkoutsRoot = ".workflow/checkouts"
	materialsRoot = ".workflow/materials/"
)

// grantRoles are the roles whose sessions get the grants.
var grantRoles = []port.SessionKind{port.SessionKindArchitect, port.SessionKindEngineer, port.SessionKindTriager}

// halt carries the outcome of a start that ends before agent is called.
type halt struct{ o *core.ActionOutcome }

func (h *halt) Error() string { return "sessions: " + h.o.Detail }

// failed halts with a counted failure that started nothing, whose Detail is
// what and err's class.
func failed(what string, err error) error {
	return &halt{startedNothing(classified(core.StatusFailed, what, err))}
}

func failedText(detail string) error {
	return &halt{&core.ActionOutcome{Status: core.StatusFailed, Detail: detail, NothingStarted: true}}
}

func copyMismatch() error {
	return &halt{&core.ActionOutcome{
		Status: core.StatusFailed, Detail: "the plan copy does not match the ledger",
		Cause: planprep.CauseCopyMismatch, Uncounted: true, NothingStarted: true,
	}}
}

// gathered is what a start took when it ran: the message's sections, the
// image and credential names of the request, and the start's data so far.
type gathered struct {
	sections []section
	image    string
	hand     []string
	data     core.SessionStarted
}

// gatherer takes the materials of one start, reading each record once.
type gatherer struct {
	cfg Config
	ctx context.Context
	a   core.Action
	b   core.SessionBrief
	key string
	// attempt numbers the execution, which takes its checkouts afresh.
	attempt int
	now     time.Time
	out     gathered

	before, code, materials, withheld []string
	worktree, plan                    string
	grants, directives                section

	project *port.ProjectInfo
	unit    *port.UnitValues
	policy  *flow.Policy
}

// gather takes the materials of the start of b for a in ex. A halt gives the
// outcome of the execution; any other error is a defect. The checkouts come
// last, so that a failure that started nothing ran no checkout step.
func (s *Starter) gather(ctx context.Context, a core.Action, ex core.Execution, b core.SessionBrief) (gathered, *core.ActionOutcome, error) {
	g := &gatherer{cfg: s.cfg, ctx: ctx, a: a, b: b, key: ex.Key, attempt: ex.Attempt, now: s.cfg.Clock.Now()}
	for _, step := range []func() error{g.hook, g.planCopy, g.reads, g.files, g.credentials, g.checkout} {
		if err := step(); err != nil {
			if h, ok := errors.AsType[*halt](err); ok {
				return gathered{}, h.o, nil
			}
			return gathered{}, nil, err
		}
	}
	if g.worktree != "" {
		g.code = append([]string{g.worktree}, g.code...)
	}
	credentials := section{title: "Credentials", items: g.withheld}
	if len(g.withheld) > 0 {
		credentials.lead = "The current plan names these credentials, but no grant in force carries them, so this run does not have them:"
	}
	g.out.sections = []section{
		{title: "Before this run", items: g.before},
		{title: "Code", items: g.code},
		{title: "Plan", lead: g.plan},
		{title: "Materials", items: g.materials},
		g.grants, g.directives, credentials,
	}
	return g.out, nil, nil
}

func (g *gatherer) hook() error {
	h := g.cfg.Hooks[g.b.Purpose]
	if h == nil {
		return nil
	}
	p, err := h.BeforeStart(g.ctx, g.a, g.key, g.b)
	switch {
	case err != nil:
		return failed("preparing the start failed", err)
	case p.Outcome != nil:
		return &halt{p.Outcome}
	}
	g.out.data.Start, g.out.data.StartCommit, g.before = p.Start, p.StartCommit, p.Lines
	return nil
}

// planCopy checks the copy of the plan version an engineer's or a reviewer's
// run is handed. A copy that is missing, differs, or whose path crosses a
// symlink or leaves the root does not match.
func (g *gatherer) planCopy() error {
	if r := g.b.Purpose.Role(); g.b.PlanVersion == 0 || (r != port.SessionKindEngineer && r != port.SessionKindReviewer) {
		return nil
	}
	u, err := g.unitValues()
	if err != nil {
		return err
	}
	i := slices.IndexFunc(u.Versions, func(v port.PlanVersion) bool { return v.Version == g.b.PlanVersion })
	if i < 0 {
		return failedText(fmt.Sprintf("the ledger has no plan version %d of the unit", g.b.PlanVersion))
	}
	v := u.Versions[i]
	if err = planprep.VerifyCopy(g.ctx, g.cfg.Files, g.a.Project, v); err != nil {
		if errors.Is(err, planprep.ErrCopyMismatch) || errors.Is(err, port.ErrSymlink) || errors.Is(err, port.ErrPathNotAllowed) {
			return copyMismatch()
		}
		return failed("checking the plan copy failed", err)
	}
	p, err := g.abs(v.CopyPath)
	g.plan = fmt.Sprintf("The plan of the unit, version %d, is at `%s`.", v.Version, p)
	return err
}

// checkout takes the shared checkouts the run reads, under the key
// "<execution key>/<attempt>", followed by "/<n>" from 1 when there are
// several, so that every execution takes them afresh (design-flow "执行和结局").
func (g *gatherer) checkout() error {
	if !g.b.Checkout {
		return nil
	}
	targets, err := g.targets()
	if err != nil {
		return err
	}
	pol, err := g.projectPolicy()
	if err != nil {
		return err
	}
	info, err := g.projectInfo()
	if err != nil {
		return err
	}
	url, err := g.cfg.External.RemoteURL(g.ctx, nil, g.a.Project)
	if err != nil {
		return failed("reading the remote address failed", err)
	}
	for i, target := range targets {
		key := fmt.Sprintf("%s/%d", g.key, g.attempt)
		if len(targets) > 1 {
			key += fmt.Sprintf("/%d", i+1)
		}
		res, err := g.cfg.Steps.Run(g.ctx, steprun.Request{
			Project: g.a.Project, Key: ids.IdempotencyKey(key), Origin: string(g.a.Key), Timeout: pol.StepTimeout,
			Step: steps.CheckoutRequest{Repo: info.Root, URL: url, Target: target, Checkout: path.Join(info.Root, checkoutsRoot, target)},
		})
		if err != nil {
			// A runner error is no ending of the step (design-flow
			// "执行和结局"), so the start keeps its key.
			return failed("the checkout step failed", err)
		}
		if o := stepOutcome(res); o != nil {
			return &halt{o}
		}
		c := res.Document.Checkout
		if i == 0 {
			g.out.data.CheckoutCommit, g.out.data.Fetched = port.Commit(c.Commit), c.Fetched
		}
		line := fmt.Sprintf("The shared checkout of `%s` is at `%s`, at commit `%s`.", target, c.Path, c.Commit)
		if !c.Fetched {
			line += " The target branch could not be fetched this time: the checkout is where the remote-tracking ref pointed."
		}
		g.code = append(g.code, line)
	}
	return nil
}

// stepOutcome returns the outcome of a start whose checkout step did not give
// its result, with the step's cause, and nil when it did. Only a step that
// did not start or whose start is unknown leaves the key to the next
// execution: one that ran is redone under a new key (design-flow "执行和结局").
func stepOutcome(res steprun.Result) *core.ActionOutcome {
	if res.Done() && res.Document.Checkout != nil {
		return nil
	}
	o := &core.ActionOutcome{
		Status: core.StatusFailed, Detail: "the checkout step ended: " + string(res.Ending),
		Cause: res.Cause(), Uncounted: !res.Counted(),
		NothingStarted: res.Ending == steprun.EndSandboxUnusable || res.Ending == steprun.EndNotStarted,
	}
	switch res.Ending {
	case steprun.EndResult:
		if res.Document != nil {
			o.Detail = "the checkout step failed: " + string(res.Document.Reason)
		}
		o.Uncounted = false
	case steprun.EndNoSandboxPlace:
		o.Status, o.Uncounted = core.StatusNoSandboxPlace, false
	case steprun.EndBackendUnreachable:
		o.Status, o.Uncounted = core.StatusSandboxBackendUnreachable, false
	case steprun.EndStartUnknown:
		o.Status, o.Uncounted = core.StatusStartUnknown, false
	}
	return o
}

// targets returns the target branches whose shared checkouts the run reads,
// in order and once each: a unit's and an architect's the task's, a
// collation's the tasks' of its batches, an investigation's the branch of its
// dispatcher entry, a triage's the project's default branch.
func (g *gatherer) targets() ([]string, error) {
	var tasks []ids.ItemID
	var out []string
	projects := []ids.ProjectID{g.a.Project}
	switch g.a.Object.Kind {
	case core.ObjectUnit:
		u, err := g.unitValues()
		if err != nil {
			return nil, err
		}
		tasks = append(tasks, u.Task)
	case core.ObjectTask:
		tasks = append(tasks, ids.ItemID(g.a.Object.ID))
	case core.ObjectReport:
		info, err := g.projectInfo()
		if err != nil {
			return nil, err
		}
		out = append(out, info.DefaultBranch)
	case core.ObjectProject:
		if g.b.Purpose == core.PurposeDispatcherCollate {
			batches, err := g.cfg.Records.PlanBatches(g.ctx, nil, store.BatchFilter{Projects: projects})
			if err != nil {
				return nil, failed("reading the plan batches failed", err)
			}
			for _, pb := range batches {
				if slices.Contains(g.b.Batches, pb.No) {
					tasks = append(tasks, pb.Task)
				}
			}
			break
		}
		entries, err := g.cfg.Records.DispatchEntries(g.ctx, nil, store.DispatchFilter{Projects: projects})
		if err != nil {
			return nil, failed("reading the dispatcher entries failed", err)
		}
		for _, e := range entries {
			if slices.ContainsFunc(g.b.Carried, func(c core.CarriedItem) bool { return c.Kind == core.CarriedDispatcherEntry && c.No == e.No }) {
				out = append(out, e.TargetBranch)
			}
		}
	}
	if len(tasks) > 0 {
		values, err := g.cfg.Ledger.Tasks(g.ctx, nil, tasks)
		if err != nil {
			return nil, failed("reading the tasks failed", err)
		}
		for _, t := range values {
			out = append(out, t.TargetBranch)
		}
	}
	var once []string
	for _, t := range out {
		if t != "" && !slices.Contains(once, t) {
			once = append(once, t)
		}
	}
	if len(once) == 0 {
		return nil, failedText("no target branch to check out")
	}
	return once, nil
}

// reads takes the image, the grants for the roles that get them, the
// directives and the unit's worktree.
func (g *gatherer) reads() error {
	pol, err := g.projectPolicy()
	if err != nil {
		return err
	}
	g.out.image = pol.Image
	projects := []ids.ProjectID{g.a.Project}
	if slices.Contains(grantRoles, g.b.Purpose.Role()) {
		var grants []store.Grant
		if grants, err = g.cfg.Records.Grants(g.ctx, nil, store.GrantFilter{Projects: projects, ValidAt: &g.now}); err != nil {
			return failed("reading the grants failed", err)
		}
		g.grants = grantsSection(grants)
	}
	directives, err := g.cfg.Records.Directives(g.ctx, nil, store.DirectiveFilter{Projects: projects})
	if err != nil {
		return failed("reading the directives failed", err)
	}
	g.directives = section{title: "Directives", lead: "The project has no directives now; this replaces any directive given before."}
	if len(directives) > 0 {
		g.directives.lead = "These are the directives of the project now; they replace any directive given before."
	}
	for _, d := range directives {
		g.directives.items = append(g.directives.items, d.Words)
	}
	if !g.b.Worktree {
		return nil
	}
	wts, err := g.cfg.Records.Worktrees(g.ctx, nil, store.UnitFilter{Projects: projects, Units: []ids.ItemID{ids.ItemID(g.a.Object.ID)}})
	if err != nil {
		return failed("reading the worktree failed", err)
	}
	if len(wts) == 0 || wts[0].Path == "" {
		return failedText("the unit's worktree has no path")
	}
	p, err := g.abs(wts[0].Path)
	g.worktree = fmt.Sprintf("The unit's worktree is at `%s`.", p)
	return err
}

func grantsSection(grants []store.Grant) section {
	s := section{title: "Grants", lead: "No grant of the project is in force now; this replaces any grant given before."}
	if len(grants) > 0 {
		s.lead = "These are the grants of the project in force now; they replace any grant given before."
	}
	for _, gr := range grants {
		valid, source := "until revoked", "the user"
		if gr.ExpiresAt != nil {
			valid = "until " + gr.ExpiresAt.UTC().Format(time.RFC3339)
		}
		if gr.Pending != "" {
			source = "the answer to pending item `" + string(gr.Pending) + "`"
		}
		s.items = append(s.items, fmt.Sprintf("%s\n  - Scope: %s\n  - Valid: %s\n  - Source: %s", gr.Words, gr.Scope, valid, source))
	}
	return s
}

// files writes the brief's materials and the sources' files under the
// execution's materials directory and names them, the named files and the
// sources' lines in the message.
func (g *gatherer) files() error {
	files := slices.Clone(g.b.Materials)
	var named []NamedFile
	var lines []string
	for _, src := range g.cfg.Materials[g.b.Purpose] {
		m, err := src.Materials(g.ctx, g.a, g.b)
		if errors.Is(err, planprep.ErrCopyMismatch) || errors.Is(err, port.ErrSymlink) || errors.Is(err, port.ErrPathNotAllowed) {
			return copyMismatch()
		}
		if err != nil {
			return failed("gathering the materials failed", err)
		}
		files, named, lines = append(files, m.Files...), append(named, m.Named...), append(lines, m.Lines...)
	}
	for i, f := range files {
		if f.Name == "" || f.Name == "." || f.Name == ".." || strings.ContainsAny(f.Name, `/\`) ||
			slices.ContainsFunc(files[:i], func(o core.Material) bool { return o.Name == f.Name }) {
			return fmt.Errorf("%w material %d: not a plain file name of its own", ErrInvalid, i)
		}
	}
	sum := sha256.Sum256([]byte(g.key))
	dir := materialsRoot + hex.EncodeToString(sum[:16])
	var written []NamedFile
	for _, f := range files {
		ref := port.FileRef{Project: g.a.Project, Path: dir + "/" + f.Name}
		if err := g.cfg.Files.WriteFile(g.ctx, ref, []byte(f.Text)); err != nil {
			return failed("writing the materials failed", err)
		}
		written = append(written, NamedFile{Path: ref.Path})
	}
	for _, n := range append(written, named...) {
		p, err := g.abs(n.Path)
		if err != nil {
			return err
		}
		line := "`" + p + "`"
		if n.What != "" {
			line += ": " + n.What
		}
		g.materials = append(g.materials, line)
	}
	g.materials = append(g.materials, lines...)
	return nil
}

// credentials compares the credential names of an engineer's run.
func (g *gatherer) credentials() error {
	if g.b.Purpose.Role() != port.SessionKindEngineer {
		return nil
	}
	hand, withheld, err := g.cfg.Credentials.Credentials(g.ctx, g.a.Project, ids.ItemID(g.a.Object.ID), g.now)
	if err != nil {
		return failed("comparing the credentials failed", err)
	}
	for _, names := range [][]string{hand, withheld} {
		for i, n := range names {
			if n == "" || slices.Contains(names[:i], n) {
				return fmt.Errorf("%w credential names: name %d is empty or repeated", ErrInvalid, i)
			}
		}
	}
	g.out.hand, g.out.data.Withheld = hand, withheld
	for _, n := range withheld {
		g.withheld = append(g.withheld, "`"+n+"`")
	}
	return nil
}

func (g *gatherer) unitValues() (port.UnitValues, error) {
	if g.unit == nil {
		units, err := g.cfg.Ledger.Units(g.ctx, nil, []ids.ItemID{ids.ItemID(g.a.Object.ID)})
		if err != nil {
			return port.UnitValues{}, failed("reading the unit failed", err)
		}
		if len(units) != 1 {
			return port.UnitValues{}, failedText("the unit is not in the ledger")
		}
		g.unit = &units[0]
	}
	return *g.unit, nil
}

func (g *gatherer) projectInfo() (port.ProjectInfo, error) {
	if g.project == nil {
		info, err := g.cfg.External.Project(g.ctx, nil, g.a.Project)
		if err != nil {
			return port.ProjectInfo{}, failed("reading the project failed", err)
		}
		g.project = &info
	}
	return *g.project, nil
}

// projectPolicy returns the project's policy; a project with none stored gets
// flow.DefaultStepTimeout and zero elsewhere.
func (g *gatherer) projectPolicy() (flow.Policy, error) {
	if g.policy == nil {
		var pol flow.Policy
		stored, err := g.cfg.Records.Policies(g.ctx, nil, []ids.ProjectID{g.a.Project})
		if err != nil {
			return pol, failed("reading the policy failed", err)
		}
		if len(stored) == 0 {
			pol.StepTimeout = flow.DefaultStepTimeout
		} else if err := json.Unmarshal(stored[0].Document, &pol); err != nil {
			return pol, failed("the project's policy does not decode", err)
		}
		g.policy = &pol
	}
	return *g.policy, nil
}

// abs returns p, relative to the project's root, as an absolute path.
func (g *gatherer) abs(p string) (string, error) {
	if path.IsAbs(p) {
		return p, nil
	}
	info, err := g.projectInfo()
	return path.Join(info.Root, p), err
}
