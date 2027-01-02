package credentialuses

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"testing"

	"github.com/vislake/speed/pkg/audit"
	"github.com/vislake/speed/pkg/audit/journal"
	"github.com/vislake/speed/pkg/config"
	jsonformat "github.com/vislake/speed/pkg/config/format/json"
	filesource "github.com/vislake/speed/pkg/config/source/file"
	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db/sqlite"
	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/tenant/catalog"

	"github.com/wangzw/deepflow/internal/base/dbtest"
)

// auditFixture is speed's audit journal driven to its start stage on a SQLite database of its own,
// with speed's tenant plugin installed: rows go in through the audit capability and come out
// through the journal's reader, both scoped by the context's tenant.
type auditFixture struct {
	audit  audit.Audit
	reader journal.Reader
}

// openAudit drives the fixture's assembly and keeps it running until the test's cleanup. speed's log
// goes to a file in the test's temporary directory.
func openAudit(t *testing.T) auditFixture {
	t.Helper()
	dir := t.TempDir()
	doc, err := json.Marshal(map[string]any{
		"log": map[string]any{
			"level":   "info",
			"outputs": []any{map[string]any{"to": "file", "format": "json", "path": filepath.Join(dir, "speed.log")}},
		},
		"db": map[string]any{"sqlite": dbtest.Settings((&url.URL{Scheme: "file", Path: filepath.Join(dir, "audit.db")}).String())},
	})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "speed.json")
	if err = os.WriteFile(path, doc, 0o600); err != nil {
		t.Fatal(err)
	}

	reg := core.New()
	participants := []core.Module{
		config.Module(), jsonformat.Module(), filesource.Module(), log.Module(), sqlite.Module(),
		journal.Module(), credentialVocabulary(),
	}
	names := make([]string, 0, len(participants))
	for _, m := range participants {
		reg.Register(m)
		names = append(names, m.Name)
	}
	tenancy := catalog.Module()
	reg.Register(tenancy)
	var diag bytes.Buffer
	cfg, err := config.LoadWith(t.Context(), reg, []string{"--config=file://" + path}, config.LoadOptions{Stderr: &diag})
	if err != nil {
		t.Fatalf("load the fixture's configuration: %v\n%s", err, diag.String())
	}
	reg.Supply(cfg, config.ModuleName)

	delivered := make(chan auditFixture, 1)
	release := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- reg.Drive(context.Background(), core.Drive{
			Depth:         core.StageStart,
			Participants:  names,
			DeclaringOnly: []core.Declaration{{Name: tenancy.Name, AllResources: true}},
			Action: func(_ context.Context, reg *core.Registry) error {
				capability, err := core.Resolve[audit.Audit](reg)
				if err != nil {
					return err
				}
				reader, err := core.Resolve[journal.Reader](reg)
				if err != nil {
					return err
				}
				delivered <- auditFixture{audit: capability, reader: reader}
				<-release
				return nil
			},
		})
	}()
	select {
	case f := <-delivered:
		t.Cleanup(func() {
			close(release)
			if err := <-done; err != nil {
				t.Errorf("shut the audit fixture down: %v", err)
			}
		})
		return f
	case err := <-done:
		if err == nil {
			err = errors.New("the drive ended without delivering the audit capability")
		}
		t.Fatalf("open the audit fixture: %v", err)
		return auditFixture{}
	}
}

// credentialVocabulary declares the two actions and the outcome of speed's credential modules that
// the fixture writes.
func credentialVocabulary() core.Module {
	return core.Module{
		Name: "credentialuses-audit-vocabulary",
		Resources: []any{audit.Vocabulary{
			Actions: []audit.ActionTerm{
				{Name: "credential.delivery.helper.answered", TitleKey: "credential.delivery.helper.answered.title"},
				{Name: "credential.manager.signature.made", TitleKey: "credential.manager.signature.made.title"},
			},
			Outcomes: []audit.OutcomeTerm{{
				Name:     "no-credential",
				TitleKey: "credential.delivery.outcome.no-credential",
				Kind:     audit.OutcomeKindOther,
			}},
		}},
	}
}

func (f auditFixture) record(t *testing.T, ctx context.Context, entries ...audit.Entry) {
	t.Helper()
	for _, e := range entries {
		if err := f.audit.Record(ctx, e); err != nil {
			t.Fatalf("record %s: %v", e.Action, err)
		}
	}
}

// tokenRow is the row speed's credential delivery writes when the credential helper answers in the
// sandbox whose backend id is backend; an empty protocol is git's credential helper protocol, and
// other empty fields are left out of the detail, as speed does.
type tokenRow struct {
	backend, outcome, protocol, host, aliases, reason string
}

func (r tokenRow) entry() audit.Entry {
	protocol := r.protocol
	if protocol == "" {
		protocol = "git-credential"
	}
	detail := map[string]string{"path": "/usr/local/bin/git-credential-speed", "protocol": protocol}
	for key, value := range map[string]string{"host": r.host, "aliases": r.aliases, "reason": r.reason} {
		if value != "" {
			detail[key] = value
		}
	}
	return audit.Entry{
		Action:  "credential.delivery.helper.answered",
		Object:  "sandbox:" + r.backend,
		Outcome: r.outcome,
		Detail:  detail,
	}
}

// signatureRow is the row speed's credential manager writes for an SSH signature requested by a
// holder; holderKind empty means a sandbox. With byObject the row names the holder as its object, as
// speed writes it now; without, it has no object, as an older speed wrote it. An empty hostKey is
// left out of the detail, as speed does.
type signatureRow struct {
	holderKind, backend, outcome, result, id, key, hostKey string
	byObject                                               bool
}

func (r signatureRow) entry() audit.Entry {
	kind := r.holderKind
	if kind == "" {
		kind = "sandbox"
	}
	detail := map[string]string{
		"holder_kind":     kind,
		"holder_id":       r.backend,
		"key_fingerprint": r.key,
		"result":          r.result,
		"credential_id":   r.id,
	}
	if r.hostKey != "" {
		detail["host_key_fingerprint"] = r.hostKey
	}
	e := audit.Entry{Action: "credential.manager.signature.made", Outcome: r.outcome, Detail: detail}
	if r.byObject {
		e.Object = kind + ":" + r.backend
	}
	return e
}
