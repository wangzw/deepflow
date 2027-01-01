package credentialuses

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/vislake/speed/pkg/audit"
	"github.com/vislake/speed/pkg/audit/journal"

	"github.com/wangzw/deepflow/internal/exec"
)

// The actions, outcome and detail keys speed's credential modules write: a platform-token answer in
// credential/delivery/audit.go, an SSH signature in credential/manager/signing_audit.go and
// shared.go.
const (
	actionHelperAnswered = "credential.delivery.helper.answered"
	actionSignatureMade  = "credential.manager.signature.made"

	// sandboxKind is a sandbox's environment kind in a token row's object and its holder kind in a
	// signature row's detail.
	sandboxKind = "sandbox"

	outcomeNoCredential = "no-credential" //nolint:gosec // G101: an audit outcome name, not a credential

	detailHost    = "host"
	detailAliases = "aliases"
	detailReason  = "reason"

	detailHolderKind         = "holder_kind"
	detailHolderID           = "holder_id"
	detailKeyFingerprint     = "key_fingerprint"
	detailHostKeyFingerprint = "host_key_fingerprint"
	detailCredentialID       = "credential_id" //nolint:gosec // G101: an audit detail key, not a credential
	detailResult             = "result"

	resultOK = "ok"
)

// stream is what one audit read selects: the platform-token answers written for the sandbox backend
// ids, at most journal.MaxObjects of them named in one query's Objects, or the SSH signatures written
// for one backend id, selected by their holder detail because a signature row has no object.
type stream struct {
	kind       exec.UseKind
	backendIDs []string
}

// auditUse is a credential use with the id of the audit row it was mapped from.
type auditUse struct {
	id  uint64
	use exec.CredentialUse
}

// streamPage is one page of a stream, newest first; next is the reader's cursor of the page after it,
// empty on the last page.
type streamPage struct {
	uses []auditUse
	next string
}

// readStream reads one page of s through reader: rows whose time is in [since, until), a zero time not
// bounding, newest first, from the reader's cursor after or from the newest row when after is empty,
// and at most limit rows as the reader caps a page. An empty backend id selects no rows. A reader
// error is returned wrapped.
func readStream(ctx context.Context, reader journal.Reader, s stream, since, until time.Time, after string, limit int) (streamPage, error) {
	ids := slices.DeleteFunc(slices.Clone(s.backendIDs), func(id string) bool { return id == "" })
	// The reader takes empty Objects as no condition, so without this every sandbox's rows would match.
	if len(ids) == 0 {
		return streamPage{}, nil
	}
	q := journal.Query{Since: since, Until: until, After: after, Limit: limit}
	var mapRow func(journal.Row) exec.CredentialUse
	switch s.kind {
	case exec.UseToken:
		q.Actions = []string{actionHelperAnswered}
		q.Objects = make([]string, len(ids))
		for i, id := range ids {
			q.Objects[i] = sandboxKind + ":" + id
		}
		mapRow = tokenUse
	case exec.UseSignature:
		if len(ids) != 1 {
			return streamPage{}, fmt.Errorf("read audit rows: a signature stream reads one backend id, not %d", len(ids))
		}
		q.Actions = []string{actionSignatureMade}
		q.Detail = map[string]string{detailHolderKind: sandboxKind, detailHolderID: ids[0]}
		mapRow = signatureUse
	default:
		return streamPage{}, fmt.Errorf("read audit rows: no audit stream for use kind %q", s.kind)
	}
	rows, next, err := reader.Query(ctx, q)
	if err != nil {
		return streamPage{}, fmt.Errorf("read %s audit rows of backend ids %q: %w", s.kind, ids, err)
	}
	page := streamPage{uses: make([]auditUse, 0, len(rows)), next: next}
	for _, r := range rows {
		page.uses = append(page.uses, auditUse{id: r.ID, use: mapRow(r)})
	}
	return page, nil
}

func tokenUse(r journal.Row) exec.CredentialUse {
	backendID, _ := strings.CutPrefix(r.Object, sandboxKind+":")
	outcome := exec.UseFailed
	switch r.Outcome {
	case audit.OutcomeSuccess:
		outcome = exec.UseSucceeded
	case outcomeNoCredential:
		outcome = exec.UseNoCredential
	}
	return exec.CredentialUse{
		Kind:       exec.UseToken,
		At:         r.OccurredAt.UTC(),
		BackendID:  backendID,
		Host:       r.Detail[detailHost],
		Credential: r.Detail[detailAliases],
		Outcome:    outcome,
		Cause:      r.Detail[detailReason],
	}
}

func signatureUse(r journal.Row) exec.CredentialUse {
	use := exec.CredentialUse{
		Kind:               exec.UseSignature,
		At:                 r.OccurredAt.UTC(),
		BackendID:          r.Detail[detailHolderID],
		Credential:         r.Detail[detailCredentialID],
		Outcome:            exec.UseFailed,
		KeyFingerprint:     r.Detail[detailKeyFingerprint],
		HostKeyFingerprint: r.Detail[detailHostKeyFingerprint],
	}
	if r.Outcome == audit.OutcomeSuccess {
		use.Outcome = exec.UseSucceeded
	}
	if result := r.Detail[detailResult]; result != resultOK {
		use.Cause = result
	}
	return use
}
