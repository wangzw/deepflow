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
	// signature row's object and detail.
	sandboxKind = "sandbox"

	outcomeNoCredential = "no-credential" //nolint:gosec // G101: an audit outcome name, not a credential

	detailProtocol = "protocol"
	detailHost     = "host"
	detailAliases  = "aliases"
	detailReason   = "reason"

	// protocolSSHAgent is the protocol of an answer to a signing request from the sandbox's SSH agent.
	protocolSSHAgent = "ssh-agent"

	detailHolderKind         = "holder_kind"
	detailHolderID           = "holder_id"
	detailKeyFingerprint     = "key_fingerprint"
	detailHostKeyFingerprint = "host_key_fingerprint"
	detailCredentialID       = "credential_id" //nolint:gosec // G101: an audit detail key, not a credential
	detailResult             = "result"

	resultOK = "ok"
)

// stream is what one audit read selects. A stream by object selects the rows whose object names one
// of the sandbox backend ids, at most journal.MaxObjects of them named in one query's Objects: the
// credential helper's answers, platform-token uses and SSH signing requests that ended at the helper,
// which are mapped to signatures, and the signatures the credential manager handled, whose row names
// the holder as its object. A stream by detail selects the signatures of one backend id whose row has
// no object, as an older speed wrote them, by their holder detail.
type stream struct {
	byDetail   bool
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
// error is returned wrapped in an error of fixed text.
func readStream(ctx context.Context, reader journal.Reader, s stream, since, until time.Time, after string, limit int) (streamPage, error) {
	ids := slices.DeleteFunc(slices.Clone(s.backendIDs), func(id string) bool { return id == "" })
	// The reader takes empty Objects as no condition, so without this every sandbox's rows would match.
	if len(ids) == 0 {
		return streamPage{}, nil
	}
	q := journal.Query{Since: since, Until: until, After: after, Limit: limit}
	if s.byDetail {
		if len(ids) != 1 {
			return streamPage{}, fmt.Errorf("read audit rows: a stream by detail reads one backend id, not %d", len(ids))
		}
		q.Actions = []string{actionSignatureMade}
		// A signature row that names its holder as its object is the stream by object's.
		q.Objects = []string{""}
		q.Detail = map[string]string{detailHolderKind: sandboxKind, detailHolderID: ids[0]}
	} else {
		q.Actions = []string{actionHelperAnswered, actionSignatureMade}
		q.Objects = make([]string, len(ids))
		for i, id := range ids {
			q.Objects[i] = sandboxKind + ":" + id
		}
	}
	rows, next, err := reader.Query(ctx, q)
	if err != nil {
		return streamPage{}, &fixedError{text: "audit read of credential uses failed", cause: err}
	}
	page := streamPage{uses: make([]auditUse, 0, len(rows)), next: next}
	for _, r := range rows {
		mapRow := helperUse
		if r.Action == actionSignatureMade {
			mapRow = signatureUse
		}
		page.uses = append(page.uses, auditUse{id: r.ID, use: mapRow(r)})
	}
	return page, nil
}

// helperUse maps a credential helper's answer. An answer to the SSH agent is a signing request that
// ended at the helper, the keys of its aliases unreadable, none of them holding the key asked for or
// the sandbox's credentials withdrawn, so it is a signature without fingerprints; any other answer is
// a platform-token use.
func helperUse(r journal.Row) exec.CredentialUse {
	backendID, _ := strings.CutPrefix(r.Object, sandboxKind+":")
	use := exec.CredentialUse{
		Kind:       exec.UseToken,
		At:         r.OccurredAt.UTC(),
		BackendID:  backendID,
		Credential: r.Detail[detailAliases],
		Outcome:    exec.UseFailed,
		Cause:      r.Detail[detailReason],
	}
	switch r.Outcome {
	case audit.OutcomeSuccess:
		use.Outcome = exec.UseSucceeded
	case outcomeNoCredential:
		use.Outcome = exec.UseNoCredential
	}
	if r.Detail[detailProtocol] == protocolSSHAgent {
		use.Kind = exec.UseSignature
	} else {
		use.Host = r.Detail[detailHost]
	}
	return use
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
