package credentialuses

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/audit"
	"github.com/vislake/speed/pkg/audit/journal"
	"github.com/vislake/speed/pkg/tenant/tenanttest"

	"github.com/wangzw/deepflow/internal/exec"
)

func objectStream(backendIDs ...string) stream {
	return stream{backendIDs: backendIDs}
}

func detailStream(backendID string) stream {
	return stream{byDetail: true, backendIDs: []string{backendID}}
}

// readAll reads every row of s in [since, until) two at a time, following the reader's cursor, checks
// that the row ids descend and that every time is UTC, and returns the uses with their times cleared.
func readAll(t *testing.T, ctx context.Context, reader journal.Reader, s stream, since, until time.Time) ([]exec.CredentialUse, []time.Time) {
	t.Helper()
	var (
		uses  []exec.CredentialUse
		times []time.Time
		after string
		last  uint64
	)
	for {
		page, err := readStream(ctx, reader, s, since, until, after, 2)
		if err != nil {
			t.Fatalf("readStream(%+v): %v", s, err)
		}
		for _, u := range page.uses {
			if last != 0 && u.id >= last {
				t.Fatalf("row id %d follows row id %d, want descending ids", u.id, last)
			}
			last = u.id
			if u.use.At.Location() != time.UTC {
				t.Fatalf("At %v is not UTC", u.use.At)
			}
			times = append(times, u.use.At)
			u.use.At = time.Time{}
			uses = append(uses, u.use)
		}
		if page.next == "" {
			return uses, times
		}
		after = page.next
	}
}

func checkUses(t *testing.T, got, want []exec.CredentialUse) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("uses:\n got %+v\nwant %+v", got, want)
	}
}

// TestAuditTokenRows checks that a sandbox's credential helper answers are read newest first, across
// pages, and mapped field by field, and that an ssh-agent answer that failed is a signature with the
// failing aliases and their reasons.
func TestAuditTokenRows(t *testing.T) {
	f := openAudit(t)
	ctx := tenanttest.Enter(t, t.Context(), "tenant-one")
	before := time.Now().UTC()
	f.record(t, ctx,
		tokenRow{backend: "sb-1", outcome: "success", host: "git.example", aliases: "deploy,mirror"}.entry(),
		signatureRow{backend: "sb-1", outcome: "success", result: "ok", id: "cred-1", key: "SHA256:k"}.entry(),
		tokenRow{backend: "sb-1", outcome: "no-credential", host: "other.example", aliases: "deploy"}.entry(),
		// speed's answer to an ssh-agent signing request whose aliases' keys could not be read
		// (credential/delivery/protocol_sshagent.go): the failing aliases and their reasons, each once,
		// sorted and joined by commas, and no host.
		tokenRow{backend: "sb-1", outcome: "failed", protocol: "ssh-agent", aliases: "deploy,mirror", reason: "error,upstream"}.entry(),
	)
	after := time.Now().UTC()

	got, times := readAll(t, ctx, f.reader, objectStream("sb-1"), time.Time{}, time.Time{})
	checkUses(t, got, []exec.CredentialUse{
		{Kind: exec.UseSignature, BackendID: "sb-1", Credential: "deploy,mirror", Outcome: exec.UseFailed, Cause: "error,upstream"},
		{Kind: exec.UseToken, BackendID: "sb-1", Host: "other.example", Credential: "deploy", Outcome: exec.UseNoCredential},
		{Kind: exec.UseToken, BackendID: "sb-1", Host: "git.example", Credential: "deploy,mirror", Outcome: exec.UseSucceeded},
	})
	for _, at := range times {
		if at.Before(before) || at.After(after) {
			t.Fatalf("At %v is outside the recording window [%v, %v]", at, before, after)
		}
	}
}

// TestAuditSignatureRows checks that a sandbox's SSH signatures are read newest first and mapped field
// by field, and that a signature of another holder kind with the same id is not the sandbox's.
func TestAuditSignatureRows(t *testing.T) {
	f := openAudit(t)
	ctx := tenanttest.Enter(t, t.Context(), "tenant-one")
	f.record(t, ctx,
		signatureRow{backend: "sb-1", outcome: "success", result: "ok", id: "cred-1", key: "SHA256:k1", hostKey: "SHA256:h1"}.entry(),
		tokenRow{backend: "sb-1", outcome: "success", host: "git.example"}.entry(),
		signatureRow{holderKind: "session", backend: "sb-1", outcome: "success", result: "ok", id: "cred-9", key: "SHA256:k9"}.entry(),
		signatureRow{backend: "sb-1", outcome: "failed", result: "unknown-key", id: "cred-2", key: "SHA256:k2"}.entry(),
		signatureRow{backend: "sb-1", outcome: "success", result: "ok", id: "cred-1", key: "SHA256:k1", hostKey: "SHA256:h2"}.entry(),
	)

	got, _ := readAll(t, ctx, f.reader, detailStream("sb-1"), time.Time{}, time.Time{})
	checkUses(t, got, []exec.CredentialUse{
		{Kind: exec.UseSignature, BackendID: "sb-1", Credential: "cred-1", Outcome: exec.UseSucceeded, KeyFingerprint: "SHA256:k1", HostKeyFingerprint: "SHA256:h2"},
		{Kind: exec.UseSignature, BackendID: "sb-1", Credential: "cred-2", Outcome: exec.UseFailed, Cause: "unknown-key", KeyFingerprint: "SHA256:k2"},
		{Kind: exec.UseSignature, BackendID: "sb-1", Credential: "cred-1", Outcome: exec.UseSucceeded, KeyFingerprint: "SHA256:k1", HostKeyFingerprint: "SHA256:h1"},
	})
}

// TestSignaturesByObject checks that a stream by object reads the signatures whose row names the
// sandbox as its object in the same query as the credential helper's answers, newest first and
// mapped field by field, and none of another holder kind or backend id.
func TestSignaturesByObject(t *testing.T) {
	f := openAudit(t)
	ctx := tenanttest.Enter(t, t.Context(), "tenant-one")
	f.record(t, ctx,
		signatureRow{backend: "sb-1", outcome: "success", result: "ok", id: "cred-1", key: "SHA256:k1", hostKey: "SHA256:h1", byObject: true}.entry(),
		tokenRow{backend: "sb-1", outcome: "success", host: "git.example"}.entry(),
		signatureRow{holderKind: "session", backend: "sb-1", outcome: "success", result: "ok", id: "cred-9", key: "SHA256:k9", byObject: true}.entry(),
		signatureRow{backend: "sb-2", outcome: "success", result: "ok", id: "cred-1", key: "SHA256:k-other", byObject: true}.entry(),
		signatureRow{backend: "sb-1", outcome: "failed", result: "unknown-key", id: "cred-2", key: "SHA256:k2", byObject: true}.entry(),
	)

	reader := &recordingReader{reader: f.reader}
	got, _ := readAll(t, ctx, reader, objectStream("sb-1"), time.Time{}, time.Time{})
	checkUses(t, got, []exec.CredentialUse{
		{Kind: exec.UseSignature, BackendID: "sb-1", Credential: "cred-2", Outcome: exec.UseFailed, Cause: "unknown-key", KeyFingerprint: "SHA256:k2"},
		{Kind: exec.UseToken, BackendID: "sb-1", Host: "git.example", Outcome: exec.UseSucceeded},
		{Kind: exec.UseSignature, BackendID: "sb-1", Credential: "cred-1", Outcome: exec.UseSucceeded, KeyFingerprint: "SHA256:k1", HostKeyFingerprint: "SHA256:h1"},
	})
	for _, q := range reader.queries {
		if !slices.Equal(q.Actions, []string{actionHelperAnswered, actionSignatureMade}) {
			t.Fatalf("a query for actions %v, want the helper's answers and the signatures in one", q.Actions)
		}
	}
}

// TestSignaturesWithoutObject checks that a stream by detail reads, by their holder detail, the
// signatures whose row has no object, and none whose row names the holder as its object.
func TestSignaturesWithoutObject(t *testing.T) {
	f := openAudit(t)
	ctx := tenanttest.Enter(t, t.Context(), "tenant-one")
	f.record(t, ctx,
		signatureRow{backend: "sb-1", outcome: "success", result: "ok", id: "cred-1", key: "SHA256:old1"}.entry(),
		signatureRow{backend: "sb-1", outcome: "success", result: "ok", id: "cred-1", key: "SHA256:new1", byObject: true}.entry(),
		signatureRow{backend: "sb-1", outcome: "failed", result: "upstream", id: "cred-2", key: "SHA256:old2"}.entry(),
		signatureRow{backend: "sb-1", outcome: "success", result: "ok", id: "cred-1", key: "SHA256:new2", byObject: true}.entry(),
	)

	got, _ := readAll(t, ctx, f.reader, detailStream("sb-1"), time.Time{}, time.Time{})
	checkUses(t, got, []exec.CredentialUse{
		{Kind: exec.UseSignature, BackendID: "sb-1", Credential: "cred-2", Outcome: exec.UseFailed, Cause: "upstream", KeyFingerprint: "SHA256:old2"},
		{Kind: exec.UseSignature, BackendID: "sb-1", Credential: "cred-1", Outcome: exec.UseSucceeded, KeyFingerprint: "SHA256:old1"},
	})
}

// TestAuditOutcomes checks the mapping of each row outcome and result, ssh-agent answers being
// signatures, and that a row missing the detail keys the mapping reads is mapped as far as it goes.
func TestAuditOutcomes(t *testing.T) {
	f := openAudit(t)
	ctx := tenanttest.Enter(t, t.Context(), "tenant-one")
	f.record(t, ctx,
		tokenRow{backend: "sb-1", outcome: "success"}.entry(),
		tokenRow{backend: "sb-1", outcome: "no-credential"}.entry(),
		tokenRow{backend: "sb-1", outcome: "failed", protocol: "ssh-agent", reason: "upstream"}.entry(),
		// speed's answer to an ssh-agent signing request no alias holds the key of, or that came after
		// the sandbox's credentials were withdrawn: no aliases and no reason.
		tokenRow{backend: "sb-1", outcome: "no-credential", protocol: "ssh-agent"}.entry(),
		tokenRow{backend: "sb-1", outcome: "denied"}.entry(),
		signatureRow{backend: "sb-1", outcome: "success", result: "ok"}.entry(),
		signatureRow{backend: "sb-1", outcome: "failed", result: "upstream"}.entry(),
		signatureRow{backend: "sb-1", outcome: "failed", result: "ok"}.entry(),
		signatureRow{backend: "sb-1", outcome: "denied", result: "unavailable"}.entry(),
	)
	bare := tokenRow{backend: "sb-1", outcome: "success"}.entry()
	bare.Detail = nil
	f.record(t, ctx, bare)
	sparse := signatureRow{backend: "sb-1", outcome: "success"}.entry()
	delete(sparse.Detail, "key_fingerprint")
	delete(sparse.Detail, "result")
	delete(sparse.Detail, "credential_id")
	f.record(t, ctx, sparse)

	tokens, _ := readAll(t, ctx, f.reader, objectStream("sb-1"), time.Time{}, time.Time{})
	checkUses(t, tokens, []exec.CredentialUse{
		{Kind: exec.UseToken, BackendID: "sb-1", Outcome: exec.UseSucceeded},
		{Kind: exec.UseToken, BackendID: "sb-1", Outcome: exec.UseFailed},
		{Kind: exec.UseSignature, BackendID: "sb-1", Outcome: exec.UseNoCredential},
		{Kind: exec.UseSignature, BackendID: "sb-1", Outcome: exec.UseFailed, Cause: "upstream"},
		{Kind: exec.UseToken, BackendID: "sb-1", Outcome: exec.UseNoCredential},
		{Kind: exec.UseToken, BackendID: "sb-1", Outcome: exec.UseSucceeded},
	})
	signatures, _ := readAll(t, ctx, f.reader, detailStream("sb-1"), time.Time{}, time.Time{})
	checkUses(t, signatures, []exec.CredentialUse{
		{Kind: exec.UseSignature, BackendID: "sb-1", Outcome: exec.UseSucceeded},
		{Kind: exec.UseSignature, BackendID: "sb-1", Outcome: exec.UseFailed, Cause: "unavailable"},
		{Kind: exec.UseSignature, BackendID: "sb-1", Outcome: exec.UseFailed},
		{Kind: exec.UseSignature, BackendID: "sb-1", Outcome: exec.UseFailed, Cause: "upstream"},
		{Kind: exec.UseSignature, BackendID: "sb-1", Outcome: exec.UseSucceeded},
	})
}

// TestAuditTimeBounds checks that Since is inclusive and Until exclusive for both streams.
func TestAuditTimeBounds(t *testing.T) {
	f := openAudit(t)
	ctx := tenanttest.Enter(t, t.Context(), "tenant-one")
	for _, s := range []stream{objectStream("sb-object"), detailStream("sb-detail")} {
		backend := s.backendIDs[0]
		for _, mark := range []string{"1", "2", "3"} {
			if s.byDetail {
				f.record(t, ctx, signatureRow{backend: backend, outcome: "success", result: "ok", key: mark}.entry())
			} else {
				f.record(t, ctx, tokenRow{backend: backend, outcome: "success", host: mark}.entry())
			}
		}
		_, times := readAll(t, ctx, f.reader, s, time.Time{}, time.Time{})
		if len(times) != 3 || !times[0].After(times[1]) || !times[1].After(times[2]) {
			t.Fatalf("%s: times %v, want three strictly descending", backend, times)
		}
		t3, t2, t1 := times[0], times[1], times[2]
		cases := []struct {
			name         string
			since, until time.Time
			want         []time.Time
		}{
			{"since is inclusive", t2, time.Time{}, []time.Time{t3, t2}},
			{"until is exclusive", time.Time{}, t2, []time.Time{t1}},
			{"both bounds", t2, t3, []time.Time{t2}},
			{"empty window", t2, t2, nil},
		}
		for _, c := range cases {
			_, got := readAll(t, ctx, f.reader, s, c.since, c.until)
			if !reflect.DeepEqual(got, c.want) {
				t.Fatalf("%s, %s: times %v, want %v", backend, c.name, got, c.want)
			}
		}
	}
}

// TestAuditTenants checks that a tenant reads only the rows written under it, even for the same
// backend id.
func TestAuditTenants(t *testing.T) {
	f := openAudit(t)
	contexts := map[string]context.Context{
		"one": tenanttest.Enter(t, t.Context(), "tenant-one"),
		"two": tenanttest.Enter(t, t.Context(), "tenant-two"),
	}
	for name, ctx := range contexts {
		f.record(t, ctx,
			tokenRow{backend: "sb-1", outcome: "success", host: name}.entry(),
			signatureRow{backend: "sb-1", outcome: "success", result: "ok", key: name}.entry(),
		)
	}
	for name, ctx := range contexts {
		tokens, _ := readAll(t, ctx, f.reader, objectStream("sb-1"), time.Time{}, time.Time{})
		checkUses(t, tokens, []exec.CredentialUse{{Kind: exec.UseToken, BackendID: "sb-1", Host: name, Outcome: exec.UseSucceeded}})
		signatures, _ := readAll(t, ctx, f.reader, detailStream("sb-1"), time.Time{}, time.Time{})
		checkUses(t, signatures, []exec.CredentialUse{{Kind: exec.UseSignature, BackendID: "sb-1", KeyFingerprint: name, Outcome: exec.UseSucceeded}})
	}
}

// TestAuditTokenObjects checks that one token stream reads the rows of several backend ids as one
// newest-first sequence across pages and none of another id, and that naming more ids than one query
// can is the reader's refusal, returned wrapped.
func TestAuditTokenObjects(t *testing.T) {
	f := openAudit(t)
	ctx := tenanttest.Enter(t, t.Context(), "tenant-one")
	token := func(backend, host string) audit.Entry {
		return tokenRow{backend: backend, outcome: "success", host: host}.entry()
	}
	f.record(t, ctx,
		token("sb-1", "h1"),
		token("sb-3", "h-other"),
		token("sb-2", "h2"),
		signatureRow{backend: "sb-1", outcome: "success", result: "ok", key: "k1"}.entry(),
		token("sb-1", "h3"),
		token("sb-2", "h4"),
	)
	want := func(backend, host string) exec.CredentialUse {
		return exec.CredentialUse{Kind: exec.UseToken, BackendID: backend, Host: host, Outcome: exec.UseSucceeded}
	}
	got, _ := readAll(t, ctx, f.reader, objectStream("sb-1", "sb-2"), time.Time{}, time.Time{})
	checkUses(t, got, []exec.CredentialUse{want("sb-2", "h4"), want("sb-1", "h3"), want("sb-2", "h2"), want("sb-1", "h1")})

	many := make([]string, journal.MaxObjects+1)
	for i := range many {
		many[i] = fmt.Sprintf("sb-%d", i)
	}
	if _, err := readStream(ctx, f.reader, objectStream(many...), time.Time{}, time.Time{}, "", 0); !errors.Is(err, journal.ErrInvalidQuery) {
		t.Fatalf("a token stream of %d backend ids: error %v, want one wrapping journal.ErrInvalidQuery", len(many), err)
	}
}

// TestAuditBackendIsolation checks that a backend id reads its own token and signature rows and none
// of another backend id, one being a prefix of the other, that an empty backend id reads none, and
// that a stream by detail reads one backend id.
func TestAuditBackendIsolation(t *testing.T) {
	f := openAudit(t)
	ctx := tenanttest.Enter(t, t.Context(), "tenant-one")
	for _, backend := range []string{"sb-1", "sb-10", ""} {
		f.record(t, ctx,
			tokenRow{backend: backend, outcome: "success", host: "h" + backend}.entry(),
			signatureRow{backend: backend, outcome: "success", result: "ok", key: "k" + backend}.entry(),
		)
	}
	for _, backend := range []string{"sb-1", "sb-10"} {
		tokens, _ := readAll(t, ctx, f.reader, objectStream(backend), time.Time{}, time.Time{})
		checkUses(t, tokens, []exec.CredentialUse{{Kind: exec.UseToken, BackendID: backend, Host: "h" + backend, Outcome: exec.UseSucceeded}})
		signatures, _ := readAll(t, ctx, f.reader, detailStream(backend), time.Time{}, time.Time{})
		checkUses(t, signatures, []exec.CredentialUse{{Kind: exec.UseSignature, BackendID: backend, KeyFingerprint: "k" + backend, Outcome: exec.UseSucceeded}})
	}
	for _, byDetail := range []bool{false, true} {
		for _, backendIDs := range [][]string{nil, {""}} {
			uses, _ := readAll(t, ctx, f.reader, stream{byDetail: byDetail, backendIDs: backendIDs}, time.Time{}, time.Time{})
			checkUses(t, uses, nil)
		}
	}
	uses, _ := readAll(t, ctx, f.reader, objectStream("", "sb-1"), time.Time{}, time.Time{})
	checkUses(t, uses, []exec.CredentialUse{{Kind: exec.UseToken, BackendID: "sb-1", Host: "hsb-1", Outcome: exec.UseSucceeded}})

	two := stream{byDetail: true, backendIDs: []string{"sb-1", "sb-10"}}
	if _, err := readStream(ctx, f.reader, two, time.Time{}, time.Time{}, "", 0); err == nil {
		t.Fatal("a stream by detail of two backend ids read rows, want an error")
	}
}

// driverText is a database driver's text for a failed read, which speed's reader wraps in
// journal.ErrReadFailed.
const driverText = "SQL logic error: no such table: audit_entries (1)"

type failingReader struct{}

func (failingReader) Query(context.Context, journal.Query) ([]journal.Row, string, error) {
	return nil, "", fmt.Errorf("%w: %w", journal.ErrReadFailed, errors.New(driverText))
}

// TestAuditReadFailure checks that a reader's error is returned with journal.ErrReadFailed still
// matchable and a fixed text that holds none of the reader's.
func TestAuditReadFailure(t *testing.T) {
	for _, s := range []stream{objectStream("sb-1"), detailStream("sb-1")} {
		_, err := readStream(t.Context(), failingReader{}, s, time.Time{}, time.Time{}, "", 0)
		if !errors.Is(err, journal.ErrReadFailed) {
			t.Fatalf("%+v: error %v, want one wrapping journal.ErrReadFailed", s, err)
		}
		if strings.Contains(err.Error(), driverText) || err.Error() != "audit read of credential uses failed" {
			t.Fatalf("%+v: error text %q, want the fixed text", s, err.Error())
		}
	}
}
