package credentialuses

import (
	"cmp"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"

	"github.com/vislake/speed/pkg/audit/journal"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/internal/store"
)

// Config is what New needs.
type Config struct {
	// DB is exec's database handle. Required.
	DB *gorm.DB
	// Audit reads speed's audit journal. Required.
	Audit journal.Reader
	// KnownHosts is the host's known_hosts file; it may name a file that does not exist.
	KnownHosts string
}

// Uses implements exec.CredentialUses over exec's sandbox records and speed's audit journal. It is
// safe for concurrent use.
type Uses struct {
	db         *gorm.DB
	audit      journal.Reader
	knownHosts string
}

var _ exec.CredentialUses = (*Uses)(nil)

// New returns a Uses reading through cfg, or an error when cfg.DB or cfg.Audit is nil.
func New(cfg Config) (*Uses, error) {
	switch {
	case cfg.DB == nil:
		return nil, errors.New("credentialuses: Config.DB is nil")
	case cfg.Audit == nil:
		return nil, errors.New("credentialuses: Config.Audit is nil")
	}
	return &Uses{db: cfg.DB, audit: cfg.Audit, knownHosts: cfg.KnownHosts}, nil
}

// List returns the sandbox's platform-token uses and SSH signatures under every backend id it had,
// newest first by audit row id. A zero q.Limit is journal.DefaultPageSize, and a q.Limit above
// journal.MaxPageSize gives pages of journal.MaxPageSize. Next is empty on the last page. A sandbox
// without a backend id has an empty page. A signature's HostName is the name known_hosts lists its
// HostKeyFingerprint under; the file is read at most once per call.
//
// Errors: an error wrapping exec.ErrInvalidRequest for an invalid query or a cursor List did not
// hand out, including one holding a reader cursor the reader refuses; exec.ErrNoSuchSandbox; a
// reader error wrapping journal.ErrReadFailed; an error opening or reading an existing known_hosts
// file, wrapping the operating system's error. No error text holds a host path or the reader's text.
func (u *Uses) List(ctx context.Context, sandbox ids.SandboxID, q exec.UseQuery) (exec.UsePage, error) {
	if err := q.Validate(); err != nil {
		return exec.UsePage{}, err
	}
	at, err := parseCursor(q.Cursor)
	if err != nil {
		return exec.UsePage{}, err
	}
	var backends []store.Backend
	err = dbtx.ReadOnly(ctx, u.db, nil, func(tx *gorm.DB) error {
		var readErr error
		backends, readErr = store.Backends(ctx, tx, sandbox)
		return readErr
	})
	if err != nil {
		return exec.UsePage{}, fmt.Errorf("list credential uses of sandbox %s: %w", sandbox, err)
	}

	size := min(q.Limit, journal.MaxPageSize)
	if size == 0 {
		size = journal.DefaultPageSize
	}
	merged, next, err := u.readPage(ctx, streamsOf(backends), q, at, size)
	if err != nil {
		return exec.UsePage{}, err
	}

	page := exec.UsePage{Uses: make([]exec.CredentialUse, len(merged)), Next: next}
	var names Names
	for i, m := range merged {
		use := m.use
		if use.HostKeyFingerprint != "" {
			if names == nil {
				if names, err = HostNames(u.knownHosts); err != nil {
					return exec.UsePage{}, fmt.Errorf("list credential uses of sandbox %s: %w", sandbox, err)
				}
			}
			use.HostName, _ = names.Lookup(use.HostKeyFingerprint)
		}
		page.Uses[i] = use
	}
	return page, nil
}

// keyedStream is a stream with the key a position holds it under.
type keyedStream struct {
	key string
	stream
}

// streamsOf returns the streams of a sandbox's backend ids, each id once in the order the sandbox was
// given them: the credential helper's answers of each run of up to journal.MaxObjects ids under "t"
// and the run's index, and the signatures of each id under "s" and the id's index. A sandbox only
// gains ids, so the keys of a listing's streams stay the same from page to page.
func streamsOf(backends []store.Backend) []keyedStream {
	var backendIDs []string
	seen := make(map[string]bool, len(backends))
	for _, b := range backends {
		// A backend id given to the sandbox again would read its rows twice.
		if !seen[b.BackendID] {
			seen[b.BackendID] = true
			backendIDs = append(backendIDs, b.BackendID)
		}
	}
	var streams []keyedStream
	run := 0
	for batch := range slices.Chunk(backendIDs, journal.MaxObjects) {
		streams = append(streams, keyedStream{key: "t" + strconv.Itoa(run), stream: stream{kind: exec.UseToken, backendIDs: batch}})
		run++
	}
	for i, id := range backendIDs {
		streams = append(streams, keyedStream{key: "s" + strconv.Itoa(i), stream: stream{kind: exec.UseSignature, backendIDs: []string{id}}})
	}
	return streams
}

// pending is a use read below a position's Last, with the reader's cursor its page was read from.
type pending struct {
	auditUse
	from string
}

// readPage merges the streams into the size newest rows below at and returns them with the cursor of
// the page after them, empty when no row follows.
//
// All streams are rows of one journal, which reads newest first by row id, so the row id orders the
// merge and a page ends at a row id. The size newest rows of the merge hold at most size rows of any
// stream, so reading size rows of each stream below at.Last suffices. Each stream continues from the
// reader's cursor of the page that holds its first row not listed, and the rows at or above Last that
// such a page holds, or that a stream read from its newest row holds, are dropped: they were listed,
// or written after the listing began.
func (u *Uses) readPage(ctx context.Context, streams []keyedStream, q exec.UseQuery, at position, size int) ([]auditUse, string, error) {
	type read struct {
		key  string
		uses []pending
		end  string
	}
	var (
		reads  []read
		done   []string
		merged []auditUse
	)
	for _, s := range streams {
		if at.Done[s.key] {
			done = append(done, s.key)
			continue
		}
		uses, end, err := u.readBelow(ctx, s.stream, q, string(at.After[s.key]), at.Last, size)
		if err != nil {
			return nil, "", err
		}
		reads = append(reads, read{key: s.key, uses: uses, end: end})
		for _, p := range uses {
			merged = append(merged, p.auditUse)
		}
	}
	slices.SortFunc(merged, func(a, b auditUse) int { return cmp.Compare(b.id, a.id) })
	merged = merged[:min(len(merged), size)]
	if len(merged) == 0 {
		return nil, "", nil
	}

	next := position{Last: merged[len(merged)-1].id, After: map[string][]byte{}, Done: map[string]bool{}}
	for _, key := range done {
		next.Done[key] = true
	}
	more := false
	for _, r := range reads {
		i := slices.IndexFunc(r.uses, func(p pending) bool { return p.id < next.Last })
		if i < 0 && r.end == "" {
			next.Done[r.key] = true
			continue
		}
		more = true
		switch {
		case i >= 0 && r.uses[i].from != "":
			next.After[r.key] = []byte(r.uses[i].from)
		case i < 0:
			next.After[r.key] = []byte(r.end)
		}
	}
	if !more {
		return merged, "", nil
	}
	return merged, next.cursor(), nil
}

// readBelow reads the uses of s below the row id last, all when last is zero, newest first from the
// reader's cursor from, following the reader's cursors until it holds size uses or the stream ends.
// It returns them and the reader's cursor after the last page it read, empty when the stream ends. A
// reader refusing from, which came in the caller's cursor, is an invalid request.
func (u *Uses) readBelow(ctx context.Context, s stream, q exec.UseQuery, from string, last uint64, size int) ([]pending, string, error) {
	var uses []pending
	after := from
	for {
		page, err := readStream(ctx, u.audit, s, q.Since, q.Until, after, size)
		if err != nil {
			if after == from && from != "" && errors.Is(err, journal.ErrInvalidQuery) {
				return nil, "", fmt.Errorf("%w: the cursor was not handed out by List: %w", exec.ErrInvalidRequest, err)
			}
			return nil, "", err
		}
		for _, use := range page.uses {
			if last == 0 || use.id < last {
				uses = append(uses, pending{auditUse: use, from: after})
			}
		}
		if len(uses) >= size || page.next == "" {
			return uses, page.next, nil
		}
		after = page.next
	}
}

// position is where a listing continues: below the audit row id Last, each stream from the reader's
// cursor After holds under its key or from its newest row when After holds none, and not at all when
// Done holds its key, all its rows having been read.
type position struct {
	Last  uint64            `json:"last"`
	After map[string][]byte `json:"after,omitempty"`
	Done  map[string]bool   `json:"done,omitempty"`
}

// cursor is the text List hands out for p.
func (p position) cursor() string {
	// Integers, byte strings and booleans always marshal.
	text, _ := json.Marshal(p)
	return base64.RawURLEncoding.EncodeToString(text)
}

// valid reports whether p has the form List hands out.
func (p position) valid() bool {
	if p.Last == 0 {
		return false
	}
	for key, after := range p.After {
		if !validStreamKey(key) || len(after) == 0 || p.Done[key] {
			return false
		}
	}
	for key, done := range p.Done {
		if !validStreamKey(key) || !done {
			return false
		}
	}
	return true
}

func validStreamKey(key string) bool {
	if len(key) < 2 || (key[0] != 't' && key[0] != 's') {
		return false
	}
	index, err := strconv.Atoi(key[1:])
	return err == nil && index >= 0 && strconv.Itoa(index) == key[1:]
}

// fixedError has a fixed text and unwraps to its cause. List's errors reach sessions, so their text
// holds neither a host path nor another module's text.
type fixedError struct {
	text  string
	cause error
}

func (e *fixedError) Error() string { return e.text }

func (e *fixedError) Unwrap() error { return e.cause }

// parseCursor returns the position a cursor handed out by List names, and the zero position, the
// newest rows, for no cursor.
func parseCursor(cursor string) (position, error) {
	if cursor == "" {
		return position{}, nil
	}
	var p position
	text, err := base64.RawURLEncoding.Strict().DecodeString(cursor)
	if err == nil {
		err = json.Unmarshal(text, &p)
	}
	if err != nil || !p.valid() || p.cursor() != cursor {
		return position{}, fmt.Errorf("%w: cursor %q was not handed out by List", exec.ErrInvalidRequest, cursor)
	}
	return p, nil
}
