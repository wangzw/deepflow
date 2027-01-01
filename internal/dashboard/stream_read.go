package dashboard

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"runtime/debug"
	"slices"
	"time"

	"gorm.io/gorm"

	"github.com/vislake/speed/pkg/clock"
	"github.com/vislake/speed/pkg/log"

	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// defaultWriteTimeout limits one write of an event when
// streamConfig.WriteTimeout is zero.
const defaultWriteTimeout = 10 * time.Second

// streamConfig is what the stream is built from. DB is the module's handle, on
// which every read of the blocks opens its read-only transaction. Readers
// serve the ten blocks and Waiters the eight sources. Location is the host's
// zone for dates; nil means time.Local. PageVersion is sent in every snapshot.
// WriteTimeout limits each write of an event; zero means defaultWriteTimeout.
type streamConfig struct {
	DB           *gorm.DB
	Readers      []BlockReader
	Waiters      Waiters
	Feeds        ConversationFeeds
	Clock        clock.Clock
	Location     *time.Location
	PageVersion  string
	WriteTimeout time.Duration
}

// validate returns c with its defaults applied. It refuses, naming each
// problem, readers that fail CheckReaders, waiters that fail Validate, a nil
// DB, Feeds or Clock, and a negative WriteTimeout.
func (c streamConfig) validate() (streamConfig, error) {
	var problems []string
	if c.DB == nil {
		problems = append(problems, "no database handle")
	}
	if c.Feeds == nil {
		problems = append(problems, "no conversation feeds")
	}
	if c.Clock == nil {
		problems = append(problems, "no clock")
	}
	if c.WriteTimeout < 0 {
		problems = append(problems, fmt.Sprintf("negative write timeout %s", c.WriteTimeout))
	}
	if err := errors.Join(CheckReaders(c.Readers), c.Waiters.Validate(),
		joinProblems("dashboard: stream configuration", problems)); err != nil {
		return streamConfig{}, err
	}
	if c.Location == nil {
		c.Location = time.Local
	}
	if c.WriteTimeout == 0 {
		c.WriteTimeout = defaultWriteTimeout
	}
	return c, nil
}

// seqVector holds the change sequence of every source at one moment.
type seqVector map[Source]uint64

// recordSeqs returns the current change sequence of every source of w.
func recordSeqs(w Waiters) seqVector {
	v := make(seqVector, len(w))
	for s, waiter := range w {
		v[s] = waiter.ChangeSeq()
	}
	return v
}

// blockRead is the outcome of one read: seqs was recorded before the
// transaction opened, now is the ReadRequest's Now, and blocks holds the JSON
// encoding of every block read.
type blockRead struct {
	seqs   seqVector
	now    time.Time
	blocks map[BlockName]json.RawMessage
}

// readBlocks records the sequence vector, passes it to pick to learn which
// blocks to read, and reads those blocks with one ReadRequest{project, the
// clock's reading in UTC} in one read-only transaction on c.DB; inTx, when not
// nil, runs last in the same transaction (design-dashboard "一个连接的处理").
// Readers receive ctx, and the tx given to them and to inTx is bound to it. No
// transaction is opened when pick returns no block and inTx is nil. It fails, returning no blocks, on a reader's error, on
// a value that is nil or whose Block() is not the reader's name, and on inTx's
// error, which is returned unchanged. A panic in a reader or in inTx fails the
// read too, and is logged at Error with its stack.
func (c streamConfig) readBlocks(ctx context.Context, project ids.ProjectID,
	pick func(seqVector) []BlockName, inTx func(tx *gorm.DB) error,
) (blockRead, error) {
	read := blockRead{seqs: recordSeqs(c.Waiters), now: clock.NowUTC(c.Clock), blocks: map[BlockName]json.RawMessage{}}
	names := pick(read.seqs)
	if len(names) == 0 && inTx == nil {
		return read, nil
	}
	req := ReadRequest{Project: project, Now: read.now}
	err := dbtx.ReadOnly(ctx, c.DB, nil, func(tx *gorm.DB) (failed error) {
		defer func() {
			if r := recover(); r != nil {
				failed = fmt.Errorf("dashboard: a read of the blocks panicked: %v", r)
				log.FromContext(ctx).Error("dashboard: a read of the blocks panicked",
					"project", string(project), "panic", r, "stack", string(debug.Stack()))
			}
		}()
		for _, n := range names {
			data, err := c.readBlock(ctx, tx, n, req)
			if err != nil {
				return err
			}
			read.blocks[n] = data
		}
		if inTx == nil {
			return nil
		}
		return inTx(tx)
	})
	if err != nil {
		return blockRead{}, err
	}
	return read, nil
}

func (c streamConfig) readBlock(ctx context.Context, tx *gorm.DB, n BlockName, req ReadRequest) (json.RawMessage, error) {
	i := slices.IndexFunc(c.Readers, func(r BlockReader) bool { return r.Name() == n })
	if i < 0 {
		return nil, fmt.Errorf("dashboard: no reader for block %q", n)
	}
	v, err := c.Readers[i].Read(ctx, tx, req)
	switch {
	case err != nil:
		return nil, fmt.Errorf("dashboard: read block %q: %w", n, err)
	case v == nil || (reflect.ValueOf(v).Kind() == reflect.Pointer && reflect.ValueOf(v).IsNil()):
		return nil, fmt.Errorf("dashboard: read block %q: no value", n)
	case v.Block() != n:
		return nil, fmt.Errorf("dashboard: read block %q: the value is of block %q", n, v.Block())
	}
	data, err := json.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("dashboard: encode block %q: %w", n, err)
	}
	return data, nil
}

// affectedBlocks returns, in the order of BlockNames, the blocks whose
// SourcesOf contains any of changed.
func affectedBlocks(changed []Source) []BlockName {
	var out []BlockName
	for _, n := range BlockNames() {
		if slices.ContainsFunc(SourcesOf(n), func(s Source) bool { return slices.Contains(changed, s) }) {
			out = append(out, n)
		}
	}
	return out
}

// today returns the host-local date of t, the calendar day of t in c.Location.
func (c streamConfig) today(t time.Time) Date {
	return Date(t.In(c.Location).Format(time.DateOnly))
}
