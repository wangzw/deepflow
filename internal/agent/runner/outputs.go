package runner

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/claudecode"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// RunOutput returns at most limit bytes of data of the saved output of run's
// command from byte from, gaps included as items, without following it.
// Ended is set at the saved end of a command exec reports ended, and for a
// run without a command once the run has an outcome.
func (r *Runner) RunOutput(ctx context.Context, run ids.RunID, stream agent.OutputStream, from int64, limit int) (agent.Output, error) {
	switch {
	case !stream.Valid():
		return agent.Output{}, fmt.Errorf("%w: run output: the stream is not stdout or stderr", agent.ErrInvalidRequest)
	case limit <= 0:
		return agent.Output{}, fmt.Errorf("%w: run output: the limit is not positive", agent.ErrInvalidRequest)
	case from < 0:
		return agent.Output{}, fmt.Errorf("%w: run output: the position is negative", agent.ErrInvalidRequest)
	}
	rec, err := r.readRun(ctx, run)
	if err != nil {
		return agent.Output{}, err
	}
	if rec.CommandID == "" {
		return agent.Output{Next: from, Ended: rec.Outcome != nil}, nil
	}
	ended, err := r.commandEnded(ctx, rec)
	if err != nil {
		return agent.Output{}, err
	}
	rd, err := r.cfg.Exec.OpenOutput(ctx, rec.CommandID, stream, from, false)
	if err != nil {
		return agent.Output{}, stepFailed(fmt.Sprintf("read the output of run %s", run), err, agent.ErrInvalidRequest)
	}
	defer func() { _ = rd.Close() }()
	out := agent.Output{Next: from}
	for n := 0; n < limit; {
		it, err := rd.Next(ctx)
		switch {
		case errors.Is(err, io.EOF):
			out.Ended = ended
			return out, nil
		case err != nil:
			return agent.Output{}, stepFailed(fmt.Sprintf("read the output of run %s", run), err)
		}
		if it.Gap == nil && len(it.Data) > limit-n {
			it.Data = it.Data[:limit-n]
		}
		n += len(it.Data)
		out.Items, out.Next = append(out.Items, it), itemEnd(it)
	}
	return out, nil
}

// LiveOutput returns the live items of an assistant run from item from on;
// items are counted from 0 over the whole stdout of the run's command. With
// wait and nothing new it waits until items arrive, the output ends or ctx
// ends, and then returns ctx's error; a run without a command yet is read
// again at the retry interval.
func (r *Runner) LiveOutput(ctx context.Context, run ids.RunID, from int64, wait bool) (agent.LiveChunk, error) {
	if from < 0 {
		return agent.LiveChunk{}, fmt.Errorf("%w: live output: the position is negative", agent.ErrInvalidRequest)
	}
	for {
		rec, err := r.readRun(ctx, run)
		switch {
		case err != nil:
			return agent.LiveChunk{}, err
		case rec.Kind != agent.KindAssistant:
			return agent.LiveChunk{}, fmt.Errorf("runner: live output of run %s: %w", run, agent.ErrKindNotAllowed)
		case rec.CommandID != "":
			return r.liveOutput(ctx, rec, from, wait)
		case rec.Outcome != nil || !wait:
			return agent.LiveChunk{Next: from, Ended: rec.Outcome != nil}, nil
		}
		if !r.sleep(ctx) {
			return agent.LiveChunk{}, ctx.Err()
		}
	}
}

func (r *Runner) liveOutput(ctx context.Context, rec agent.RunRecord, from int64, wait bool) (agent.LiveChunk, error) {
	ended, err := r.commandEnded(ctx, rec)
	if err != nil {
		return agent.LiveChunk{}, err
	}
	key := keyOf(ctx, rec.ID)
	at := r.live.at(key, from)
	l := liveReader{from: from, count: at.items, pos: at.offset, s: splitter{max: maxLineSize}}
	done, err := r.readLive(ctx, rec.CommandID, &l, false, ended)
	if err == nil && !done && wait && len(l.items) == 0 {
		done, err = r.readLive(ctx, rec.CommandID, &l, true, true)
	}
	// A read of an ended command drops the position even when it failed: the
	// end procedure may have dropped it already.
	r.live.keep(key, l.position(), done || ended)
	switch {
	case err != nil && ctx.Err() != nil:
		return agent.LiveChunk{}, ctx.Err()
	case err != nil:
		return agent.LiveChunk{}, stepFailed(fmt.Sprintf("read the output of run %s", rec.ID), err)
	}
	return agent.LiveChunk{Items: l.items, Next: max(l.count, from), Ended: done}, nil
}

// readLive feeds l the stdout of cmd from l.pos: up to the saved end without
// follow, until new items came with it. It reports whether the output ended,
// which the end of the reader means with ended.
func (r *Runner) readLive(ctx context.Context, cmd ids.CommandID, l *liveReader, follow, ended bool) (bool, error) {
	rd, err := r.cfg.Exec.OpenOutput(ctx, cmd, agent.OutputStdout, l.pos, follow)
	if err != nil {
		return false, err
	}
	defer func() { _ = rd.Close() }()
	for !follow || len(l.items) == 0 {
		it, err := rd.Next(ctx)
		switch {
		case errors.Is(err, io.EOF):
			if ended {
				l.feed(l.s.end())
			}
			return ended, nil
		case err != nil:
			return false, err
		}
		l.pos = itemEnd(it)
		l.feed(l.s.push(it))
	}
	return false, nil
}

// liveReader counts the live items of the stdout lines it is fed, count of
// them before byte pos, and keeps those from item from on. A line that is
// too long or does not decode adds no item.
type liveReader struct {
	from, count, pos int64
	items            []agent.LiveItem
	s                splitter
}

func (l *liveReader) feed(evs []outputEvent) {
	for _, ev := range evs {
		if ev.line == nil {
			continue
		}
		items, err := claudecode.LiveItems(ev.line)
		if err != nil {
			continue
		}
		for _, it := range items {
			if l.count >= l.from {
				l.items = append(l.items, it)
			}
			l.count++
		}
	}
}

// position is where a later read goes on: after the last whole line.
func (l *liveReader) position() livePos {
	if start, ok := l.s.unfinished(); ok {
		return livePos{l.count, start}
	}
	return livePos{l.count, l.pos}
}

// livePos says that the whole stdout lines before byte offset give items
// live items.
type livePos struct{ items, offset int64 }

// liveCache holds the position of each run whose live output is being read
// and has not been read to the end, until the run ends.
type liveCache struct {
	mu  sync.Mutex
	pos map[runKey]*liveEntry
}

// liveEntry is a run's cached position and the number of reads of it under
// way; a dropped entry goes once they have ended.
type liveEntry struct {
	at      livePos
	readers int
	dropped bool
}

// at begins a read of key, which keep ends, and returns the position cached
// for key when it lies at or before item from, otherwise the start.
func (c *liveCache) at(key runKey, from int64) livePos {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.pos == nil {
		c.pos = map[runKey]*liveEntry{}
	}
	e := c.pos[key]
	if e == nil {
		e = &liveEntry{}
		c.pos[key] = e
	}
	e.readers++
	if e.at.items <= from {
		return e.at
	}
	return livePos{}
}

// keep ends a read of key and caches p unless a later position is cached;
// ended drops key.
func (c *liveCache) keep(key runKey, p livePos, ended bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e := c.pos[key]
	e.readers--
	e.dropped = e.dropped || ended
	if p.offset > e.at.offset {
		e.at = p
	}
	c.release(key, e)
}

// drop forgets key's position, after the reads of it under way.
func (c *liveCache) drop(key runKey) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if e := c.pos[key]; e != nil {
		e.dropped = true
		c.release(key, e)
	}
}

// release deletes e, the entry of key, when no read of it is under way and
// it is dropped or holds no position.
func (c *liveCache) release(key runKey, e *liveEntry) {
	if e.readers == 0 && (e.dropped || e.at == livePos{}) {
		delete(c.pos, key)
	}
}

func (r *Runner) readRun(ctx context.Context, run ids.RunID) (agent.RunRecord, error) {
	rec, err := r.cfg.Store.Run(ctx, nil, run)
	if err != nil {
		return agent.RunRecord{}, stepFailed(fmt.Sprintf("read run %s", run), err, agent.ErrUnknownRun)
	}
	return rec, nil
}

func (r *Runner) commandEnded(ctx context.Context, rec agent.RunRecord) (bool, error) {
	st, err := r.cfg.Exec.Command(ctx, rec.CommandID)
	if err != nil {
		return false, stepFailed(fmt.Sprintf("read the command of run %s", rec.ID), err)
	}
	return st.State == port.CommandEnded, nil
}
