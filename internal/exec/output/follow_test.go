package output

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"time"
)

const waitLimit = 10 * time.Second

type nextResult struct {
	item Item
	err  error
}

func nextAsync(ctx context.Context, r *Reader) <-chan nextResult {
	ch := make(chan nextResult, 1)
	go func() {
		it, err := r.Next(ctx)
		ch <- nextResult{it, err}
	}()
	return ch
}

func receive(t *testing.T, ch <-chan nextResult) nextResult {
	t.Helper()
	select {
	case res := <-ch:
		return res
	case <-time.After(waitLimit):
		t.Fatal("Next did not return")
		return nextResult{}
	}
}

func openFollower(t *testing.T, s *Store, offset int64) *Reader {
	t.Helper()
	r, err := s.Reader(testKey, offset, true)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close() })
	return r
}

func TestFollowMultipleReaders(t *testing.T) {
	s := newTestStore(t)
	w, err := s.Writer(testKey)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()

	// A follower started before any data.
	early := openFollower(t, s, 0)
	pending := nextAsync(context.Background(), early)
	select {
	case res := <-pending:
		t.Fatalf("follower returned on an empty stream: %+v", res)
	case <-time.After(50 * time.Millisecond):
	}
	if err := w.Append(0, patterned(0, 10)); err != nil {
		t.Fatal(err)
	}
	first := receive(t, pending)
	if first.err != nil || first.item.Chunk.Offset != 0 || !bytes.Equal(first.item.Chunk.Data, patterned(0, 10)) {
		t.Fatalf("first item = %+v, %v", first.item, first.err)
	}

	late := openFollower(t, s, 5)
	mid := openFollower(t, s, 10)

	const total = 40
	var wg sync.WaitGroup
	got := make([][]byte, 3)
	starts := []int64{10, 5, 10}
	readers := []*Reader{early, late, mid}
	for i, r := range readers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			at := starts[i]
			for {
				it, err := r.Next(context.Background())
				if errors.Is(err, io.EOF) {
					return
				}
				if err != nil {
					t.Errorf("reader %d: %v", i, err)
					return
				}
				if it.Gap != nil || it.Chunk.Offset != at {
					t.Errorf("reader %d: item %+v at %d", i, it, at)
					return
				}
				got[i] = append(got[i], it.Chunk.Data...)
				at += int64(len(it.Chunk.Data))
			}
		}()
	}
	for at := int64(10); at < total; at += 10 {
		if err := w.Append(at, patterned(at, 10)); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Finish(); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
	for i, from := range starts {
		if !bytes.Equal(got[i], patterned(from, int(total-from))) {
			t.Errorf("reader %d got %d bytes, want %d", i, len(got[i]), total-from)
		}
	}
	if err := w.Finish(); err != nil {
		t.Fatalf("second Finish: %v", err)
	}
}

func TestFollowCancel(t *testing.T) {
	s := newTestStore(t)
	w, err := s.Writer(testKey)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()
	cancelled := openFollower(t, s, 0)
	other := openFollower(t, s, 0)

	ctx, cancel := context.WithCancel(context.Background())
	res1 := nextAsync(ctx, cancelled)
	res2 := nextAsync(context.Background(), other)
	// Give the follower time to block, so the cancellation wakes it.
	time.Sleep(50 * time.Millisecond)
	cancel()
	if r := receive(t, res1); !errors.Is(r.err, context.Canceled) {
		t.Fatalf("cancelled follower: %v", r.err)
	}
	select {
	case r := <-res2:
		t.Fatalf("other follower returned: %+v", r)
	case <-time.After(50 * time.Millisecond):
	}
	if err := w.Append(0, []byte("abc")); err != nil {
		t.Fatal(err)
	}
	if r := receive(t, res2); r.err != nil || string(r.item.Chunk.Data) != "abc" {
		t.Fatalf("other follower: %+v, %v", r.item, r.err)
	}
}

func TestFollowClosedWithoutFinish(t *testing.T) {
	s := newTestStore(t)
	w, err := s.Writer(testKey)
	if err != nil {
		t.Fatal(err)
	}
	if err = w.Append(0, []byte("abc")); err != nil {
		t.Fatal(err)
	}
	r := openFollower(t, s, 0)
	waiting := openFollower(t, s, 3)
	pending := nextAsync(context.Background(), waiting)
	if err = w.Close(); err != nil {
		t.Fatal(err)
	}
	if res := receive(t, pending); !errors.Is(res.err, ErrWriterClosed) {
		t.Fatalf("waiting follower: %v", res.err)
	}
	it, err := r.Next(context.Background())
	if err != nil || string(it.Chunk.Data) != "abc" {
		t.Fatalf("drain: %+v, %v", it, err)
	}
	if _, err := r.Next(context.Background()); !errors.Is(err, ErrWriterClosed) {
		t.Fatalf("after drain: %v", err)
	}
	if err := w.Finish(); !errors.Is(err, ErrWriterClosed) {
		t.Fatalf("Finish after Close: %v", err)
	}
}

func TestFollowNoWriterEndsAtOnce(t *testing.T) {
	s := newTestStore(t)
	w, err := s.Writer(testKey)
	if err != nil {
		t.Fatal(err)
	}
	if err = w.Append(0, []byte("abc")); err != nil {
		t.Fatal(err)
	}
	if err = w.Close(); err != nil {
		t.Fatal(err)
	}
	r := openFollower(t, s, 0)
	it, err := r.Next(context.Background())
	if err != nil || string(it.Chunk.Data) != "abc" {
		t.Fatalf("first: %+v, %v", it, err)
	}
	if _, err := r.Next(context.Background()); !errors.Is(err, io.EOF) {
		t.Fatalf("second: %v", err)
	}
}

// TestFollowNoLostWakeup runs rounds in which the follower has read
// everything saved and calls Next while exactly one Append, or Finish in the
// last round, runs concurrently; a lost wake-up leaves Next blocked until its
// context ends.
func TestFollowNoLostWakeup(t *testing.T) {
	s := newTestStore(t)
	w, err := s.Writer(testKey)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()
	r := openFollower(t, s, 0)
	const rounds = 1000
	for i := range rounds + 1 {
		ctx, cancel := context.WithTimeout(context.Background(), waitLimit)
		pending := nextAsync(ctx, r)
		if i < rounds {
			err = w.Append(int64(i), []byte{byte(i)})
		} else {
			err = w.Finish()
		}
		if err != nil {
			cancel()
			t.Fatalf("round %d: %v", i, err)
		}
		res := <-pending
		cancel()
		if i == rounds {
			if !errors.Is(res.err, io.EOF) {
				t.Fatalf("after Finish: %v, want EOF", res.err)
			}
			break
		}
		if res.err != nil || res.item.Gap != nil || res.item.Chunk.Offset != int64(i) || !bytes.Equal(res.item.Chunk.Data, []byte{byte(i)}) {
			t.Fatalf("round %d: got %+v, %v", i, res.item, res.err)
		}
	}
}

func TestAppendAfterFinish(t *testing.T) {
	s := newTestStore(t)
	w := openWriter(t, s)
	if err := w.Append(0, []byte("abc")); err != nil {
		t.Fatal(err)
	}
	if err := w.Finish(); err != nil {
		t.Fatal(err)
	}
	size := fileSize(t, s)
	if err := w.Append(3, []byte("def")); !errors.Is(err, ErrWriterClosed) {
		t.Fatalf("Append after Finish: err = %v, want ErrWriterClosed", err)
	}
	if w.End() != 3 || fileSize(t, s) != size {
		t.Fatalf("End %d, size %d, want 3 and %d", w.End(), fileSize(t, s), size)
	}
	ctx, cancel := context.WithTimeout(context.Background(), waitLimit)
	defer cancel()
	for _, follow := range []bool{false, true} {
		r, err := s.Reader(testKey, 0, follow)
		if err != nil {
			t.Fatal(err)
		}
		it, err := r.Next(ctx)
		if err != nil || it.Gap != nil || it.Chunk.Offset != 0 || string(it.Chunk.Data) != "abc" {
			t.Fatalf("follow %v: first item %+v, %v", follow, it, err)
		}
		if _, err := r.Next(ctx); !errors.Is(err, io.EOF) {
			t.Fatalf("follow %v: after the data: %v, want EOF", follow, err)
		}
		_ = r.Close()
	}
	if err := w.Finish(); err != nil {
		t.Fatalf("second Finish: %v", err)
	}
}

// TestFinishWaitsForAppend holds an Append inside its sync and calls Finish:
// Finish must not return before the Append has published, or a follower could
// see io.EOF and miss the bytes.
func TestFinishWaitsForAppend(t *testing.T) {
	s := newTestStore(t)
	ffp := instrument(s)
	w := openWriter(t, s)
	ff := *ffp
	inSync, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	ff.onSync = func() {
		once.Do(func() {
			close(inSync)
			<-release
		})
	}
	appended := make(chan error, 1)
	go func() { appended <- w.Append(0, []byte("abc")) }()
	select {
	case <-inSync:
	case <-time.After(waitLimit):
		t.Fatal("Append did not reach its sync")
	}

	type finishResult struct {
		err error
		end int64
	}
	finished := make(chan finishResult, 1)
	go func() {
		err := w.Finish()
		finished <- finishResult{err, w.End()}
	}()
	var res finishResult
	returned := false
	select {
	case res = <-finished:
		returned = true
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	select {
	case err := <-appended:
		if err != nil {
			t.Fatalf("Append: %v", err)
		}
	case <-time.After(waitLimit):
		t.Fatal("Append did not return")
	}
	if !returned {
		select {
		case res = <-finished:
		case <-time.After(waitLimit):
			t.Fatal("Finish did not return")
		}
	}
	if res.err != nil {
		t.Fatalf("Finish: %v", res.err)
	}
	if res.end != w.End() {
		t.Fatalf("End was %d when Finish returned and %d afterwards: the Append in flight published after Finish", res.end, w.End())
	}
}

func TestFollowWriterRegisteredBetweenSnapshotAndOpen(t *testing.T) {
	s := newTestStore(t)
	gappedStream(t, s, testKey)

	var w *Writer
	afterSnapshot = func() {
		afterSnapshot = nil
		var err error
		if w, err = s.Writer(testKey); err != nil {
			t.Error(err)
		}
	}
	t.Cleanup(func() { afterSnapshot = nil })
	r := openFollower(t, s, 60)
	if w == nil {
		t.Fatal("the hook did not register a writer")
	}
	defer func() { _ = w.Close() }()

	pending := nextAsync(context.Background(), r)
	if err := w.Append(60, patterned(60, 10)); err != nil {
		t.Fatal(err)
	}
	res := receive(t, pending)
	if res.err != nil || res.item.Chunk.Offset != 60 || !bytes.Equal(res.item.Chunk.Data, patterned(60, 10)) {
		t.Fatalf("item = %+v, %v", res.item, res.err)
	}
	if err := w.Finish(); err != nil {
		t.Fatal(err)
	}
	if res := receive(t, nextAsync(context.Background(), r)); !errors.Is(res.err, io.EOF) {
		t.Fatalf("after Finish got %+v, %v, want io.EOF", res.item, res.err)
	}
}
