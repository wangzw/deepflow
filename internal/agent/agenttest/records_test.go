package agenttest

import (
	"context"
	"errors"
	"io"
	"testing"
	"testing/fstest"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/port"
)

func newRecordsFS() fstest.MapFS {
	return fstest.MapFS{
		"-work-p/b.jsonl":     {Data: []byte("bbb\n")},
		"-work-p/a.jsonl":     {Data: []byte("a\n")},
		"-work-p/sub/c.jsonl": {Data: []byte("c")},
		"-other/x.jsonl":      {Data: []byte("x")},
		"-work-p/a/meta.json": {Data: []byte("{}")},
	}
}

func TestSessionRecordsReadAndList(t *testing.T) {
	ctx := context.Background()
	s := NewSessionRecords(newRecordsFS())

	rc, err := s.ReadSessionRecord(ctx, "-work-p/b.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(rc)
	if err != nil || string(data) != "bbb\n" {
		t.Fatalf("read = %q, %v", data, err)
	}
	if err = rc.Close(); err != nil {
		t.Fatal(err)
	}

	root, err := s.ListSessionRecords(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(root) != 2 || root[0].Name != "-other" || root[1].Name != "-work-p" || !root[0].Dir || !root[1].Dir {
		t.Fatalf("root listing = %+v", root)
	}

	list, err := s.ListSessionRecords(ctx, "-work-p")
	if err != nil {
		t.Fatal(err)
	}
	want := []port.DirEntry{
		{Name: "a", Dir: true},
		{Name: "a.jsonl", Size: 2},
		{Name: "b.jsonl", Size: 4},
		{Name: "sub", Dir: true},
	}
	if len(list) != len(want) {
		t.Fatalf("listing = %+v", list)
	}
	for i, w := range want {
		g := list[i]
		if g.Name != w.Name || g.Dir != w.Dir || (!w.Dir && g.Size != w.Size) {
			t.Errorf("entry %d = %+v, want %+v", i, g, w)
		}
	}

	calls := s.Calls()
	wantCalls := []RecordCall{
		{"ReadSessionRecord", "-work-p/b.jsonl"},
		{"ListSessionRecords", ""},
		{"ListSessionRecords", "-work-p"},
	}
	if len(calls) != len(wantCalls) {
		t.Fatalf("calls = %+v", calls)
	}
	for i := range wantCalls {
		if calls[i] != wantCalls[i] {
			t.Errorf("call %d = %+v, want %+v", i, calls[i], wantCalls[i])
		}
	}
}

func TestSessionRecordsErrors(t *testing.T) {
	ctx := context.Background()
	s := NewSessionRecords(newRecordsFS())

	for _, rel := range []string{"", "/abs", "a//b", "a/../b", "../x", "..", ".", "a/", "a\x00b"} {
		if _, err := s.ReadSessionRecord(ctx, rel); !errors.Is(err, agent.ErrInvalidRequest) {
			t.Errorf("read %q: error = %v, want ErrInvalidRequest", rel, err)
		}
	}
	for _, rel := range []string{"/abs", "a//b", "a/../b", "../x", "..", ".", "a/", "a\x00b"} {
		if _, err := s.ListSessionRecords(ctx, rel); !errors.Is(err, agent.ErrInvalidRequest) {
			t.Errorf("list %q: error = %v, want ErrInvalidRequest", rel, err)
		}
	}

	if _, err := s.ReadSessionRecord(ctx, "-work-p/none.jsonl"); !errors.Is(err, port.ErrFileNotFound) {
		t.Errorf("missing read: error = %v", err)
	}
	if _, err := s.ListSessionRecords(ctx, "-none"); !errors.Is(err, port.ErrFileNotFound) {
		t.Errorf("missing list: error = %v", err)
	}
	if _, err := s.ReadSessionRecord(ctx, "-work-p"); !errors.Is(err, agent.ErrInvalidRequest) {
		t.Errorf("read of a directory: error = %v", err)
	}

	boom := errors.New("boom")
	s.FailRead("-work-p/a.jsonl", boom)
	s.FailList("-other", boom)
	if _, err := s.ReadSessionRecord(ctx, "-work-p/a.jsonl"); !errors.Is(err, boom) {
		t.Errorf("injected read error = %v", err)
	}
	if _, err := s.ListSessionRecords(ctx, "-other"); !errors.Is(err, boom) {
		t.Errorf("injected list error = %v", err)
	}

	cut := errors.New("cut")
	s.FailReadAfter("-work-p/b.jsonl", 2, cut)
	rc, err := s.ReadSessionRecord(ctx, "-work-p/b.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(rc)
	_ = rc.Close()
	if string(data) != "bb" || !errors.Is(err, cut) {
		t.Errorf("cut-off read = %q, %v", data, err)
	}

	cctx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := s.ReadSessionRecord(cctx, "-work-p/a.jsonl"); !errors.Is(err, context.Canceled) {
		t.Errorf("canceled context: error = %v", err)
	}
}
