package transcript

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"testing/fstest"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/agenttest"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// unknownSession is in no sample.
const unknownSession ids.SessionID = "01a2cf00-0000-7000-8000-000000000000"

func readCall(rel string) agenttest.RecordCall {
	return agenttest.RecordCall{Method: "ReadSessionRecord", Rel: rel}
}

func listCall(rel string) agenttest.RecordCall {
	return agenttest.RecordCall{Method: "ListSessionRecords", Rel: rel}
}

func checkCalls(t *testing.T, src *agenttest.SessionRecords, want ...agenttest.RecordCall) {
	t.Helper()
	if got := src.Calls(); !slices.Equal(got, want) {
		t.Fatalf("calls = %v, want %v", got, want)
	}
}

// TestDir checks the session-record directory of the samples' configuration
// directory.
func TestDir(t *testing.T) {
	if got := Dir("/home/deepflow/.claude"); got != "/home/deepflow/.claude/projects" {
		t.Fatalf("Dir = %q", got)
	}
}

// TestPath checks the encoding of the working directory against the samples'
// layout and on a path with dots and several slashes.
func TestPath(t *testing.T) {
	for _, r := range samples(t) {
		if got := Path(sampleWorkDir, r.Session); got != r.Rel {
			t.Errorf("%s: Path = %q, want %q", r.File, got, r.Rel)
		}
	}
	cases := []struct{ workDir, want string }{
		{"/work/project", "-work-project/" + string(unknownSession) + ".jsonl"},
		{"/srv/work/.workflow/tmp/p-1/project", "-srv-work--workflow-tmp-p-1-project/" + string(unknownSession) + ".jsonl"},
		{"/srv/Work_2/a b", "-srv-Work-2-a-b/" + string(unknownSession) + ".jsonl"},
		{"/srv/caf\u00e9", "-srv-caf-/" + string(unknownSession) + ".jsonl"},
	}
	for _, c := range cases {
		if got := Path(c.workDir, unknownSession); got != c.want {
			t.Errorf("Path(%q) = %q, want %q", c.workDir, got, c.want)
		}
	}
}

// TestLocate checks that every sample session is found at its computed path
// with one read, that an unknown session is absent, and how source failures
// come back.
func TestLocate(t *testing.T) {
	ctx := context.Background()
	for _, r := range samples(t) {
		src := r.records()
		loc, err := Locate(ctx, src, sampleWorkDir, r.Session)
		if err != nil || loc != (Location{Rel: r.Rel, Found: true}) {
			t.Fatalf("%s: Locate = %+v, %v", r.File, loc, err)
		}
		checkCalls(t, src, readCall(r.Rel))
	}

	k := configSample(t, "01a2cfa2-0f2a-7bc5-b8ab-857484a84c21")
	home := Path(sampleWorkDir, unknownSession)

	t.Run("unknown session", func(t *testing.T) {
		src := k.records()
		loc, err := Locate(ctx, src, sampleWorkDir, unknownSession)
		if err != nil || loc != (Location{}) {
			t.Fatalf("Locate = %+v, %v", loc, err)
		}
		checkCalls(t, src, readCall(home), listCall(""))
	})

	t.Run("no session-record directory", func(t *testing.T) {
		src := agenttest.NewSessionRecords(fstest.MapFS{})
		src.FailList("", fmt.Errorf("%w: projects", port.ErrFileNotFound))
		loc, err := Locate(ctx, src, sampleWorkDir, unknownSession)
		if err != nil || loc != (Location{}) {
			t.Fatalf("Locate = %+v, %v", loc, err)
		}
	})

	t.Run("listing error", func(t *testing.T) {
		boom := errors.New("sandbox gone")
		src := k.records()
		src.FailList("", boom)
		loc, err := Locate(ctx, src, sampleWorkDir, unknownSession)
		if !errors.Is(err, boom) || loc != (Location{}) {
			t.Fatalf("Locate = %+v, %v", loc, err)
		}
	})

	t.Run("read error at the computed path", func(t *testing.T) {
		boom := errors.New("sandbox gone")
		src := k.records()
		src.FailRead(k.Rel, boom)
		loc, err := Locate(ctx, src, sampleWorkDir, k.Session)
		if !errors.Is(err, boom) || loc != (Location{}) {
			t.Fatalf("Locate = %+v, %v", loc, err)
		}
		checkCalls(t, src, readCall(k.Rel))
	})

	t.Run("cancelled", func(t *testing.T) {
		cctx, cancel := context.WithCancel(ctx)
		cancel()
		if _, err := Locate(cctx, k.records(), sampleWorkDir, k.Session); !errors.Is(err, context.Canceled) {
			t.Fatalf("Locate = %v", err)
		}
	})
}

// TestLocateElsewhere checks the search of the other subdirectories when the
// computed path has nothing, on constructed directories: no sample has a
// record under another subdirectory.
func TestLocateElsewhere(t *testing.T) {
	ctx := context.Background()
	id := string(unknownSession)
	home := Path(sampleWorkDir, unknownSession)
	record := &fstest.MapFile{Data: []byte("{}\n")}

	t.Run("one other subdirectory has it", func(t *testing.T) {
		src := agenttest.NewSessionRecords(fstest.MapFS{
			"-a/other.jsonl":             record,
			"-work-project/other.jsonl":  record,
			"-x/" + id + ".jsonl":        record,
			"stray-" + id + ".jsonl":     record,
			"-work-project-old/keep.txt": record,
		})
		loc, err := Locate(ctx, src, sampleWorkDir, unknownSession)
		want := Location{Rel: "-x/" + id + ".jsonl", Found: true, Elsewhere: true}
		if err != nil || loc != want {
			t.Fatalf("Locate = %+v, %v", loc, err)
		}
		checkCalls(t, src, readCall(home), listCall(""),
			readCall("-a/"+id+".jsonl"), readCall("-work-project-old/"+id+".jsonl"), readCall("-x/"+id+".jsonl"))
	})

	t.Run("the first in name order wins", func(t *testing.T) {
		src := agenttest.NewSessionRecords(fstest.MapFS{
			"-c/" + id + ".jsonl": record,
			"-b/" + id + ".jsonl": record,
		})
		loc, err := Locate(ctx, src, sampleWorkDir, unknownSession)
		if err != nil || loc != (Location{Rel: "-b/" + id + ".jsonl", Found: true, Elsewhere: true}) {
			t.Fatalf("Locate = %+v, %v", loc, err)
		}
		checkCalls(t, src, readCall(home), listCall(""), readCall("-b/"+id+".jsonl"))
	})

	t.Run("read error in a subdirectory", func(t *testing.T) {
		boom := errors.New("sandbox gone")
		src := agenttest.NewSessionRecords(fstest.MapFS{"-a/x": record, "-b/" + id + ".jsonl": record})
		src.FailRead("-a/"+id+".jsonl", boom)
		loc, err := Locate(ctx, src, sampleWorkDir, unknownSession)
		if !errors.Is(err, boom) || loc != (Location{}) {
			t.Fatalf("Locate = %+v, %v", loc, err)
		}
		checkCalls(t, src, readCall(home), listCall(""), readCall("-a/"+id+".jsonl"))
	})
}

// TestInvalidArguments checks that a bad working directory, session or mark
// is refused with agent.ErrInvalidRequest before the source is called.
func TestInvalidArguments(t *testing.T) {
	ctx := context.Background()
	k := configSample(t, "01a2cfa2-0f2a-7bc5-b8ab-857484a84c21")
	good := k.mark(0)

	cases := []struct {
		name    string
		workDir string
		session ids.SessionID
		mark    Mark
	}{
		{"empty workDir", "", k.Session, good},
		{"relative workDir", "work/project", k.Session, good},
		{"trailing slash", "/work/project/", k.Session, good},
		{"dot-dot", "/work/../work/project", k.Session, good},
		{"double slash", "/work//project", k.Session, good},
		{"dot", "/work/./project", k.Session, good},
		{"empty session", sampleWorkDir, "", good},
		{"upper-case session", sampleWorkDir, "01A2CFA2-0F2A-7BC5-B8AB-857484A84C21", good},
		{"not a session id", sampleWorkDir, "session-k", good},
		{"empty first input", sampleWorkDir, k.Session, Mark{Later: good.Later}},
		{"empty later input", sampleWorkDir, k.Session, Mark{FirstInput: good.FirstInput, Later: []string{good.Later[0], ""}}},
		{"later input equal to the first", sampleWorkDir, k.Session, Mark{FirstInput: good.FirstInput, Later: []string{good.FirstInput}}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			src := k.records()
			_, err := scanRun(ctx, src, c.workDir, c.session, c.mark, func(*entry, position) error { return nil })
			if !errors.Is(err, agent.ErrInvalidRequest) {
				t.Fatalf("scanRun = %v", err)
			}
			if c.mark.check() == nil {
				if _, err = Locate(ctx, src, c.workDir, c.session); !errors.Is(err, agent.ErrInvalidRequest) {
					t.Fatalf("Locate = %v", err)
				}
			}
			checkCalls(t, src)
		})
	}
}
