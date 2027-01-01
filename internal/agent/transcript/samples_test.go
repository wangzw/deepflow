package transcript

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"

	"github.com/wangzw/deepflow/internal/agent/agenttest"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// sampleWorkDir is the probe project's directory in the samples.
const sampleWorkDir = "/work/project"

// sampleRecord is a main record of the samples and the runs that wrote it,
// in order. Root is its session-record directory under testdata, Rel its path
// there and File its path in testdata/manifest.json.
type sampleRecord struct {
	File    string
	Session ids.SessionID
	Root    string
	Rel     string
	Runs    []sampleRun
}

// sampleRun is one run of a sample session: the stream sample in
// ../claudecode/testdata, the text of its first stdin write and the messages
// it wrote after that.
type sampleRun struct {
	Stream     string
	FirstInput string
	Messages   []sampleMessage
}

// sampleMessage is a message a run wrote; UUID is empty when the write
// carried none.
type sampleMessage struct {
	Text string
	UUID string
}

// records returns a source over the record's session-record directory.
func (r sampleRecord) records() *agenttest.SessionRecords {
	return agenttest.NewSessionRecords(os.DirFS(r.Root))
}

// mark returns the mark of run i of the record.
func (r sampleRecord) mark(i int) Mark {
	m := Mark{FirstInput: r.Runs[i].FirstInput}
	for _, later := range r.Runs[i+1:] {
		m.Later = append(m.Later, later.FirstInput)
	}
	return m
}

// samples returns every main record of the samples.
func samples(t *testing.T) []sampleRecord {
	t.Helper()
	all, err := loadSamples()
	if err != nil {
		t.Fatal(err)
	}
	return all
}

// configSample returns the main record of session in testdata/config.
func configSample(t *testing.T, session string) sampleRecord {
	t.Helper()
	return sampleByFile(t, "config/projects/-work-project/"+session+".jsonl")
}

// midrunSample returns the main record copied under testdata/midrun/label.
func midrunSample(t *testing.T, label string) sampleRecord {
	t.Helper()
	for _, r := range samples(t) {
		if strings.HasPrefix(r.File, "midrun/"+label+"/") {
			return r
		}
	}
	t.Fatalf("no sample under midrun/%s", label)
	return sampleRecord{}
}

func sampleByFile(t *testing.T, file string) sampleRecord {
	t.Helper()
	for _, r := range samples(t) {
		if r.File == file {
			return r
		}
	}
	t.Fatalf("no sample %s", file)
	return sampleRecord{}
}

var loadSamples = sync.OnceValues(func() ([]sampleRecord, error) {
	var records struct {
		Files []struct {
			File          string   `json:"file"`
			Kind          string   `json:"kind"`
			SessionID     string   `json:"session_id"`
			StreamSamples []string `json:"stream_samples"`
		} `json:"files"`
	}
	var streams struct {
		Files []struct {
			File  string        `json:"file"`
			Stdin []stdinAction `json:"stdin_and_signals"`
		} `json:"files"`
	}
	if err := readJSON("testdata/manifest.json", &records); err != nil {
		return nil, err
	}
	if err := readJSON("../claudecode/testdata/manifest.json", &streams); err != nil {
		return nil, err
	}
	stdin := map[string][]stdinAction{}
	for _, f := range streams.Files {
		stdin[f.File] = f.Stdin
	}
	var out []sampleRecord
	for _, f := range records.Files {
		if f.Kind != "main" {
			continue
		}
		session, err := ids.Parse[ids.SessionID](f.SessionID)
		if err != nil {
			return nil, fmt.Errorf("sample %s: %w", f.File, err)
		}
		root, rel, ok := strings.Cut(f.File, "/projects/")
		if !ok {
			return nil, fmt.Errorf("sample %s is not under a projects directory", f.File)
		}
		r := sampleRecord{File: f.File, Session: session, Root: "testdata/" + root + "/projects", Rel: rel}
		for _, s := range f.StreamSamples {
			run, err := streamRun(s, stdin[s])
			if err != nil {
				return nil, fmt.Errorf("sample %s: %w", f.File, err)
			}
			r.Runs = append(r.Runs, run)
		}
		out = append(out, r)
	}
	return out, nil
})

// stdinAction is an entry of a stream sample's stdin_and_signals.
type stdinAction struct {
	Action string `json:"action"`
	Kind   string `json:"kind"`
	Bytes  string `json:"bytes"`
}

// streamRun returns the run that stream sample file recorded: its first
// message write is the first input, the others its messages.
func streamRun(file string, stdin []stdinAction) (sampleRun, error) {
	run := sampleRun{Stream: file}
	for _, w := range stdin {
		if w.Action != "write" || w.Kind != "message" {
			continue
		}
		var msg struct {
			UUID    string `json:"uuid"`
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
		}
		if err := json.Unmarshal([]byte(w.Bytes), &msg); err != nil {
			return sampleRun{}, fmt.Errorf("stream sample %s: %w", file, err)
		}
		if run.FirstInput == "" {
			run.FirstInput = msg.Message.Content
		} else {
			run.Messages = append(run.Messages, sampleMessage{Text: msg.Message.Content, UUID: msg.UUID})
		}
	}
	if run.FirstInput == "" {
		return sampleRun{}, fmt.Errorf("stream sample %s has no first input", file)
	}
	return run, nil
}

func readJSON(name string, v any) error {
	data, err := os.ReadFile(name)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, v)
}
