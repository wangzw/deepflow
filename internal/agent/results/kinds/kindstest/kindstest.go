// Package kindstest publishes valid sample result documents, one per file, for
// the tests of the packages that handle results. Only tests import it.
package kindstest

import (
	"embed"
	"strings"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
)

//go:embed testdata/*.json
var files embed.FS

// Sample is one complete result document as a session writes it.
type Sample struct {
	// Kind is the document's kind: its file name up to the second dot.
	Kind kinds.Name
	// File is the file name, such as "engineer.submit.pending.json".
	File string
	// Data is the document. Every call returns its own copy.
	Data []byte
}

// All returns every sample, sorted by file name.
func All() []Sample {
	entries, err := files.ReadDir("testdata")
	if err != nil {
		panic(err)
	}
	samples := make([]Sample, 0, len(entries))
	for _, e := range entries {
		data, err := files.ReadFile("testdata/" + e.Name())
		if err != nil {
			panic(err)
		}
		samples = append(samples, Sample{Kind: kindOf(e.Name()), File: e.Name(), Data: data})
	}
	return samples
}

// Samples returns the samples of kind n, sorted by file name.
func Samples(n kinds.Name) []Sample {
	var samples []Sample
	for _, s := range All() {
		if s.Kind == n {
			samples = append(samples, s)
		}
	}
	return samples
}

func kindOf(file string) kinds.Name {
	session, rest, _ := strings.Cut(file, ".")
	conclusion, _, _ := strings.Cut(rest, ".")
	return kinds.Name(session + "." + conclusion)
}
