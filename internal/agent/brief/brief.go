package brief

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/port"
)

// CheckCommand is the absolute path of the result check command in a sandbox.
const CheckCommand = "/opt/deepflow/bin/deepflow-check-result"

// ResultKind is one result kind a session may write and its JSON Schema. Name
// has the form "<session kind>.<conclusion>".
type ResultKind struct {
	Name   string
	Schema json.RawMessage
}

// Options holds what the briefs are built from.
type Options struct {
	ResultKinds []ResultKind
}

// Briefs renders role briefs and message files. It is safe for concurrent use.
type Briefs struct {
	byKind map[agent.SessionKind][]ResultKind
}

// New checks the result kinds and returns Briefs that render them into the
// brief of the session kind each name starts with.
func New(o Options) (*Briefs, error) {
	b := &Briefs{byKind: make(map[agent.SessionKind][]ResultKind)}
	seen := make(map[string]bool)
	for _, rk := range o.ResultKinds {
		kind, _, ok := strings.Cut(rk.Name, ".")
		sk := agent.SessionKind(kind)
		if rk.Name == "" || !ok || !sk.Valid() || strings.HasSuffix(rk.Name, ".") {
			return nil, fmt.Errorf("%w: result kind name %q is not <session kind>.<conclusion>", agent.ErrInvalidRequest, rk.Name)
		}
		if seen[rk.Name] {
			return nil, fmt.Errorf("%w: result kind %q is repeated", agent.ErrInvalidRequest, rk.Name)
		}
		seen[rk.Name] = true
		var obj map[string]json.RawMessage
		if err := json.Unmarshal(rk.Schema, &obj); err != nil || obj == nil {
			return nil, fmt.Errorf("%w: schema of result kind %q is not a JSON object", agent.ErrInvalidRequest, rk.Name)
		}
		b.byKind[sk] = append(b.byKind[sk], ResultKind{Name: rk.Name, Schema: bytes.Clone(rk.Schema)})
	}
	for _, sk := range []agent.SessionKind{agent.KindArchitect, agent.KindEngineer, agent.KindReviewer, agent.KindTriager, agent.KindDispatcher, agent.KindAssistant} {
		if len(b.byKind[sk]) == 0 {
			return nil, fmt.Errorf("%w: no result kind for session kind %q", agent.ErrInvalidRequest, sk)
		}
		slices.SortFunc(b.byKind[sk], func(x, y ResultKind) int { return strings.Compare(x.Name, y.Name) })
	}
	return b, nil
}

// RoleBrief renders the brief of a session kind: the common text, the kind's
// text, the result formats and the platform section. Its version is the hex
// SHA-256 of the whole text.
func (b *Briefs) RoleBrief(kind agent.SessionKind, platform string) (port.RoleBrief, error) {
	text, ok := kindTexts[kind]
	if !ok {
		return port.RoleBrief{}, fmt.Errorf("%w: session kind %q", agent.ErrInvalidRequest, kind)
	}
	if strings.TrimSpace(platform) == "" {
		return port.RoleBrief{}, fmt.Errorf("%w: platform section is empty", agent.ErrInvalidRequest)
	}
	var w bytes.Buffer
	w.WriteString(strings.ReplaceAll(commonText, checkCommandMarker, CheckCommand))
	w.WriteString("\n")
	w.WriteString(text)
	w.WriteString("\n## Result formats\n\nThe result kinds of this session kind, each with its JSON Schema.\n")
	for _, rk := range b.byKind[kind] {
		var pretty bytes.Buffer
		if err := json.Indent(&pretty, rk.Schema, "", "  "); err != nil {
			return port.RoleBrief{}, fmt.Errorf("%w: schema of result kind %q: %w", agent.ErrInvalidRequest, rk.Name, err)
		}
		fmt.Fprintf(&w, "\n### %s\n\n```json\n%s\n```\n", rk.Name, pretty.String())
	}
	w.WriteString("\n## Reading the code hosting platform\n\n")
	w.WriteString(platform)
	w.WriteString("\n")
	sum := sha256.Sum256(w.Bytes())
	return port.RoleBrief{Text: w.String(), Version: hex.EncodeToString(sum[:])}, nil
}
