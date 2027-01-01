package brief

import (
	"fmt"
	"path/filepath"
	"strings"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/port"
)

var _ port.Briefs = (*Briefs)(nil)

// MessageFile renders the message file of one run: the caller's Markdown
// unchanged, then the section that names the allowed result kinds and the
// result file.
func (b *Briefs) MessageFile(in port.MessageFileInput) ([]byte, error) {
	if _, ok := kindTexts[in.Kind]; !ok {
		return nil, fmt.Errorf("%w: session kind %q", agent.ErrInvalidRequest, in.Kind)
	}
	if strings.TrimSpace(in.Message) == "" {
		return nil, fmt.Errorf("%w: message is blank", agent.ErrInvalidRequest)
	}
	if !filepath.IsAbs(in.RunDir) || filepath.Clean(in.RunDir) != in.RunDir {
		return nil, fmt.Errorf("%w: run directory %q is not an absolute clean path", agent.ErrInvalidRequest, in.RunDir)
	}
	if len(in.AllowedKinds) == 0 {
		return nil, fmt.Errorf("%w: no allowed result kind", agent.ErrInvalidRequest)
	}
	seen := make(map[string]bool, len(in.AllowedKinds))
	for _, k := range in.AllowedKinds {
		if k == "" {
			return nil, fmt.Errorf("%w: allowed result kind is empty", agent.ErrInvalidRequest)
		}
		if seen[k] {
			return nil, fmt.Errorf("%w: allowed result kind %q is repeated", agent.ErrInvalidRequest, k)
		}
		seen[k] = true
	}
	var w strings.Builder
	w.WriteString(in.Message)
	w.WriteString("\n\n---\n\n## Result of this run\n\nThe result kinds allowed this time:\n\n")
	for _, k := range in.AllowedKinds {
		fmt.Fprintf(&w, "- `%s`\n", k)
	}
	fmt.Fprintf(&w, "\nWrite the result to `%s`.\n\n", filepath.Join(in.RunDir, "result.json"))
	fmt.Fprintf(&w, "After writing it, run `%s` and fix the file until the command exits 0.\n\n", CheckCommand)
	w.WriteString("If the run is stopped, you do not need to write a result.\n")
	return []byte(w.String()), nil
}
