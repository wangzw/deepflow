package runtoken

import (
	"strings"

	"github.com/vislake/speed/pkg/log"
)

const redactionName = "agent.run-token"

// RegisterRedaction registers with r one value-shape rule that masks every
// run token in a log value: each "dfr_" followed by at least one base64url
// character, through the end of that run of characters. It is called before
// any logger that could see a token is taken.
func RegisterRedaction(r log.Redaction) {
	r.AddPattern(redactionName, matchTokens)
}

func matchTokens(value string) []log.Span {
	var spans []log.Span
	for from := 0; ; {
		i := strings.Index(value[from:], prefix)
		if i < 0 {
			return spans
		}
		start := from + i
		end := start + len(prefix)
		for end < len(value) && base64URLChar(value[end]) {
			end++
		}
		if end > start+len(prefix) {
			spans = append(spans, log.Span{Start: start, End: end})
		}
		from = end
	}
}
