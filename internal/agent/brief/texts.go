package brief

import (
	_ "embed"

	"github.com/wangzw/deepflow/internal/agent"
)

// checkCommandMarker stands in commonText where the check command's path goes.
const checkCommandMarker = "{{check-command}}"

var (
	//go:embed texts/common.md
	commonText string
	//go:embed texts/architect.md
	architectText string
	//go:embed texts/engineer.md
	engineerText string
	//go:embed texts/reviewer.md
	reviewerText string
	//go:embed texts/triager.md
	triagerText string
	//go:embed texts/dispatcher.md
	dispatcherText string
	//go:embed texts/assistant.md
	assistantText string
)

// kindTexts holds the text of each session kind, which follows commonText in
// the kind's brief.
var kindTexts = map[agent.SessionKind]string{
	agent.KindArchitect:  architectText,
	agent.KindEngineer:   engineerText,
	agent.KindReviewer:   reviewerText,
	agent.KindTriager:    triagerText,
	agent.KindDispatcher: dispatcherText,
	agent.KindAssistant:  assistantText,
}
