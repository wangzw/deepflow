package claudecode

import (
	"strings"

	"github.com/wangzw/deepflow/internal/agent"
)

const mcpToolPrefix = "mcp__"

// LiveItems returns the live items one stdout line of an assistant run adds:
// a text item for each main-session text delta and a tool-call item for each
// tool-use block of a main-session assistant event. Subagent events, thinking
// and every other line add nothing. The same line always gives the same
// items.
func LiveItems(line []byte) ([]agent.LiveItem, error) {
	ev, err := decodeEvent(line)
	if err != nil {
		return nil, err
	}
	if ev.ParentToolUseID != "" {
		return nil, nil
	}
	switch ev.Kind {
	case eventStream:
		if ev.Stream.Event == "content_block_delta" && ev.Stream.DeltaType == "text_delta" && ev.Stream.Text != "" {
			return []agent.LiveItem{{Kind: agent.LiveText, Text: ev.Stream.Text}}, nil
		}
	case eventAssistant:
		var items []agent.LiveItem
		for _, u := range ev.ToolUses {
			server, tool := splitToolName(u.Name)
			items = append(items, agent.LiveItem{Kind: agent.LiveToolCall, Server: server, Tool: tool, Input: u.Input})
		}
		return items, nil
	}
	return nil, nil
}

// splitToolName splits an MCP tool name mcp__<server>__<tool>; any other name
// is a built-in tool.
func splitToolName(name string) (server, tool string) {
	rest, ok := strings.CutPrefix(name, mcpToolPrefix)
	if !ok {
		return "", name
	}
	server, tool, ok = strings.Cut(rest, "__")
	if !ok || server == "" || tool == "" {
		return "", name
	}
	return server, tool
}
