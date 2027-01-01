package agent

// RunScheme is the scheme of the Authorization header that carries a run
// token, and the scheme of the challenge answered when it is refused.
const RunScheme = "DeepflowRun"

// RunTokenVariablePrefix is the prefix of a run token's credential name. The
// name is also the variable name in the command's environment, which agent
// declares to exec as a variable it sets.
const RunTokenVariablePrefix = "DEEPFLOW_RUN_TOKEN_" //nolint:gosec // G101: an environment variable name prefix, not a credential

// MCPServerName is the key of deepflow's MCP server in a session's settings.
const MCPServerName = "deepflow"
