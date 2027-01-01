package stats

// ModuleName is the name under which the stats module registers.
const ModuleName = "stats"

// Options holds the settings of the stats module. It has none: the module
// reads the lower modules and the host's local time zone.
type Options struct{}
