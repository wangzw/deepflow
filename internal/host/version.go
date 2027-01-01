package host

import "runtime/debug"

type buildInfo struct {
	moduleVersion string
	revision      string
}

// readBuildInfo is replaced by tests.
var readBuildInfo = func() (buildInfo, bool) {
	info, ok := debug.ReadBuildInfo()
	if !ok || info == nil {
		return buildInfo{}, false
	}
	out := buildInfo{moduleVersion: info.Main.Version}
	for _, setting := range info.Settings {
		if setting.Key == "vcs.revision" {
			out.revision = setting.Value
			break
		}
	}
	return out, true
}

// Version returns the main module version Go recorded at build time; when
// there is none or it is "(devel)", the VCS revision; otherwise "devel".
func Version() string {
	info, ok := readBuildInfo()
	if ok {
		if info.moduleVersion != "" && info.moduleVersion != "(devel)" {
			return info.moduleVersion
		}
		if info.revision != "" {
			return info.revision
		}
	}
	return "devel"
}
