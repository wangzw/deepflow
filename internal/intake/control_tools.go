package intake

// controlTools returns the control tools of the project, requirement, pending
// item, grant and instruction controls. The assembly adds them to the tool
// registry; later control groups are appended here.
func controlTools(d controlDeps) []tool {
	var ts []tool
	ts = append(ts, controlProjectTools(d)...)
	ts = append(ts, controlGrantTools(d)...)
	return ts
}
