package intake

// controlTools returns the twenty-six control tools, one per catalogue entry.
// The assembly adds them to the tool registry.
func controlTools(d controlDeps) []tool {
	var ts []tool
	ts = append(ts, controlProjectTools(d)...)
	ts = append(ts, controlGrantTools(d)...)
	ts = append(ts, controlItemTools(d)...)
	ts = append(ts, controlUnitTools(d)...)
	ts = append(ts, controlSessionTools(d)...)
	ts = append(ts, controlLedgerTools(d)...)
	ts = append(ts, controlAnomalyTools(d)...)
	return ts
}
