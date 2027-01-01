package intake

import "fmt"

// controlTools returns the twenty-six control tools, one per catalogue entry.
// The assembly adds them to the tool registry. It returns an error naming
// the first dependency in d that is nil.
func controlTools(d controlDeps) ([]tool, error) {
	if err := d.validate(); err != nil {
		return nil, err
	}
	var ts []tool
	ts = append(ts, controlProjectTools(d)...)
	ts = append(ts, controlGrantTools(d)...)
	ts = append(ts, controlItemTools(d)...)
	ts = append(ts, controlUnitTools(d)...)
	ts = append(ts, controlSessionTools(d)...)
	ts = append(ts, controlLedgerTools(d)...)
	ts = append(ts, controlAnomalyTools(d)...)
	return ts, nil
}

// validate reports the first dependency the control tools call that is nil.
func (d controlDeps) validate() error {
	for _, c := range []struct {
		name string
		nil  bool
	}{
		{"Guard", d.Guard == nil},
		{"Runner", d.Runner == nil},
		{"Flow", d.Flow == nil},
		{"Items", d.Items == nil},
		{"Reconcile", d.Reconcile == nil},
	} {
		if c.nil {
			return fmt.Errorf("intake: control tools: %s is required", c.name)
		}
	}
	return nil
}
