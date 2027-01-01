package intake

import (
	"context"
	"strings"
)

type markKnownIn struct {
	Key     string `json:"key" description:"Your key for this control."`
	Anomaly string `json:"anomaly" description:"Key of the anomaly, as the anomaly queries show it."`
	Reason  string `json:"reason" description:"One sentence on why the anomaly is known."`
}

// controlAnomalyTools returns the tool that marks an anomaly as known.
func controlAnomalyTools(d controlDeps) []tool {
	const id = controlIDMarkKnown
	op := controlOperation[markKnownIn, controlOutcomeOut](id, "Mark an anomaly as known",
		"Marks an anomaly as known: it stays listed but no longer counts as needing action. "+
			"The anomaly's key comes from the anomaly queries. Repeating it updates the reason.")
	return []tool{newTool(d.Guard, op, AudienceAssistant, func(ctx context.Context, c Caller, in markKnownIn) (controlOutcomeOut, error) {
		if strings.TrimSpace(in.Anomaly) == "" {
			return controlOutcomeOut{}, controlInvalid("anomaly", "must not be blank")
		}
		if strings.TrimSpace(in.Reason) == "" {
			return controlOutcomeOut{}, controlInvalid("reason", "must not be blank")
		}
		rec, err := d.Runner.run(ctx, c, controlCall{
			Key: in.Key, Control: id, Target: in.Anomaly, Keyed: false,
			Invoke: func(ctx context.Context, _ ControlOrigin) (ControlReply, error) {
				return d.Reconcile.MarkKnown(ctx, in.Anomaly, in.Reason)
			},
		})
		if err != nil {
			return controlOutcomeOut{}, err
		}
		return controlOutcomeOut{Key: in.Key, Entry: rec.Entry, Outcome: rec.Outcome, Reason: rec.Reason}, nil
	})}
}
