package receive

import (
	"fmt"
	"math"

	"github.com/wangzw/deepflow/internal/telemetry/queue"
)

func nan() float64 { return math.NaN() }

// flatten renders every field of ev, the command included, as one string.
func flatten(ev queue.Event) string {
	s := fmt.Sprintf("%+v", ev)
	if ev.Command != nil {
		s += fmt.Sprintf("%+v", *ev.Command)
	}
	return s
}
