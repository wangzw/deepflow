package core

import "time"

// pause pauses the project; a repeat changes nothing.
func (d *decider) pause() {
	d.reply = &Reply{}
	if !d.state.Paused {
		d.state.Paused, d.state.PausedAt = true, d.now
	}
}

// resume lifts the project's pause; a repeat changes nothing. The builds of entries that are not held go on or
// queue again as resumeBuild decides.
func (d *decider) resume() {
	d.reply = &Reply{}
	if !d.state.Paused {
		return
	}
	d.state.Paused, d.state.PausedAt = false, time.Time{}
	for i := range d.state.Entries {
		if e := &d.state.Entries[i]; !e.Held {
			d.resumeBuild(e)
		}
	}
}
