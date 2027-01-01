//go:build browser

package webtest

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

// clockStart is the fake clock's time when the page loads: the time of the
// snapshot fixture.
var clockStart = time.Date(2027, 1, 1, 10, 30, 0, 0, time.UTC)

// clockScript runs before any script of the page. Timer callbacks run only
// inside tick, one at a time in due order, each followed by a real task so
// that the microtasks it queued and the events that arrived meanwhile are
// handled before the next one, as between the tasks of a real page.
const clockScript = `(() => {
  const RealDate = Date;
  let now = START;
  let perf = 0;
  let seq = 0;
  let hidden = false;
  const timers = new Map();
  function add(fn, delay, args, every) {
    if (typeof fn !== "function") {
      throw new TypeError("webtest clock: the callback must be a function");
    }
    const d = Math.max(0, Number(delay) || 0);
    seq += 1;
    timers.set(seq, { id: seq, due: now + d, every: every ? Math.max(1, d) : 0, fn, args });
    return seq;
  }
  function order(a, b) {
    return a.due - b.due || a.id - b.id;
  }
  function task() {
    return new Promise((resolve) => {
      const channel = new MessageChannel();
      channel.port1.onmessage = () => resolve();
      channel.port2.postMessage(null);
    });
  }
  globalThis.setTimeout = (fn, delay, ...args) => add(fn, delay, args, false);
  globalThis.setInterval = (fn, delay, ...args) => add(fn, delay, args, true);
  globalThis.clearTimeout = (id) => timers.delete(id);
  globalThis.clearInterval = (id) => timers.delete(id);
  globalThis.Date = class extends RealDate {
    constructor(...args) {
      if (args.length === 0) {
        super(now);
      } else {
        super(...args);
      }
    }
    static now() {
      return now;
    }
  };
  Object.defineProperty(performance, "now", { configurable: true, value: () => perf });
  Object.defineProperty(document, "visibilityState", { configurable: true, get: () => (hidden ? "hidden" : "visible") });
  Object.defineProperty(document, "hidden", { configurable: true, get: () => hidden });
  globalThis.__webtestClock = Object.freeze({
    task,
    async tick(ms) {
      const target = now + ms;
      for (;;) {
        const due = [...timers.values()].filter((t) => t.due <= target).sort(order);
        if (due.length === 0) {
          break;
        }
        const t = due[0];
        perf += t.due - now;
        now = t.due;
        if (t.every > 0) {
          t.due += t.every;
        } else {
          timers.delete(t.id);
        }
        try {
          t.fn(...t.args);
        } catch (err) {
          reportError(err);
        }
        await task();
      }
      perf += target - now;
      now = target;
      await task();
    },
    pending() {
      return [...timers.values()].sort(order).map((t) => ({ interval: t.every > 0, due: t.due - now }));
    },
    setHidden(value) {
      hidden = value;
      document.dispatchEvent(new Event("visibilitychange"));
    },
  });
})();`

func clockSource() string {
	return strings.Replace(clockScript, "START", strconv.FormatInt(clockStart.UnixMilli(), 10), 1)
}

// Clock is the page's fake clock. It replaces setTimeout, setInterval, their
// clears, Date.now, new Date() without arguments and performance.now before
// any script of the page runs, and owns whether the page is visible. It
// starts at 2027-01-01T10:30:00Z, the time of the snapshot fixture, and moves
// only through Tick. Date() called without new is not supported.
type Clock struct {
	p *Page
}

// Timer is one pending timer of the page: Due is the time left until it
// runs, Interval whether it repeats.
type Timer struct {
	Interval bool
	Due      time.Duration
}

// Tick advances the clock by d, running the timers that fall due in due order
// (equal times in the order they were set) with the clock at each one's due
// time, and returns after the page has handled what they queued.
func (c *Clock) Tick(d time.Duration) {
	c.p.t.Helper()
	c.p.eval(fmt.Sprintf("__webtestClock.tick(%d)", d.Milliseconds()), nil)
}

// SetHidden makes the page hidden or visible and dispatches visibilitychange.
func (c *Clock) SetHidden(hidden bool) {
	c.p.t.Helper()
	c.p.eval(fmt.Sprintf("__webtestClock.setHidden(%t)", hidden), nil)
}

// Pending returns the page's pending timers, the next to run first.
func (c *Clock) Pending() []Timer {
	c.p.t.Helper()
	var raw []struct {
		Interval bool  `json:"interval"`
		Due      int64 `json:"due"`
	}
	c.p.eval("__webtestClock.pending()", &raw)
	timers := make([]Timer, 0, len(raw))
	for _, r := range raw {
		timers = append(timers, Timer{Interval: r.Interval, Due: time.Duration(r.Due) * time.Millisecond})
	}
	return timers
}
