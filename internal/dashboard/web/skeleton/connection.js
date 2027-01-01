// The page's one connection to the event stream. It owns the EventSource and
// reconnects by itself; the events go to the store through onEvent.

const STREAM_PATH = "/api/v1/dashboard/stream";
const EVENTS = ["snapshot", "update", "message", "reply", "ping"];
const RETRY_DELAYS = [1000, 2000, 5000, 10000];
const WATCHDOG = 60000;

/**
 * @typedef {"connecting"|"live"|"disconnected"|"away"} ConnectionState
 */

/**
 * @typedef {object} StreamParams
 * @property {string|null} project
 * @property {string|null} conversation
 */

/**
 * The page's connection. `state` is "live" from a snapshot on, "disconnected"
 * from a failure until the next snapshot, "away" while the page is hidden, and
 * "connecting" otherwise. `disconnectedSince` is when the first failure since
 * the last snapshot came, ms since the epoch, or null. `setParams` reconnects
 * at once when the project or the conversation changed; while the page is
 * hidden it only keeps them for the next attempt.
 *
 * @typedef {object} Connection
 * @property {ConnectionState} state
 * @property {number|null} disconnectedSince
 * @property {(params: StreamParams) => void} setParams
 */

/**
 * Opens the connection, at once unless the page is hidden. The query of an
 * attempt carries `project` and `conversation` when they are set. An error,
 * 60 seconds without any event, or an event onEvent refuses closes the
 * EventSource (the browser never reconnects by itself) and retries after 1,
 * 2, 5 and 10 seconds, then every 10 seconds; the schedule restarts at a
 * snapshot. A hidden page closes the connection; a visible one is
 * "connecting" again at once, whatever the state before it was hidden.
 *
 * @param {object} options
 * @param {StreamParams} options.params
 * @param {(event: {event: string, data: object}) => boolean} options.onEvent Hands
 *   on every event, ping included; false means the event does not fit the held
 *   state (a reply mismatch), which counts as a lost connection.
 * @param {() => void} options.onChange Called after `state` or
 *   `disconnectedSince` changed; never during connect.
 * @returns {Connection}
 */
export function connect({ params, onEvent, onChange }) {
  let wanted = { project: params.project ?? null, conversation: params.conversation ?? null };
  let state = document.visibilityState === "hidden" ? "away" : "connecting";
  let since = null;
  let source = null;
  let watchdog = null;
  let retry = null;
  let retries = 0;

  function set(next, nextSince) {
    if (next !== state || nextSince !== since) {
      state = next;
      since = nextSince;
      onChange();
    }
  }

  function stop() {
    clearTimeout(watchdog);
    clearTimeout(retry);
    watchdog = null;
    retry = null;
    if (source !== null) {
      source.close();
      source = null;
    }
  }

  function arm() {
    clearTimeout(watchdog);
    watchdog = setTimeout(lost, WATCHDOG);
  }

  function lost() {
    stop();
    retry = setTimeout(attempt, RETRY_DELAYS[Math.min(retries, RETRY_DELAYS.length - 1)]);
    retries += 1;
    set("disconnected", since ?? Date.now());
  }

  function receive(own, name, message) {
    if (own !== source) {
      return;
    }
    let data;
    try {
      data = JSON.parse(message.data);
    } catch {
      lost();
      return;
    }
    arm();
    const fits = onEvent({ event: name, data });
    if (own !== source) {
      return;
    }
    if (!fits) {
      lost();
    } else if (name === "snapshot") {
      retries = 0;
      set("live", null);
    }
  }

  function attempt() {
    stop();
    const query = new URLSearchParams();
    for (const key of ["project", "conversation"]) {
      if (wanted[key]) {
        query.set(key, wanted[key]);
      }
    }
    const search = query.toString();
    const own = new EventSource(search === "" ? STREAM_PATH : `${STREAM_PATH}?${search}`);
    source = own;
    for (const name of EVENTS) {
      own.addEventListener(name, (message) => receive(own, name, message));
    }
    own.addEventListener("error", () => {
      if (own === source) {
        lost();
      }
    });
    arm();
  }

  function restart() {
    set(since === null ? "connecting" : "disconnected", since);
    attempt();
  }

  document.addEventListener("visibilitychange", () => {
    if (document.visibilityState === "hidden") {
      stop();
      set("away", since);
    } else if (state === "away") {
      set("connecting", since);
      attempt();
    }
  });

  if (state !== "away") {
    attempt();
  }
  return {
    get state() {
      return state;
    },
    get disconnectedSince() {
      return since;
    },
    setParams(next) {
      const project = next.project ?? null;
      const conversation = next.conversation ?? null;
      if (project === wanted.project && conversation === wanted.conversation) {
        return;
      }
      wanted = { project, conversation };
      if (state !== "away") {
        restart();
      }
    },
  };
}
