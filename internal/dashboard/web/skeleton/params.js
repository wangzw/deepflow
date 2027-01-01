// The parameters in the page's address: project, view, layout, conversation.
// The page writes nothing else into the address.

/** The views a `view` parameter can name. */
export const VIEWS = Object.freeze(["now", "work", "usage"]);

const KEYS = ["project", "view", "layout", "conversation"];

/**
 * Reads the parameters from a query string. A missing or empty value is null,
 * except `view`, which is "now" when missing or not one of {@link VIEWS}.
 *
 * @param {string} search
 * @returns {import("../lib/contract.js").State["params"]}
 */
export function readParams(search) {
  const query = new URLSearchParams(search);
  const get = (key) => (query.get(key) === "" ? null : query.get(key));
  const view = query.get("view");
  return {
    project: get("project"),
    view: VIEWS.includes(view) ? view : "now",
    layout: get("layout"),
    conversation: get("conversation"),
  };
}

function address(params) {
  const query = new URLSearchParams();
  for (const key of KEYS) {
    if (params[key] !== null) {
      query.set(key, params[key]);
    }
  }
  const text = query.toString();
  return location.pathname + (text === "" ? "" : `?${text}`);
}

function merged(held, updates) {
  if (updates === null || typeof updates !== "object" || Array.isArray(updates)) {
    throw new TypeError("navigate: the parameters must be an object");
  }
  const next = { ...held };
  for (const [key, value] of Object.entries(updates)) {
    if (!KEYS.includes(key)) {
      throw new TypeError(`navigate: unknown parameter ${JSON.stringify(key)}`);
    }
    if (value === undefined) {
      continue;
    }
    if (value !== null && typeof value !== "string") {
      throw new TypeError(`navigate: parameter ${JSON.stringify(key)} must be a string or null`);
    }
    if (key === "view" && !VIEWS.includes(value)) {
      throw new TypeError(`navigate: view must be one of ${VIEWS.join(", ")}`);
    }
    next[key] = value === "" ? null : value;
  }
  return next;
}

function same(a, b) {
  return KEYS.every((key) => a[key] === b[key]);
}

/**
 * Follows the address. `navigate` merges parameters into the current ones (a
 * null value removes one) and pushes a history entry, `replace` does the same
 * without a new entry; neither does anything when nothing changes. Going back
 * or forward re-reads the address. `onChange` is called with the new
 * parameters after each change, whichever way it came.
 *
 * @param {{onChange: (params: object) => void}} options
 * @returns {{get: () => object, navigate: (updates: object) => void, replace: (updates: object) => void, stop: () => void}}
 */
export function createParams({ onChange }) {
  let held = readParams(location.search);
  const move = (updates, write) => {
    const next = merged(held, updates);
    if (same(held, next)) {
      return;
    }
    write(address(next));
    held = next;
    onChange({ ...held });
  };
  const popped = () => {
    const next = readParams(location.search);
    if (!same(held, next)) {
      held = next;
      onChange({ ...held });
    }
  };
  addEventListener("popstate", popped);
  return Object.freeze({
    get: () => ({ ...held }),
    navigate: (updates) => move(updates, (url) => history.pushState(null, "", url)),
    replace: (updates) => move(updates, (url) => history.replaceState(null, "", url)),
    stop: () => removeEventListener("popstate", popped),
  });
}
