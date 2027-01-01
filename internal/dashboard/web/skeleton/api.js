// The page's requests of the conversation routes. Each call sends exactly the
// one request asked for, with no retry and no timeout, and resolves to an
// ApiResult of web/lib/contract.js; it never rejects.

const CONVERSATIONS = "/api/v1/conversations";
const MESSAGES = "/api/v1/conversations/:id/messages";
const DISCARD = "/api/v1/conversations/:id/discard";

function route(template, conversation) {
  return template.replace(":id", encodeURIComponent(conversation));
}

function isObject(value) {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

async function send(method, url, body) {
  const init = { method };
  if (body !== undefined) {
    init.headers = { "Content-Type": "application/json" };
    init.body = JSON.stringify(body);
  }
  let response;
  try {
    response = await fetch(url, init);
  } catch {
    return { ok: false, status: 0, problem: null };
  }
  let json = null;
  try {
    json = await response.json();
  } catch {
    json = null;
  }
  if (response.ok && isObject(json)) {
    return { ok: true, status: response.status, body: json };
  }
  return { ok: false, status: response.status, problem: isObject(json) ? json : null };
}

/**
 * The conversation operations of {@link import("../lib/contract.js").Ctx}.api.
 * `create` posts `{key, project}`; `earlier` gets the entries numbered below
 * `before`; `say` posts `{key, text}`; `discard` posts `{key}`. The
 * conversation id is escaped as one path segment. An answer whose body is not
 * a JSON object gives ok false with problem null.
 */
export const api = Object.freeze({
  create: (body) => send("POST", CONVERSATIONS, body),
  earlier: (conversation, before) =>
    send("GET", `${route(MESSAGES, conversation)}?${new URLSearchParams({ before: String(before) })}`),
  say: (conversation, body) => send("POST", route(MESSAGES, conversation), body),
  discard: (conversation, body) => send("POST", route(DISCARD, conversation), body),
});
