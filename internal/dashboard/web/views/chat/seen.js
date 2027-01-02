// The seen marks: per conversation, the latest activity time the bar showed,
// kept in the browser's stored values.

const key = (id) => `chat.seen:${id}`;

function rows(state) {
  return state.blocks.conversations?.conversations ?? [];
}

/**
 * The activity time of the open conversation: its row's `active_at`, else the
 * time of its newest entry, else null.
 *
 * @param {object} state
 * @param {object} open The open conversation.
 * @returns {string|null}
 */
export function activeAt(state, open) {
  const row = rows(state).find((r) => r.id === open.id);
  if (row !== undefined) {
    return row.active_at;
  }
  return open.entries.reduce((latest, e) => (latest === null || Date.parse(e.time) > Date.parse(latest) ? e.time : latest), null);
}

/**
 * Records `at` as the latest activity of the conversation shown, when it is
 * later than the mark held.
 *
 * @param {object} ctx
 * @param {string} id
 * @param {string|null} at
 */
export function markSeen(ctx, id, at) {
  if (at === null) {
    return;
  }
  const held = ctx.local.get(key(id));
  if (typeof held !== "string" || Date.parse(at) > Date.parse(held)) {
    ctx.local.set(key(id), at);
  }
}

/**
 * True when a listed conversation has activity later than its mark; a
 * conversation with no mark counts as unseen.
 *
 * @param {{id: string, active_at: string}} row
 * @param {object} ctx
 * @returns {boolean}
 */
export function rowUnseen(row, ctx) {
  const held = ctx.local.get(key(row.id));
  return typeof held !== "string" || Date.parse(row.active_at) > Date.parse(held);
}

/**
 * True when any listed conversation is unseen.
 *
 * @param {object} state
 * @param {object} ctx
 * @returns {boolean}
 */
export function unseen(state, ctx) {
  return rows(state).some((row) => rowUnseen(row, ctx));
}
