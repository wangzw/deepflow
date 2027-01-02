// Derivations of the current view from the pushed state, without DOM: the
// banner's attention categories, the split of units into started, waiting
// and ended lists, stage totals, landings, project names, and the texts of
// labels, waits and the conversation hand-over.
//
// Exports: anomalyGroups, attention, partitionUnits, stageTotals,
// landedToday, lastLanding, projectName, projectTagsShown, itemText,
// objectText, waitText, talkText.

import { OBJECT_KINDS, SESSION_KINDS, STEPS, WAIT_KINDS, WAIT_OBJECTS, term } from "./vocab.js";

/** @typedef {import("../../lib/contract.js").State} State */
/** @typedef {import("../../lib/contract.js").Ctx} Ctx */

const QUEUED = new Set(["planning", "plan-pending", "to-start"]);

const OPEN_STAGES = ["queued", "in-progress", "in-review", "ready"];

function time(iso) {
  return Date.parse(iso);
}

function compareIDs(a, b) {
  const x = Number(a);
  const y = Number(b);
  if (Number.isFinite(x) && Number.isFinite(y) && x !== y) {
    return x - y;
  }
  return a < b ? -1 : a > b ? 1 : 0;
}

/**
 * The anomalies by where the page lists them, each in block order: `open`
 * are neither acknowledged nor under a dispatch stop, `acknowledged` are not
 * under a dispatch stop, and `stopped` maps a dispatch-stop reason to the
 * anomalies listed under it.
 *
 * @param {State} state
 * @returns {{open: object[], acknowledged: object[], stopped: Object<string, object[]>}}
 */
export function anomalyGroups(state) {
  const groups = { open: [], acknowledged: [], stopped: {} };
  for (const a of state.blocks.anomalies.anomalies) {
    if (a.dispatch_stop !== null) {
      (groups.stopped[a.dispatch_stop] ??= []).push(a);
    } else if (a.known !== null) {
      groups.acknowledged.push(a);
    } else {
      groups.open.push(a);
    }
  }
  return groups;
}

/**
 * The categories that need the user, in the banner's order, with the key of
 * the panel each one jumps to, and their total: pending items, dispatch-stop
 * reasons, open anomalies (see {@link anomalyGroups}), units blocking a
 * target branch, and broken target branches.
 *
 * @param {State} state
 * @returns {{categories: {key: string, count: number, panel: string}[], total: number}}
 */
export function attention(state) {
  const { pending, dispatch_stop: stop, train } = state.blocks;
  const blockers = new Set();
  let broken = 0;
  for (const p of train.projects) {
    for (const b of p.branches) {
      broken += b.state === "broken" ? 1 : 0;
      for (const x of b.blockers) {
        blockers.add(`${x.unit.project}/${x.unit.id}`);
      }
    }
  }
  const categories = [
    { key: "pending", count: pending.items.length, panel: "now-pending" },
    { key: "dispatch-stop", count: stop.reasons.length, panel: "now-dispatch-stop" },
    { key: "anomalies", count: anomalyGroups(state).open.length, panel: "now-anomalies" },
    { key: "blockers", count: blockers.size, panel: "now-train" },
    { key: "broken", count: broken, panel: "now-train" },
  ];
  return { categories, total: categories.reduce((sum, c) => sum + c.count, 0) };
}

function isWaiting(u) {
  return QUEUED.has(u.status) || (u.waiting !== null && u.waiting.facts.length > 0) || u.holds.length > 0;
}

function startedRank(u) {
  return u.attention.includes("rework") || u.attention.includes("boarding-problem") ? 0 : 1;
}

function waitingRank(u) {
  if (u.attention.includes("iteration-limit") || u.holds.some((h) => h.kind === "iteration-limit")) {
    return 0;
  }
  return u.holds.length > 0 ? 1 : 2;
}

function waitingSince(u) {
  if (u.waiting !== null && u.waiting.since !== null) {
    return time(u.waiting.since);
  }
  if (u.holds.length > 0) {
    return Math.min(...u.holds.map((h) => time(h.since)));
  }
  return time(u.status_since);
}

/**
 * Splits the units into new arrays. A unit that has not ended is waiting
 * when its status is planning, plan-pending or to-start, it has a wait fact,
 * or it has a hold, and started otherwise. Started units put rework and
 * boarding problems first, then the longest in their status; waiting units
 * put an iteration limit first, then held units, then the longest waiting;
 * ties go by unit number. Ended units keep block order.
 *
 * @param {State} state
 * @returns {{started: object[], waiting: object[], ended: object[]}}
 */
export function partitionUnits(state) {
  const started = [];
  const waiting = [];
  const ended = [];
  for (const u of state.blocks.units.units) {
    if (u.status === "ended") {
      ended.push(u);
    } else if (isWaiting(u)) {
      waiting.push(u);
    } else {
      started.push(u);
    }
  }
  started.sort((a, b) => startedRank(a) - startedRank(b) ||
    time(a.status_since) - time(b.status_since) || compareIDs(a.id, b.id));
  waiting.sort((a, b) => waitingRank(a) - waitingRank(b) ||
    waitingSince(a) - waitingSince(b) || compareIDs(a.id, b.id));
  return { started, waiting, ended };
}

/**
 * Counts the units that have not ended by stage; the keys are the stages
 * queued, in-progress, in-review and ready, plus any other stage a unit
 * carries.
 *
 * @param {State} state
 * @returns {Object<string, number>}
 */
export function stageTotals(state) {
  const totals = Object.fromEntries(OPEN_STAGES.map((s) => [s, 0]));
  for (const u of state.blocks.units.units) {
    if (u.status !== "ended") {
      totals[u.stage] = (totals[u.stage] ?? 0) + 1;
    }
  }
  return totals;
}

/**
 * The units that landed on `state.today`, in block order.
 *
 * @param {State} state
 * @returns {object[]}
 */
export function landedToday(state) {
  return state.blocks.units.units.filter((u) => u.ended === "landed" && u.ended_day === state.today);
}

/**
 * The time of the latest landing among the target branches' last landings
 * and the landed units, or null when there is none.
 *
 * @param {State} state
 * @returns {string|null}
 */
export function lastLanding(state) {
  let last = null;
  const consider = (at) => {
    if (at !== null && (last === null || time(at) > time(last))) {
      last = at;
    }
  };
  for (const p of state.blocks.train.projects) {
    for (const b of p.branches) {
      consider(b.last_landed === null ? null : b.last_landed.at);
    }
  }
  for (const u of state.blocks.units.units) {
    if (u.ended === "landed") {
      consider(u.ended_at);
    }
  }
  return last;
}

/**
 * The name of the project `id`, or `id` when the projects block lacks it.
 *
 * @param {State} state
 * @param {string} id
 * @returns {string}
 */
export function projectName(state, id) {
  return state.blocks.projects.projects.find((p) => p.id === id)?.name ?? id;
}

/**
 * Whether rows carry a project tag: only when the stream is not narrowed to
 * a project and more than one project exists.
 *
 * @param {State} state
 * @returns {boolean}
 */
export function projectTagsShown(state) {
  return state.params.project === null && state.blocks.projects.projects.length > 1;
}

function numberText(item) {
  return item.issue === null || item.issue.text === "" ? `#${item.id}` : item.issue.text;
}

/**
 * The issue text of an item label or unit (`#<id>` without an issue),
 * followed by its title when it has one.
 *
 * @param {{id: string, issue: {text: string, url: string}|null, title: string}} item
 * @returns {string}
 */
export function itemText(item) {
  return item.title === "" ? numberText(item) : `${numberText(item)} ${item.title}`;
}

function sessionText(ctx, s) {
  return `${term(ctx, SESSION_KINDS, s.kind)} ${s.item === null ? s.id : itemText(s.item)}`;
}

/**
 * The title of an object label; without a title, the translated kind
 * followed by its item, its session or its identifier.
 *
 * @param {Ctx} ctx
 * @param {object} object An ObjectLabel.
 * @returns {string}
 */
export function objectText(ctx, object) {
  if (object.title !== "") {
    return object.title;
  }
  let owner = object.id;
  if (object.item !== null) {
    owner = itemText(object.item);
  } else if (object.session !== null) {
    owner = sessionText(ctx, object.session);
  }
  return [term(ctx, OBJECT_KINDS, object.kind), owner].filter((s) => s !== "").join(" ");
}

/**
 * What a wait fact waits for, translated: an item named by its issue text
 * with the step waited for, another object by {@link objectText}, the detail
 * of an "other" wait as it is, and an unknown kind as its own value.
 *
 * @param {Ctx} ctx
 * @param {object} wait A Wait.
 * @returns {string}
 */
export function waitText(ctx, wait) {
  if (wait.kind === "other" && wait.detail !== "") {
    return wait.detail;
  }
  const o = wait.object;
  if (o !== null) {
    const object = o.kind === "item" && o.item !== null ? numberText(o.item) : objectText(ctx, o);
    if (wait.kind === "item" && wait.step !== "") {
      return ctx.t("Waits for {object} to be {step}", { object, step: term(ctx, STEPS, wait.step) });
    }
    if (Object.hasOwn(WAIT_OBJECTS, wait.kind)) {
      return ctx.t(WAIT_OBJECTS[wait.kind], { object });
    }
  }
  return term(ctx, WAIT_KINDS, wait.kind);
}

/**
 * The text a "Talk about it" button passes to `ctx.talk`: for a unit its
 * {@link itemText}, for a pending item its id and the {@link objectText} of
 * its target, for an anomaly its key.
 *
 * @param {Ctx} ctx
 * @param {"unit"|"pending"|"anomaly"} kind
 * @param {object} value
 * @returns {string}
 */
export function talkText(ctx, kind, value) {
  switch (kind) {
    case "unit":
      return itemText(value);
    case "pending":
      return `${value.id} ${objectText(ctx, value.target)}`;
    case "anomaly":
      return value.key;
  }
  throw new Error(`talkText: unknown kind ${JSON.stringify(kind)}`);
}
