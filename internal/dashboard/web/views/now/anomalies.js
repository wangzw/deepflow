// The anomaly panel of the current view, and the line of an affected object
// that the dispatch-stop panel shares.
//
// Exports: messages, panels, affectedItem.

import { ATTR, CLASS } from "../../lib/contract.js";
import { el } from "../../lib/dom.js";
import { expander, isOpen, nowPanel, objectLabel, panelRoot, talkButton, timeMark } from "./common.js";
import { anomalyGroups, waitText } from "./model.js";
import { ANOMALY_CAUSES, OBJECT_KINDS, term } from "./vocab.js";

const ACKNOWLEDGED = "acknowledged";

/** Chinese text of every English text of anomalies.js. */
export const messages = Object.freeze({
  "Anomalies": "异常",
  "Acknowledged": "已知",
  "Affected: {n}": "影响 {n} 个对象",
  "Affected objects": "受影响的对象",
  "Your reason": "你写的原因",
});

/**
 * One list item for an affected object of an anomaly: its label, kind and
 * since mark, its waiting facts when `withWaiting`, and its last error as
 * text.
 *
 * @param {import("../../lib/contract.js").Ctx} ctx
 * @param {object} f An AffectedObject.
 * @param {boolean} withWaiting
 * @param {string} scope Where the list sits. Its links' focus keys add the
 *   object's kind, project and identifier, or for a sandbox, which has no
 *   identifier, its session's.
 * @returns {HTMLElement}
 */
export function affectedItem(ctx, f, withWaiting, scope) {
  const o = f.object;
  return el("li", { class: "now-affected" },
    objectLabel(ctx, o, `${scope}.${o.kind}.${o.project}.${o.id || (o.session?.id ?? "")}`), " ",
    el("span", { class: CLASS.tag }, term(ctx, OBJECT_KINDS, f.object.kind)),
    f.since === null ? null : [" ", timeMark(ctx, f.since, "since")],
    withWaiting ? f.waiting.map((w) => [" ", el("span", { class: "now-wait-text" }, waitText(ctx, w))]) : null,
    f.last_error === "" ? null : [" ", el("span", { class: "now-error" }, f.last_error)]);
}

function title(ctx, a) {
  const cause = term(ctx, ANOMALY_CAUSES, a.cause);
  return [el("span", { class: "now-cause", title: cause }, cause),
    a.argument === "" ? null : [" ", el("span", { class: "now-argument", title: a.argument }, a.argument)]];
}

function waitsFor(ctx, a) {
  const first = a.affected.find((f) => f.waiting.length > 0);
  return first === undefined
    ? ctx.t("Affected: {n}", { n: ctx.fmt.number(a.affected.length) })
    : waitText(ctx, first.waiting[0]);
}

function openEntry(ctx, a) {
  const key = `anomaly.${a.key}`;
  return el("div", { class: [CLASS.row, "now-anomaly"], [ATTR.key]: key },
    el("div", { class: "now-anomaly-head" },
      a.affected.length === 0 ? title(ctx, a) : expander(ctx, key, title(ctx, a)),
      timeMark(ctx, a.since, "since"),
      el("span", { class: "now-wait-text" }, waitsFor(ctx, a)),
      talkButton(ctx, "anomaly", a)),
    isOpen(ctx, key) && a.affected.length > 0
      ? el("div", { class: "now-anomaly-detail" }, el("h3", null, ctx.t("Affected objects")),
        el("ul", { class: "now-detail-list" }, a.affected.map((f) => affectedItem(ctx, f, true, key))))
      : null);
}

function knownEntry(ctx, a) {
  return el("div", { class: [CLASS.row, "now-anomaly"], [ATTR.key]: `anomaly.${a.key}` },
    el("div", { class: "now-anomaly-head" }, title(ctx, a), timeMark(ctx, a.since, "since")),
    el("p", { class: "now-known" }, ctx.t("Your reason"), " ", a.known.reason, " ", timeMark(ctx, a.known.at, "ago")));
}

/**
 * The panel `now-anomalies`, absent when there is no anomaly outside the
 * dispatch stops: the unacknowledged ones expand to their affected objects,
 * the acknowledged ones sit in a section folded by default.
 *
 * @param {import("../../lib/contract.js").State} state
 * @param {import("../../lib/contract.js").Ctx} ctx
 * @returns {import("../../lib/contract.js").Panel[]}
 */
export function panels(state, ctx) {
  const { open, acknowledged } = anomalyGroups(state);
  if (open.length === 0 && acknowledged.length === 0) {
    return [];
  }
  const folded = !isOpen(ctx, ACKNOWLEDGED);
  const parts = {
    lang: ctx.lang,
    open,
    opened: open.map((a) => isOpen(ctx, `anomaly.${a.key}`)),
    acknowledged,
    folded,
  };
  return [nowPanel("anomalies", parts, () => panelRoot(ctx, "anomalies",
    { title: ctx.t("Anomalies"), count: open.length, className: "now-panel-warn" },
    open.map((a) => openEntry(ctx, a)),
    acknowledged.length === 0 ? null : el("div", { class: "now-acknowledged" },
      expander(ctx, ACKNOWLEDGED, ctx.t("Acknowledged"), " ", ctx.fmt.number(acknowledged.length)),
      folded ? null : acknowledged.map((a) => knownEntry(ctx, a)))))];
}
