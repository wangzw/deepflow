// The segmented progress bar of the current view.
//
// Exports: messages, progressBar.

import { svg } from "../../lib/dom.js";
import { STAGES, term, text } from "./vocab.js";

/** Chinese text of every English text of progress.js. */
export const messages = Object.freeze({
  "Stages: {counts}": "阶段：{counts}",
  "{stage} {n}": "{stage} {n}",
});

const ORDER = Object.freeze([
  ["queued", "queued"],
  ["in-progress", "in_progress"],
  ["in-review", "in_review"],
  ["ready", "ready"],
  ["done", "done"],
]);

/**
 * An SVG bar with one segment per non-empty stage of `stages` (StageCounts),
 * as `rect.progress-segment.stage-<stage>` whose percentage `x` and `width`
 * attributes sum to 100%; a bar without units is its empty track only. Its
 * `aria-label` names every stage count.
 *
 * @param {import("../../lib/contract.js").Ctx} ctx
 * @param {object} stages
 * @returns {SVGElement}
 */
export function progressBar(ctx, stages) {
  const total = ORDER.reduce((sum, [, field]) => sum + stages[field], 0);
  const counts = ORDER.map(([stage, field]) =>
    ctx.t(text("{stage} {n}"), { stage: term(ctx, STAGES, stage), n: ctx.fmt.number(stages[field]) }));
  const label = ctx.t("Stages: {counts}", { counts: counts.join(ctx.lang === "zh" ? "，" : ", ") });
  const segments = [];
  let before = 0;
  for (const [stage, field] of ORDER) {
    if (stages[field] === 0) {
      continue;
    }
    const start = Math.round((before * 1000) / total);
    before += stages[field];
    const end = Math.round((before * 1000) / total);
    segments.push(svg("rect", {
      class: ["progress-segment", `stage-${stage}`],
      x: `${(start / 10).toFixed(1)}%`,
      y: 0,
      width: `${((end - start) / 10).toFixed(1)}%`,
      height: "100%",
    }));
  }
  return svg("svg", { class: "progress", width: "100%", height: 8, role: "img", "aria-label": label },
    svg("rect", { class: "progress-track", x: 0, y: 0, width: "100%", height: "100%" }),
    segments);
}
