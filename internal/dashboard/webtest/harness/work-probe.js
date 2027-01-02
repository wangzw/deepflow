// A view module for the work view's tests. Its URL carries `part=<module under
// web/views/>` and optionally `layout=<value>`: it mounts a part module (or a
// default-exported descriptor) in place of the view, overrides
// `state.params.layout` with `layout`, and appends the keys and signatures of
// every panels() result to globalThis.__workSignatures.

const query = new URL(import.meta.url).searchParams;
const part = query.get("part") ?? "";
if (!/^[a-z][a-z0-9/-]*\.js$/.test(part) || part.includes("..")) {
  throw new Error(`work-probe: bad part ${JSON.stringify(part)}`);
}
const layout = query.get("layout");
const module = await import(new URL(`../web/views/${part}`, import.meta.url).href);

const base = module.default ?? {
  name: "work",
  slot: "main",
  label: "Work",
  messages: { zh: { Work: "工作", ...module.messages } },
  styles: module.styles,
  badge: () => null,
};

globalThis.__workSignatures = [];

export default {
  ...base,
  panels(state, ctx) {
    const seen = layout === null ? state : { ...state, params: { ...state.params, layout } };
    const panels = (module.default ?? module).panels(seen, ctx);
    globalThis.__workSignatures.push(panels.map((p) => ({ key: p.key, signature: p.signature })));
    return panels;
  },
};
