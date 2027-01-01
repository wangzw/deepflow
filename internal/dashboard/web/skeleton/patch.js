// Keyed partial updates of the containers the skeleton renders panels into.
// An update applies completely or not at all and keeps what the user did on
// the page.

import { ATTR } from "../lib/contract.js";

const heldOf = new WeakMap();

/**
 * Renders panels into one container.
 *
 * @typedef {object} Renderer
 * @property {(panels: import("../lib/contract.js").Panel[]) => Prepared} prepare {@link prepareAll} with this renderer alone.
 * @property {() => void} clear Forgets every committed signature, so that the next update builds every panel.
 */

/**
 * An update that is built and checked but not applied.
 *
 * @typedef {object} Prepared
 * @property {() => void} commit Applies the update. Call it at most once and
 *   before any other update of the same renderers is committed. When a DOM
 *   operation throws, the containers are put back as they were, the user's
 *   state is restored and the exception is rethrown.
 */

/**
 * Creates a renderer that owns every child of `container`.
 *
 * @param {Element} container
 * @returns {Renderer}
 */
export function createRenderer(container) {
  const renderer = Object.freeze({
    prepare: (panels) => prepareAll([[renderer, panels]]),
    clear: () => heldOf.get(renderer).signatures.clear(),
  });
  heldOf.set(renderer, { container, signatures: new Map(), nodes: new Map() });
  return renderer;
}

/**
 * Prepares one update of several renderers, committed together. A panel is
 * built only when its key has no committed panel or its signature differs
 * from the committed one. A built panel equal to the committed one
 * (`isEqualNode`) keeps the committed node; otherwise each element in it that
 * carries `data-key` keeps the committed element with the same key under the
 * same keyed ancestors when the two are equal. Nothing on the page changes
 * and no signature is recorded before `commit`.
 *
 * The commit puts each container's panels in the given order, removes those
 * whose key is gone, and then restores: the focus, found by `data-focus-key`;
 * for an input or textarea with `data-focus-key`, its selection range and,
 * when the view built it with the same value, the value typed into it; the
 * `open` of a details and the `aria-expanded` of another element with
 * `data-open-key`; the scroll offsets of elements with `data-scroll-key`; and
 * a text selection whose nodes are still on the page.
 *
 * @param {Array<[Renderer, import("../lib/contract.js").Panel[]]>} parts
 * @returns {Prepared}
 * @throws {*} What a `build` throws; a TypeError when a panel has no unique
 *   non-empty key, no string signature or no build function, or when a
 *   `build` returns anything but an element not on the page.
 */
export function prepareAll(parts) {
  const plans = parts.map(([renderer, panels]) => planFor(heldOf.get(renderer), panels));
  return Object.freeze({ commit: () => commitAll(plans) });
}

function planFor(held, panels) {
  if (!Array.isArray(panels)) {
    throw new TypeError("patch: panels must be an array");
  }
  const order = [];
  const moves = [];
  for (const panel of panels) {
    const { key, signature, build } = panel ?? {};
    if (typeof key !== "string" || key === "" || order.some((p) => p.key === key) ||
      typeof signature !== "string" || typeof build !== "function") {
      throw new TypeError(`patch: panel ${String(key)} needs a unique key, a signature string and a build function`);
    }
    const old = held.nodes.get(key);
    let node = old;
    if (old === undefined || held.signatures.get(key) !== signature) {
      node = build();
      if (!(node instanceof Element) || node.isConnected) {
        throw new TypeError(`patch: build of panel ${key} must return an element not on the page`);
      }
      if (old?.isEqualNode(node)) {
        node = old;
      } else if (old !== undefined) {
        matchKeyed(old, node, moves);
      }
    }
    order.push({ key, signature, node });
  }
  return { held, order, moves };
}

function keyedTops(scope, found = []) {
  for (const child of scope.children) {
    if (child.hasAttribute(ATTR.key)) {
      found.push(child);
    } else {
      keyedTops(child, found);
    }
  }
  return found;
}

// matchKeyed pairs the keyed elements of old and fresh level by level: an
// equal pair becomes a move of the old element into fresh's place, an unequal
// one is matched again one level down. Each old element is used once.
function matchKeyed(old, fresh, moves) {
  const held = new Map();
  for (const node of keyedTops(old)) {
    const key = node.getAttribute(ATTR.key);
    if (!held.has(key)) {
      held.set(key, node);
    }
  }
  for (const node of keyedTops(fresh)) {
    const key = node.getAttribute(ATTR.key);
    const match = held.get(key);
    if (match === undefined) {
      continue;
    }
    held.delete(key);
    if (match.isEqualNode(node)) {
      moves.push([match, node]);
    } else {
      matchKeyed(match, node, moves);
    }
  }
}

// move inserts node before ref in parent, or removes it when parent is null,
// and journals its undo. Undone in reverse order, each entry meets the page as
// it was right after its own move, so node's former next sibling is in place.
function move(journal, parent, node, ref) {
  const from = node.parentNode;
  const next = node.nextSibling;
  if (parent === null) {
    from.removeChild(node);
  } else {
    parent.insertBefore(node, ref);
  }
  journal.push(() => (from === null ? node.parentNode?.removeChild(node) : from.insertBefore(node, next)));
}

function arrange(journal, container, nodes) {
  const keep = new Set(nodes);
  for (const child of [...container.childNodes]) {
    if (!keep.has(child)) {
      move(journal, null, child, null);
    }
  }
  let cursor = container.firstChild;
  for (const node of nodes) {
    if (node === cursor) {
      cursor = cursor.nextSibling;
    } else {
      move(journal, container, node, cursor);
    }
  }
}

function commitAll(plans) {
  const containers = plans.map((plan) => plan.held.container);
  const saved = saveUserState(containers);
  const journal = [];
  try {
    for (const { held, order, moves } of plans) {
      for (const [old, fresh] of moves) {
        move(journal, fresh.parentNode, old, fresh);
        move(journal, null, fresh, null);
      }
      arrange(journal, held.container, order.map((p) => p.node));
    }
  } catch (err) {
    for (const undo of journal.reverse()) {
      undo();
    }
    restoreUserState(containers, saved);
    throw err;
  }
  for (const { held, order } of plans) {
    held.signatures = new Map(order.map((p) => [p.key, p.signature]));
    held.nodes = new Map(order.map((p) => [p.key, p.node]));
  }
  restoreUserState(containers, saved);
}

function byKey(containers, attr) {
  const found = new Map();
  for (const container of containers) {
    for (const node of container.querySelectorAll(`[${attr}]`)) {
      const key = node.getAttribute(attr);
      if (!found.has(key)) {
        found.set(key, node);
      }
    }
  }
  return found;
}

function within(containers, node) {
  return node !== null && containers.some((container) => container.contains(node));
}

function isField(node) {
  return node instanceof HTMLInputElement || node instanceof HTMLTextAreaElement;
}

function rangeOf(node) {
  return typeof node.selectionStart === "number" ? [node.selectionStart, node.selectionEnd, node.selectionDirection] : null;
}

function openOf(node) {
  return node instanceof HTMLDetailsElement ? String(node.open) : node.getAttribute("aria-expanded");
}

function fits(node, offset) {
  return node.isConnected && offset <= (node instanceof CharacterData ? node.length : node.childNodes.length);
}

function saveUserState(containers) {
  const active = document.activeElement;
  const sel = document.getSelection();
  const fields = new Map();
  for (const [key, node] of byKey(containers, ATTR.focusKey)) {
    if (isField(node)) {
      fields.set(key, { node, value: node.value, defaultValue: node.defaultValue, range: rangeOf(node) });
    }
  }
  const open = new Map([...byKey(containers, ATTR.openKey)].map(([key, node]) => [key, openOf(node)]));
  const scroll = new Map([...byKey(containers, ATTR.scrollKey)].map(([key, node]) => [key, [node.scrollTop, node.scrollLeft]]));
  const text = sel.rangeCount > 0 && !sel.isCollapsed && (within(containers, sel.anchorNode) || within(containers, sel.focusNode))
    ? [sel.anchorNode, sel.anchorOffset, sel.focusNode, sel.focusOffset]
    : null;
  const focus = within(containers, active) ? { node: active, key: active.getAttribute(ATTR.focusKey) } : null;
  return { fields, open, scroll, text, focus };
}

function restoreUserState(containers, saved) {
  for (const [key, node] of byKey(containers, ATTR.openKey)) {
    const was = saved.open.get(key);
    if (was === undefined || openOf(node) === was) {
      continue;
    }
    if (node instanceof HTMLDetailsElement) {
      node.open = was === "true";
    } else if (was === null) {
      node.removeAttribute("aria-expanded");
    } else {
      node.setAttribute("aria-expanded", was);
    }
  }
  for (const [key, node] of byKey(containers, ATTR.scrollKey)) {
    const at = saved.scroll.get(key);
    if (at !== undefined && (node.scrollTop !== at[0] || node.scrollLeft !== at[1])) {
      node.scrollTop = at[0];
      node.scrollLeft = at[1];
    }
  }
  const keyed = byKey(containers, ATTR.focusKey);
  for (const [key, was] of saved.fields) {
    const node = keyed.get(key);
    if (node !== undefined && node !== was.node && isField(node) && node.defaultValue === was.defaultValue && node.value !== was.value) {
      node.value = was.value;
    }
  }
  const sel = document.getSelection();
  const text = saved.text;
  if (text !== null && fits(text[0], text[1]) && fits(text[2], text[3]) &&
    (sel.anchorNode !== text[0] || sel.anchorOffset !== text[1] || sel.focusNode !== text[2] || sel.focusOffset !== text[3])) {
    sel.setBaseAndExtent(...text);
  }
  if (saved.focus !== null) {
    const target = keyed.get(saved.focus.key) ?? (saved.focus.node.isConnected ? saved.focus.node : undefined);
    if (target !== undefined && target !== document.activeElement) {
      target.focus({ preventScroll: true });
    }
  }
  for (const [key, was] of saved.fields) {
    const node = keyed.get(key);
    const range = node === undefined ? null : rangeOf(node);
    if (was.range !== null && range !== null && range.some((v, i) => v !== was.range[i])) {
      node.setSelectionRange(...was.range);
    }
  }
}
