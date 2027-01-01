// DOM construction for view modules. Strings always become text nodes; server
// HTML enters the page only through insertServerHTML.

const SVG_NS = "http://www.w3.org/2000/svg";

const SERVER_TAGS = new Set([
  "p", "ul", "ol", "li", "blockquote", "pre", "code", "strong", "em", "br", "a",
]);

const DROPPED_TAGS = new Set(["script", "style"]);

const LINK_PROTOCOLS = new Set(["http:", "https:"]);

const LINK_REL = "noopener noreferrer";

function setAttrs(node, attrs) {
  if (attrs === null || attrs === undefined) {
    return;
  }
  if (typeof attrs !== "object" || Array.isArray(attrs)) {
    throw new TypeError("el: attrs must be an object or null");
  }
  for (const [name, value] of Object.entries(attrs)) {
    if (name === "on") {
      for (const [type, handler] of Object.entries(value ?? {})) {
        if (typeof handler !== "function") {
          throw new TypeError(`el: handler for "${type}" must be a function`);
        }
        node.addEventListener(type, handler);
      }
      continue;
    }
    const lower = name.toLowerCase();
    if (lower === "style" || lower.startsWith("on") || lower === "innerhtml") {
      throw new TypeError(`el: attribute "${name}" is not allowed`);
    }
    if (value === null || value === undefined || value === false) {
      continue;
    }
    if (value === true) {
      node.setAttribute(name, "");
    } else if (name === "class" && Array.isArray(value)) {
      node.setAttribute(name, value.filter(Boolean).join(" "));
    } else if (typeof value === "string" || typeof value === "number") {
      node.setAttribute(name, String(value));
    } else {
      throw new TypeError(`el: attribute "${name}" must be a string, number or boolean`);
    }
  }
}

function append(node, children) {
  for (const child of children) {
    if (child === null || child === undefined || child === false) {
      continue;
    }
    if (Array.isArray(child)) {
      append(node, child);
    } else if (child instanceof Node) {
      node.append(child);
    } else if (typeof child === "string" || typeof child === "number") {
      node.append(document.createTextNode(String(child)));
    } else {
      throw new TypeError("el: a child must be a Node, string, number, array or null");
    }
  }
}

/**
 * Creates an HTML element.
 *
 * Attributes: a string or number value is set as is, `true` sets an empty
 * attribute, `null`, `undefined` and `false` leave it out, and `class` also
 * takes an array whose falsy items are skipped. The member `on` maps event
 * types to listeners. `style`, `innerHTML` and `on*` attributes throw a
 * TypeError. Children are Nodes, strings and numbers (inserted as text),
 * nested arrays, or `null`, `undefined` and `false` (skipped).
 *
 * @param {string} tag
 * @param {Object<string, *>|null} [attrs]
 * @param {...*} children
 * @returns {HTMLElement}
 */
export function el(tag, attrs, ...children) {
  const node = document.createElement(tag);
  setAttrs(node, attrs);
  append(node, children);
  return node;
}

/**
 * Creates an SVG element; attributes and children as for {@link el}.
 *
 * @param {string} tag
 * @param {Object<string, *>|null} [attrs]
 * @param {...*} children
 * @returns {SVGElement}
 */
export function svg(tag, attrs, ...children) {
  const node = document.createElementNS(SVG_NS, tag);
  setAttrs(node, attrs);
  append(node, children);
  return node;
}

function linkTarget(href) {
  if (href === null) {
    return null;
  }
  let url;
  try {
    url = new URL(href);
  } catch {
    return null;
  }
  return LINK_PROTOCOLS.has(url.protocol) ? url.href : null;
}

function textOf(source) {
  let text = "";
  for (const child of source.childNodes) {
    if (child.nodeType === Node.TEXT_NODE) {
      text += child.data;
    } else if (child.nodeType === Node.ELEMENT_NODE && !DROPPED_TAGS.has(child.localName)) {
      text += textOf(child);
    }
  }
  return text;
}

function copyServerNode(source) {
  if (source.nodeType === Node.TEXT_NODE) {
    return document.createTextNode(source.data);
  }
  if (source.nodeType !== Node.ELEMENT_NODE || DROPPED_TAGS.has(source.localName)) {
    return null;
  }
  const tag = source.localName;
  const href = tag === "a" ? linkTarget(source.getAttribute("href")) : null;
  if (source.namespaceURI !== "http://www.w3.org/1999/xhtml" || !SERVER_TAGS.has(tag) || (tag === "a" && href === null)) {
    return document.createTextNode(textOf(source));
  }
  const copy = document.createElement(tag);
  if (href !== null) {
    copy.setAttribute("href", href);
    copy.setAttribute("rel", LINK_REL);
  }
  for (const child of source.childNodes) {
    const node = copyServerNode(child);
    if (node !== null) {
      copy.append(node);
    }
  }
  return copy;
}

/**
 * Appends HTML rendered by the server (members of type `HTML`) to `parent` and
 * returns `parent`. The markup is parsed in a separate document and copied
 * node by node: p, ul, ol, li, blockquote, pre, code, strong, em, br and `a`
 * with an absolute http or https `href` are kept; script and style elements
 * are dropped with their content, in any namespace; every other element is
 * replaced by its text without that of script and style elements; comments
 * are dropped, attributes other than a link's `href` are dropped, and links
 * get `rel="noopener noreferrer"`. It is the only way server HTML enters the
 * page.
 *
 * @param {Element} parent
 * @param {string} html
 * @returns {Element}
 */
export function insertServerHTML(parent, html) {
  const parsed = new DOMParser().parseFromString(String(html), "text/html");
  for (const child of parsed.body.childNodes) {
    const node = copyServerNode(child);
    if (node !== null) {
      parent.append(node);
    }
  }
  return parent;
}
