// In-page helpers of the quick actions (opngw ADR-0130 §5), evaluated once per page as an
// expression; they return JSON-serializable values.
({
  // A Markdown rendering of the document's body (headings, paragraphs, links, images, lists,
  // code, quotes, emphasis, tables).
  markdown() {
    const skip = new Set(["SCRIPT", "STYLE", "NOSCRIPT", "TEMPLATE", "SVG", "HEAD", "IFRAME"]);
    // The children of an element on one line.
    const inline = (node) =>
      Array.from(node.childNodes).map((n) => walk(n)).join("").replace(/\s+/g, " ");
    const walk = (node, depth = 0) => {
      if (node.nodeType === Node.TEXT_NODE) return node.textContent.replace(/\s+/g, " ");
      if (node.nodeType !== Node.ELEMENT_NODE || skip.has(node.tagName)) return "";
      const kids = () => Array.from(node.childNodes).map((n) => walk(n, depth)).join("");
      const tag = node.tagName;
      switch (tag) {
        case "H1": case "H2": case "H3": case "H4": case "H5": case "H6":
          return `\n\n${"#".repeat(Number(tag[1]))} ${inline(node).trim()}\n\n`;
        case "P": case "SECTION": case "ARTICLE": case "HEADER": case "FOOTER": case "MAIN":
        case "ASIDE": case "NAV": case "FIGURE":
          return `\n\n${kids().trim()}\n\n`;
        case "DIV":
          return `\n${kids()}\n`;
        case "BR":
          return "  \n";
        case "HR":
          return "\n\n---\n\n";
        case "STRONG": case "B": {
          const t = kids().trim();
          return t ? `**${t}**` : "";
        }
        case "EM": case "I": {
          const t = kids().trim();
          return t ? `*${t}*` : "";
        }
        case "CODE":
          return node.closest("pre") ? node.textContent : `\`${node.textContent}\``;
        case "PRE":
          return `\n\n\`\`\`\n${node.textContent.replace(/\n$/, "")}\n\`\`\`\n\n`;
        case "BLOCKQUOTE":
          return `\n\n${kids().trim().split("\n").map((l) => `> ${l}`).join("\n")}\n\n`;
        case "A": {
          const text = kids().trim();
          const href = node.getAttribute("href");
          return href && text ? `[${text}](${node.href})` : text;
        }
        case "IMG": {
          const src = node.getAttribute("src");
          return src ? `![${node.getAttribute("alt") || ""}](${node.src})` : "";
        }
        case "UL": case "OL": {
          const items = Array.from(node.children).filter((c) => c.tagName === "LI");
          const lines = items.map((li, i) => {
            const marker = tag === "OL" ? `${i + 1}.` : "-";
            const body = Array.from(li.childNodes).map((n) => walk(n, depth + 1)).join("").trim();
            return `${"  ".repeat(depth)}${marker} ${body.replace(/\n+/g, "\n")}`;
          });
          return `\n${lines.join("\n")}\n`;
        }
        case "TABLE": {
          const rows = Array.from(node.querySelectorAll("tr")).map((tr) =>
            Array.from(tr.children).map((c) => inline(c).trim().replace(/\|/g, "\\|")));
          if (!rows.length) return "";
          const width = Math.max(...rows.map((r) => r.length));
          const line = (r) => `| ${Array.from({ length: width }, (_, i) => r[i] || "").join(" | ")} |`;
          return `\n\n${[line(rows[0]), line(Array(width).fill("---")), ...rows.slice(1).map(line)].join("\n")}\n\n`;
        }
        default:
          return kids();
      }
    };
    return walk(document.body || document.documentElement)
      .replace(/[ \t]+\n/g, "\n")
      .replace(/\n{3,}/g, "\n\n")
      .trim();
  },

  // Absolute links of the page.
  links(visibleOnly, excludeExternal) {
    const visible = (el) => {
      const r = el.getBoundingClientRect();
      const s = getComputedStyle(el);
      return r.width > 0 && r.height > 0 && s.visibility !== "hidden" && s.display !== "none";
    };
    const out = [];
    for (const a of document.querySelectorAll("a[href]")) {
      const href = a.href;
      if (!/^https?:/.test(href)) continue;
      if (visibleOnly && !visible(a)) continue;
      if (excludeExternal && new URL(href).host !== location.host) continue;
      out.push(href);
    }
    return out;
  },

  // Elements by selector with text, HTML, attributes and their box.
  scrape(selectors) {
    return selectors.map((selector) => ({
      selector,
      results: Array.from(document.querySelectorAll(selector)).map((el) => {
        const r = el.getBoundingClientRect();
        return {
          text: el.innerText ?? el.textContent ?? "",
          html: el.innerHTML,
          attributes: Array.from(el.attributes).map((a) => ({ name: a.name, value: a.value })),
          height: r.height,
          width: r.width,
          top: r.top + scrollY,
          left: r.left + scrollX,
        };
      }),
    }));
  },

  // The document with its doctype (Puppeteer's page.content()).
  content() {
    const doctype = document.doctype ? new XMLSerializer().serializeToString(document.doctype) : "";
    return doctype + document.documentElement.outerHTML;
  },

  // Whether a selector matches (visible / hidden as asked).
  matches(selector, visible, hidden) {
    const el = document.querySelector(selector);
    if (hidden) {
      if (!el) return true;
      const s = getComputedStyle(el);
      return s.display === "none" || s.visibility === "hidden" || el.getBoundingClientRect().height === 0;
    }
    if (!el) return false;
    if (!visible) return true;
    const r = el.getBoundingClientRect();
    const s = getComputedStyle(el);
    return r.width > 0 && r.height > 0 && s.visibility !== "hidden" && s.display !== "none";
  },

  // The box of the first match, in document coordinates.
  box(selector) {
    const el = document.querySelector(selector);
    if (!el) return null;
    const r = el.getBoundingClientRect();
    return { x: r.left + scrollX, y: r.top + scrollY, width: r.width, height: r.height };
  },

  // The document's full size.
  size() {
    const e = document.documentElement;
    return { width: Math.max(e.scrollWidth, e.clientWidth), height: Math.max(e.scrollHeight, e.clientHeight) };
  },

  // Scrolls to the end step by step, so lazy content loads.
  async scroll() {
    let last = -1;
    for (let i = 0; i < 100 && document.documentElement.scrollHeight !== last; i += 1) {
      last = document.documentElement.scrollHeight;
      for (let y = scrollY; y < last; y += innerHeight) {
        scrollTo(0, y);
        await new Promise((r) => setTimeout(r, 100));
      }
    }
    scrollTo(0, 0);
    return true;
  },

  // Adds script and style tags.
  async tags(scripts, styles) {
    const loaded = (el) => new Promise((resolve) => { el.onload = resolve; el.onerror = resolve; });
    for (const t of scripts) {
      const el = document.createElement("script");
      if (t.id) el.id = t.id;
      if (t.type) el.type = t.type;
      if (t.url) { el.src = t.url; document.head.appendChild(el); await loaded(el); }
      else { el.textContent = t.content || ""; document.head.appendChild(el); }
    }
    for (const t of styles) {
      if (t.url) {
        const el = document.createElement("link");
        el.rel = "stylesheet";
        el.href = t.url;
        document.head.appendChild(el);
        await loaded(el);
      } else {
        const el = document.createElement("style");
        el.textContent = t.content || "";
        document.head.appendChild(el);
      }
    }
    return true;
  },
})
