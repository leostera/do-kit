// Small helpers for writing HTML as strings at build time.

export function escape(s: string): string {
  return s.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;");
}

/** Inline markup for prose: `code` becomes <code>, **strong** becomes <strong>. The rest is escaped. */
export function md(s: string): string {
  return escape(s)
    .replace(/`([^`]+)`/g, "<code>$1</code>")
    .replace(/\*\*([^*]+)\*\*/g, "<strong>$1</strong>")
    .replace(/\[([^\]]+)\]\(([^)]+)\)/g, '<a href="$2">$1</a>');
}

const KEYWORDS = new Set([
  "import", "from", "export", "class", "extends", "const", "let", "await", "async", "return", "new", "type", "interface",
  "protected", "private", "readonly", "override", "static", "if", "else", "throw", "function", "of", "for", "in", "null", "true", "false", "undefined",
]);

/** A TypeScript highlighter good enough for the snippets on the site: comments, strings, numbers, keywords, types and calls. */
export function highlight(code: string): string {
  const out: string[] = [];
  const re = /(\/\/[^\n]*)|("(?:[^"\\]|\\.)*"|'(?:[^'\\]|\\.)*'|`(?:[^`\\]|\\.)*`)|(\b\d[\d_]*(?:\.\d+)?\b)|([A-Za-z_$][\w$]*)|(\s+)|([^\sA-Za-z_$\d"'`/]+|\/)/g;
  let m: RegExpExecArray | null;
  while ((m = re.exec(code))) {
    const [text, comment, str, num, word] = m;
    if (comment) out.push(`<span class="tok-cmt">${escape(comment)}</span>`);
    else if (str) out.push(`<span class="tok-str">${escape(str)}</span>`);
    else if (num) out.push(`<span class="tok-num">${escape(num)}</span>`);
    else if (word) {
      const next = code.slice(re.lastIndex).match(/^\s*(<[^>]*>)?\s*\(/);
      if (KEYWORDS.has(word)) out.push(`<span class="tok-kw">${word}</span>`);
      else if (/^[A-Z]/.test(word)) out.push(`<span class="tok-ty">${word}</span>`);
      else if (next) out.push(`<span class="tok-fn">${word}</span>`);
      else out.push(escape(word));
    } else out.push(escape(text));
  }
  return out.join("");
}
