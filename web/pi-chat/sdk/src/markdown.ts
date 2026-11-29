const escape = (value: string) => value.replaceAll('&', '&amp;').replaceAll('<', '&lt;').replaceAll('>', '&gt;').replaceAll('"', '&quot;').replaceAll("'", '&#39;');

function inline(value: string): string {
  let text = escape(value);
  text = text.replace(/`([^`\n]+)`/g, '<code>$1</code>');
  text = text.replace(/\*\*([^*\n]+)\*\*/g, '<strong>$1</strong>');
  text = text.replace(/\[([^\]]+)\]\(([^\s)]+)\)/g, (match, label: string, url: string) => {
    try {
      const target = new URL(url);
      if (!['http:', 'https:'].includes(target.protocol)) return label;
      return `<a href="${escape(target.href)}" target="_blank" rel="noopener noreferrer">${label}</a>`;
    } catch { return label; }
  });
  return text;
}

/** Small safe Markdown renderer: raw HTML is always escaped. */
export function renderMarkdown(source: string): string {
  const lines = source.replaceAll('\r\n', '\n').split('\n');
  const out: string[] = [];
  let code = false, codeLanguage = '', codeLines: string[] = [], list: 'ul' | 'ol' | undefined;
  const closeList = () => { if (list) out.push(`</${list}>`); list = undefined; };
  for (const line of lines) {
    const fence = /^```([\w+-]*)\s*$/.exec(line);
    if (fence) {
      closeList();
      if (code) {
        out.push(`<pre><code class="language-${escape(codeLanguage)}">${escape(codeLines.join('\n'))}</code></pre>`);
        code = false; codeLines = []; codeLanguage = '';
      } else { code = true; codeLanguage = fence[1] ?? ''; }
      continue;
    }
    if (code) { codeLines.push(line); continue; }
    if (!line.trim()) { closeList(); continue; }
    const heading = /^(#{1,4})\s+(.+)$/.exec(line);
    if (heading) { closeList(); out.push(`<h${heading[1]!.length}>${inline(heading[2]!)}</h${heading[1]!.length}>`); continue; }
    const unordered = /^\s*[-*]\s+(.+)$/.exec(line);
    const ordered = /^\s*\d+[.)]\s+(.+)$/.exec(line);
    if (unordered || ordered) {
      const target = unordered ? 'ul' : 'ol';
      if (list !== target) { closeList(); list = target; out.push(`<${list}>`); }
      out.push(`<li>${inline((unordered?.[1] ?? ordered?.[1])!)}</li>`);
      continue;
    }
    closeList();
    if (/^>\s?/.test(line)) out.push(`<blockquote>${inline(line.replace(/^>\s?/, ''))}</blockquote>`);
    else out.push(`<p>${inline(line)}</p>`);
  }
  if (code) out.push(`<pre><code>${escape(codeLines.join('\n'))}</code></pre>`);
  closeList();
  return out.join('');
}
