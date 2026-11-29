import assert from 'node:assert/strict';
import test from 'node:test';
import { renderMarkdown } from '../../public/sdk/markdown.js';

test('Markdown renders common structures without raw HTML or unsafe links', () => {
  const html = renderMarkdown('# 标题\n\n**结果** `x` <img src=x onerror=alert(1)>\n\n[安全](https://example.com) [拒绝](javascript:alert(1))\n\n```ts\nconst x = 1 < 2;\n```');
  assert(html.includes('<h1>标题</h1>'));
  assert(html.includes('<strong>结果</strong>'));
  assert(html.includes('&lt;img src=x onerror=alert(1)&gt;'));
  assert(!html.includes('<img'));
  assert(html.includes('target="_blank"'));
  assert(!html.includes('javascript:alert'));
  assert(html.includes('const x = 1 &lt; 2;'));
});
