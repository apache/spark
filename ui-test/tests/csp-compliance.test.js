/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

import { readFileSync } from 'fs';
import { join, dirname } from 'path';
import { fileURLToPath } from 'url';
import { glob } from 'glob';

const __filename = fileURLToPath(import.meta.url);
const __dirname = dirname(__filename);

// Per-test timeout for the repository-wide file scans below.
const SCAN_TIMEOUT_MS = 60000;

test('CSS files with data URI images do not violate CSP img-src policy', async function () {
  const cssFiles = await glob('**/*.css', {
    cwd: join(__dirname, '../..'),
    ignore: ['**/target/**', '**/node_modules/**']
  });

  const dataUriPattern = /url\(['"]?data:image\//;
  let hasDataUri = false;

  for (const file of cssFiles) {
    const filePath = join(__dirname, '../..', file);
    const content = readFileSync(filePath, 'utf8');

    if (dataUriPattern.test(content)) {
      hasDataUri = true;
      break;
    }
  }

  // If any CSS uses data URIs, verify our CSP policy allows them
  if (hasDataUri) {
    const httpSecurityFilterPath = join(__dirname, '../../core/src/main/scala/org/apache/spark/ui/HttpSecurityFilter.scala');
    const httpSecurityFilter = readFileSync(httpSecurityFilterPath, 'utf8');

    // Verify that CSP includes img-src with data: support
    expect(httpSecurityFilter).toMatch(/img-src\s+[^;]*data:/);
  }
}, SCAN_TIMEOUT_MS);

// Returns the index of the `}` that closes the `{` at `start`, or -1 if there is none. Skips
// Scala string literals ("..." and """...""") and character literals ('x' and '\x'), which
// may contain braces.
function findClosingBrace(content, start) {
  let depth = 0;
  for (let j = start; j < content.length; j++) {
    if (content.startsWith('"""', j)) {
      const close = content.indexOf('"""', j + 3);
      if (close < 0) return -1;
      j = close + 2;
    } else if (content[j] === '"') {
      j++;
      while (j < content.length && content[j] !== '"') j += content[j] === '\\' ? 2 : 1;
    } else if (/^'(?:\\.|[^\\'])'/.test(content.substring(j, j + 4))) {
      j += content[j + 1] === '\\' ? 3 : 2;
    } else if (content[j] === '{') {
      depth++;
    } else if (content[j] === '}' && --depth === 0) {
      return j;
    }
  }
  return -1;
}

// Reads the attribute list of a tag from `start` (just after the tag name) to the closing `>`.
// An attribute value, i.e. a quoted string or a Scala expression in braces, may contain `>`,
// as in `{if (a > b) ...}` or `{x => x}`. Returns the index of the closing `>`, or -1 if the
// list cannot be read as markup (no closing `>`, an unclosed value, or a `<` in a quoted value
// or between attributes), and the attribute names with every value replaced by `""` except
// `{CspNonce.get}` (spaces inside the braces allowed), so that `src=` or `nonce=` inside a
// value is not taken for an attribute.
function readAttributes(content, start) {
  let names = '';
  let i = start;
  while (i < content.length && content[i] !== '>') {
    const c = content[i];
    if (c === '"' || c === "'") {
      const close = content.indexOf(c, i + 1);
      if (close < 0 || content.substring(i, close).includes('<')) return { end: -1, names };
      names += '""';
      i = close + 1;
    } else if (c === '{') {
      const close = findClosingBrace(content, i);
      if (close < 0) return { end: -1, names };
      const value = content.substring(i, close + 1);
      names += value.replace(/\s+/g, '') === '{CspNonce.get}' ? '{CspNonce.get}' : '""';
      i = close + 1;
    } else if (c === '<') {
      return { end: -1, names };
    } else {
      names += c;
      i++;
    }
  }
  return { end: i < content.length ? i : -1, names };
}

// Returns the inline <script> tags in `content` that lack `nonce={CspNonce.get}`, as
// {index, tag} pairs. A tag counts as external, and is skipped, when it has a `src`
// attribute; `data-src` and `data-nonce` are other attributes and do not count. A `<script`
// whose attribute list cannot be read is reported too, as its bare `<script`, with
// `unreadable: true`. Only Scala XML literals are understood: a `<script` inside a string
// literal (e.g. HTML built for `Unparsed`) is read like markup.
function findInlineScriptsWithoutNonce(content) {
  // `<script` followed by whitespace, `/` or `>`, so that `<script>` without attributes
  // matches and `<scripts>` does not. HTML tag and attribute names are case-insensitive.
  // Every match is checked on its own: a tag that cannot be read does not hide a later one.
  const scriptTagPattern = /<script(?=[\s/>])/gi;
  const violations = [];
  let match;

  while ((match = scriptTagPattern.exec(content)) !== null) {
    const { end, names } = readAttributes(content, scriptTagPattern.lastIndex);
    if (end < 0) {
      violations.push({ index: match.index, tag: match[0], unreadable: true });
      continue;
    }

    // Skip external scripts (those with src attribute)
    if (/\ssrc\s*=/i.test(names)) {
      continue;
    }

    // Inline script must have nonce attribute
    if (!/\snonce\s*=\s*\{CspNonce\.get\}/i.test(names)) {
      violations.push({ index: match.index, tag: content.substring(match.index, end + 1) });
    }
  }
  return violations;
}

const tagsWithoutNonce = content => findInlineScriptsWithoutNonce(content).map(v => v.tag);

test.each([
  ['<script>x</script>', ['<script>']],
  ['<SCRIPT>x</SCRIPT>', ['<SCRIPT>']],
  ['<script/>', ['<script/>']],
  ['<script type="module">x</script>', ['<script type="module">']],
  ['<script data-src={u}>x</script>', ['<script data-src={u}>']],
  ['<script type="module" data-src={u}>x</script>', ['<script type="module" data-src={u}>']],
  ['<script data-nonce={CspNonce.get}>x</script>', ['<script data-nonce={CspNonce.get}>']],
  // A quoted value is a string literal in Scala XML, not the nonce expression.
  ['<script nonce="{CspNonce.get}">x</script>', ['<script nonce="{CspNonce.get}">']],
  ['<script title="see src=x">x</script>', ['<script title="see src=x">']],
  ['<script data-x={" src="}>x</script>', ['<script data-x={" src="}>']],
  ['<script data-x={"\\"} src={u}"}>x</script>', ['<script data-x={"\\"} src={u}"}>']],
  ['<script data-x={f(s"${a}")}>x</script>', ['<script data-x={f(s"${a}")}>']],
  ['<script data-x={f("} > {")}>x</script>', ['<script data-x={f("} > {")}>']],
  [`<script title='nonce={CspNonce.get}'>x</script>`, [`<script title='nonce={CspNonce.get}'>`]],
  // Tags that cannot be read are reported, and do not hide a later tag.
  ['// see <script ', ['<script']],
  ['<script title="x>', ['<script']],
  ['// a <script or <b>x</b>', ['<script']],
  ['a > b <script data-x={a', ['<script']],
  ['<script data-x={"""a}', ['<script']],
  ["// <script isn't here\n<script>bad</script>\n// don't\n<script src={x}></script>",
    ['<script', '<script>']],
  ['<script data-x="<script>y</script>">x</script>', ['<script', '<script>']],
  ['<script data-x={"<script>"}>x</script>', ['<script data-x={"<script>"}>', '<script>']],
  ['<script data-x={f("""a "} src={u} """)}>x</script>',
    ['<script data-x={f("""a "} src={u} """)}>']],
])('Reported: %j', (content, expected) => {
  expect(tagsWithoutNonce(content)).toEqual(expected);
});

test.each([
  '<script nonce={CspNonce.get}>x</script>',
  '<script type="module" nonce={CspNonce.get}>x</script>',
  '<script nonce = {CspNonce.get}>x</script>',
  '<script NONCE={CspNonce.get}>x</script>',
  '<script nonce={ CspNonce.get }>x</script>',
  '<script\n  nonce={CspNonce.get}>x</script>',
  '<script type={if (a > b) "module" else "text/javascript"} nonce={CspNonce.get}>x</script>',
  '<script data-x={f({a} > b)} nonce={CspNonce.get}>x</script>',
  `<script data-x={f('}')} nonce={CspNonce.get}>x</script>`,
  `<script data-x={f('\\'', '"')} nonce={CspNonce.get}>x</script>`,
  `<script data-x={f('\\n','}')} nonce={CspNonce.get}>x</script>`,
  '<script data-x={f("""a "} b""")} nonce={CspNonce.get}>x</script>',
  '<script src={u}></script>',
  '<SCRIPT SRC={u}></SCRIPT>',
  '<script\n  type="module"\n  src={u}></script>',
  '<script data-x={xs.map(x => x)} src={u}></script>',
  '<script src={f(s"/${x}.js")}></script>',
  '<script src={f("}")}></script>',
  `<script title='a > b' src={u}></script>`,
  '<scripts>x</scripts><script-x>y</script-x>',
])('Not reported: %j', content => {
  expect(tagsWithoutNonce(content)).toEqual([]);
});

test('Reported tags carry their index and whether they could be read', function () {
  // The index locates the tag, for the line number in the scan below.
  expect(findInlineScriptsWithoutNonce('a\n<script>x</script>'))
    .toEqual([{ index: 2, tag: '<script>' }]);
  expect(findInlineScriptsWithoutNonce('a <script title="x'))
    .toEqual([{ index: 2, tag: '<script', unreadable: true }]);
});

test('All inline scripts use CSP nonce', async function () {
  // Only main sources render UI pages; test sources hold <script> in strings and comments
  // (e.g. XSS payloads) that are not page markup. A `<script` in a comment or in a string that
  // is not page markup may be reported too; reword it instead of adding an exclusion.
  const scalaFiles = await glob('**/*.scala', {
    cwd: join(__dirname, '../..'),
    ignore: ['**/target/**', '**/node_modules/**', '**/src/test/**']
  });

  const violations = [];

  for (const file of scalaFiles) {
    const filePath = join(__dirname, '../..', file);
    const content = readFileSync(filePath, 'utf8');

    for (const v of findInlineScriptsWithoutNonce(content)) {
      violations.push({
        file: file,
        line: content.substring(0, v.index).split('\n').length,
        tag: v.tag.replace(/\s+/g, ' '),
        unreadable: v.unreadable
      });
    }
  }

  if (violations.length > 0) {
    const message = violations.map(v => v.unreadable
      ? `${v.file}:${v.line} - Cannot find the end of the tag: ${v.tag}`
      : `${v.file}:${v.line} - Missing nonce: ${v.tag}`
    ).join('\n');
    throw new Error(`Found <script> tags without CSP nonce or that cannot be read:\n${message}\n` +
      'Write each inline script as a Scala XML literal with nonce={CspNonce.get}. A match in a ' +
      'comment, or in a string that is not page markup, is reported too; reword it instead of ' +
      'adding an exclusion.');
  }
}, SCAN_TIMEOUT_MS);
