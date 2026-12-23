// Generate Markdown wrappers for top-level RFCs so Starlight has frontmatter.
// - Reads Markdown files via the `src/content/docs/rfcs` symlink.
// - Writes wrappers to `src/content/docs/rfcs/` with frontmatter and rendered content.

import fsSync from 'node:fs';
import fs from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const websiteRoot = path.resolve(__dirname, '..');
const repoRoot = path.resolve(websiteRoot, '..');
const wrappersDir = path.join(websiteRoot, 'src/content/docs/rfcs');
const repoRfcsDir = path.join(repoRoot, 'rfcs');
const repoImagesDir = path.join(repoRfcsDir, 'images');
const wrappersImagesDir = path.join(wrappersDir, 'images');
const repoBlobBaseUrl = 'https://github.com/slatedb/slatedb/blob/main';
const repoTreeBaseUrl = 'https://github.com/slatedb/slatedb/tree/main';

// Serialize concurrent Vite buildStart calls to prevent races on generated files.
let pendingGeneration = Promise.resolve();

// Files in `rfcs/` that are useful in-repo but should not render on the website.
const excludedRfcFiles = new Set(['0000-template.md']);

function yamlEscape(str) {
  return JSON.stringify(str);
}

function extractTitle(markdown) {
  const m = markdown.match(/^\s*#\s+(.+)\s*$/m);
  return m ? m[1].trim() : null;
}

function computeOrder(filename) {
  const m = filename.match(/^(\d{4})-/);
  return m ? Number.parseInt(m[1], 10) : undefined;
}

// Remove any Markdown Table of Contents block delimited by
// `<!-- TOC start ... -->` and `<!-- TOC end -->`.
// Also removes an optional preceding `Table of Contents:` label.
function stripToc(content) {
  const withoutToc = content.replace(
    /(^[ \t]*Table of Contents:\s*\r?\n)?[ \t]*<!--\s*TOC start[\s\S]*?<!--\s*TOC end\s*-->\s*/gim,
    ''
  );
  // Collapse excessive blank lines left behind by removal.
  return withoutToc.replace(/\n{3,}/g, '\n\n');
}

function mapOutsideFencedCodeBlocks(content, transform) {
  if (!content) return content;

  const lines = content.match(/[^\n]*\n|[^\n]+/g);
  if (!lines) return content;

  const out = [];
  let plain = [];
  let fenceChar = null;
  let fenceLen = 0;

  for (const line of lines) {
    const trimmed = line.replace(/\r?\n$/, '');
    if (fenceChar) {
      out.push(line);
      const closeMatch = trimmed.match(/^[ \t]{0,3}(`{3,}|~{3,})[ \t]*$/);
      if (closeMatch && closeMatch[1][0] === fenceChar && closeMatch[1].length >= fenceLen) {
        fenceChar = null;
        fenceLen = 0;
      }
      continue;
    }

    const openMatch = trimmed.match(/^[ \t]{0,3}(`{3,}|~{3,})(.*)$/);
    if (openMatch && (openMatch[1][0] === '~' || !openMatch[2].includes('`'))) {
      if (plain.length > 0) {
        out.push(transform(plain.join('')));
        plain = [];
      }
      fenceChar = openMatch[1][0];
      fenceLen = openMatch[1].length;
      out.push(line);
      continue;
    }

    plain.push(line);
  }

  if (plain.length > 0) {
    out.push(transform(plain.join('')));
  }

  return out.join('');
}

export function rewriteRfcLinks(
  content,
  rfcFileNames,
  {
    rootDir = repoRoot,
    rfcsDir = repoRfcsDir,
    imagesDir = repoImagesDir,
  } = {}
) {
  const normalizedRootDir = path.resolve(rootDir);
  const normalizedRfcsDir = path.resolve(rfcsDir);
  const normalizedImagesDir = path.resolve(imagesDir);
  const rfcSet = rfcFileNames ? new Set(rfcFileNames) : null;

  function rewriteUrl(url, { preserveImagesDir = false } = {}) {
    const hasAngle = url.startsWith('<') && url.endsWith('>');
    const raw = hasAngle ? url.slice(1, -1) : url;

    if (/^[a-zA-Z][a-zA-Z0-9+.-]*:/.test(raw)) return null;
    if (raw.startsWith('#') || raw.startsWith('/')) return null;

    const hashIndex = raw.indexOf('#');
    const pathAndQuery = hashIndex === -1 ? raw : raw.slice(0, hashIndex);
    const hash = hashIndex === -1 ? '' : raw.slice(hashIndex);
    const queryIndex = pathAndQuery.indexOf('?');
    const pathname = queryIndex === -1 ? pathAndQuery : pathAndQuery.slice(0, queryIndex);
    const query = queryIndex === -1 ? '' : pathAndQuery.slice(queryIndex);
    if (!pathname) return null;

    let decodedPathname;
    try {
      decodedPathname = decodeURIComponent(pathname);
    } catch {
      decodedPathname = pathname;
    }

    const resolved = path.resolve(normalizedRfcsDir, decodedPathname);

    // Rewrite links to published RFC pages into Starlight routes.
    if (path.dirname(resolved) === normalizedRfcsDir && resolved.endsWith('.md')) {
      const filename = path.basename(resolved);
      if (!rfcSet || rfcSet.has(filename)) {
        const slug = filename.replace(/\.md$/, '');
        const next = `/rfcs/${slug}${query}${hash}`;
        return hasAngle ? `<${next}>` : next;
      }
    }

    // Keep reference definitions into `rfcs/images/` relative for copied local assets.
    if (
      preserveImagesDir &&
      (resolved === normalizedImagesDir || resolved.startsWith(`${normalizedImagesDir}${path.sep}`))
    ) {
      return null;
    }

    // Rewrite relative links to existing repository paths into GitHub URLs.
    // Leave missing or out-of-repo targets unchanged so link validation fails.
    const relFromRepo = path.relative(normalizedRootDir, resolved);
    if (relFromRepo.startsWith('..') || path.isAbsolute(relFromRepo)) return null;

    let stat;
    try {
      stat = fsSync.statSync(resolved);
    } catch {
      return null;
    }

    let baseUrl = null;
    if (stat.isFile()) {
      baseUrl = repoBlobBaseUrl;
    } else if (stat.isDirectory()) {
      baseUrl = repoTreeBaseUrl;
    } else {
      return null;
    }

    const posixPath = relFromRepo
      .split(path.sep)
      .filter(Boolean)
      .map(encodeURIComponent)
      .join('/');
    const next = posixPath
      ? `${baseUrl}/${posixPath}${query}${hash}`
      : `${repoTreeBaseUrl}${query}${hash}`;
    return hasAngle ? `<${next}>` : next;
  }

  return mapOutsideFencedCodeBlocks(content, (chunk) => {
    const inlineLinks = chunk.replace(
      /(?<!!)\[([^\[\]]+)\]\((<[^>\n]+>|[^)\s]+)([^)\n]*)\)/g,
      (match, text, url, rest) => {
        const next = rewriteUrl(url);
        return next ? `[${text}](${next}${rest})` : match;
      }
    );

    return inlineLinks.replace(
      /^([ \t]*)\[([^\]]+)\]:([ \t]*)(<[^>\n]+>|\S+)([ \t]+.*)?$/gm,
      (match, indent, label, spacing, url, rest = '') => {
        const next = rewriteUrl(url, { preserveImagesDir: true });
        return next ? `${indent}[${label}]:${spacing}${next}${rest}` : match;
      }
    );
  });
}

async function runGenerateRfcWrappers() {
  try {
    await fs.mkdir(wrappersDir, { recursive: true });

    // Discover RFC source files directly from repo root.
    const entries = await fs
      .readdir(repoRfcsDir, { withFileTypes: true })
      .catch(() => []);
    const rfcFiles = entries
      .filter((e) => e.isFile() && e.name.endsWith('.md'))
      .map((e) => e.name)
      .filter((name) => !excludedRfcFiles.has(name))
      .sort();

    // Remove wrappers that no longer have a source.
    const existing = await fs.readdir(wrappersDir).catch(() => []);
    for (const f of existing) {
      if (!f.endsWith('.md')) continue;
      if (!rfcFiles.includes(f)) {
        await fs.unlink(path.join(wrappersDir, f)).catch(() => {});
      }
    }

    for (const name of rfcFiles) {
      const sourcePath = path.join(repoRfcsDir, name);
      const raw = await fs.readFile(sourcePath, 'utf8');
      const titleRaw = extractTitle(raw) || name.replace(/\.md$/, '');
      const order = computeOrder(name);
      const displayTitle = titleRaw.replace(/^SlateDB\s+/i, '');
      const label = order ? `RFC ${String(order).padStart(4, '0')}: ${displayTitle}` : displayTitle;

      const frontmatter = [
        '---',
        `title: ${yamlEscape(displayTitle)}`,
        'sidebar:',
        order ? `  order: ${order}` : undefined,
        `  label: ${yamlEscape(label)}`,
        `editUrl: ${yamlEscape(`https://github.com/slatedb/slatedb/edit/main/rfcs/${name}`)}`,
        '---',
        '',
      ]
        .filter(Boolean)
        .join('\n');

      // Trim the first H1, strip any generated TOC, then write content as Markdown.
      const contentWithoutH1 = raw.replace(/^\s*#\s+.+?(\r?\n)+/, '');
      const withoutToc = stripToc(contentWithoutH1);
      const withRfcLinks = rewriteRfcLinks(withoutToc, rfcFiles);
      const body = `${frontmatter}\n${withRfcLinks}\n`;

      const outPath = path.join(wrappersDir, name);
      const prev = await fs.readFile(outPath, 'utf8').catch(() => null);
      if (prev !== body) {
        await fs.writeFile(outPath, body, 'utf8');
      }
    }

    // Copy RFC images next to the wrappers so relative `images/...` links resolve.
    await fs.rm(wrappersImagesDir, { recursive: true, force: true });
    const hasImages = await fs
      .stat(repoImagesDir)
      .then((s) => s.isDirectory())
      .catch(() => false);
    if (hasImages) {
      await fs.cp(repoImagesDir, wrappersImagesDir, { recursive: true });
    }
  } catch (err) {
    console.warn('[rfcs-generator] Error:', err?.message || err);
  }
}

export function generateRfcWrappers() {
  const next = pendingGeneration.then(runGenerateRfcWrappers, runGenerateRfcWrappers);
  pendingGeneration = next;
  return next;
}

// Allow running directly: `node ./scripts/generate-rfcs.js`
const argv1 = process.argv[1];
if (argv1 && import.meta.url === pathToFileUrl(argv1).href) {
  generateRfcWrappers();
}

function pathToFileUrl(p) {
  const u = new URL('file:');
  const abs = path.resolve(p);
  // Ensure proper URL encoding for spaces etc.
  u.pathname = abs.split(path.sep).join('/');
  return u;
}

// No symlink management; wrappers embed content.
