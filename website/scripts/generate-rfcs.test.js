import assert from 'node:assert/strict';
import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import { rewriteRfcLinks } from './generate-rfcs.js';

async function withTempRepo(fn) {
  const rootDir = await fs.mkdtemp(path.join(os.tmpdir(), 'slatedb-rfcs-test-'));
  const rfcsDir = path.join(rootDir, 'rfcs');
  const imagesDir = path.join(rfcsDir, 'images');
  const srcDir = path.join(rootDir, 'slatedb/src');

  await fs.mkdir(imagesDir, { recursive: true });
  await fs.mkdir(srcDir, { recursive: true });
  await fs.writeFile(path.join(rfcsDir, '0000-template.md'), '# Template\n');
  await fs.writeFile(path.join(rfcsDir, '0001-manifest.md'), '# Manifest\n');
  await fs.writeFile(path.join(rfcsDir, '0029-gc-safe.md'), '# GC Safe\n');
  await fs.writeFile(path.join(imagesDir, 'diagram.svg'), '<svg />\n');
  await fs.writeFile(path.join(srcDir, 'tablestore.rs'), 'pub struct TableStore;\n');
  await fs.writeFile(path.join(rootDir, 'README.md'), '# SlateDB\n');

  try {
    await fn({ rootDir, rfcsDir, imagesDir });
  } finally {
    await fs.rm(rootDir, { recursive: true, force: true });
  }
}

test('rewrites published RFC links to Starlight routes', async () => {
  await withTempRepo(({ rootDir, rfcsDir, imagesDir }) => {
    const input = [
      'See [RFC 1](0001-manifest.md), [RFC 29](./0029-gc-safe.md#section),',
      'and [parent](../rfcs/0001-manifest.md?foo=1#bar).',
      '',
      '[ref-rfc]: ./0029-gc-safe.md#details "Details"',
    ].join('\n');

    const output = rewriteRfcLinks(input, ['0001-manifest.md', '0029-gc-safe.md'], {
      rootDir,
      rfcsDir,
      imagesDir,
    });

    assert.equal(
      output,
      [
        'See [RFC 1](/rfcs/0001-manifest), [RFC 29](/rfcs/0029-gc-safe#section),',
        'and [parent](/rfcs/0001-manifest?foo=1#bar).',
        '',
        '[ref-rfc]: /rfcs/0029-gc-safe#details "Details"',
      ].join('\n')
    );
  });
});

test('rewrites existing repository file and directory links to GitHub URLs', async () => {
  await withTempRepo(({ rootDir, rfcsDir, imagesDir }) => {
    const input = [
      '- [TableStore](../slatedb/src/tablestore.rs#L10-L20)',
      '- [Source dir](../slatedb/src/)',
      '- [Repo root](..)',
      '- [Template](0000-template.md)',
      '- [Angle](<../README.md>)',
      '',
      '  [ref-src]: ../slatedb/src/tablestore.rs "Source"',
    ].join('\n');

    const output = rewriteRfcLinks(input, ['0001-manifest.md'], {
      rootDir,
      rfcsDir,
      imagesDir,
    });

    assert.equal(
      output,
      [
        '- [TableStore](https://github.com/slatedb/slatedb/blob/main/slatedb/src/tablestore.rs#L10-L20)',
        '- [Source dir](https://github.com/slatedb/slatedb/tree/main/slatedb/src)',
        '- [Repo root](https://github.com/slatedb/slatedb/tree/main)',
        '- [Template](https://github.com/slatedb/slatedb/blob/main/rfcs/0000-template.md)',
        '- [Angle](<https://github.com/slatedb/slatedb/blob/main/README.md>)',
        '',
        '  [ref-src]: https://github.com/slatedb/slatedb/blob/main/slatedb/src/tablestore.rs "Source"',
      ].join('\n')
    );
  });
});

test('keeps external, anchor, root, image, broken, and out-of-repo links intact', async () => {
  await withTempRepo(({ rootDir, rfcsDir, imagesDir }) => {
    const input = [
      '- [External](https://example.com/a)',
      '- [Hash](#summary)',
      '- [Root](/docs/overview/)',
      '- Half-open range `[0, 15)` before an image:',
      '- ![Diagram](images/diagram.svg)',
      '- [Missing](../slatedb/src/missing.rs)',
      '- [Outside](../../outside.rs)',
      '',
      '[fig]: images/diagram.svg',
    ].join('\n');

    const output = rewriteRfcLinks(input, ['0001-manifest.md'], {
      rootDir,
      rfcsDir,
      imagesDir,
    });

    assert.equal(output, input);
  });
});

test('does not rewrite links inside fenced code blocks', async () => {
  await withTempRepo(({ rootDir, rfcsDir, imagesDir }) => {
    const input = [
      'Before [TableStore](../slatedb/src/tablestore.rs).',
      '',
      '```markdown',
      'Inside [TableStore](../slatedb/src/tablestore.rs) and [RFC](0001-manifest.md).',
      '```',
      '',
      '~~~rust',
      '/// See [TableStore](../slatedb/src/tablestore.rs).',
      '~~~',
      '',
      'After [RFC](0001-manifest.md).',
    ].join('\n');

    const output = rewriteRfcLinks(input, ['0001-manifest.md'], {
      rootDir,
      rfcsDir,
      imagesDir,
    });

    assert.equal(
      output,
      [
        'Before [TableStore](https://github.com/slatedb/slatedb/blob/main/slatedb/src/tablestore.rs).',
        '',
        '```markdown',
        'Inside [TableStore](../slatedb/src/tablestore.rs) and [RFC](0001-manifest.md).',
        '```',
        '',
        '~~~rust',
        '/// See [TableStore](../slatedb/src/tablestore.rs).',
        '~~~',
        '',
        'After [RFC](/rfcs/0001-manifest).',
      ].join('\n')
    );
  });
});
