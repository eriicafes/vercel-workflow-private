import { mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { buildWorkflowTests, listWorkflowRefs } from './index.js';

// Inside this package, so the bundles can resolve the SDK.
const PACKAGE_DIR = fileURLToPath(new URL('..', import.meta.url));

describe('a custom outDir inside the project', () => {
  let cwd: string;

  const writeWorkflow = (file: string, name: string) =>
    writeFile(
      join(cwd, file),
      `export async function ${name}() {\n  'use workflow';\n  return '${name}';\n}\n`
    );
  const workflowNames = () =>
    listWorkflowRefs()
      .map((ref) => ref.name)
      .sort();

  beforeEach(async () => {
    cwd = await mkdtemp(join(PACKAGE_DIR, '.test-out-dir-'));
    await writeFile(join(cwd, 'package.json'), '{"type":"module"}');
    const sdk = join(cwd, 'node_modules/workflow');
    await mkdir(sdk, { recursive: true });
    await writeFile(
      join(sdk, 'package.json'),
      JSON.stringify({
        name: 'workflow',
        type: 'module',
        exports: { './internal/builtins': './builtins.js' },
      })
    );
    await writeFile(join(sdk, 'builtins.js'), 'export {};\n');
    await mkdir(join(cwd, 'workflows'));
    await writeWorkflow('workflows/first.ts', 'first');
  });

  afterEach(async () => {
    await rm(cwd, { recursive: true, force: true });
  });

  it('builds again over the bundles of the last build', async () => {
    const options = { cwd, outDir: join(cwd, 'build-wf') };
    await buildWorkflowTests(options);
    const bundle = await readFile(join(cwd, 'build-wf/combined.mjs'), 'utf8');

    await buildWorkflowTests(options);
    expect(await readFile(join(cwd, 'build-wf/combined.mjs'), 'utf8')).toBe(
      bundle
    );
    expect(workflowNames()).toEqual(['first']);
  }, 60_000);

  it('still finds workflows that share the directory with the bundles', async () => {
    const options = { cwd, outDir: join(cwd, 'workflows') };
    await buildWorkflowTests(options);
    await writeWorkflow('workflows/second.ts', 'second');

    await buildWorkflowTests(options);
    expect(workflowNames()).toEqual(['first', 'second']);
  }, 60_000);
});
