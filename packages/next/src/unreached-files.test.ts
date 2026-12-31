import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  realpathSync,
  rmSync,
  symlinkSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import * as builders from '@workflow/builders';
import { afterEach, beforeEach, describe, expect, test, vi } from 'vitest';
import { getNextBuilderEager } from './builder-eager.js';

/**
 * Drives the real dev builder with real discovery on real files. Only the
 * watcher (events are delivered by hand) and the bundling after discovery are
 * replaced, so every step is deterministic and takes milliseconds.
 */
const harness = vi.hoisted(() => {
  type Listener = (path: string, mtime: number | null) => void;
  return {
    /** Turned off, the builder rebuilds exactly as if it never skipped. */
    canSkip: true,
    scheduled: 0,
    batchesStarted: 0,
    watcher: undefined as
      | undefined
      | {
          listeners: Map<string, Listener>;
          scope: { files: string[]; directories: string[]; missing: string[] };
        },
  };
});

vi.mock('watchpack', () => ({
  default: class {
    listeners = new Map();
    scope = { files: [], directories: [], missing: [] };
    constructor() {
      harness.watcher = this;
    }
    on(event: string, listener: () => void) {
      this.listeners.set(event, listener);
    }
    watch(scope: typeof this.scope) {
      this.scope = scope;
    }
    close() {}
  },
}));

vi.mock('./watch-rebuild.js', async (importOriginal) => {
  const original = await importOriginal<typeof import('./watch-rebuild.js')>();
  return {
    ...original,
    hasOnlyUnreachedFiles: (
      ...args: Parameters<typeof original.hasOnlyUnreachedFiles>
    ) => {
      harness.scheduled++;
      return original.hasOnlyUnreachedFiles(...args);
    },
    classifyRebuild: (...args: Parameters<typeof original.classifyRebuild>) => {
      harness.batchesStarted++;
      return original.classifyRebuild(...args);
    },
    onlyUnreachedFilesChanged: async (
      ...args: Parameters<typeof original.onlyUnreachedFilesChanged>
    ) => harness.canSkip && (await original.onlyUnreachedFilesChanged(...args)),
  };
});

const BROKEN = '// breaks the bundle';
const emptyManifest = { steps: {}, workflows: {}, classes: {} };

let latestGraph: builders.DiscoveredEntries;
let duringBundle: (() => Promise<void>) | undefined;

class DiscoveryOnlyBuilder extends (builders.BaseBuilder as any) {
  async createCombinedBundle({ inputFiles, flowOutfile, tsconfigPath }: any) {
    const discoveredEntries: builders.DiscoveredEntries =
      await this.discoverEntries(
        inputFiles,
        dirname(flowOutfile),
        tsconfigPath
      );
    await duringBundle?.();
    for (const file of discoveredEntries.discoveredFiles ?? []) {
      if (existsSync(file) && readFileSync(file, 'utf8').includes(BROKEN)) {
        throw new Error('broken bundle');
      }
    }
    latestGraph = discoveredEntries;
    return {
      manifest: emptyManifest,
      stepsManifest: emptyManifest,
      workflowsManifest: emptyManifest,
      discoveredEntries,
      interimBundleCtx: {
        rebuild: async () => ({
          outputFiles: [{ text: '/* bundle */' }],
          metafile: { inputs: {}, outputs: {} },
        }),
        dispose: async () => {},
      },
      bundleFinal: async () => {},
    };
  }
  async createWebhookBundle() {}
  async createManifest() {
    return '{}';
  }
  async discover() {
    return this.discoverEntries(
      await this.getInputFiles(),
      join(this.config.workingDir, 'app'),
      await this.findTsConfigPath()
    );
  }
}

const tick = () => new Promise<void>((resolve) => setImmediate(resolve));

let root: string;
let logs: string[];

const path = (file: string) => join(root, file);
const write = (file: string, source: string) => {
  mkdirSync(dirname(path(file)), { recursive: true });
  writeFileSync(path(file), source);
};
const remove = (file: string) => rmSync(path(file), { force: true });

const createBuilder = async () => {
  const NextBuilder = await getNextBuilderEager({
    ...builders,
    BaseBuilder: DiscoveryOnlyBuilder,
  } as unknown as typeof builders);
  return new NextBuilder({
    watch: true,
    dirs: ['.'],
    workingDir: root,
    projectRoot: root,
    buildTarget: 'next',
    pageExtensions: ['tsx', 'ts'],
    distDir: '.next',
  });
};

const serializeGraph = (graph: builders.DiscoveredEntries) =>
  Object.fromEntries(
    (
      [
        'discoveredFiles',
        'discoveredWorkflows',
        'discoveredSteps',
        'discoveredSerdeFiles',
        'unresolvedImportCandidates',
      ] as const
    ).map((key) => [
      key,
      [...(graph[key] ?? [])].map((file) => file.slice(root.length)).sort(),
    ])
  );

const freshGraph = async () =>
  serializeGraph(await (await createBuilder()).discover());

const currentWatcher = () => {
  if (!harness.watcher) {
    throw new Error('The builder is not watching');
  }
  return harness.watcher;
};

const isWatched = (file: string) => {
  const { files, directories, missing } = currentWatcher().scope;
  return (
    files.includes(file) ||
    missing.includes(file) ||
    directories.some((directory) => file.startsWith(`${directory}/`))
  );
};

const countLogs = (text: string) =>
  logs.filter((line) => line.includes(text)).length;

/** Reports changes to the watcher and flushes them as one batch. */
const report = async (...files: string[]) => {
  const watched = files.map(path).filter(isWatched);
  if (watched.length === 0) {
    return;
  }
  const target = harness.scheduled + watched.length;
  for (const file of watched) {
    const exists = existsSync(file);
    currentWatcher().listeners.get('change')?.(file, exists ? 1 : null);
  }
  while (harness.scheduled < target) {
    await tick();
  }
  await vi.advanceTimersByTimeAsync(10);
};

/** Resolves once every flushed batch has been classified and handled. */
const settle = async (batches = 1) => {
  const target = batchesHandled + batches;
  while (
    harness.batchesStarted < target ||
    countLogs('hmr: skip') + countLogs('hmr: rebuild complete') < target
  ) {
    await tick();
  }
  batchesHandled = target;
  // `finally` logs before the queue moves on.
  await tick();
};
let batchesHandled = 0;

/** Saves files (`null` deletes) and returns what the watcher did about it. */
const save = async (changes: Record<string, string | null>) => {
  for (const [file, source] of Object.entries(changes)) {
    if (source === null) {
      remove(file);
    } else {
      write(file, source);
    }
  }
  const files = Object.keys(changes);
  if (!files.some((file) => isWatched(path(file)))) {
    return 'unwatched';
  }
  const before = countLogs('full rediscovery');
  await report(...files);
  await settle();
  return countLogs('full rediscovery') > before ? 'full' : 'no rediscovery';
};

const start = async ({ canSkip = true } = {}) => {
  harness.canSkip = canSkip;
  harness.batchesStarted = 0;
  batchesHandled = 0;
  logs = [];
  await (await createBuilder()).build();
};

const testFile = 'app/page.test.tsx';
const testSource = (body: number | string) =>
  `import Page from './page';\nconst value = ${body};\n`;

/** Save the unimported test file until a rebuild has shown it is unreached. */
const verifyTestFile = async () => {
  for (const body of ['a', 'b', 'c', 'd']) {
    await save({ [testFile]: testSource(body) });
  }
};

beforeEach(() => {
  vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] });
  vi.stubEnv('WORKFLOW_DEV_HMR_LOGS', '1');
  vi.stubEnv('NODE_ENV', 'development');
  logs = [];
  vi.spyOn(console, 'log').mockImplementation((...args) => {
    logs.push(args.join(' '));
  });
  vi.spyOn(console, 'error').mockImplementation(() => {});
  duringBundle = undefined;
  root = realpathSync(mkdtempSync(join(tmpdir(), 'workflow-unreached-')));
  write('package.json', '{"name":"app"}');
  write(
    'tsconfig.json',
    '{"compilerOptions":{"paths":{"@/lib/*":["./lib/*"]}}}'
  );
  write('lib/a.ts', `export const a = 1;\n`);
  write(
    'lib/flow.ts',
    `export async function flow() {\n  'use workflow';\n}\n`
  );
  write(
    'app/page.tsx',
    `import { a } from '@/lib/a';\nexport default () => a;\n`
  );
});

afterEach(() => {
  vi.useRealTimers();
  vi.restoreAllMocks();
  vi.unstubAllEnvs();
  rmSync(root, { recursive: true, force: true });
});

const expectCurrentGraph = async () =>
  expect(serializeGraph(latestGraph)).toEqual(await freshGraph());

describe('saving a file nothing imports', () => {
  test('rediscovers once, then skips every further save', async () => {
    await start();
    expect(await save({ [testFile]: testSource('a') })).toBe('no rediscovery');
    expect(await save({ [testFile]: testSource('b') })).toBe('full');
    for (let i = 0; i < 6; i++) {
      expect(await save({ [testFile]: testSource(i) })).toBe('no rediscovery');
    }
    await expectCurrentGraph();
  });

  test('skips a file that declares a workflow itself', async () => {
    await start();
    const source = (i: number) =>
      `export async function local() {\n  'use workflow';\n  return ${i};\n}\n`;
    expect(await save({ [testFile]: source(0) })).toBe('full');
    for (let i = 1; i < 4; i++) {
      expect(await save({ [testFile]: source(i) })).toBe('no rediscovery');
    }
    expect(latestGraph.discoveredWorkflows.size).toBe(0);
  });

  test('skips two such files saved in any order', async () => {
    await start();
    const other = 'app/other.test.tsx';
    await save({ [testFile]: testSource(0), [other]: testSource(0) });
    await save({ [testFile]: testSource(1), [other]: testSource(1) });
    expect(await save({ [other]: testSource(2) })).toBe('no rediscovery');
    expect(await save({ [testFile]: testSource(2) })).toBe('no rediscovery');
    expect(await save({ [other]: testSource(3) })).toBe('no rediscovery');
  });
});

describe('a file nothing imports still leads to rediscovery', () => {
  beforeEach(async () => {
    await start();
    await verifyTestFile();
  });

  test('when it gains an import of a workflow', async () => {
    const source = (i: number) =>
      `import { flow } from '@/lib/flow';\nexport const x = ${i};\n`;
    const outcomes = [
      await save({ [testFile]: source(1) }),
      await save({ [testFile]: source(2) }),
    ];
    expect(outcomes).toContain('full');
  });

  test.each([
    ['a directive', `export async function f() {\n  'use step';\n}\n`],
    [
      'a serde class',
      `export class C { static [Symbol.for('workflow-serialize')](c: C) { return {}; } }\n`,
    ],
  ])('when it gains or loses %s', async (_name, source) => {
    expect(await save({ [testFile]: source })).toBe('full');
    await save({ [testFile]: testSource('d') });
    expect(await save({ [testFile]: testSource('e') })).toBe('full');
  });

  test.each([
    ['before', 0],
    ['with', 1],
    ['after', 2],
  ])('when it becomes reachable %s its own edit', async (_name, order) => {
    const reached = `import { flow } from '@/lib/flow';\nexport const t = flow;\n`;
    const importer = `import { t } from './page.test';\nexport default () => t;\n`;
    if (order === 0) {
      await save({ 'app/page.tsx': importer });
      await save({ [testFile]: reached });
    } else if (order === 1) {
      await save({ 'app/page.tsx': importer, [testFile]: reached });
    } else {
      await save({ [testFile]: reached });
      await save({ 'app/page.tsx': importer });
    }
    expect([...latestGraph.discoveredWorkflows]).toEqual([path('lib/flow.ts')]);
    await expectCurrentGraph();
  });

  test('when it was deleted and created again', async () => {
    await save({ [testFile]: null });
    await save({ [testFile]: testSource(1) });
    expect(await save({ [testFile]: testSource(2) })).toBe('full');
  });

  test('when an added file takes over an import that already resolved', async () => {
    await save({
      'lib/b/index.ts': `export const b = 1;\n`,
    });
    await save({ 'app/page.tsx': `import '@/lib/a';\nimport '@/lib/b';\n` });
    await verifyTestFile();
    // `b.ts` wins over `b/index.ts`, and its own arrival is not noticed.
    expect(await save({ 'lib/b.ts': `export { flow } from './flow';\n` })).toBe(
      'no rediscovery'
    );
    await save({ [testFile]: testSource(1) });
    await save({ [testFile]: testSource(2) });
    expect([...latestGraph.discoveredWorkflows]).toEqual([path('lib/flow.ts')]);
    await expectCurrentGraph();
  });

  test('when a graph file turned a type-only import into a runtime one', async () => {
    const page = (keyword: string) =>
      `import ${keyword}{ flow } from '@/lib/flow';\nexport default () => 1;\n`;
    await save({ 'app/page.tsx': page('type ') });
    await verifyTestFile();
    expect(await save({ 'app/page.tsx': page('') })).toBe('no rediscovery');
    await save({ [testFile]: testSource(1) });
    await save({ [testFile]: testSource(2) });
    await expectCurrentGraph();
  });

  test('when tsconfig paths changed', async () => {
    await save({ 'app/page.tsx': `import { flow } from '~/flow';\n` });
    await verifyTestFile();
    write('tsconfig.json', '{"compilerOptions":{"paths":{"~/*":["./lib/*"]}}}');
    await save({ [testFile]: testSource(1) });
    await save({ [testFile]: testSource(2) });
    expect([...latestGraph.discoveredWorkflows]).toEqual([path('lib/flow.ts')]);
    await expectCurrentGraph();
  });

  test('when the last rebuild failed', async () => {
    await save({
      'app/page.tsx': `import { flow } from '@/lib/flow';\n${BROKEN}\n`,
    });
    await save({ [testFile]: testSource(1) });
    expect(await save({ [testFile]: testSource(2) })).toBe('full');
  });
});

test('a new entrypoint or a missing import target is always rediscovered', async () => {
  await start();
  await verifyTestFile();
  await save({ 'app/page.tsx': `import './late';\n` });
  await verifyTestFile();
  expect(await save({ 'app/late.ts': `import '@/lib/flow';\n` })).toBe('full');
  await verifyTestFile();
  // The entrypoint changes the input files too.
  expect(await save({ 'app/b/page.tsx': `import '@/lib/flow';\n` })).toBe(
    'full'
  );
  await expectCurrentGraph();
  expect(await save({ 'app/b/page.tsx': null })).toBe('full');
  await expectCurrentGraph();
});

test('a graph file reached through a symlink stays current', async () => {
  write('app/shared/real.ts', `export const real = 1;\n`);
  symlinkSync(path('app/shared/real.ts'), path('lib/link.ts'));
  write('app/page.tsx', `import { real } from '@/lib/link';\n`);
  await start();
  await verifyTestFile();
  // The watcher reports the link and the target.
  const saveTarget = async (source: string) => {
    write('app/shared/real.ts', source);
    await report('app/shared/real.ts');
    await settle();
    await report('lib/link.ts');
    await settle();
  };
  await saveTarget(`export const real = 2;\n`);
  await saveTarget(`export const real = 3;\n`);
  await saveTarget(`export { flow as real } from '@/lib/flow';\n`);
  await expectCurrentGraph();
  expect(latestGraph.discoveredWorkflows.size).toBe(1);
});

test('a skip never overtakes a change reported behind it', async () => {
  await start();
  await save({ 'lib/b/index.ts': `export const b = 1;\n` });
  await save({ 'app/page.tsx': `import '@/lib/a';\nimport '@/lib/b';\n` });
  await save({ [testFile]: testSource('a') });

  let release = () => {};
  const started = new Promise<void>((resolveStarted) => {
    duringBundle = () => {
      duringBundle = undefined;
      resolveStarted();
      return new Promise((resolve) => {
        release = resolve;
      });
    };
  });
  write(testFile, testSource('b'));
  await report(testFile);
  await started;
  // Both saves queue up behind the rebuild, the test file's first. Without
  // skipping, its rebuild would pick up `b.ts` as well.
  write(testFile, testSource('c'));
  await report(testFile);
  write(testFile, testSource('d'));
  await report(testFile);
  write('lib/b.ts', `export { flow } from './flow';\n`);
  await report('lib/b.ts');
  release();
  await settle(4);
  await save({ [testFile]: testSource('e') });
  await expectCurrentGraph();
});

describe('random edits', () => {
  const createRandom = (seed: number) => {
    let state = seed;
    const next = () => {
      state = (Math.imul(state, 1103515245) + 12345) & 0x7fffffff;
      return (state >> 8) / 0x800000;
    };
    return {
      chance: (probability: number) => next() < probability,
      pick: <T>(items: readonly T[]) =>
        items[Math.floor(next() * items.length)],
    };
  };
  const files = [
    testFile,
    'app/b/page.test.tsx',
    'app/util.ts',
    'app/page.tsx',
    'app/b/page.tsx',
    'lib/a.ts',
    'lib/b.ts',
    'lib/b/index.ts',
    'lib/c.ts',
    'lib/flow.ts',
  ];
  const specifiers = [
    '@/lib/a',
    '@/lib/b',
    '@/lib/c.js',
    '@/lib/flow',
    '~/flow',
  ];
  const tsconfigs = ['@/lib/*', '~/*'].map(
    (alias) =>
      `{"compilerOptions":{"paths":{"@/*":["./*"],"${alias}":["./lib/*"]}}}`
  );

  const toggleTypeOnlyImport = (source: string) =>
    source.includes('import type')
      ? source.replace('import type', 'import')
      : source.replace('import', 'import type');
  const isBroken = (source?: { head: string }) =>
    source?.head.includes(BROKEN) === true;

  /** A script of saves, fixed up front so it can be replayed. */
  const createScript = (seed: number, length: number) => {
    const { chance, pick } = createRandom(seed);
    const sources = new Map<string, { head: string; body: number }>();
    const createHead = () => {
      const lines = specifiers
        .filter(() => chance(0.45))
        .map(
          (specifier) =>
            `import ${chance(0.2) ? 'type ' : ''}{ x } from '${specifier}';`
        );
      if (chance(0.4)) {
        lines.push(
          `export async function f() {\n  'use ${pick(['workflow', 'step'])}';\n}`
        );
      }
      if (chance(0.1)) {
        lines.push(
          `export class C { static [Symbol.for('workflow-serialize')]() {} }`
        );
      }
      if (chance(0.03)) {
        lines.push(BROKEN);
      }
      return lines.join('\n');
    };
    const saveFile = (file: string) => {
      const previous = sources.get(file);
      if (previous && chance(0.1)) {
        sources.delete(file);
        return null;
      }
      const source =
        previous && !isBroken(previous) && chance(0.75)
          ? { head: previous.head, body: previous.body + 1 }
          : { head: createHead(), body: 0 };
      if (previous && chance(0.1)) {
        // The watcher does not see this one, although discovery does.
        source.head = toggleTypeOnlyImport(source.head);
      }
      sources.set(file, source);
      return `${source.head}\nexport const x = ${source.body};\n`;
    };
    // A script stays on a file for a while, as people do.
    let focus = pick(files);
    return Array.from({ length }, () => {
      if (chance(0.04)) {
        return { 'tsconfig.json': pick(tsconfigs) };
      }
      // Nothing rebuilds until a broken file is repaired.
      const broken = files.find((file) => isBroken(sources.get(file)));
      if (broken) {
        focus = broken;
      } else if (chance(0.3)) {
        focus = pick(chance(0.6) ? files.slice(0, 3) : files);
      }
      const batch = new Set([focus]);
      while (chance(0.15)) {
        batch.add(pick(files));
      }
      return Object.fromEntries([...batch].map((f) => [f, saveFile(f)]));
    });
  };

  const run = async (
    script: ReturnType<typeof createScript>,
    canSkip: boolean
  ) => {
    for (const directory of ['app', 'lib']) {
      rmSync(path(directory), { recursive: true, force: true });
    }
    write('tsconfig.json', tsconfigs[0]);
    write(
      'app/page.tsx',
      specifiers.map((specifier) => `import '${specifier}';\n`).join('')
    );
    for (const file of ['lib/a.ts', 'lib/b/index.ts', 'lib/c.ts']) {
      write(file, `import './flow';\nexport const x = 1;\n`);
    }
    write('lib/flow.ts', `export async function f() {\n  'use workflow';\n}\n`);
    await start({ canSkip });
    const steps = [];
    for (const changes of script) {
      const outcome = await save(changes);
      const graph = serializeGraph(latestGraph);
      const fresh = canSkip ? undefined : await freshGraph();
      steps.push({ outcome, graph, fresh });
    }
    return steps;
  };

  test.each(
    Array.from({ length: 8 }, (_, i) => i + 11)
  )('never leave a graph older than without skipping (seed %i)', async (seed) => {
    const script = createScript(seed, 60);
    const before = await run(script, false);
    const after = await run(script, true);
    const count = (steps: typeof before, outcome: string) =>
      steps.filter((step) => step.outcome === outcome).length;

    script.forEach((changes, index) => {
      const context = `step ${index}: ${JSON.stringify(changes)}`;
      expect(after[index].graph, context).toEqual(before[index].graph);
      if (after[index].outcome === 'full') {
        expect(before[index].outcome, context).toBe('full');
      }
    });
    // Guards against a comparison that holds only because nothing happens.
    expect(count(after, 'full')).toBeGreaterThan(0);
    expect(count(after, 'full')).toBeLessThanOrEqual(count(before, 'full'));
    expect(
      before.filter(
        ({ graph, fresh }) => JSON.stringify(graph) === JSON.stringify(fresh)
      ).length
    ).toBeGreaterThan(script.length / 3);
  });
});
