import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { runtimeLogger } from '../logger.js';
import {
  eventsOf,
  registerWorkflow,
  runResult,
  setupOrchestratorRun,
} from '../test-support/orchestrator-harness.js';
import * as quickjsAssets from './quickjs-assets.js';
import {
  __clearCompiledNativeCoreForTests,
  loadNativeCore,
  NATIVE_CORE_ASSET,
  readNativeCoreAsset,
} from './workflow-native-asset.js';
import { setWorld } from './world.js';

vi.mock('@vercel/functions', () => ({ waitUntil: vi.fn() }));

const precompiled = vi.hoisted(() => ({
  precompiledModule: undefined as object | undefined,
}));
vi.mock('@eriicafes/workflow-native/precompiled', () => precompiled);

const missing = async () => {
  throw new Error('ENOENT: workflow-native.wasm');
};
const stale = async () => new Uint8Array(1);

/** Simulates a standalone function, with no node_modules. */
function uninstall() {
  vi.spyOn(quickjsAssets, 'installedLoader').mockImplementation(() => {
    throw new Error('workflow-native not installed');
  });
}

beforeEach(() => __clearCompiledNativeCoreForTests());
afterEach(() => {
  precompiled.precompiledModule = undefined;
  __clearCompiledNativeCoreForTests();
  setWorld(undefined);
  vi.unstubAllEnvs();
  vi.restoreAllMocks();
});

// First, while the process has no instance of the module.
it('redelivers a missing core without failing the run', async () => {
  vi.stubEnv('WORKFLOW_NATIVE', '1');
  const bytes = await readNativeCoreAsset();
  uninstall();
  let repaired = false;
  const { world, start } = await setupOrchestratorRun(
    `async function workflow() { return 42; }${registerWorkflow()}`,
    [],
    {},
    'node',
    { loadAsset: async () => (repaired ? bytes : missing()) }
  );
  await expect(world.deliver(start)).rejects.toThrow(/ENOENT.*not installed/);
  expect(eventsOf(world, 'run_failed')).toHaveLength(0);
  expect(world.held).toMatchObject([
    { messageId: start.messageId, deliveryCount: 2 },
  ]);
  repaired = true;
  await world.deliver(world.held[0]);
  expect(await runResult(world)).toBe(42);
  expect(eventsOf(world, 'run_failed')).toHaveLength(0);
});

describe('loadNativeCore', () => {
  it('compiles the asset of the build, once', async () => {
    const bytes = await readNativeCoreAsset();
    const loadAsset = vi.fn(async (_name: string) => bytes);
    const [module, again] = await Promise.all([
      loadNativeCore(loadAsset),
      loadNativeCore(loadAsset),
    ]);
    expect(String(module)).toBe('[object WebAssembly.Module]');
    expect(again).toBe(module);
    expect(loadAsset.mock.calls).toEqual([[NATIVE_CORE_ASSET]]);
  });

  it('shares the compiled module with other copies of core', async () => {
    const module = await loadNativeCore();
    vi.resetModules();
    const copy = await import('./workflow-native-asset.js');
    expect(copy.loadNativeCore).not.toBe(loadNativeCore);
    expect(await copy.loadNativeCore(missing)).toBe(module);
  });

  it.each([
    ['missing', missing],
    ['stale', stale],
  ])('warns and uses the installed file when the asset is %s', async (_, loadAsset) => {
    const warn = vi.spyOn(runtimeLogger, 'warn').mockImplementation(() => {});
    expect(String(await loadNativeCore(loadAsset))).toBe(
      '[object WebAssembly.Module]'
    );
    expect(warn).toHaveBeenCalledWith(
      expect.stringContaining('installed @eriicafes/workflow-native'),
      { routeError: expect.any(Error) }
    );
  });

  it('says why each source failed, and tries again', async () => {
    uninstall();
    await expect(loadNativeCore(stale)).rejects.toThrow(
      /workflow-native\.wasm does not match.*not installed/
    );
    vi.restoreAllMocks();
    expect(String(await loadNativeCore())).toBe('[object WebAssembly.Module]');
  });

  it('uses the precompiled module, and reads no file', async () => {
    precompiled.precompiledModule = {};
    const loadAsset = vi.fn(missing);
    expect(await loadNativeCore(loadAsset)).toBe(precompiled.precompiledModule);
    expect(loadAsset).not.toHaveBeenCalled();
  });
});
