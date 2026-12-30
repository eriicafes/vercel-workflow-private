/**
 * The native core's WebAssembly module as a flow asset. A build ships it
 * beside the flow route with QuickJS's files, since a server that bundles
 * core loses the path from the package's code to its module.
 */
import { createHash } from 'node:crypto';
import { CORE_DIGEST } from '@eriicafes/workflow-native/digest';
import { precompiledModule } from '@eriicafes/workflow-native/precompiled';
import { globalSingleton } from '@workflow/utils';
import { runtimeLogger } from '../logger.js';
import { installedLoader } from './quickjs-assets.js';
import type { WorkflowAssetLoader } from './quickjs-runtime.js';

type NativeCoreModule = NonNullable<typeof precompiledModule>;

/** The module's name among the flow assets. */
export const NATIVE_CORE_ASSET = 'workflow-native.wasm';

/**
 * Reads the module and verifies it before it is compiled or shipped: the
 * build's asset, or the installed package's file without a loader.
 */
export async function readNativeCoreAsset(
  loadAsset?: WorkflowAssetLoader
): Promise<Uint8Array> {
  const bytes = loadAsset
    ? await loadAsset(NATIVE_CORE_ASSET)
    : await installedLoader('@eriicafes/workflow-native')('core.wasm');
  if (createHash('sha256').update(bytes).digest('hex') !== CORE_DIGEST) {
    throw new Error(
      `Native core asset ${loadAsset ? NATIVE_CORE_ASSET : 'core.wasm'} does not match the installed core`
    );
  }
  return bytes;
}

// On `globalThis` (see `globalSingleton`), as QuickJS's compiled files are:
// module scope would compile the module once per bundler layer. The digest
// keeps releases that share a process apart.
const nativeCore = globalSingleton(
  `@workflow/core//nativeCoreModule@${CORE_DIGEST}`,
  1,
  () => ({ promise: undefined as Promise<NativeCoreModule> | undefined })
);

/** Test-only: simulate a cold worker on the next load. */
export function __clearCompiledNativeCoreForTests(): void {
  nativeCore.promise = undefined;
}

/**
 * The native core's module, compiled once per process. A runtime that can't
 * compile WebAssembly from bytes has it precompiled. A failed load is tried
 * again.
 */
export function loadNativeCore(
  loadAsset?: WorkflowAssetLoader
): Promise<NativeCoreModule> {
  if (precompiledModule) return Promise.resolve(precompiledModule);
  nativeCore.promise ??= loadNativeCoreFile(loadAsset)
    // `WebAssembly` has no types here: core's lib is Node's, without the DOM.
    .then((bytes) => (globalThis as any).WebAssembly.compile(bytes))
    .catch((error) => {
      nativeCore.promise = undefined;
      throw error;
    });
  return nativeCore.promise;
}

async function loadNativeCoreFile(loadAsset?: WorkflowAssetLoader) {
  if (!loadAsset) return readNativeCoreAsset();
  try {
    return await readNativeCoreAsset(loadAsset);
  } catch (routeError) {
    // Self-hosted deployments may still have the runtime's own dependency.
    try {
      const bytes = await readNativeCoreAsset();
      runtimeLogger.warn(
        'Native core route asset unavailable; using the verified file from installed @eriicafes/workflow-native',
        { routeError }
      );
      return bytes;
    } catch (installedError) {
      throw new AggregateError(
        [routeError, installedError],
        `Could not load the native core from the flow route (${String(routeError)}) or installed @eriicafes/workflow-native (${String(installedError)})`
      );
    }
  }
}
