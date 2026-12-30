/**
 * Runs before every @workflow/core unit test file (see `vitest.config.ts`).
 *
 * Off Vercel, the runtime builds a run's URLs from the port its process
 * listens on (`getPortLazy`), on every workflow replay and every step. A test
 * process listens on none, so the lookup finds nothing and asks the OS again
 * once its short "no port" cache expires: it reads `/proc` on Linux, and
 * spawns `lsof` on macOS and `netstat` on Windows, where one call takes up to
 * a second on a CI runner. Before that cache existed, a fan-out of a hundred
 * background steps spent most of its 60s test budget there. Answer "no port"
 * at once, as the OS would: URLs keep their `localhost:3000` fallback. The
 * tests of the lookup itself reset it (`resetPortCacheForTesting`).
 */
import { setPortResolverForTesting } from './src/runtime/get-port-lazy.js';
import { toTestRunIds } from './src/test-support/run-ids.js';

setPortResolverForTesting(async () => undefined);

/**
 * The runtime tests name runs with fixed strings, which the native core
 * refuses as run IDs: `vitest.config.ts` passes each through this to get a
 * ULID run ID (see `src/test-support/run-ids.ts`).
 */
(
  globalThis as { __workflowTestRunIds?: typeof toTestRunIds }
).__workflowTestRunIds = toTestRunIds;
