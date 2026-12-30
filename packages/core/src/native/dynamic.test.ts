/**
 * Dynamic workflows run on the native core as on the JavaScript orchestrator.
 */
import { afterEach, describe, it, vi } from 'vitest';
import { DYNAMIC_WORKFLOWS_ENV } from '../runtime/constants.js';
import { start } from '../runtime/start.js';
import {
  bundle,
  cleanup,
  expectSameRun,
  registerStep,
  runBoth,
} from './test-harness.js';

vi.mock('@vercel/functions', () => ({ waitUntil: vi.fn() }));

registerStep('ndy_add', async (a: number, b: number) => a + b);

describe('the native core runs dynamic workflows as the JavaScript orchestrator does', () => {
  afterEach(() => {
    vi.unstubAllEnvs();
    return cleanup();
  });

  it('a dynamic run calling a deployment step', async () => {
    vi.stubEnv(DYNAMIC_WORKFLOWS_ENV, '1');
    const { js, native } = await runBoth(bundle('', {}), 'dynamic', [], {
      start: () =>
        start(
          `async function workflow(n) { "use workflow"; return steps.add(await steps.add(n, 1), 2); }`,
          [5],
          { experimental_dynamic: { steps: { add: { stepId: 'ndy_add' } } } }
        ) as any,
    });
    expectSameRun(js, native);
  });
});
