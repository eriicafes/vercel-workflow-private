/** Spec 8 runs on the native core run on the spec 8 orchestrator. */
import { afterEach, describe, expect, it, vi } from 'vitest';
import {
  bundle,
  cleanup,
  expectSameRun,
  registerStep,
  runBoth,
} from './test-harness.js';

vi.mock('@vercel/functions', () => ({ waitUntil: vi.fn() }));

registerStep('ns8_add', async (a: number, b: number) => a + b);

const CODE = bundle(
  `const add = globalThis[Symbol.for("WORKFLOW_USE_STEP")]("ns8_add");
   const sleep = globalThis[Symbol.for("WORKFLOW_SLEEP")];`,
  {
    seq8: `async function seq8(n) {
      let sum = 0;
      for (let i = 0; i < n; i++) sum = await add(sum, i);
      await sleep(10);
      return sum;
    }`,
  }
);

describe('the native core leaves spec 8 runs to the spec 8 orchestrator', () => {
  afterEach(() => {
    delete process.env.WORKFLOW_SPEC_VERSION;
    return cleanup();
  });

  it('a spec 8 run', async () => {
    process.env.WORKFLOW_SPEC_VERSION = '8';
    const { js, native } = await runBoth(CODE, 'seq8', [3], {
      timeout: 10_000,
    });
    expect(js.events[0].specVersion).toBe(8);
    expectSameRun(js, native);
  });
});
