/**
 * Steps and sleeps on the native core match the JavaScript orchestrator on the
 * Local World.
 */
import { afterEach, describe, expect, it, vi } from 'vitest';
import {
  bundle,
  cleanup,
  expectSameRun,
  registerStep,
  runBoth,
} from './test-harness.js';

vi.mock('@vercel/functions', () => ({ waitUntil: vi.fn() }));

registerStep('nst_add', async (a: number, b: number) => a + b);
registerStep('nst_read', async (input: { value: number }) => input.value);

const CODE = bundle(
  `const add = globalThis[Symbol.for("WORKFLOW_USE_STEP")]("nst_add");
   const read = globalThis[Symbol.for("WORKFLOW_USE_STEP")]("nst_read");
   const sleep = globalThis[Symbol.for("WORKFLOW_SLEEP")];`,
  {
    seq: `async function seq(n) {
      let sum = 0;
      for (let i = 0; i < n; i++) sum = await add(sum, i);
      await sleep(10);
      return sum;
    }`,
    reads: `async function reads() {
      let reads = 0;
      const input = { get value() { reads++; return 1; } };
      await read(input);
      await read(input);
      await sleep(10);
      return reads;
    }`,
  }
);

// A module of the bundle that subclasses a global of the workflow VM at
// its top level, as `eventsource-parser` does with `TransformStream`.
const SUBCLASSING = bundle(
  `const add = globalThis[Symbol.for("WORKFLOW_USE_STEP")]("nst_add");
   class Parser extends TransformStream {}`,
  {
    subclassing: `async function subclassing(n) {
      return add(n, typeof Parser);
    }`,
  }
);

describe('the native core runs steps as the JavaScript orchestrator does', () => {
  afterEach(cleanup);

  it('a sequence of steps and a sleep', async () => {
    const { js, native } = await runBoth(CODE, 'seq', [4]);
    expectSameRun(js, native);
  });

  it('a bundle that subclasses a VM global at its top level', async () => {
    const { js, native } = await runBoth(SUBCLASSING, 'subclassing', [1]);
    expectSameRun(js, native);
  });

  it('with WORKFLOW_MAX_INLINE_STEPS=0, every step a step delivery', async () => {
    process.env.WORKFLOW_MAX_INLINE_STEPS = '0';
    try {
      const { js, native } = await runBoth(CODE, 'seq', [3]);
      expectSameRun(js, native);
    } finally {
      delete process.env.WORKFLOW_MAX_INLINE_STEPS;
    }
  });

  it('with WORKFLOW_RETAINED_VM=0, every replay from the start', async () => {
    process.env.WORKFLOW_RETAINED_VM = '0';
    try {
      const { js, native } = await runBoth(CODE, 'seq', [3]);
      expectSameRun(js, native);
    } finally {
      delete process.env.WORKFLOW_RETAINED_VM;
    }
  });

  it('the arguments of recorded steps are not serialized on a replay', async () => {
    process.env.WORKFLOW_RETAINED_VM = '0';
    try {
      const { js, native } = await runBoth(CODE, 'reads', []);
      expect(js.value).toBe(0);
      expectSameRun(js, native);
    } finally {
      delete process.env.WORKFLOW_RETAINED_VM;
    }
  });
});
