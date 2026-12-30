/**
 * Runs on the QuickJS VM, which the native core drives with the same QuickJS
 * guest, match the JavaScript orchestrator on the Local World.
 */
import { afterAll, afterEach, beforeAll, describe, it, vi } from 'vitest';
import { resumeHook } from '../runtime/resume-hook.js';
import {
  bundle,
  cleanup,
  expectSameRun,
  registerStep,
  runBoth,
  runUlid,
  waitForHook,
} from './test-harness.js';

vi.mock('@vercel/functions', () => ({ waitUntil: vi.fn() }));

registerStep('qjt_add', async (a: number, b: number) => a + b);
registerStep('qjt_id', async (v: unknown) => v);
registerStep('qjt_signal', async (signal: AbortSignal) => signal.aborted);

const CODE = bundle(
  `const useStep = globalThis[Symbol.for("WORKFLOW_USE_STEP")];
   const sleep = globalThis[Symbol.for("WORKFLOW_SLEEP")];
   const createHook = globalThis[Symbol.for("WORKFLOW_CREATE_HOOK")];
   const add = useStep("qjt_add");
   const id = useStep("qjt_id");
   const signal = useStep("qjt_signal");
   const setAttributes = (attrs) => globalThis[Symbol.for("WORKFLOW_SET_ATTRIBUTES")](
     Object.entries(attrs).map(([key, value]) => ({ key, value })), {});
   const lock = (key, options) => globalThis[Symbol.for("WORKFLOW_LOCK")](key, options);
   const rateLimit = (options) => globalThis[Symbol.for("WORKFLOW_RATE_LIMIT")](options);`,
  {
    sequence: `async function sequence(n) {
      let sum = 0;
      for (let i = 0; i < n; i++) sum = await add(sum, i);
      return sum;
    }`,
    sleeps: `async function sleeps() {
      const a = await add(1, 2);
      await sleep(5);
      const b = await add(a, 3);
      await Promise.all([sleep(1), sleep(2)]);
      return b;
    }`,
    random: `async function random() {
      const values = [Math.random(), Math.random()];
      return [await id(values), crypto.randomUUID().length];
    }`,
    hooks: `async function hooks(token) {
      const hook = createHook({ token });
      const seen = [];
      for await (const payload of hook) {
        seen.push(payload);
        if (seen.length === 2) break;
      }
      return seen;
    }`,
    hookDisposed: `async function hookDisposed(token) {
      const hook = createHook({ token });
      await id(1);
      hook.dispose();
      return id(2);
    }`,
    aborts: `async function aborts() {
      const controller = new AbortController();
      const before = await signal(controller.signal);
      controller.abort('stop');
      const after = await signal(controller.signal);
      return [before, after, controller.signal.aborted, controller.signal.reason];
    }`,
    attributes: `async function attributes() {
      await setAttributes({ stage: 'one' });
      const v = await id(1);
      await setAttributes({ stage: 'two', count: String(v) });
      return v;
    }`,
    locks: `async function locks() {
      const held = await lock('qjt-key', { concurrency: 1, leaseTtlMs: 60000 });
      const v = await id(true);
      await held.release?.();
      return v;
    }`,
    rates: `async function rates() {
      await rateLimit({ key: 'qjt-rate', limit: 5, periodMs: 60000 });
      return id('rated');
    }`,
    throws: `async function throws() {
      await id(1);
      throw new TypeError('the workflow threw');
    }`,
  }
);

/**
 * Step latency telemetry the core records as on node:vm, where the JavaScript
 * orchestrator records less: `retained` on a first inline step, and the
 * optimizations and counts of steps after hook calls.
 */
const TELEMETRY = ['optimizations', 'eventCount', 'stepCount'];

describe('the native core runs QuickJS runs as the JavaScript orchestrator does', () => {
  beforeAll(() => {
    process.env.WORKFLOW_VM = 'quickjs';
  });
  afterAll(() => {
    delete process.env.WORKFLOW_VM;
  });
  afterEach(cleanup);

  for (const [name, args] of [
    ['sequence', [3]],
    ['sleeps', []],
    ['random', []],
    ['aborts', []],
    ['attributes', []],
    ['locks', []],
    ['rates', []],
    ['throws', []],
  ] as const) {
    it(name, async () => {
      const { js, native } = await runBoth(CODE, name, [...args], {
        timeout: 15_000,
      });
      expectSameRun(js, native, TELEMETRY);
    });
  }

  it('hooks', async () => {
    const token = `qjt-${runUlid()}`;
    const { js, native } = await runBoth(CODE, 'hooks', [token], {
      timeout: 15_000,
      drive: async (world) => {
        await waitForHook(world as any, token);
        await resumeHook(token, { n: 1 });
        await resumeHook(token, { n: 2 });
      },
    });
    expectSameRun(js, native, TELEMETRY);
  });

  it('hookDisposed', async () => {
    const token = `qjt-${runUlid()}`;
    const { js, native } = await runBoth(CODE, 'hookDisposed', [token], {
      timeout: 15_000,
    });
    expectSameRun(js, native, TELEMETRY);
  });
});
