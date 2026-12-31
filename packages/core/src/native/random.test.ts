/**
 * `Math.random` on the native core draws the values the JavaScript
 * orchestrator's does, interleaved with everything else the run's seed gives.
 */
import seedrandom from 'seedrandom';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { resumeHook } from '../runtime/resume-hook.js';
import { RunRandom } from './random.js';
import {
  bundle,
  cleanup,
  expectSameRun,
  registerStep,
  runBoth,
  waitForHook,
} from './test-harness.js';

vi.mock('@vercel/functions', () => ({ waitUntil: vi.fn() }));

registerStep('nrt_id', async (v: unknown) => v);

const CODE = bundle(
  `const id = globalThis[Symbol.for("WORKFLOW_USE_STEP")]("nrt_id");
   const createHook = globalThis[Symbol.for("WORKFLOW_CREATE_HOOK")];
   const sleep = globalThis[Symbol.for("WORKFLOW_SLEEP")];
   const draw = (n) => Array.from({ length: n }, () => Math.random());
   const atLoad = draw(2);`,
  {
    mixed: `async function mixed() {
      const seen = [atLoad, draw(3)];
      seen.push(await id(draw(2)), draw(2), crypto.randomUUID(), draw(2));
      seen.push([...crypto.getRandomValues(new Uint8Array(5))], draw(1));
      const hook = createHook();
      seen.push(hook.token, draw(3));
      const other = createHook();
      seen.push(other.token, draw(1), crypto.randomUUID());
      new AbortController();
      seen.push(draw(2));
      await sleep(1);
      seen.push(draw(2), await Promise.all([id(Math.random()), id(Math.random())]));
      return [...seen, draw(1)];
    }`,
    many: `async function many() {
      let sum = 0;
      for (let i = 0; i < 70_000; i++) sum += Math.random();
      const token = createHook().token;
      return [await id(sum), token, Math.random()];
    }`,
    past: `async function past() {
      const bytes = crypto.getRandomValues(new Uint8Array(5000));
      return [bytes[4999], draw(3), await id(draw(2)), draw(3), crypto.randomUUID()];
    }`,
    woken: `async function woken(token) {
      const seen = [draw(2)];
      const hook = createHook({ token });
      for await (const payload of hook) {
        seen.push(payload, draw(2), await id(Math.random()), createHook().token);
        if (payload === 2) return seen;
      }
    }`,
  }
);

describe('Math.random on the native core', () => {
  afterEach(cleanup);

  for (const name of ['mixed', 'many', 'past']) {
    it(`draws the JavaScript orchestrator's values: ${name}`, async () => {
      const { js, native } = await runBoth(CODE, name, []);
      expect(js.status).toBe('completed');
      expectSameRun(js, native);
    });
  }

  it('draws the same values when later deliveries replay the run', async () => {
    vi.stubEnv('WORKFLOW_ORCHESTRATOR_HOOK_LINGER_MS', '0');
    const { js, native } = await runBoth(CODE, 'woken', ['nrt-woken'], {
      drive: async (world) => {
        await waitForHook(world, 'nrt-woken');
        await resumeHook('nrt-woken', 1);
        await new Promise((resolve) => setTimeout(resolve, 300));
        await resumeHook('nrt-woken', 2);
      },
    });
    vi.unstubAllEnvs();
    expect(js.status).toBe('completed');
    expect(native.value).toEqual(js.value);
  });

  /** A core whose generator starts from `seed`. */
  const core = (seed: string) => {
    const stream = seedrandom(seed);
    const send = vi.fn((command: any) => {
      const values = Array.from({ length: command.count }, () => stream());
      return command.type === 'random' ? { values } : {};
    });
    return { stream, send };
  };

  it('calls the core only as commands need it', () => {
    const { stream, send } = core('a');
    const random = new RunRandom(seedrandom('a'), send);
    const expected = seedrandom('a');
    for (let i = 0; i < 1000; i++) expect(random.next()).toBe(expected());
    expect(send).not.toHaveBeenCalled();
    random.settle();
    // A command that draws 34 values, as a hook's token does.
    for (let i = 0; i < 34; i++) expect(stream()).toBe(expected());
    for (let i = 0; i < 1000; i++) expect(random.next()).toBe(expected());
    expect(send).toHaveBeenCalledTimes(2);
  });

  it('takes every value from the core once it cannot find its position', () => {
    const { send } = core('a');
    const random = new RunRandom(seedrandom('b'), send);
    const expected = seedrandom('a');
    random.settle();
    for (let i = 0; i < 5; i++) expect(random.next()).toBe(expected());
    expect(send).toHaveBeenCalledTimes(5);
  });
});
