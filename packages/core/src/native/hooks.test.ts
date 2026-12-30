/**
 * Hooks on the native core match the JavaScript orchestrator on the Local
 * World.
 */
import { afterEach, describe, it, vi } from 'vitest';
import { resumeHook } from '../runtime/resume-hook.js';
import { start } from '../runtime/start.js';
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

registerStep('nhk_echo', async (v: unknown) => v);

const CODE = bundle(
  `const createHook = globalThis[Symbol.for("WORKFLOW_CREATE_HOOK")];
   const echo = globalThis[Symbol.for("WORKFLOW_USE_STEP")]("nhk_echo");`,
  {
    // Takes payloads by async iteration until one says stop.
    iterate: `async function iterate(token) {
      const hook = createHook({ token, metadata: { kind: 'orders' } });
      const payloads = [];
      for await (const payload of hook) {
        payloads.push(payload);
        if (payload.stop) break;
      }
      hook.dispose();
      const seen = [];
      for (const payload of payloads) seen.push(await echo(payload.n));
      return seen;
    }`,
    // A token the run already holds: the hook rejects with HookConflictError.
    conflict: `async function conflict(token) {
      const held = createHook({ token });
      await held.getConflict();
      const hook = createHook({ token });
      try {
        const run = await hook.getConflict();
        if (run === null) return 'no conflict';
        await hook;
        return 'received';
      } catch (error) {
        return error.name;
      }
    }`,
    // A start hook opened after a gate: payloads resumed before it opens
    // are taken in order.
    started: `async function started(token) {
      {
        const gate = createHook({ token: token + '-gate' });
        await gate;
        gate.dispose();
      }
      const hook = createHook({ token });
      const payloads = [];
      for await (const payload of hook) {
        payloads.push(payload.n);
        if (payload.stop) break;
      }
      return payloads;
    }`,
    // Options the JavaScript orchestrator refuses before it creates the hook.
    invalid: `async function invalid() {
      const errors = [];
      for (const options of [{ token: '' }, { experimental_force: true }, { isWebhook: true, experimental_force: true, token: 't' }]) {
        try { createHook(options); errors.push('created'); } catch (error) { errors.push(error.name + ': ' + error.message); }
      }
      return errors;
    }`,
    // `using` disposes the hook at the end of its block.
    disposed: `async function disposed(token) {
      {
        const hook = createHook({ token });
        await hook.getConflict();
        hook.dispose();
      }
      return 'done';
    }`,
  }
);

async function resumeAll(token: string, payloads: unknown[]) {
  for (const payload of payloads) await resumeHook(token, payload);
}

describe('the native core runs hooks as the JavaScript orchestrator does', () => {
  afterEach(cleanup);

  it('payloads by async iteration', async () => {
    const token = `tok-${runUlid()}`;
    const { js, native } = await runBoth(CODE, 'iterate', [token], {
      drive: async (world) => {
        await waitForHook(world as any, token);
        await resumeAll(token, [{ n: 1 }, { n: 2 }, { n: 3, stop: true }]);
      },
    });
    expectSameRun(js, native);
  });

  it('refused options', async () => {
    const { js, native } = await runBoth(CODE, 'invalid', []);
    expectSameRun(js, native);
  });

  it('a hook disposed after its creation', async () => {
    const token = `tok-${runUlid()}`;
    const { js, native } = await runBoth(CODE, 'disposed', [token]);
    expectSameRun(js, native);
  });

  it('a start hook with payloads resumed before it opens', async () => {
    const token = `tok-${runUlid()}`;
    const { js, native } = await runBoth(CODE, 'started', [token], {
      start: async () => {
        const run = await start({ workflowId: 'started' } as any, [token], {
          hook: { token },
        } as any);
        return run;
      },
      drive: async (world) => {
        await waitForHook(world as any, `${token}-gate`);
        await resumeAll(token, [{ n: 1 }, { n: 2, stop: true }]);
        await resumeHook(`${token}-gate`, {});
      },
    });
    expectSameRun(js, native);
  });

  it('a token the run already holds', async () => {
    const token = `tok-${runUlid()}`;
    const { js, native } = await runBoth(CODE, 'conflict', [token]);
    expectSameRun(js, native);
  });
});
