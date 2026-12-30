/**
 * The app's lifecycle hooks run on the native core as on the JavaScript
 * orchestrator.
 */

import { RetryableError } from '@workflow/errors';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { registerLifecycleHooks } from '../runtime/lifecycle-hooks.js';
import {
  bundle,
  cleanup,
  expectSameRun,
  registerStep,
  runBoth,
  runOn,
  runUlid,
} from './test-harness.js';

vi.mock('@vercel/functions', () => ({ waitUntil: vi.fn() }));

registerStep('nlc_id', async (v: unknown) => v);
registerStep(
  'nlc_plain',
  async () => {
    throw new TypeError('plain');
  },
  0
);
registerStep(
  'nlc_far',
  async () => {
    throw new RetryableError('later', { retryAfter: '60d' });
  },
  2
);

const CODE = bundle(
  `const useStep = globalThis[Symbol.for("WORKFLOW_USE_STEP")];
   const id = useStep("nlc_id");`,
  {
    plain: `async function plain() { return useStep("nlc_plain")().catch((e) => e.message); }`,
    far: `async function far() { return useStep("nlc_far")().catch((e) => e.message.split(':')[0]); }`,
    missing: `async function missing() { return useStep("nlc_missing")().catch((e) => e.message); }`,
    succeeds: `async function succeeds() { return id('ok'); }`,
    fails: `async function fails() { await id(1); throw new TypeError('bad'); }`,
  }
);

describe('the native core calls lifecycle hooks as the JavaScript orchestrator does', () => {
  afterEach(cleanup);

  for (const name of ['succeeds', 'fails']) {
    it(name, async () => {
      const calls: unknown[] = [];
      const unregister = registerLifecycleHooks({
        onRunCompleted: ({ run, workflowName }) => {
          calls.push(['completed', run.runId, workflowName]);
        },
        onRunFailed: ({ run, workflowName, error }) => {
          calls.push([
            'failed',
            run.runId,
            workflowName,
            error.name,
            (error.cause as Error)?.name,
            (error.cause as Error)?.message,
            (error as any).errorCode,
          ]);
        },
      });
      try {
        const { js, native } = await runBoth(CODE, name, []);
        await vi.waitFor(() => expect(calls).toHaveLength(2));
        expectSameRun(js, native);
        expect(calls[1]).toEqual(calls[0]);
      } finally {
        unregister();
      }
    });
  }
});

describe("the native core logs a run's failure as the JavaScript orchestrator does", () => {
  afterEach(cleanup);
  afterEach(() => {
    delete process.env.WORKFLOW_VM;
  });

  for (const [vm, title] of [
    ['node', 'Error while running workflow'],
    ['quickjs', 'QuickJS runtime: workflow failed'],
  ]) {
    it(vm, async () => {
      if (vm === 'quickjs') process.env.WORKFLOW_VM = 'quickjs';
      const error = vi.spyOn(console, 'error').mockImplementation(() => {});
      const failures = (from: number) =>
        error.mock.calls
          .slice(from)
          .map((call) => String(call[0]))
          .filter((line) => line.startsWith(`[workflow-sdk] ${title}\n`))
          // The run's ID and the stack's paths differ between the runs.
          .map((line) =>
            line
              .replace(/wrun_\w+/g, 'wrun')
              .split('\n')
              .filter((row) => !/^\s+at /.test(row))
              .join('\n')
          );
      try {
        const { js, native } = await runBoth(CODE, 'fails', [], {
          start: undefined,
        });
        expect(native.status).toBe(js.status);
        const all = failures(0);
        expect(all).toHaveLength(2);
        expect(all[1]).toEqual(all[0]);
        expect(all[0]).toContain('bad');
      } finally {
        error.mockRestore();
      }
    });
  }
});

describe("the native core logs a step's failure as the JavaScript orchestrator does", () => {
  afterEach(cleanup);

  for (const [name, title] of [
    ['plain', 'Max retries reached, bubbling error to parent workflow'],
    ['far', 'Step retry would outlive its queue message, failing the step'],
    ['missing', 'Step function not registered, failing step'],
  ]) {
    it(name, async () => {
      const error = vi.spyOn(console, 'error').mockImplementation(() => {});
      try {
        const lines = () =>
          error.mock.calls.splice(0).map(([line]) =>
            String(line)
              .split('\n')
              .filter((row) => !/^\s+(at |… )/.test(row))
              .join('\n')
              // The time a retry is due differs between the runs.
              .replace(/\d{4}-\d\d-\d\dT[\d:.]+Z/g, '<date>')
          );
        const ulid = runUlid();
        const js = await runOn('js', CODE, name, [], { ulid });
        const logged = lines();
        const native = await runOn('native', CODE, name, [], { ulid });
        expect(native.value).toEqual(js.value);
        expect(logged).toHaveLength(1);
        expect(logged[0]).toContain(title);
        expect(lines()).toEqual(logged);
      } finally {
        error.mockRestore();
      }
    });
  }
});

describe('the native core warns of a limit it ignores as the JavaScript orchestrator does', () => {
  afterEach(cleanup);
  afterEach(() => vi.unstubAllEnvs());

  it('WORKFLOW_MAX_INLINE_STEPS', async () => {
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
    // Each value is warned of once per process.
    const warned = async (impl: 'js' | 'native', value: string) => {
      vi.stubEnv('WORKFLOW_MAX_INLINE_STEPS', value);
      await runOn(impl, CODE, 'succeeds', []);
      return warn.mock.calls
        .splice(0)
        .map(([line]) => String(line).replace(value, '<value>'));
    };
    try {
      const js = await warned('js', 'nine');
      expect(js).toHaveLength(1);
      expect(js[0]).toContain('WORKFLOW_MAX_INLINE_STEPS');
      expect(await warned('native', 'ten')).toEqual(js);
    } finally {
      warn.mockRestore();
    }
  });
});
