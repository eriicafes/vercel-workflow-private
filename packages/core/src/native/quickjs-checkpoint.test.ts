/**
 * QuickJS snapshots between the JavaScript orchestrator and the native core: a
 * run whose deliveries alternate between the two resumes each time from the
 * snapshot the other stored, both ways, and writes the log a run on the
 * JavaScript orchestrator alone writes.
 */

import { RetryableError } from '@workflow/errors';
import type { SnapshotMetadata, WorkflowRun, World } from '@workflow/world';
import { ulid } from 'ulid';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { runtimeLogger } from '../logger.js';
import { registerStepFunction } from '../private.js';
import { __resetSnapshotLatchesForTests } from '../runtime/quickjs-delivery-shared.js';
import { __resetParkedQuickJSCacheForTests } from '../runtime/spec9/quickjs-parked-cache.js';
import * as background from '../runtime/wait-until.js';
import { setWorld } from '../runtime/world.js';
import { workflowEntrypoint } from '../runtime.js';
import { deriveRunPayloadKeys } from '../serialization/encryption.js';
import {
  dehydrateStepReturnValue,
  dehydrateWorkflowArguments,
  hydrateWorkflowReturnValue,
} from '../serialization.js';
import { AppendOnlyWorld } from '../test-support/append-only-world.js';
import {
  dataOf,
  eventsOf,
  ORCHESTRATOR_QUEUE,
  registerWorkflow,
} from '../test-support/orchestrator-harness.js';
import { comparable, type Impl } from './test-harness.js';

vi.mock('@vercel/functions', () => ({ waitUntil: vi.fn() }));

registerStepFunction('qcp_step', async (label: string) => `ok:${label}`);
registerStepFunction(
  'qcp_flaky',
  Object.assign(
    async () => {
      throw new RetryableError('always fails', { retryAfter: 0 });
    },
    { maxRetries: 1 }
  )
);

/** A hook loop whose every turn runs a step out of its retries. */
const EXHAUSTING_LOOP = `
  const flaky = globalThis[Symbol.for("WORKFLOW_USE_STEP")]("qcp_flaky");
  const createHook = globalThis[Symbol.for("WORKFLOW_CREATE_HOOK")];
  async function workflow(prefix, turns) {
    const hook = createHook({ token: "qcp-token" });
    let failures = 0;
    for (let t = 0; t < turns; t++) {
      await hook;
      try { await flaky(); } catch { failures++; }
    }
    return failures;
  }${registerWorkflow()}`;

/** Steps, then a hook it reads `turns` payloads of, a step after each. */
const HOOK_LOOP = `
  const step = globalThis[Symbol.for("WORKFLOW_USE_STEP")]("qcp_step");
  const createHook = globalThis[Symbol.for("WORKFLOW_CREATE_HOOK")];
  async function workflow(prefix, turns) {
    for (let i = 0; i < prefix; i++) await step("prefix-" + i);
    const hook = createHook({ token: "qcp-token" });
    const received = [];
    for (let t = 0; t < turns; t++) {
      const message = await hook;
      received.push(await step("turn-" + t + ":" + message));
    }
    return received;
  }${registerWorkflow()}`;

/** How long the sleep loop sleeps: past the delivery that creates it. */
const SLEEP_MS = 300;

/** Steps, then sleeps, a step after each. */
const SLEEP_LOOP = `const SLEEP_MS = ${SLEEP_MS};
  const step = globalThis[Symbol.for("WORKFLOW_USE_STEP")]("qcp_step");
  const sleep = globalThis[Symbol.for("WORKFLOW_SLEEP")];
  async function workflow(prefix, turns) {
    for (let i = 0; i < prefix; i++) await step("prefix-" + i);
    const done = [];
    for (let t = 0; t < turns; t++) {
      await sleep(SLEEP_MS);
      done.push(await step("after-" + t));
    }
    return done;
  }${registerWorkflow()}`;

const RESTORED = 'QuickJS runtime: restored VM snapshot';

/** Event data that holds payloads, sealed with a random nonce when the
 * run is encrypted. */
const PAYLOADS = ['input', 'result', 'output', 'payload', 'error', 'metadata'];

beforeEach(() => {
  __resetSnapshotLatchesForTests();
  __resetParkedQuickJSCacheForTests();
  vi.stubEnv('WORKFLOW_ORCHESTRATOR_LINGER_MS', '0');
  vi.stubEnv('WORKFLOW_ORCHESTRATOR_WAIT_LINGER_MS', '0');
});

afterEach(() => {
  vi.restoreAllMocks();
  vi.unstubAllEnvs();
  setWorld(undefined);
});

/**
 * Runs `code` with `args`, each delivery on the implementation `impls`
 * names in turn (the last one for the rest), feeding the run a hook
 * payload, or the wake of its sleep, between deliveries. Returns the log,
 * the result, the snapshots stored, and the implementation each delivery
 * restored the heap on.
 */
async function alternate(
  code: string,
  args: unknown[],
  impls: Impl[],
  options: {
    runId: string;
    encrypted: boolean;
    turns: number;
    /** Deliver the messages a delivery leaves, such as a step's retry,
     * on the same side before the next turn. */
    drain?: boolean;
  }
) {
  const { runId, encrypted, turns, drain } = options;
  if (!encrypted) vi.stubEnv('WORKFLOW_SNAPSHOT_ALLOW_UNENCRYPTED', '1');
  const key = encrypted ? new Uint8Array(32).fill(7) : undefined;
  const runKeys = key ? await deriveRunPayloadKeys(key) : undefined;
  const pending: Promise<unknown>[] = [];
  vi.spyOn(background, 'safeWaitUntil').mockImplementation((promise) => {
    pending.push(Promise.resolve(promise).catch(() => {}));
  });
  const saved: SnapshotMetadata[] = [];
  let loads = 0;
  let stored: { data: Uint8Array; metadata: SnapshotMetadata } | null = null;
  const backing = new AppendOnlyWorld();
  const world: World = {
    ...backing.asWorld(),
    ...(key && { getEncryptionKeyForRun: async () => key }),
    experimental_snapshots: {
      async save(_runId, data, metadata) {
        saved.push(metadata);
        stored = { data, metadata };
      },
      async load() {
        loads++;
        return stored;
      },
      async delete() {
        stored = null;
      },
    },
  };
  backing.seedRun({
    runId,
    workflowName: 'workflow',
    deploymentId: 'dpl_test',
    status: 'pending',
    executionContext: { workflowVm: 'quickjs', snapshotThreshold: 1 },
    input: await dehydrateWorkflowArguments(args, runId, runKeys, []),
    createdAt: new Date(),
    updatedAt: new Date(),
  } as unknown as WorkflowRun);
  setWorld(world);
  await workflowEntrypoint(code)(new Request('https://example.test'));
  const info = vi.spyOn(runtimeLogger, 'info');
  const restoredOn: Impl[] = [];
  const deliver = async (index: number, message: Record<string, unknown>) => {
    const impl = impls[Math.min(index, impls.length - 1)];
    vi.stubEnv('WORKFLOW_NATIVE', impl === 'native' ? '1' : '0');
    const before = info.mock.calls.length;
    await backing.deliver(
      backing.enqueue(ORCHESTRATOR_QUEUE, {
        runId,
        requestedAt: new Date(),
        ...message,
      })
    );
    await Promise.all(pending.splice(0));
    for (let left = 20; drain && backing.held.length > 0 && left > 0; left--) {
      await backing.deliver(backing.held[0]);
      await Promise.all(pending.splice(0));
    }
    if (
      info.mock.calls
        .slice(before)
        .some(([message]) => String(message).includes(RESTORED))
    )
      restoredOn.push(impl);
  };
  await deliver(0, {});
  for (let turn = 0; turn < turns; turn++) {
    const hook = eventsOf(backing, 'hook_created')[0];
    if (hook) {
      const event = await backing.appendOutOfBand({
        runId,
        eventType: 'hook_received',
        correlationId: hook.correlationId,
        eventData: {
          token: 'qcp-token',
          payload: await dehydrateStepReturnValue(`m${turn}`, runId, runKeys),
        },
      });
      await deliver(turn + 1, { wakeEventId: event.eventId });
    } else {
      // The sleep's timer: its wait is due by now.
      await new Promise((resolve) => setTimeout(resolve, SLEEP_MS + 20));
      const wait = eventsOf(backing, 'wait_created').at(-1);
      await deliver(turn + 1, {
        waitContinuation: { correlationId: wait?.correlationId, attempt: 0 },
      });
    }
  }
  const completed = eventsOf(backing, 'run_completed')[0];
  const output = dataOf(completed)?.output;
  return {
    events: backing.events,
    result:
      output === undefined
        ? undefined
        : await hydrateWorkflowReturnValue(
            output as Uint8Array,
            runId,
            runKeys,
            []
          ),
    saved,
    stored,
    restoredOn,
    loads,
  };
}

describe.each([
  ['unencrypted, stored', false, false],
  ['encrypted, stored', true, false],
  ['unencrypted, parked', false, true],
  ['unencrypted, parked live', false, 'live'],
] as const)('QuickJS snapshots between the orchestrator and the core (%s)', (_label, encrypted, parked) => {
  beforeEach(() => {
    // Without parking, every resume reads the stored snapshot. Parked,
    // it takes the heap the other side parked in this process's cache.
    if (!parked) vi.stubEnv('WORKFLOW_QUICKJS_PARKED_CACHE_MAX_BYTES', '0');
    else vi.stubEnv('WORKFLOW_QUICKJS_PARKED_CACHE_MIN_EVENTS', '0');
    if (parked === 'live') vi.stubEnv('WORKFLOW_QUICKJS_LIVE_PARKING', '1');
  });

  it.each([
    ['hook', HOOK_LOOP],
    ['sleep', SLEEP_LOOP],
  ])('alternates deliveries of a %s loop, resuming from the other side’s snapshot', async (_kind, code) => {
    const turns = 4;
    const runId = `wrun_${ulid()}`;
    const args = [2, turns];
    const js = await alternate(code, args, ['js'], {
      runId,
      encrypted,
      turns,
    });
    expect(js.restoredOn).toEqual(Array(turns).fill('js'));
    for (const impls of [
      // The JavaScript orchestrator stores, the core resumes, and so on.
      ['js', 'native', 'js', 'native', 'js'],
      // The core stores, the JavaScript orchestrator resumes, and so on.
      ['native', 'js', 'native', 'js', 'native'],
    ] as Impl[][]) {
      const mixed = await alternate(code, args, impls, {
        runId,
        encrypted,
        turns,
      });
      // Each delivery after the first resumed from the snapshot the
      // previous one, on the other side, stored.
      expect(mixed.restoredOn).toEqual(impls.slice(1));
      expect(mixed.saved.length).toBeGreaterThan(0);
      // Both sides read the stored snapshot as often: parked, only the
      // first delivery's probe does.
      expect(mixed.loads).toBe(js.loads);
      expect(js.loads).toBe(parked ? 1 : turns + 1);
      expect(mixed.result).toEqual(js.result);
      const varying = ['optimizations', ...(encrypted ? PAYLOADS : [])];
      expect(comparable(mixed.events, varying)).toEqual(
        comparable(js.events, varying)
      );
      // The snapshot each side stores names the same position.
      expect(mixed.saved.map((m) => m.eventCount)).toEqual(
        js.saved.map((m) => m.eventCount)
      );
    }
  });
});

describe.each([
  ['parked', false],
  ['parked live', true],
] as const)('a QuickJS run restored from a %s heap', (_label, live) => {
  beforeEach(() => {
    vi.stubEnv('WORKFLOW_QUICKJS_PARKED_CACHE_MIN_EVENTS', '0');
    if (live) vi.stubEnv('WORKFLOW_QUICKJS_LIVE_PARKING', '1');
    vi.stubEnv('WORKFLOW_RETRY_EXHAUSTION_WARNING_THRESHOLD', '3');
  });

  it('counts the retry exhaustions before the heap, which carries their scan', async () => {
    const turns = 4;
    // The delivery each run's retry-exhaustion warning is logged on, with
    // what it counted.
    const warned = async (impls: Impl[]) => {
      const warn = vi.spyOn(console, 'warn');
      const runId = `wrun_${ulid()}`;
      const run = await alternate(EXHAUSTING_LOOP, [0, turns], impls, {
        runId,
        encrypted: false,
        turns,
        drain: true,
      });
      const warnings = warn.mock.calls
        .map(([line]) => String(line))
        .filter(
          (line) => line.includes(runId) && line.includes('out of retries')
        )
        .map((line) => line.replaceAll(runId, 'RUN'));
      warn.mockRestore();
      return { result: run.result, warnings, restoredOn: run.restoredOn };
    };
    const js = await warned(['js']);
    expect(js.result).toBe(turns);
    expect(js.restoredOn.length).toBeGreaterThanOrEqual(turns);
    expect(js.warnings).toHaveLength(1);
    for (const impls of [
      ['native'],
      ['js', 'native', 'js', 'native', 'js'],
      ['native', 'js', 'native', 'js', 'native'],
    ] as Impl[][]) {
      const run = await warned(impls);
      // Restored on each side the run's deliveries ran on.
      expect(new Set(run.restoredOn)).toEqual(new Set(impls));
      // The JavaScript orchestrator and the native core each log a run's
      // warning once per process, so a run whose deliveries alternate in one
      // process logs it on each side.
      expect(
        { ...run, warnings: [...new Set(run.warnings)] },
        impls.join()
      ).toEqual({ ...js, restoredOn: run.restoredOn });
    }
  });
});
