/**
 * Sleeps due together are completed in one `createBatch` on a World that
 * orders a batch at outcomes. Whatever the World answers, the run ends as it
 * does on a World that takes one write at a time: each case runs on both.
 */
import {
  EntityConflictError,
  InBandSupersededError,
  RunExpiredError,
  ThrottleError,
  WorkflowWorldError,
} from '@workflow/errors';
import {
  type Event,
  eventIdToSlot,
  SPEC_VERSION_RATE_LIMITS,
} from '@workflow/world';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { registerStepFunction } from '../../private.js';
import { workflowEntrypoint } from '../../runtime.js';
import { dehydrateStepReturnValue } from '../../serialization.js';
import type { AppendOnlyWorld } from '../../test-support/append-only-world.js';
import {
  dataOf,
  eventsOf,
  ORCHESTRATOR_QUEUE,
  registerWorkflow,
  runResult,
  setupOrchestratorRun,
} from '../../test-support/orchestrator-harness.js';
import { MAX_IN_BAND_CREATION_BATCH_EVENTS } from '../constants.js';
import { setWorld } from '../world.js';

vi.mock('@vercel/functions', () => ({ waitUntil: vi.fn() }));

registerStepFunction('due_sleeps_step', async (n: number) => n);

type WorldOptions = NonNullable<Parameters<typeof setupOrchestratorRun>[2]>;

const HOUR_MS = 60 * 60_000;
const TOKEN = 'due-sleeps-hook';

const header = `const sleep = globalThis[Symbol.for("WORKFLOW_SLEEP")];
  const createHook = globalThis[Symbol.for("WORKFLOW_CREATE_HOOK")];
  const rateLimit = globalThis[Symbol.for("WORKFLOW_RATE_LIMIT")];
  const step = globalThis[Symbol.for("WORKFLOW_USE_STEP")]("due_sleeps_step");`;

/** `n` sleeps at once; returns the order they resolved in. */
const sleeps = `${header}
  async function workflow(n) {
    const order = [];
    await Promise.all(Array.from({ length: n }, (_, i) =>
      sleep("1h").then(() => { order.push(i); })));
    return order;
  }${registerWorkflow()}`;

/** Three sleeps beside a hook; returns the order everything resolved in. */
const sleepsAndHook = `${header}
  async function workflow() {
    const order = [];
    const hook = createHook({ token: ${JSON.stringify(TOKEN)} });
    await Promise.all([
      hook.then(() => { order.push("hook"); }),
      ...[0, 1, 2].map((i) => sleep("1h").then(() => { order.push(i); })),
    ]);
    return order;
  }${registerWorkflow()}`;

/** Two sleeps, a rate limit call that waits, then two more sleeps. */
const sleepsAroundRateLimit = `${header}
  async function workflow() {
    const limit = () => rateLimit({ key: "k", limit: 1, period: "1h" });
    const first = [sleep("2h"), sleep("2h")];
    await step(1);
    await limit();
    const waiting = limit();
    await step(2);
    await Promise.all([...first, waiting, sleep("2h"), sleep("2h")]);
    return "done";
  }${registerWorkflow()}`;

const completions = (world: AppendOnlyWorld) =>
  eventsOf(world, 'wait_completed');
const completionBatches = (world: AppendOnlyWorld) =>
  world.batches
    .filter((types) => types.includes('wait_completed'))
    .map((types) => types.length);
const range = (n: number) => Array.from({ length: n }, (_, i) => i);

/** The log as `[type, which wait]`, comparable between two runs. */
const shapeOf = (world: AppendOnlyWorld) => {
  const waits = eventsOf(world, 'wait_created').map((e) => e.correlationId);
  return world.events.map((event) => {
    const wait = waits.indexOf(event.correlationId);
    return wait === -1
      ? event.eventType
      : [event.eventType, wait, Object.keys(dataOf(event) ?? {}).sort()];
  });
};

/** Runs `code` until it sleeps, then moves the clock past every sleep. */
async function sleeping(
  code: string,
  args: unknown[],
  options: WorldOptions = {}
) {
  const setup = await setupOrchestratorRun(code, args, options);
  await setup.world.deliver(setup.start);
  vi.setSystemTime(Date.now() + 2 * HOUR_MS);
  return setup;
}

/** A plain wake of the run, with whatever else its message carries. */
const wake = (world: AppendOnlyWorld, runId: string, extra = {}) =>
  world.enqueue(ORCHESTRATOR_QUEUE, {
    runId,
    runSpecVersion: world.asWorld().specVersion,
    ...extra,
  });

/** Delivers a wake and says how that delivery ended. */
async function endOf(world: AppendOnlyWorld, runId: string) {
  try {
    return { result: await world.deliver(wake(world, runId)) };
  } catch (error) {
    return { error: (error as Error).name };
  }
}

beforeEach(() => {
  vi.stubEnv('WORKFLOW_ORCHESTRATOR_POLL_INTERVAL_MS', '0');
  vi.stubEnv('WORKFLOW_ORCHESTRATOR_RATE_WAIT_MS', '0');
  vi.spyOn(console, 'warn').mockImplementation(() => undefined);
  vi.spyOn(console, 'error').mockImplementation(() => undefined);
  vi.useFakeTimers({ toFake: ['Date'] });
});
afterEach(() => {
  vi.useRealTimers();
  vi.restoreAllMocks();
  vi.unstubAllEnvs();
  setWorld(undefined);
});

describe('sleeps due together', () => {
  it.each([
    [2, [2]],
    [MAX_IN_BAND_CREATION_BATCH_EVENTS, [64]],
    [MAX_IN_BAND_CREATION_BATCH_EVENTS + 1, [64]],
    [130, [64, 64, 2]],
  ])('completes %i in batches of %j, leaving the log one write at a time leaves', async (n, batches) => {
    const batching = await sleeping(sleeps, [n]);
    const createdAtLeast = Date.now();
    await batching.world.runUntilIdle();
    expect(completionBatches(batching.world)).toEqual(batches);
    expect(await runResult(batching.world)).toEqual(range(n));
    for (const event of completions(batching.world)) {
      expect(+event.createdAt).toBeGreaterThanOrEqual(createdAtLeast);
    }

    const single = await sleeping(sleeps, [n], { noBatch: true });
    await single.world.runUntilIdle();
    expect(single.world.batches).toEqual([]);
    expect(await runResult(single.world)).toEqual(range(n));
    expect(shapeOf(batching.world)).toEqual(shapeOf(single.world));
  });

  it('completes a lone sleep with a single write', async () => {
    const { world } = await sleeping(sleeps, [1]);
    await world.runUntilIdle();
    expect(completionBatches(world)).toEqual([]);
    expect(await runResult(world)).toEqual([0]);
  });

  it('completes them one at a time on a World without the outcome barrier', async () => {
    const { world } = await sleeping(sleeps, [5], {
      batchOutcomeBarrier: false,
    });
    await world.runUntilIdle();
    expect(completionBatches(world)).toEqual([]);
    expect(await runResult(world)).toEqual(range(5));
  });

  it('completes only the sleeps `wakeUp()` named', async () => {
    const setup = await setupOrchestratorRun(sleeps, [5]);
    const { world, runId } = setup;
    await world.deliver(setup.start);
    const ids = eventsOf(world, 'wait_created').map((e) => e.correlationId);
    const named = [ids[1], ids[3], ids[4]];
    await world.deliver(wake(world, runId, { completeWaits: named }));
    expect(completionBatches(world)).toEqual([3]);
    expect(completions(world).map((e) => e.correlationId)).toEqual(named);
  });

  it('never batches across a rate limit call, and keeps the order of the due waits', async () => {
    const { world } = await sleeping(sleepsAroundRateLimit, [], {
      runSpecVersion: SPEC_VERSION_RATE_LIMITS,
      rateEventsInBatch: true,
    });
    await world.runUntilIdle();
    expect(await runResult(world)).toBe('done');
    const ends = world.events
      .map((e) => e.eventType)
      .filter((type) => type === 'wait_completed' || type === 'rate_acquired');
    // The first `rate_acquired` is the call that did not wait.
    expect(ends).toEqual([
      'rate_acquired',
      'wait_completed',
      'wait_completed',
      'rate_acquired',
      'wait_completed',
      'wait_completed',
    ]);
    expect(completionBatches(world)).toEqual([2, 2]);
  });

  it.each([
    { reportIncomplete: false },
    { reportIncomplete: true },
  ])('consumes what landed below the batch first (report incomplete: $reportIncomplete)', async ({
    reportIncomplete,
  }) => {
    for (const noBatch of [false, true]) {
      let world!: AppendOnlyWorld;
      let landed = false;
      const setup = await sleeping(sleepsAndHook, [], {
        noBatch,
        reportIncomplete,
        async beforeCreate(data) {
          if (data.eventType !== 'wait_completed' || landed) return;
          landed = true;
          const hook = eventsOf(world, 'hook_created')[0];
          world.appendOutOfBand({
            eventType: 'hook_received',
            correlationId: hook?.correlationId,
            eventData: {
              token: TOKEN,
              payload: await dehydrateStepReturnValue(
                {},
                hook?.runId as string,
                undefined
              ),
            },
          } as Partial<Event>);
        },
      });
      world = setup.world;
      await world.deliver(wake(world, setup.runId));
      expect(landed).toBe(true);
      expect(completionBatches(world)).toEqual(noBatch ? [] : [3]);
      expect(await runResult(world)).toEqual(['hook', 0, 1, 2]);
    }
  });

  it('stops at a cancellation that landed below the batch', async () => {
    for (const noBatch of [false, true]) {
      let world!: AppendOnlyWorld;
      let cancelled = false;
      const setup = await sleeping(sleeps, [3], {
        noBatch,
        beforeCreate(data) {
          if (data.eventType !== 'wait_completed' || cancelled) return;
          cancelled = true;
          world.appendOutOfBand({
            eventType: 'run_cancelled',
          } as Partial<Event>);
        },
      });
      world = setup.world;
      expect(await endOf(world, setup.runId)).toEqual({ result: undefined });
      expect(completions(world)).toHaveLength(3);
      expect(eventsOf(world, 'run_completed')).toHaveLength(0);
      expect(eventsOf(world, 'run_failed')).toHaveLength(0);
    }
  });
});

it('reports a divergence recovery on the first completion, written alone, and batches the rest', async () => {
  vi.useRealTimers();
  const code = `${header}
    async function workflow() {
      await Promise.all([
        createHook({ token: ${JSON.stringify(TOKEN)} }),
        ...[0, 1, 2].map(() => sleep("1500ms")),
      ]);
      return "done";
    }${registerWorkflow()}`;
  vi.stubEnv('WORKFLOW_ORCHESTRATOR_LINGER_MS', '0');
  const { world, runId, start } = await setupOrchestratorRun(code, [], {
    subscribe: true,
  });
  await world.deliver(start);
  expect(completions(world)).toHaveLength(0);
  vi.unstubAllEnvs();

  // The first load of the next delivery serves a hook no replay creates.
  const asWorld = world.asWorld();
  const list = asWorld.events.list.bind(asWorld.events);
  let corrupted = false;
  asWorld.events.list = async (params) => {
    const page = await list(params);
    if (params.pagination?.cursor || corrupted) return page;
    corrupted = true;
    return {
      ...page,
      data: page.data.map((event) =>
        event.eventType === 'hook_created'
          ? ({
              ...event,
              eventData: { ...dataOf(event), token: 'another-token' },
            } as Event)
          : event
      ),
    };
  };
  setWorld(asWorld);
  await workflowEntrypoint(code)(new Request('https://example.test'));
  // The recovered replay writes nothing until the sleeps come due.
  await world.deliver(wake(world, runId));

  expect(corrupted).toBe(true);
  expect(completions(world)).toHaveLength(3);
  expect(completionBatches(world)).toEqual([2]);
  const alone = world.creates.filter(
    (c) => c.params?.replayDivergenceCount !== undefined
  );
  expect(alone.map((c) => c.event.correlationId)).toEqual([
    eventsOf(world, 'wait_created')[0]?.correlationId,
  ]);
});

describe('sleeps due together, refused', () => {
  const N = 5;
  const REFUSED = 2;

  /**
   * Refuses the completion of the third sleep: as an item when it comes in a
   * batch, and with `error` when it is written alone, `singles` times.
   */
  async function refusing(
    noBatch: boolean,
    item: { status: 409 | 503; error: string },
    error: () => Error,
    singles: number
  ) {
    let world!: AppendOnlyWorld;
    let left = singles;
    const third = (data: { correlationId?: string; eventType: string }) =>
      data.eventType === 'wait_completed' &&
      data.correlationId ===
        eventsOf(world, 'wait_created')[REFUSED]?.correlationId;
    const setup = await sleeping(sleeps, [N], {
      noBatch,
      refuseBatched: (event) =>
        world && third(event as never)
          ? { ...item, message: 'refused' }
          : undefined,
      beforeCreate(data, _params, source) {
        if (!world || source?.batch || !third(data) || left === 0) return;
        left--;
        throw error();
      },
    });
    world = setup.world;
    const end = await endOf(world, setup.runId);
    const committed = completions(world).length;
    await world.runUntilIdle();
    return { world, end, committed };
  }

  it.each([
    ['a conflict', 409, () => new EntityConflictError('already completed')],
    ['a finished run', 409, () => new RunExpiredError('run is over')],
    ['a throttle', 503, () => new ThrottleError('slow down')],
    [
      'an unavailable World',
      503,
      () => new WorkflowWorldError('unavailable', { status: 503 }),
    ],
    [
      'the fence',
      409,
      () => new InBandSupersededError('a newer orchestrator wrote'),
    ],
  ] as const)('ends as single writes do when the third is refused for %s', async (_name, status, error) => {
    const item = { status, error: 'refused' };
    const batching = await refusing(false, item, error, 1);
    const single = await refusing(true, item, error, 1);
    expect(batching.world.batches.length).toBeGreaterThan(0);
    expect(batching.end).toEqual(single.end);
    expect(batching.committed).toBe(single.committed);
    expect(await runResult(batching.world)).toEqual(
      await runResult(single.world)
    );
    for (const type of ['wait_completed', 'run_completed', 'run_failed']) {
      expect(eventsOf(batching.world, type).length).toBe(
        eventsOf(single.world, type).length
      );
    }
  });

  it('writes a refused item and those behind it one at a time, once each', async () => {
    const { world, end } = await refusing(
      false,
      { status: 409, error: 'position-lost' },
      () => new Error('unused'),
      0
    );
    expect(end).toEqual({ result: undefined });
    expect(completionBatches(world)).toEqual([N]);
    expect(completions(world).map((e) => e.correlationId)).toEqual(
      eventsOf(world, 'wait_created').map((e) => e.correlationId)
    );
    // The positions of the refused items were sealed.
    expect(eventsOf(world, 'noop')).toHaveLength(N - REFUSED);
    expect(world.events.map((e) => eventIdToSlot(e.eventId))).toEqual(
      range(world.events.length).map((i) => i + 1)
    );
    expect(await runResult(world)).toEqual(range(N));
  });

  it('completes them one at a time on a World that takes no `wait_completed` in a batch', async () => {
    const n = 2 * MAX_IN_BAND_CREATION_BATCH_EVENTS;
    const { world } = await sleeping(sleeps, [n], {
      beforeCreate(data, _params, source) {
        if (source?.batch && data.eventType === 'wait_completed') {
          throw new WorkflowWorldError('not batchable', { status: 400 });
        }
      },
    });
    await world.runUntilIdle();
    // Asked once, then no more in that delivery.
    expect(completionBatches(world)).toEqual([64]);
    expect(completions(world)).toHaveLength(n);
    expect(await runResult(world)).toEqual(range(n));
  });

  it.each([
    [
      'the fence refuses it',
      'beforeCreate',
      () => new InBandSupersededError('a newer orchestrator wrote'),
    ],
    [
      'its answer is lost and it is not sent again',
      'afterCommit',
      () => new Error('connection reset'),
    ],
    [
      'its answer is lost and it is sent again',
      'afterCommit',
      () =>
        new WorkflowWorldError('connection reset', {
          code: 'TRANSPORT',
        }),
    ],
    [
      'it never reached the World and is sent again',
      'beforeCreate',
      () =>
        new WorkflowWorldError('connection reset', {
          code: 'TRANSPORT',
        }),
    ],
  ] as const)('ends as a single write does when %s', async (_name, when, error) => {
    const ends = [];
    for (const noBatch of [false, true]) {
      let armed = false;
      const failOnce = (types: string[]) => {
        if (!armed || !types.includes('wait_completed')) return;
        armed = false;
        throw error();
      };
      const { world, runId } = await sleeping(sleeps, [N], {
        noBatch,
        ...(when === 'beforeCreate'
          ? { beforeCreate: (data) => failOnce([data.eventType]) }
          : {
              afterCommit: (committed) =>
                failOnce(committed.map((e) => e.eventType)),
            }),
      });
      armed = true;
      ends.push(await endOf(world, runId));
      expect(armed).toBe(false);
      await world.runUntilIdle();
      // Whatever committed was not written again.
      expect(completions(world).map((e) => e.correlationId)).toEqual(
        eventsOf(world, 'wait_created').map((e) => e.correlationId)
      );
      expect(await runResult(world)).toEqual(range(N));
    }
    expect(ends[0]).toEqual(ends[1]);
  });

  it('writes only the rest when the connection drops with part of a batch committed', async () => {
    const { world, runId } = await sleeping(sleeps, [N]);
    const asWorld = world.asWorld();
    const createBatch = asWorld.events.createBatch?.bind(asWorld.events);
    let dropped = false;
    asWorld.events.createBatch = async (id, events, params) => {
      if (!createBatch) throw new Error('no createBatch');
      if (dropped) return createBatch(id, events, params);
      dropped = true;
      await createBatch(id, events.slice(0, REFUSED), params);
      throw new WorkflowWorldError('connection reset', { code: 'TRANSPORT' });
    };
    setWorld(asWorld);

    // Sent again under a count its own first attempt moved, so refused.
    expect(await endOf(world, runId)).toEqual({
      result: { timeoutSeconds: 1 },
    });
    expect(completions(world)).toHaveLength(REFUSED);
    await world.runUntilIdle();
    expect(completions(world).map((e) => e.correlationId)).toEqual(
      eventsOf(world, 'wait_created').map((e) => e.correlationId)
    );
    expect(await runResult(world)).toEqual(range(N));
  });
});
