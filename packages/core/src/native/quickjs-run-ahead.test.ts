/**
 * Run-ahead on the QuickJS VM: the native core runs the run-ahead scenarios for
 * QuickJS runs as the JavaScript orchestrator does, on the append-only test
 * World.
 */
import type { Event, WorkflowRun } from '@workflow/world';
import { ulid } from 'ulid';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { runtimeLogger } from '../logger.js';
import { registerStepFunction } from '../private.js';
import { setWorld } from '../runtime/world.js';
import { workflowEntrypoint } from '../runtime.js';
import {
  dehydrateStepReturnValue,
  dehydrateWorkflowArguments,
} from '../serialization.js';
import { AppendOnlyWorld } from '../test-support/append-only-world.js';
import {
  dataOf,
  eventsOf,
  ORCHESTRATOR_QUEUE,
  registerWorkflow,
  runResult,
} from '../test-support/orchestrator-harness.js';

vi.mock('@vercel/functions', () => ({ waitUntil: vi.fn() }));

const STEPS = 6;

registerStepFunction('qra_inc', async (n: number) => n + 1);
registerStepFunction('qra_slow', async (n: number) => {
  await new Promise((resolve) => setTimeout(resolve, 400));
  return n + 1;
});

const step = `globalThis[Symbol.for("WORKFLOW_USE_STEP")]("qra_inc")`;

// An open hook nobody awaits until the loop is done.
const unobservedHook = `const inc = ${step};
  const createHook = globalThis[Symbol.for("WORKFLOW_CREATE_HOOK")];
  async function workflow(steps) {
    const hook = createHook({ token: "qra-unobserved-" + steps });
    let n = 0;
    for (let i = 0; i < steps; i++) n = await inc(n);
    return n;
  }${registerWorkflow()}`;

// A step that outlasts the inline window, then another.
const slowThenStep = `const slow = globalThis[Symbol.for("WORKFLOW_USE_STEP")]("qra_slow");
  const inc = ${step};
  async function workflow() {
    return inc(await slow(0));
  }${registerWorkflow()}`;

/** A run of `code` on the JavaScript orchestrator or the native core. */
async function runOn(
  impl: 'js' | 'native',
  code: string,
  args: unknown[],
  options: (
    world: () => AppendOnlyWorld,
    runId: string
  ) => ConstructorParameters<typeof AppendOnlyWorld>[0]
) {
  vi.stubEnv('WORKFLOW_NATIVE', impl === 'native' ? '1' : '0');
  const info = vi.spyOn(runtimeLogger, 'info');
  const runId = `wrun_${ulid()}`;
  let world: AppendOnlyWorld | undefined;
  world = new AppendOnlyWorld(options(() => world!, runId));
  world.seedRun({
    runId,
    workflowName: 'workflow',
    deploymentId: 'dpl_test',
    status: 'pending',
    executionContext: { workflowVm: 'quickjs' },
    input: await dehydrateWorkflowArguments(args, runId, undefined, []),
    createdAt: new Date(),
    updatedAt: new Date(),
  } as unknown as WorkflowRun);
  setWorld(world.asWorld());
  await workflowEntrypoint(code)(new Request('https://example.test'));
  world.enqueue(ORCHESTRATOR_QUEUE, { runId, requestedAt: new Date() });
  await world.runUntilIdle();
  const logs = info.mock.calls
    .filter(([message]) =>
      LOGGED.some((logged) => String(message).includes(logged))
    )
    .map(([message, fields]) => {
      const { workflowRunId: _, ...rest } = fields as Record<string, unknown>;
      return [message, rest];
    });
  info.mockRestore();
  return {
    result: await runResult(world),
    shape: shape(world.events),
    deliveries: world.deliveries.length,
    logs,
  };
}

/** The info logs compared. */
const LOGGED = ['continuing in place', 'Invocation deadline reached'];

/** The log as event types and step names. */
function shape(events: readonly Event[]): string[] {
  return events.map((event) => {
    const name = dataOf(event)?.stepName;
    return name ? `${event.eventType}:${String(name)}` : event.eventType;
  });
}

afterEach(() => {
  vi.unstubAllEnvs();
  setWorld(undefined);
});

describe('QuickJS run-ahead on the native core', () => {
  // A payload for a hook nobody waits on lands below an outcome the
  // workflow took ahead of its write: the live VM can't take back what it
  // consumed, so the delivery continues in place from a fresh load.
  it('restarts in place when another writer displaces an outcome taken ahead', async () => {
    vi.stubEnv('WORKFLOW_ALLOW_SPECULATIVE_DECISIONS', '1');
    const displace = (world: () => AppendOnlyWorld, runId: string) => {
      let outcomes = 0;
      return {
        async beforeCreate(data: { eventType: string }) {
          if (data.eventType !== 'step_completed' || ++outcomes !== 2) return;
          world().appendOutOfBand({
            eventType: 'hook_received',
            runId,
            correlationId: eventsOf(world(), 'hook_created')[0]?.correlationId,
            eventData: {
              token: `qra-unobserved-${STEPS}`,
              payload: await dehydrateStepReturnValue('late', runId, undefined),
            },
          } as unknown as Partial<Event>);
        },
      };
    };
    const js = await runOn('js', unobservedHook, [STEPS], displace);
    const native = await runOn('native', unobservedHook, [STEPS], displace);
    expect(native).toEqual(js);
  });

  // Past the inline window the delivery continues the run in the next one, as
  // the JavaScript orchestrator does (exit `quickjs-continue`).
  it('hands the run to the next delivery past the inline window', async () => {
    vi.stubEnv('WORKFLOW_V2_TIMEOUT_MS', '200');
    vi.stubEnv('WORKFLOW_INLINE_STEP_DEADLINE_MARGIN_MS', '0');
    const js = await runOn('js', slowThenStep, [], () => ({}));
    const native = await runOn('native', slowThenStep, [], () => ({}));
    expect(js.logs).toHaveLength(1);
    expect(native).toEqual(js);
  });
});
