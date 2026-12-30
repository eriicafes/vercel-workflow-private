import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { runtimeLogger } from '../../logger.js';
import { hydrateStepArguments } from '../../serialization.js';
import {
  eventsOf,
  registerWorkflow,
  setupOrchestratorRun,
} from '../../test-support/orchestrator-harness.js';
import {
  CHILD_RUN_COMPLETION_CONTEXT_KEY,
  childRunCompletionToken,
} from '../child-run-completion.js';
import { getWorld, setWorld } from '../world.js';

vi.mock('@vercel/functions', () => ({ waitUntil: vi.fn() }));

beforeEach(() => {
  vi.stubEnv('WORKFLOW_ORCHESTRATOR_POLL_INTERVAL_MS', '0');
});
afterEach(() => {
  vi.unstubAllEnvs();
  vi.restoreAllMocks();
  setWorld(undefined);
});

const PARENT_RUN_ID = 'wrun_parent';

/**
 * A spec 9 run that finishes resumes its parent's completion hook after its
 * terminal write, like the spec 8 engine
 * (`terminal-child-run-completion.test.ts`): the parent reads the child once
 * after registering the hook, so a resume that landed first and found no hook
 * could leave the parent waiting until its safety-net check.
 */
describe.each([
  'node',
  'quickjs',
] as const)('spec 9 terminal writes resume the parent completion hook (%s engine)', (engine) => {
  async function finish(body: string) {
    const { world, runId } = await setupOrchestratorRun(
      `async function workflow() { ${body} }${registerWorkflow()}`,
      [],
      {},
      engine
    );
    const child = await getWorld();
    const run = await child.runs.get(runId);
    Object.assign(run.executionContext!, {
      [CHILD_RUN_COMPLETION_CONTEXT_KEY]: PARENT_RUN_ID,
    });
    const parent = { ...run, runId: PARENT_RUN_ID, executionContext: {} };
    const hook = {
      runId: PARENT_RUN_ID,
      hookId: 'hook_completion',
      token: childRunCompletionToken(PARENT_RUN_ID),
      ownerId: 'owner',
      projectId: 'project',
      environment: 'test',
      createdAt: new Date(),
      specVersion: run.specVersion,
      isWebhook: false,
      isSystem: true,
    };

    // The resumes the parent was sent, and how many terminal events were in
    // the child's log at each.
    const resumes: { hookId: string; payload: unknown }[] = [];
    const terminalAtResume: number[] = [];
    let parentWakes = 0;
    const lookups: string[] = [];
    setWorld({
      ...child,
      runs: {
        ...child.runs,
        get: async (id: string, params?: object) =>
          id === PARENT_RUN_ID ? parent : child.runs.get(id, params as never),
      },
      hooks: {
        ...child.hooks,
        getByToken: async (token: string) => {
          lookups.push(token);
          return hook;
        },
      },
      events: {
        ...child.events,
        create: async (id: string, data: any, params?: any) => {
          if (id !== PARENT_RUN_ID) {
            return child.events.create(id, data, params);
          }
          expect(data.eventType).toBe('hook_received');
          terminalAtResume.push(
            eventsOf(world, 'run_completed').length +
              eventsOf(world, 'run_failed').length
          );
          resumes.push({
            hookId: data.correlationId,
            payload: await hydrateStepArguments(
              data.eventData.payload,
              PARENT_RUN_ID,
              undefined
            ),
          });
          return { event: { ...data, runId: id, createdAt: new Date() } };
        },
      },
      queue: async (name: string, message: any, opts?: any) => {
        if (message.runId !== PARENT_RUN_ID) {
          return child.queue(name as never, message, opts);
        }
        parentWakes++;
        return { messageId: 'msg_parent' };
      },
    } as unknown as typeof child);

    for (let i = 0; i < 20 && world.held.length > 0; i++) {
      await world.deliver(world.held[0]!);
    }
    expect(new Set(lookups)).toEqual(new Set([hook.token]));
    return { runId, hook, resumes, terminalAtResume, parentWakes };
  }

  it('after run_completed', async () => {
    const { runId, hook, resumes, terminalAtResume, parentWakes } =
      await finish(`return 'done';`);

    expect(resumes).toEqual([
      { hookId: hook.hookId, payload: { runId, status: 'completed' } },
    ]);
    expect(terminalAtResume).toEqual([1]);
    expect(parentWakes).toBe(1);
  });

  it('after run_failed', async () => {
    vi.spyOn(runtimeLogger, 'error').mockImplementation(() => {});
    const { runId, hook, resumes, terminalAtResume, parentWakes } =
      await finish(`throw new Error('child failed');`);

    expect(resumes).toEqual([
      { hookId: hook.hookId, payload: { runId, status: 'failed' } },
    ]);
    expect(terminalAtResume).toEqual([1]);
    expect(parentWakes).toBe(1);
  });
});
