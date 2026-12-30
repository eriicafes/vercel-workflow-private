/**
 * Runs a workflow on the Local World with the JavaScript orchestrator and with
 * the native core, under the same run ID, and returns each run's result and
 * event log, so a test can check the native core against the JavaScript
 * orchestrator event for event.
 */
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { Event, World } from '@workflow/world';
import { createWorld, type LocalWorld } from '@workflow/world-local';
import { monotonicFactory } from 'ulid';
import { expect, vi } from 'vitest';
import { start } from '../runtime/start.js';
import { setWorld } from '../runtime/world.js';
import { workflowEntrypoint } from '../runtime.js';
import { hydrateStepError } from '../serialization.js';

export type Impl = 'js' | 'native';

export interface RunOutcome {
  impl: Impl;
  runId: string;
  status: string;
  /** The run's return value, or its error's name and message. */
  value?: unknown;
  error?: { name?: string; message?: string };
  events: Event[];
  world: LocalWorld;
}

export interface RunOptions {
  /** Called once the run started, while it runs: resumes hooks and the like. */
  drive?: (world: LocalWorld, runId: string) => Promise<void>;
  /** Changes the World before the run starts. */
  prepare?: (world: LocalWorld) => void;
  /** Starts the run, in place of `start()` of the bundle's workflow. */
  start?: () => Promise<{ runId: string; returnValue: Promise<unknown> }>;
  /** The run's ULID, the same for both implementations. */
  ulid?: string;
  timeout?: number;
}

// per-copy-ok: test state of the module's own runs.
const dirs: string[] = [];
// per-copy-ok: test state of the module's own runs.
const worlds: LocalWorld[] = [];

/** Closes the Worlds and removes the data directories of earlier runs. */
export async function cleanup(): Promise<void> {
  setWorld(undefined);
  for (const world of worlds.splice(0)) await world.close?.();
  for (const dir of dirs.splice(0))
    await rm(dir, { recursive: true, force: true, maxRetries: 10 });
}

const nextUlid = monotonicFactory();

/** A new run ULID, which both implementations' runs share. */
export function runUlid(): string {
  return nextUlid();
}

/** Runs `workflowName` once with `impl`. */
export async function runOn(
  impl: Impl,
  code: string,
  workflowName: string,
  args: unknown[],
  options: RunOptions = {}
): Promise<RunOutcome> {
  process.env.WORKFLOW_NATIVE = impl === 'native' ? '1' : '0';
  const dataDir = await mkdtemp(join(tmpdir(), `wf-native-${impl}-`));
  dirs.push(dataDir);
  const world = createWorld({ dataDir, recoverActiveRuns: false });
  worlds.push(world);
  const ulid = options.ulid ?? runUlid();
  (world as any).createRunId = () => ulid;
  options.prepare?.(world);
  world.registerHandler('__wkf_workflow_', workflowEntrypoint(code));
  setWorld(world as unknown as World);
  await world.start?.();
  try {
    const run = options.start
      ? await options.start()
      : await start({ workflowId: workflowName } as any, args);
    const driving = options.drive?.(world, run.runId);
    let value: unknown;
    let error: RunOutcome['error'];
    try {
      value = await withTimeout(
        run.returnValue as Promise<unknown>,
        options.timeout ?? 30_000
      );
    } catch (e: any) {
      error = { name: e?.cause?.name ?? e?.name, message: e?.message };
    }
    await driving;
    const status = (await world.runs.get(run.runId)).status;
    const events = await allEvents(world, run.runId);
    return { impl, runId: run.runId, status, value, error, events, world };
  } finally {
    delete process.env.WORKFLOW_NATIVE;
  }
}

/**
 * Runs `workflowName` with the JavaScript orchestrator and with the native
 * core, under one run ID.
 */
export async function runBoth(
  code: string,
  workflowName: string,
  args: unknown[],
  options: RunOptions = {}
): Promise<{ js: RunOutcome; native: RunOutcome }> {
  const ulid = options.ulid ?? runUlid();
  const js = await runOn('js', code, workflowName, args, {
    ...options,
    ulid,
  });
  setWorld(undefined);
  const native = await runOn('native', code, workflowName, args, {
    ...options,
    ulid,
  });
  return { js, native };
}

export async function allEvents(world: World, runId: string) {
  const events: Event[] = [];
  let cursor: string | undefined;
  do {
    const page = await world.events.list({
      runId,
      pagination: { sortOrder: 'asc', cursor },
      resolveData: 'all',
    });
    for (const event of page.data as any[]) {
      // Errors carry stacks, which differ between the runtimes' frames:
      // they compare as what they revive to, without stacks.
      const error = event.eventData?.error;
      if (error instanceof Uint8Array) {
        event.eventData = {
          ...event.eventData,
          error: await hydrateStepError(error, runId, undefined, globalThis)
            .then(withoutStacks)
            .catch((e) => `<unreadable: ${e}>`),
        };
      }
      events.push(event);
    }
    cursor = page.hasMore ? (page.cursor ?? undefined) : undefined;
  } while (cursor);
  return events;
}

/**
 * The parts of an event both implementations write the same: its type,
 * correlation ID, spec version and data. The World's own IDs and times, and
 * the IDs of the messages that wrote them, differ between runs.
 */
export function comparable(events: Event[], known: string[] = []) {
  return events.map((event: any) => {
    const data = { ...(event.eventData ?? {}) };
    for (const key of [...VARYING_DATA_KEYS, ...known]) delete data[key];
    // Times the World and the host's clock decide differ between runs.
    for (const [key, value] of Object.entries(data))
      if (value instanceof Date) data[key] = '<date>';
    return {
      eventType: event.eventType,
      correlationId: event.correlationId,
      specVersion: event.specVersion,
      eventData: data,
    };
  });
}

/** Data keys that hold message IDs, World times or host details. */
const VARYING_DATA_KEYS = [
  'creatorMessageId',
  'executionContext',
  'messageId',
  'ownerMessageId',
  'requestedAt',
  'startedAt',
  'completedAt',
  // Step latency telemetry, in milliseconds as measured.
  'ttfs',
  'stso',
  'rsfs',
  'finalSchedulingReplay',
];

/**
 * Checks the native core wrote the JavaScript orchestrator's events and ended
 * the same way.
 */
/**
 * Checks the native core's run against the JavaScript orchestrator's. `known`
 * names event data keys whose difference is known and reported, which the check
 * leaves out.
 */
export function expectSameRun(
  js: RunOutcome,
  native: RunOutcome,
  known: string[] = []
): void {
  if (process.env.NATIVE_TEST_LOG === '1')
    console.log(
      JSON.stringify(
        { status: js.status, value: js.value, error: js.error },
        null,
        1
      ),
      comparable(js.events).map((e: any) => e.eventType)
    );
  expect(native.status).toBe(js.status);
  expect(native.value).toEqual(js.value);
  expect(native.error).toEqual(js.error);
  expect(comparable(native.events, known)).toEqual(
    comparable(js.events, known)
  );
}

/** Waits for a hook with `token` to exist on `world`. */
export async function waitForHook(world: World, token: string) {
  await vi.waitFor(
    async () => {
      await world.hooks.getByToken(token);
    },
    { timeout: 20_000, interval: 20 }
  );
}

function withTimeout<T>(promise: Promise<T>, ms: number): Promise<T> {
  let timer: NodeJS.Timeout;
  return Promise.race([
    promise,
    new Promise<never>((_, reject) => {
      timer = setTimeout(
        () => reject(new Error(`harness: no result in ${ms}ms`)),
        ms
      );
    }),
  ]).finally(() => clearTimeout(timer));
}

/** Registers a step function in the host's step map under `name`. */
export function registerStep(
  name: string,
  fn: (...args: any[]) => unknown,
  maxRetries?: number
): void {
  const symbols = globalThis as any;
  const key = Symbol.for('@workflow/core//registeredSteps');
  symbols[key] ??= new Map();
  const step: any = fn;
  step.stepId = name;
  if (maxRetries !== undefined) step.maxRetries = maxRetries;
  symbols[key].set(name, step);
}

/** Workflow bundle code registering `workflows` by name. */
export function bundle(prelude: string, workflows: Record<string, string>) {
  return `${prelude}
if (!globalThis.__private_workflows) globalThis.__private_workflows = new Map();
${Object.entries(workflows)
  .map(
    ([name, body]) =>
      `globalThis.__private_workflows.set(${JSON.stringify(name)}, ${body});`
  )
  .join('\n')}`;
}

/** A revived value with its errors as plain objects without stacks. */
function withoutStacks(value: unknown, seen = new Set<unknown>()): unknown {
  if (typeof value !== 'object' || value === null || seen.has(value))
    return value;
  seen.add(value);
  if (value instanceof Error) {
    const out: Record<string, unknown> = {
      name: value.name,
      message: value.message,
    };
    for (const [key, v] of Object.entries(value))
      if (key !== 'stack') out[key] = withoutStacks(v, seen);
    if (value.cause !== undefined) out.cause = withoutStacks(value.cause, seen);
    return out;
  }
  if (Array.isArray(value)) return value.map((v) => withoutStacks(v, seen));
  if (value instanceof Uint8Array || value instanceof Date) return value;
  return Object.fromEntries(
    Object.entries(value).map(([k, v]) => [
      k,
      k === 'stack' ? '<stack>' : withoutStacks(v, seen),
    ])
  );
}
