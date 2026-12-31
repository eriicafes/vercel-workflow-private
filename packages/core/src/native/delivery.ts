/**
 * Queue deliveries driven by the Workflow SDK native core (`@eriicafes/workflow-native`).
 *
 * The core decides everything about a delivery: what it reads and writes, the
 * replay, the event log's rules, step messages, retries and the outcome. This
 * module is a host of the worker protocol (`spec/worker-protocol.md`): it
 * answers the core's World calls with the World, holds the delivery's workflow
 * in the node:vm sandbox between replays, runs step bodies, arms timers and
 * subscribes to the World's push of the run's events when the core asks.
 */
import { randomBytes } from 'node:crypto';
import { runInContext } from 'node:vm';
import type { LogRecord } from '@eriicafes/workflow-native';
import {
  decode,
  encode,
  Host,
  type Instance,
  InstancePool,
} from '@eriicafes/workflow-native';
import {
  callWorld,
  describeWorld,
  limits,
  optimizations,
} from '@eriicafes/workflow-native/world';
import type { Span } from '@opentelemetry/api';
import {
  FatalError,
  RetryableError,
  WorkflowRuntimeError,
  WorkflowWorldError,
} from '@workflow/errors';
import {
  createWorkflowBaseUrl,
  globalSingleton,
  stepDisplayName,
  withResolvers,
} from '@workflow/utils';
import {
  parseQueueName,
  type ValidQueueName,
  type WorkflowRun,
  type World,
} from '@workflow/world';
import { getCurrentNodeVersion } from '../capabilities.js';
import {
  aliasSerializationClass,
  getSerializationClass,
  RUN_CLASS_ID,
} from '../class-serialization.js';
import type { FlushableStreamState } from '../flushable-stream.js';
import { runtimeLogger, stepLogger } from '../logger.js';
import { getStepFunction } from '../private.js';
import { afterNativeRunEnded } from '../runtime/after-terminal-write.js';
import {
  getMaxEventsOverride,
  getMaxInlineSteps,
  getReplayTimeoutMs,
  isDynamicWorkflowsEnabled,
} from '../runtime/constants.js';
import { getMaxInlineDurationMs } from '../runtime/delivery.js';
import { getPortLazy } from '../runtime/get-port-lazy.js';
import { memoizeEncryptionKey } from '../runtime/helpers.js';
import type { RunInputActivity } from '../runtime/invocations.js';
import { getRepeatedStepWarningThreshold } from '../runtime/repeated-step-warning.js';
import { getRetryExhaustionWarningThreshold } from '../runtime/retry-exhaustion-warning.js';
import {
  consumedPositionOf,
  forgetConsumedPosition,
  recordConsumedPosition,
} from '../runtime/spec9/consumed-position.js';
import { OrchestratorSupersededError } from '../runtime/spec9/in-band-writer.js';
import {
  disableRunAheadFor,
  disableRunAheadLiveOrderFor,
  isRunAheadDisabledFor,
  isRunAheadLiveOrderDisabledFor,
} from '../runtime/spec9/run-ahead.js';
import {
  retryOutlivesMessage,
  stepMessageRetentionSeconds,
} from '../runtime/spec9/step-retention.js';
import { STEP_SINGLE_FLIGHT_REDELIVERY_SECONDS } from '../runtime/spec9/step-single-flight.js';
import { runSingleFlight } from '../runtime/step-single-flight.js';
import {
  excuseHandledStreamFailures,
  isClientDisconnectError,
  markStepBodyReturned,
  settleReleasedStepStreams,
} from '../runtime/step-streams.js';
import { safeWaitUntil } from '../runtime/wait-until.js';
import { loadNativeCore } from '../runtime/workflow-native-asset.js';
import { publishLocalAbort } from '../serialization/abort-local.js';
import { isCompressionDisabledByEnv } from '../serialization/compression.js';
import type { PayloadKey } from '../serialization/encryption.js';
import {
  decodeFormatPrefix,
  peekFormatPrefix,
} from '../serialization/format.js';
import {
  recoverStateContext,
  WorkflowStateRecoveryError,
} from '../serialization/state-recovery.js';
import {
  StateContext,
  stateContextForData,
} from '../serialization/state-refs.js';
import { SerializationFormat } from '../serialization/types.js';
import {
  cancelAbortReaders,
  dehydrateStepError,
  dehydrateStepReturnValue,
  hydrateStepArguments,
} from '../serialization.js';
import { contextStorage } from '../step/context-storage.js';
import {
  WORKFLOW_CLASS_REGISTRY,
  WORKFLOW_CREATE_HOOK,
  WORKFLOW_SLEEP,
  WORKFLOW_USE_STEP,
} from '../symbols.js';
import * as Attribute from '../telemetry/semantic-conventions.js';
import { recordStepExecutionDuration, trace } from '../telemetry.js';
import {
  dehydrateOrPlainCopy,
  getErrorMessage,
  getErrorStack,
  markThrownPromiseHandled,
  normalizeSyncError,
  normalizeUnknownError,
  promoteAbortErrorToFatal,
} from '../types.js';
import { version as coreVersion } from '../version.js';
import { createContext } from '../vm/index.js';
import { installSandboxGlobals } from '../workflow.js';
import { FrozenIdentities } from './frozen.js';
import {
  type QuickJSAssets,
  QuickJSCheckpoints,
} from './quickjs-checkpoint.js';
import { QuickJSWorkflow } from './quickjs-guest.js';
import { HeldWorkflow } from './workflow.js';

/**
 * Whether deliveries run on the native core. They do unless
 * `WORKFLOW_NATIVE=0` keeps the JavaScript orchestrator.
 */
export function isNativeCoreEnabled(): boolean {
  return process.env.WORKFLOW_NATIVE !== '0';
}

const DEBUG = process.env.NATIVE_DEBUG === '1';
// Bound at load, so a test that mocks the console still prints.
const debugLog = console.error.bind(console);
/** The most characters of a turn or its answers the debug output prints. */
const DEBUG_CHARS = Number(process.env.NATIVE_DEBUG_CHARS ?? 600);
function debug(next: any) {
  const brief = JSON.stringify(next, (_k, v) =>
    v instanceof Uint8Array ? `<${v.length}b>` : v
  );
  debugLog(
    '[native]',
    brief.length > DEBUG_CHARS ? `${brief.slice(0, DEBUG_CHARS)}...` : brief
  );
}

const DEFAULT_STEP_MAX_RETRIES = 3;
/**
 * The spec version of the run a message delivers, as the JavaScript
 * orchestrator routes it (`runtime/run-spec-routing.ts`): the one the message
 * carries, else the World's, which a run it creates is minted with.
 */
function runSpecVersion(message: any, world: World): number | undefined {
  return (
    message?.runInput?.specVersion ??
    message?.runContext?.specVersion ??
    message?.runSpecVersion ??
    world.specVersion
  );
}

/**
 * Calls the app's lifecycle hooks for the runs the delivery ended, as the
 * JavaScript orchestrator does after its terminal writes
 * (`runtime/after-terminal-write.ts`). Cancellation has none.
 */
function dispatchLifecycleHooks(world: World, ended: any[]): void {
  for (const run of ended) {
    if (run.status !== 'completed' && run.status !== 'failed') continue;
    const key =
      run.status === 'failed'
        ? memoizeEncryptionKey(world, run.runId)().catch(() => undefined)
        : Promise.resolve(undefined);
    void key.then((encryptionKey) =>
      afterNativeRunEnded(
        run.runId,
        run.workflowName,
        run.status,
        run.error,
        encryptionKey,
        run.errorCode
      )
    );
  }
}

// ---- Instances ----

/** Instances of the core's module, which the process's deliveries share. */
// per-copy-ok: a cache; a second copy of this module creates instances of
// its own, which hold no state between deliveries.
const instances = new InstancePool();

/** The descriptions of the process's Worlds and registries that deliveries
 * started on lately, by their JSON, which instances read once each. */
// per-copy-ok: a cache; a second copy of this module describes its own.
const hosts = new Map<string, Host>();
const MAX_HOSTS = 8;

function hostOf(description: ConstructorParameters<typeof Host>[0]): Host {
  const key = JSON.stringify(description);
  let host = hosts.get(key);
  if (host) return host;
  host = new Host(description);
  if (hosts.size === MAX_HOSTS) hosts.delete(hosts.keys().next().value!);
  hosts.set(key, host);
  return host;
}

// ---- The registry ----

// per-copy-ok: a cache of what a bundle registers, which a second copy of
// this module reads again.
const workflowNames = new Map<string, string[]>();

/**
 * The workflows a bundle registers, read by evaluating it once. A bundle
 * that throws as it loads registers the workflow of the delivery's queue,
 * whose run then fails with that error. So does any bundle on a runtime
 * without `node:vm`, such as Workers.
 */
function registeredWorkflows(
  workflowCode: string,
  queueName: string
): string[] {
  let names = workflowNames.get(workflowCode);
  if (!names) {
    try {
      const { context, globalThis: g } = createContext({
        seed: 'registry',
        fixedTimestamp: 0,
      });
      const stub = () => () => {
        throw new Error(
          'internal error: step called while listing the registry'
        );
      };
      // The bundle runs against the globals a workflow VM has, so a module
      // that subclasses one of them at its top level evaluates.
      installSandboxGlobals(g, stub as any);
      for (const symbol of [
        WORKFLOW_USE_STEP,
        WORKFLOW_CREATE_HOOK,
        WORKFLOW_SLEEP,
      ]) {
        (g as any)[symbol] = stub;
      }
      runInContext(workflowCode, context);
      names = [...((g as any).__private_workflows?.keys() ?? [])].sort();
    } catch {
      return [parseQueueName(queueName as ValidQueueName).id];
    }
    workflowNames.set(workflowCode, names);
  }
  return names;
}

/**
 * The limits the environment sets. Those whose readers in this package log
 * a value they ignore or clamp are read with them.
 */
function environmentLimits() {
  const maxEvents = getMaxEventsOverride();
  return {
    // Inherits from `process.env`, as copying it reads every variable.
    ...limits(
      Object.create(process.env, {
        WORKFLOW_REPEATED_STEP_WARNING_THRESHOLD: { value: undefined },
        WORKFLOW_RETRY_EXHAUSTION_WARNING_THRESHOLD: { value: undefined },
      })
    ),
    maxInlineSteps: getMaxInlineSteps(),
    replayTimeout: getReplayTimeoutMs(),
    ...(maxEvents !== undefined && { maxEvents }),
    repeatedStepWarningThreshold: getRepeatedStepWarningThreshold(),
    retryExhaustionWarningThreshold: getRetryExhaustionWarningThreshold(),
  };
}

function registry(workflowCode: string, queueName: string) {
  const steps = new Map(
    (globalThis as any)[Symbol.for('@workflow/core//registeredSteps')] as
      | Map<string, any>
      | undefined
  );
  for (const name of RUN_STEPS) {
    const step = steps.has(name) ? undefined : builtinStep(name);
    if (step) steps.set(name, step);
  }
  aliasRunClass();
  return {
    workflows: registeredWorkflows(workflowCode, queueName),
    steps: [...steps.entries()]
      .map(([name, fn]) => ({
        name,
        maxRetries: fn.maxRetries ?? DEFAULT_STEP_MAX_RETRIES,
      }))
      .sort((a, b) => (a.name < b.name ? -1 : 1)),
  };
}

// The `Run` steps and class under the IDs the core names them by: the IDs a
// build gives them when it takes `@workflow/core` from a package.
const RUN_MODULE = `@workflow/core/runtime/run@${coreVersion}`;
const RUN_STEPS = [
  `step//${RUN_MODULE}//Run#readReturnValue`,
  `step//${RUN_MODULE}//Run.readFinishedRunIds`,
];
const RUN_CLASS = `class//${RUN_MODULE}//Run`;

/**
 * One of the `Run` steps the core names, under the ID the build gave it. A
 * build that compiles `@workflow/core` from its source, such as a workspace
 * app, names its module by path (`./packages/core/dist/runtime/run`).
 */
function builtinStep(name: string): any {
  if (!RUN_STEPS.includes(name)) return undefined;
  const method = name.slice(name.lastIndexOf('//'));
  const steps = (globalThis as any)[
    Symbol.for('@workflow/core//registeredSteps')
  ] as Map<string, any> | undefined;
  for (const [id, step] of steps ?? []) {
    if (id.endsWith(method) && /\/runtime\/run(@[^/]*)?\/\/Run[#.]/.test(id))
      return step;
  }
  return undefined;
}

/** Registers the build's `Run` class under the ID the core names it by. */
function aliasRunClass(): void {
  if (getSerializationClass(RUN_CLASS, globalThis)) return;
  // biome-ignore lint/complexity/noBannedTypes: the registry holds class constructors
  const classes = (globalThis as any)[WORKFLOW_CLASS_REGISTRY] as
    | Map<string, Function>
    | undefined;
  for (const [id, cls] of classes ?? []) {
    if (/\/runtime\/run(@[^/]*)?\/\/Run$/.test(id) || id === RUN_CLASS_ID) {
      aliasSerializationClass(RUN_CLASS, cls);
      return;
    }
  }
}

// per-copy-ok: a cache of each World's deployment ID, which a second copy of
// this module reads again.
const deploymentIds = new WeakMap<object, Promise<string | undefined>>();

/**
 * The app's URL, which runs report in their metadata, as the JavaScript
 * orchestrator builds it (`workflow.ts`): the deployment's on Vercel, else the
 * local server's port.
 */
async function baseUrl(): Promise<string> {
  return createWorkflowBaseUrl(
    process.env.VERCEL_URL
      ? `https://${process.env.VERCEL_URL}`
      : `http://localhost:${(await getPortLazy()) ?? 3000}`
  );
}

// ---- The delivery ----

/**
 * The codec payloads are compressed with, as the JavaScript orchestrator's
 * writers read it from the environment: none with
 * `WORKFLOW_DISABLE_COMPRESSION=1`, gzip with
 * `WORKFLOW_COMPRESSION_CODEC=gzip`, and zstd otherwise, which the core writes
 * as gzip where this runtime has no zstd.
 */
function compressionCodec(): 'zstd' | 'gzip' | 'none' {
  if (isCompressionDisabledByEnv()) return 'none';
  return process.env.WORKFLOW_COMPRESSION_CODEC === 'gzip' ? 'gzip' : 'zstd';
}

/**
 * `world` with `getEncryptionKeyForRun` answered once per run: the World a
 * delivery reads run keys through. Every other member is `world`'s own.
 */
function withRunKeysReadOnce(world: World): World {
  const read = world.getEncryptionKeyForRun;
  if (typeof read !== 'function') return world;
  const keys = new Map<string, ReturnType<typeof read>>();
  const once: World = Object.create(world);
  once.getEncryptionKeyForRun = ((run: any, ...rest: any[]) => {
    const id = typeof run === 'string' ? run : run?.runId;
    let key = keys.get(id);
    if (!key) {
      key = read.call(world, run, ...rest);
      keys.set(id, key);
      // A failed read is read again.
      Promise.resolve(key).catch(() => keys.delete(id));
    }
    return key;
  }) as typeof read;
  return once;
}

/**
 * The World with its first `runs.get` of the run, without data, answered by the
 * run the delivery's routing read, as the JavaScript orchestrator takes its
 * `prefetchedRun`.
 */
function withPrefetchedRun(world: World, run: WorkflowRun | undefined): World {
  if (!run) return world;
  const get = world.runs.get;
  let prefetched: WorkflowRun | undefined = run;
  const runs = Object.create(world.runs);
  runs.get = ((id: string, params?: any) => {
    const taken = prefetched;
    prefetched = undefined;
    if (taken && id === taken.runId && params?.resolveData === 'none')
      return Promise.resolve(taken);
    return get.call(world.runs, id, params);
  }) as typeof get;
  const out: World = Object.create(world);
  (out as any).runs = runs;
  return out;
}

// What this process remembers of each World's runs between their deliveries, as
// the core hands it back (`RunMemory`), least recently used first. The run's
// consumed position is kept where both orchestrators keep it
// (`runtime/spec9/consumed-position.ts`).
// per-copy-ok: a second copy of this module only misses what the first
// remembered, which costs a delivery the counts it would have continued.
const memories = new WeakMap<object, Map<string, object>>();
/** The most runs the process remembers, as the core's `RunMemory` says. */
const MAX_REMEMBERED_RUNS = 10_000;

/** What the process remembers of the run, as the delivery's `memory`. */
function rememberedRun(world: World, runId: string): { memory?: object } {
  const runs = memories.get(world);
  const memory = runs?.get(runId);
  const position = consumedPositionOf(world, runId);
  if (runs && memory !== undefined) {
    runs.delete(runId);
    runs.set(runId, memory);
  }
  if (memory === undefined && position === undefined) return {};
  const { nextTimerAtMs, ...consumed } = position ?? {};
  return {
    memory: {
      ...memory,
      ...(position && {
        consumed: {
          ...consumed,
          ...(nextTimerAtMs !== undefined && {
            nextTimerAt: new Date(nextTimerAtMs),
          }),
        },
      }),
    },
  };
}

/** Keeps what the process remembers of the run from now on. */
function rememberRun(
  world: World,
  runId: string,
  { consumed, ...memory }: any
): void {
  if (consumed) {
    const { nextTimerAt, ...position } = consumed;
    recordConsumedPosition(world, runId, {
      ...position,
      ...(nextTimerAt !== undefined && { nextTimerAtMs: +nextTimerAt }),
    });
  } else {
    forgetConsumedPosition(world, runId);
  }
  let runs = memories.get(world);
  if (!runs) {
    runs = new Map();
    memories.set(world, runs);
  }
  runs.delete(runId);
  if (Object.keys(memory).length === 0) return;
  runs.set(runId, memory);
  if (runs.size > MAX_REMEMBERED_RUNS) runs.delete(runs.keys().next().value!);
}

export type NativeDeliveryResult = { timeoutSeconds: number } | undefined;

/**
 * Executes one queue delivery through the core: an orchestrator, a step, a
 * lock tick or a health check, which the core answers with the World's
 * declared spec version and capabilities (`describeWorld`). Resolves to the queue's answer: nothing to acknowledge, a
 * redelivery delay, or throws to retry.
 */
export async function runNativeDelivery(
  world: World,
  workflowCode: string,
  message: unknown,
  metadata: any,
  activity?: RunInputActivity,
  span?: Span,
  dynamic = false,
  assets?: QuickJSAssets,
  prefetchedRun?: WorkflowRun
): Promise<NativeDeliveryResult> {
  if (DEBUG)
    console.error(
      '[native] delivery',
      metadata.queueName,
      JSON.stringify(message).slice(0, 300)
    );
  let deploymentId = deploymentIds.get(world);
  if (deploymentId === undefined) {
    deploymentId = Promise.resolve((world as any).getDeploymentId?.());
    deploymentIds.set(world, deploymentId);
  }
  // The delivery reads each run's key once, as the JavaScript orchestrator
  // memoizes it per delivery: the core's `runs.getEncryptionKey`, the steps it
  // runs and the checkpoints it seals all read it through this World.
  const runtimeWorld = withPrefetchedRun(
    withRunKeysReadOnce(world),
    prefetchedRun
  );
  const instance = await instances.acquire(() =>
    loadNativeCore(assets?.loadAsset)
  );
  try {
    const nodeVersion = getCurrentNodeVersion();
    // The checkpoints of a run on the QuickJS VM, which an orchestrator
    // delivery restores, captures, parks and stores as the core decides.
    const runId = orchestratorRunId(message, metadata);
    const checkpoints =
      runId !== undefined
        ? new QuickJSCheckpoints(
            world,
            runId,
            workflowCode,
            assets,
            runtimeWorld
          )
        : undefined;
    const now = Date.now();
    const start = {
      protocolVersion: 0,
      message,
      meta: {
        queueName: metadata.queueName,
        messageId: String(metadata.messageId),
        attempt: metadata.attempt,
        deliveryCount: metadata.deliveryCount ?? metadata.attempt,
        createdAt: metadata.createdAt ? +metadata.createdAt : undefined,
        requestId: metadata.requestId,
        invocationStartedAt: metadata.invocationStartedAt,
      },
      now,
      runtimeDeadline: (await world.getRuntimeDeadline?.())?.getTime(),
      entropy: new Uint8Array(randomBytes(32)),
      deploymentId: await deploymentId,
      baseUrl: await baseUrl(),
      codec: compressionCodec(),
      // What a health check answers with: the Node.js version only on
      // Node.js, and the dynamic-workflow version only when enabled.
      ...(nodeVersion !== undefined && { nodeVersion }),
      dynamicWorkflows: isDynamicWorkflowsEnabled(),
      // The engines this host runs: node:vm, and the QuickJS VM, whose guest
      // the core drives (`sandboxReplay`). WORKFLOW_VM chooses the engine of a
      // run that records none.
      workflowVms: ['node', 'quickjs'],
      ...(process.env.WORKFLOW_VM !== undefined && {
        workflowVm: process.env.WORKFLOW_VM,
      }),
      // The inline window is the JavaScript orchestrator's:
      // `WORKFLOW_V2_TIMEOUT_MS`, else a tier of the function's deadline.
      limits: {
        ...environmentLimits(),
        maxInlineStepsDuration: await getMaxInlineDurationMs(world, now),
        // As `isRunAheadDisabledFor`: no run-ahead for a World that recorded an
        // outcome written ahead at another time.
        ...(isRunAheadDisabledFor(world) && { runAheadDepth: 0 }),
      },
      // Turbo and optimistic starts, as WORKFLOW_TURBO,
      // WORKFLOW_OPTIMISTIC_INLINE_START and
      // WORKFLOW_OPTIMISTIC_BACKGROUND_START set them.
      optimizations: optimizations(),
      // The core hands frozen values over with their identity, which
      // FrozenIdentities keeps as JavaScript object identity.
      frozenIdentity: true,
      // A core that supports it leaves the run's state records to the host's
      // StateContext instead, and says so where it hands a value over.
      stateRecords: true,
      awaitsRuns: true,
      ...(checkpoints && { quickjs: checkpoints.settings() }),
      ...(runId !== undefined && rememberedRun(world, runId)),
    };
    const host = hostOf({
      ...describeWorldForDelivery(world),
      registry: registry(workflowCode, metadata.queueName),
    });
    if (DEBUG) console.error('[native] start built');
    const delivery = new Delivery(
      runtimeWorld,
      workflowCode,
      instance,
      runSpecVersion(message, world),
      activity,
      span,
      dynamic,
      checkpoints
    );
    const done = await delivery.run(host, start);
    logRecords(done.logs);
    if (runId !== undefined && done.memory !== undefined)
      rememberRun(world, runId, done.memory);
    // As `checkConsumedThrough`: a World that answered a marked write without
    // its mark gets none again in this process.
    if (done.disableRunAheadLiveOrder) disableRunAheadLiveOrderFor(world);
    // As `disableRunAheadFor`: a World that recorded an outcome written ahead
    // at another time gets no run-ahead again in this process.
    if (done.disableRunAhead) disableRunAheadFor(world);
    // As the JavaScript orchestrator records why its delivery ended early, and
    // whether it handed the run on: the reason's prefix on the span (bounded
    // values), the whole reason in the debug log.
    if (done.exitReason !== undefined || done.handoff) {
      span?.setAttributes({
        ...(done.exitReason !== undefined
          ? Attribute.WorkflowDeliveryExitReason(
              done.exitReason.split(':', 1)[0]
            )
          : {}),
        ...Attribute.WorkflowDeliveryHandoff(done.handoff ?? false),
      });
      runtimeLogger.debug('Spec 9 delivery ended early', {
        workflowRunId: runId,
        exit: done.exitReason,
        handoff: done.handoff ?? false,
        deliveryCount: metadata.deliveryCount,
        attempt: metadata.attempt,
        messageId: metadata.messageId,
        requestId: metadata.requestId,
      });
    }
    if (done.attributes) span?.setAttributes(done.attributes);
    // As the JavaScript orchestrator records the time its delivery lingered, by
    // what for.
    if (done.lingered) {
      span?.setAttributes({
        ...Attribute.WorkflowLingerWaitMs(done.lingered.wait),
        ...Attribute.WorkflowLingerStepMs(done.lingered.step),
        ...Attribute.WorkflowLingerHookMs(done.lingered.hook),
      });
    }
    // As the JavaScript orchestrator records whether it took the turbo path.
    if (!(message as { stepId?: string }).stepId) {
      span?.setAttributes({
        ...Attribute.WorkflowTurbo(done.turbo ?? false),
        ...(done.turboSkippedMessageAgeMs === undefined
          ? {}
          : Attribute.WorkflowTurboSkippedMessageAgeMs(
              done.turboSkippedMessageAgeMs
            )),
      });
    }
    dispatchLifecycleHooks(runtimeWorld, done.runEnded ?? []);
    const outcome = done.outcome;
    if (outcome.type === 'ack') return undefined;
    if (outcome.type === 'redeliver')
      return { timeoutSeconds: outcome.after / 1000 };
    throw delivery.failedOn(outcome);
  } finally {
    instances.release(instance);
  }
}

class Delivery {
  private session: any;
  private workflow: HeldWorkflow | undefined;
  /** The run's workflow on the QuickJS VM, held for the delivery. */
  private sandboxed: QuickJSWorkflow | undefined;
  /** The host's own failure in running an action, which fails the delivery. */
  private broken: { error: unknown } | undefined;
  /** Answers of the delivery's actions, fed with the next feed. */
  private ready: any[] = [];
  private signal: (() => void) | undefined;
  /** Set once an in-band write failed for a reason no resend can fix. */
  private writerStopped = false;
  /** Whether the delivery runs its steps inline, being its run's own. */
  private inline = true;
  /** When the delivery's message was sent, as its queue reports it. */
  private messageCreatedAt: Date | undefined;
  private readonly stops: (() => void)[] = [];
  /** The reads of the run's log, by action ID, which the core may cancel. */
  private readonly reads = new Map<number, AbortController>();
  /** The errors the World threw, with the `WorldError`s the core got. */
  private readonly failedCalls: { thrown: unknown; err: any }[] = [];

  constructor(
    private readonly world: World,
    private readonly workflowCode: string,
    private readonly instance: Instance,
    private readonly specVersion: number | undefined,
    private readonly activity: RunInputActivity | undefined,
    private readonly span: Span | undefined,
    private readonly dynamic: boolean,
    private readonly checkpoints?: QuickJSCheckpoints
  ) {}

  /**
   * The error a delivery the core retries fails with: the error the World threw
   * when a World call failed, as the JavaScript orchestrator rethrows it, and
   * otherwise the core's message.
   */
  failedOn(outcome: { message: string; error?: any }): unknown {
    const { error } = outcome;
    if (error) {
      for (let i = this.failedCalls.length - 1; i >= 0; i--) {
        const { thrown, err } = this.failedCalls[i];
        if (
          err.message === error.message &&
          (err.sentinel ?? '') === (error.sentinel ?? '') &&
          err.code === error.code
        )
          return err.sentinel === 'in_band_superseded'
            ? new OrchestratorSupersededError(thrown)
            : thrown;
      }
    }
    // The core's own error: a read of the log that outlived its attempts.
    if (error?.sentinel === 'TIMEOUT')
      return new WorkflowWorldError(outcome.message, { code: 'TIMEOUT' });
    return new Error(outcome.message);
  }

  /** The signal of a read of the run's log, which `cancelCall` aborts. */
  private signalOf(action: any): AbortSignal | undefined {
    if (action.call.method !== 'events.list') return undefined;
    const controller = new AbortController();
    this.reads.set(action.id, controller);
    return controller.signal;
  }

  /** The run the delivery's workflow on QuickJS was booted for. */
  private sandboxRun: any;
  /** When the delivery began reading the checkpoint it restored from. */
  private checkpointLoadStart = performance.now();
  /** How the workflow was restored: its load and restore times, and the
   * events it was handed after the checkpoint. */
  private restoreTimes:
    | { loadMs: number; restoreMs: number; deltaEvents: number }
    | undefined;

  async run(host: Host, start: any): Promise<any> {
    this.inline = start.message?.stepId === undefined;
    const createdAt = start.meta?.createdAt;
    this.messageCreatedAt =
      createdAt === undefined ? undefined : new Date(createdAt);
    const [session, first] = this.instance.start(host, encode(start));
    this.session = session;
    let turn: any = decode(first);
    try {
      for (;;) {
        if (DEBUG) debug(turn);
        for (const action of turn.actions) {
          switch (action.type) {
            case 'done':
              for (const ended of action.runEnded ?? [])
                this.span?.setAttributes(
                  Attribute.WorkflowRunStatus(ended.status)
                );
              if (action.checkpoint?.telemetry)
                this.checkpointTelemetry(action.checkpoint.telemetry);
              if (action.checkpoint && this.checkpoints) {
                const sandboxed = this.sandboxed;
                const parked = await this.checkpoints.done(
                  action.checkpoint,
                  sandboxed?.session,
                  this.sandboxRun,
                  this.span
                );
                if (parked) sandboxed?.release();
              }
              return action;
            case 'loadCheckpoint':
              this.checkpointLoadStart = performance.now();
              if (!this.checkpoints)
                throw new WorkflowRuntimeError(
                  'internal error: checkpoint load without a run'
                );
              this.answer(
                this.checkpoints
                  .load(action.run)
                  .then((result) => ({ type: 'checkpointLoaded', result }))
              );
              break;
            case 'worldCall': {
              publishAbort(action.call);
              const call = callOnce(
                this.world,
                action,
                (thrown, err) => {
                  this.failedCalls.push({ thrown, err });
                  // As the JavaScript orchestrator's writer stops on a write's
                  // error that is no World error, so no body behind it starts.
                  // A background step's delivery has no writer.
                  if (
                    this.inline &&
                    action.call.method.startsWith('events.create') &&
                    err.code === 'internal' &&
                    err.status === undefined &&
                    !err.sentinel &&
                    !WorkflowWorldError.is(thrown)
                  )
                    this.writerStopped = true;
                },
                this.signalOf(action)
              );
              this.inFlight.add(call);
              this.answer(
                call.then((result) => {
                  this.inFlight.delete(call);
                  return { type: 'worldResult', id: action.id, result };
                })
              );
              break;
            }
            case 'replay':
              this.answer(
                this.replay(action.jobs).then((result) => ({
                  type: 'replayed',
                  result,
                }))
              );
              break;
            case 'sandboxReplay':
              this.answer(
                this.sandboxReplay(action).then((result) => ({
                  type: 'sandboxReplayed',
                  result,
                }))
              );
              break;
            case 'startStep': {
              const replayState = this.workflow?.state;
              void runStep(
                action,
                this.world,
                this.specVersion,
                action.awaitsRunStart ? this.runStarted.promise : undefined,
                () => this.writerStopped,
                this.inline,
                this.messageCreatedAt,
                (outcome, code) => this.stepDone(action.stepId, outcome, code),
                (input, key) => this.stepState(action, replayState, input, key)
              ).catch((error) => {
                this.broken ??= { error };
                this.signal?.();
              });
              break;
            }
            case 'timer': {
              // A timer past setTimeout's longest delay is armed again until
              // its time: the core takes a fired timer as its time reached.
              let timer: ReturnType<typeof setTimeout>;
              const arm = () => {
                const delay = Math.max(0, +action.at - Date.now());
                timer = setTimeout(
                  delay > MAX_TIMER_DELAY_MS
                    ? arm
                    : () => this.put({ type: 'fired', id: action.id }),
                  Math.min(delay, MAX_TIMER_DELAY_MS)
                );
              };
              arm();
              this.stops.push(() => clearTimeout(timer));
              break;
            }
            case 'cancelCall':
              this.reads.get(action.id)?.abort();
              break;
            case 'runStarted':
              this.runStarted.resolve();
              break;
            case 'log':
              logRecords(action.records);
              break;
            case 'watch':
              this.watch(action);
              break;
            default:
              throw new WorkflowRuntimeError(
                `internal error: unknown core action ${action.type}`
              );
          }
        }
        if (this.ready.length === 0 && !this.broken) {
          await new Promise<void>((resolve) => (this.signal = resolve));
          this.signal = undefined;
        }
        if (this.broken) throw this.broken.error;
        const answers = this.ready.splice(0);
        if (DEBUG) debug({ answers });
        turn = decode(session.feed(encode({ now: Date.now(), answers })));
        // The turn answering a step's StepDone carries the attributes the
        // core reports for it; the step's span ends once it is handled.
        for (const answer of answers)
          if (answer.type === 'stepDone') this.ending.push(answer.stepId);
        for (const stepId of this.ending.splice(0)) {
          const attributes = turn.actions.find(
            (action: any) =>
              action.type === 'stepAttributes' && action.stepId === stepId
          )?.attributes;
          this.stepAttributes.get(stepId)?.(attributes);
          this.stepAttributes.delete(stepId);
        }
        turn.actions = turn.actions.filter(
          (action: any) => action.type !== 'stepAttributes'
        );
      }
    } finally {
      for (const stop of this.stops) stop();
      this.runStarted.resolve();
      for (const resolve of this.stepAttributes.values()) resolve(undefined);
      this.workflow?.discard();
      this.sandboxed?.discard();
      session.free();
    }
  }

  /**
   * Feeds the answer to an action once it is ready. The delivery's actions
   * run side by side: the workflow replays while its writes are on the wire.
   */
  private answer(answer: Promise<any>): void {
    answer.then(
      (value) => this.put(value),
      (error) => {
        this.broken ??= { error };
        this.signal?.();
      }
    );
  }

  private put(answer: any): void {
    this.ready.push(answer);
    this.signal?.();
  }

  /** The World calls in flight. */
  private readonly inFlight = new Set<Promise<unknown>>();

  /**
   * The state an inline step's input refers to: that of the replay that wrote
   * it, or, for a sandboxed run, the guest's. A restored guest may lack it, and
   * a retry reads what the run's log holds.
   */
  private stepState(
    invocation: any,
    replayState: StateContext | undefined,
    input: Uint8Array,
    key: PayloadKey | undefined
  ): StateContext | undefined | Promise<StateContext | undefined> {
    if (invocation.attempt !== 1) return undefined;
    if (replayState) return replayState;
    return this.sandboxed?.stateFor(input, async () => {
      // An outcome written ahead must be in the log before it is read.
      while (this.inFlight.size > 0) {
        await Promise.all(this.inFlight);
        await new Promise((resolve) => setImmediate(resolve));
      }
      return recoverStateContext(invocation.run.runId, key, input);
    });
  }

  /**
   * Settles once the World answered the run's `run_started`, which the steps of
   * a turbo delivery that write to their run wait for, as on `runReadyBarrier`.
   */
  private readonly runStarted = withResolvers<void>();
  /** The steps whose StepDone the last feed brought. */
  private readonly ending: string[] = [];
  /** Hands each returned step's span the attributes the core reports. */
  private readonly stepAttributes = new Map<
    string,
    (attributes: Record<string, any> | undefined) => void
  >();

  /**
   * Feeds a step's outcome and what its code did, and resolves with the
   * attributes the core reports for the step in the turn that answers it.
   */
  private stepDone(
    stepId: string,
    outcome: any,
    { startedAt, wroteToRun }: StepCode
  ): Promise<Record<string, any> | undefined> {
    return new Promise((resolve) => {
      this.stepAttributes.set(stepId, resolve);
      this.put({
        type: 'stepDone',
        stepId,
        outcome,
        ...(startedAt === undefined ? {} : { codeStartedAt: startedAt }),
        ...(wroteToRun ? { wroteToRun } : {}),
      });
    });
  }

  /** Subscribes to the World's push of the run's events, when it has one. */
  private watch(action: any): void {
    this.watchActivity(action.runId);
    const subscribe = (this.world as any).events?.subscribe;
    if (typeof subscribe !== 'function') return;
    const failed = (message: string, error: unknown) => {
      runtimeLogger.debug(message, {
        workflowRunId: action.runId,
        error: error instanceof Error ? error.message : String(error),
      });
      this.put({ type: 'watched', live: false });
    };
    try {
      const unsubscribe = subscribe.call(
        (this.world as any).events,
        action.runId,
        Number(action.afterSlot),
        (event: any) => this.put({ type: 'events', events: [pushed(event)] }),
        {
          onError: (error: unknown) =>
            failed('Live event feed stopped; polling only', error),
        }
      );
      this.stops.push(unsubscribe);
    } catch (error) {
      failed('Live event feed unavailable; polling only', error);
    }
  }

  /**
   * Feeds the run's newest events whenever an invocation this process accepted
   * for the run lands (`runtime/invocations.ts`), as the JavaScript
   * orchestrator's live feed wakes on it: the core reads those it doesn't know.
   */
  private watchActivity(runId: string): void {
    const activity = this.activity;
    if (!activity) return;
    let stopped = false;
    this.stops.push(() => {
      stopped = true;
    });
    void (async () => {
      let seen = activity.revision;
      while (!stopped) {
        if (!(await activity.waitForActivity(seen, 1_000)) || stopped) continue;
        seen = activity.revision;
        try {
          const page = await this.world.events.list({
            runId,
            pagination: { sortOrder: 'desc', limit: 20 },
            resolveData: 'none',
          });
          const events = page.data.map(pushed).reverse();
          if (!stopped && events.length > 0)
            this.put({ type: 'events', events });
        } catch {
          // The core's own poll reads the log all the same.
        }
      }
    })();
  }

  private command(command: any): any {
    return decode(this.session.command(encode(command)));
  }

  private async sandboxReplay(action: any): Promise<any> {
    if (action.run) {
      // As the JavaScript orchestrator marks its workflow.execute span.
      this.span?.setAttributes({
        ...Attribute.WorkflowRunStatus('running'),
        ...(action.run.startedAt !== undefined &&
          Attribute.WorkflowStartedAt(+action.run.startedAt)),
        ...Attribute.WorkflowVm('quickjs'),
      });
      this.sandboxed?.discard();
      this.sandboxRun = action.run;
      const restore =
        action.restore !== undefined && action.restore !== null
          ? this.checkpoints?.restoreFrom(action.restore)
          : undefined;
      if (action.restore != null && !restore) {
        return { type: 'unrestored', reason: 'restore_failed' };
      }
      if (restore && this.checkpoints) this.checkpoints.restored = true;
      const bootStart = performance.now();
      const { workflow, result } = await QuickJSWorkflow.boot(
        this.workflowCode,
        action.run,
        action.events,
        this.world.capabilities,
        restore,
        this.checkpoints
      );
      this.sandboxed = workflow;
      // As the JavaScript orchestrator records its VM's startup on the
      // delivery's span.
      const phases = workflow?.session.phases;
      if (phases)
        this.span?.setAttributes({
          ...Attribute.QuickJSWasmCompileMs(phases.wasmCompileMs),
          ...Attribute.QuickJSBaseline(phases.baseline),
          ...Attribute.QuickJSBaselineMs(phases.baselineMs),
          ...Attribute.QuickJSVmBootMs(phases.vmBootMs),
          ...Attribute.QuickJSReplayMs(phases.replayMs),
          ...Attribute.QuickJSEventsReplayed(phases.eventsReplayed),
        });
      if (restore && result.type !== 'unrestored') {
        const loadMs = Math.round(bootStart - this.checkpointLoadStart);
        this.restoreTimes = {
          loadMs,
          restoreMs: Math.round(loadMs + performance.now() - bootStart),
          deltaEvents: action.events.length,
        };
        runtimeLogger.info('QuickJS runtime: restored VM snapshot', {
          workflowRunId: action.run.runId,
          deltaEvents: this.restoreTimes.deltaEvents,
          loadMs: this.restoreTimes.loadMs,
          restoreMs: this.restoreTimes.restoreMs,
          tailLoaded: action.tailLoad === true,
        });
      } else {
        this.restoreTimes = undefined;
      }
      return result;
    }
    if (!this.sandboxed)
      throw new WorkflowRuntimeError(
        'internal error: replay without a workflow'
      );
    const result = await this.sandboxed.continue(action.events);
    if (result.type === 'diverged') {
      this.sandboxed.discard();
      this.sandboxed = undefined;
    }
    return result;
  }

  /**
   * Records the run's checkpoints on the delivery's span, as the JavaScript
   * orchestrator records them.
   */
  private checkpointTelemetry(telemetry: any): void {
    const times = this.restoreTimes;
    const restored = telemetry.restored != null && times !== undefined;
    this.span?.setAttributes({
      ...Attribute.QuickJSSnapshotRestored(restored),
      ...(restored
        ? {
            ...Attribute.QuickJSSnapshotDeltaEvents(times.deltaEvents),
            ...Attribute.QuickJSSnapshotLoadMs(times.loadMs),
            ...Attribute.QuickJSSnapshotRestoreMs(times.restoreMs),
            ...Attribute.QuickJSSnapshotTailLoad(telemetry.tailLoad === true),
            ...Attribute.QuickJSSnapshotParked(telemetry.restored === 'parked'),
          }
        : {}),
      ...(telemetry.fallbackReason != null
        ? Attribute.QuickJSSnapshotFallbackReason(telemetry.fallbackReason)
        : {}),
    });
  }

  private async replay(jobs: any[]): Promise<any> {
    let rest = jobs;
    if (jobs[0]?.type === 'startWorkflow') {
      // As the JavaScript orchestrator marks its workflow.execute span.
      this.span?.setAttributes({
        ...Attribute.WorkflowRunStatus('running'),
        ...Attribute.WorkflowStartedAt(+jobs[0].run.startedAt),
        ...Attribute.WorkflowVm('node'),
      });
      this.workflow?.discard();
      this.workflow = await HeldWorkflow.start(
        this.workflowCode,
        jobs[0],
        (c) => this.command(c),
        (c) => decode(this.instance.pure(encode(c))),
        // The spec version the run was created with, as the core read it.
        jobs[0].run.specVersion || this.specVersion,
        this.dynamic
      );
      rest = jobs.slice(1);
    }
    const workflow = this.workflow;
    if (!workflow)
      throw new WorkflowRuntimeError(
        'internal error: replay without a workflow'
      );
    for (const job of rest) {
      // A workflow that returned takes no more, as the JavaScript
      // orchestrator's consumer stops.
      if (workflow.diverged || workflow.returned) break;
      await workflow.apply(job);
    }
    return workflow.result();
  }
}

/**
 * Hands an abort the core writes to its stream to the inline steps of this
 * process, which then don't depend on the World delivering the stream.
 */
function publishAbort(call: any): void {
  if (call.method !== 'streams.writeMulti') return;
  const { runId, name, chunks } = call.input;
  if (!name.endsWith('_system_abort') || chunks.length !== 1) return;
  // The packet without its length frame.
  publishLocalAbort(runId, name, chunks[0].subarray(4));
}

/** An event of the World's push as the core takes it: without its data. */
function pushed(event: any): any {
  return {
    eventId: event.eventId,
    eventType: event.eventType,
    correlationId: event.correlationId ?? '',
  };
}

/** Finds the state context a step input's records refer to. */
type StepState = (
  input: Uint8Array,
  key: PayloadKey | undefined
) => StateContext | undefined | Promise<StateContext | undefined>;

/** Whether a step's input refers to state a fresh context lacks. */
function needsRecovery(input: Uint8Array): boolean {
  return (
    peekFormatPrefix(input) === SerializationFormat.DEVALUE_V1 &&
    new StateContext().needsRecovery(decodeFormatPrefix(input).payload)
  );
}

/** What the code of a step attempt did, as its `stepDone` reports it. */
interface StepCode {
  /** When the step function was called. */
  startedAt?: number;
  /**
   * The step wrote to its own run (an abort, a hook resume), so the core writes
   * its outcome before the workflow takes it, as with `onOwnRunWrite`.
   */
  wroteToRun?: boolean;
}

/**
 * Runs one step attempt the core started in its `step.execute` span and reports
 * its outcome and when its code started. The span carries the step latency the
 * core measured for the attempt, as the JavaScript orchestrator sets it before
 * the step's code runs, and the time to resume of the hook resume it reports,
 * which the core answers the outcome with.
 */
async function runStep(
  invocation: any,
  world: World,
  specVersion: number | undefined,
  runReadyBarrier: Promise<void> | undefined,
  stopped: () => boolean,
  inline: boolean,
  messageCreatedAt: Date | undefined,
  report: (
    outcome: any,
    code: StepCode
  ) => Promise<Record<string, any> | undefined>,
  stateFor: StepState
): Promise<void> {
  const { run, stepId, stepName, latency } = invocation;
  return trace(
    `step.execute ${stepDisplayName(stepName)}`,
    {},
    async (span) => {
      span?.setAttributes({
        ...Attribute.StepName(stepName),
        ...Attribute.WorkflowName(run.workflowName),
        ...Attribute.WorkflowRunId(run.runId),
        ...Attribute.StepId(stepId),
        ...Attribute.StepAttempt(invocation.attempt),
        ...Attribute.StepMaxRetries(Math.max(invocation.maxAttempts - 1, 0)),
        ...Attribute.StepStatus('running'),
      });
      if (latency)
        span?.setAttributes({
          ...(latency.ttfs !== undefined
            ? Attribute.StepTtfsMs(latency.ttfs)
            : {}),
          ...(latency.stso !== undefined
            ? Attribute.StepStsoMs(latency.stso)
            : {}),
          ...(latency.rsfs !== undefined
            ? Attribute.StepRsfsMs(latency.rsfs)
            : {}),
          ...(latency.finalSchedulingReplay !== undefined
            ? Attribute.StepFinalSchedulingReplayMs(
                latency.finalSchedulingReplay
              )
            : {}),
          ...Attribute.StepLatencyOptimizations(latency.optimizations ?? []),
        });
      // How the step's start was written, as the core's latency names it.
      const optimizations: string[] = latency?.optimizations ?? [];
      span?.setAttributes(
        Attribute.StepStartStrategy(
          optimizations.includes('preclaimedStart')
            ? 'batch_preclaimed'
            : optimizations.includes('optimisticStart')
              ? 'optimistic'
              : 'awaited'
        )
      );
      const code: StepCode = {};
      // As `runStepSingleFlight`: a second delivery of a step this process runs
      // waits for the first and comes back later.
      const outcome = await runSingleFlight(
        run.runId,
        stepId,
        () =>
          attemptStep(
            invocation,
            world,
            specVersion,
            runReadyBarrier,
            stopped,
            code,
            stateFor,
            // An inline step's retry moves to a message of its own.
            (retryAtMs) =>
              retryOutlivesMessage({
                messageCreatedAt: inline ? new Date() : messageCreatedAt,
                retentionSeconds: stepMessageRetentionSeconds(
                  invocation.maxAttempts - 1
                ),
                retryAtMs,
              })
          ),
        () => ({
          type: 'notRun',
          after: STEP_SINGLE_FLIGHT_REDELIVERY_SECONDS * 1000,
        }),
        inline ? 'debug' : 'warn'
      );
      if (outcome.type === 'notRun') return void (await report(outcome, code));
      if (outcome.type === 'completed')
        span?.setAttributes(Attribute.StepResultType(typeof outcome.output));
      span?.setAttributes(
        Attribute.StepStatus(
          outcome.type === 'completed'
            ? 'completed'
            : outcome.fatal || invocation.attempt >= invocation.maxAttempts
              ? 'failed'
              : 'running'
        )
      );
      // The `workflow.resume.*` attributes of the core's
      // `computeResumeTtrAttributes`, as the JavaScript orchestrator sets them.
      const attributes = await report(outcome, code);
      if (attributes) span?.setAttributes(attributes);
    }
  );
}

/**
 * Runs the code of one step attempt and returns its outcome, recording in
 * `code` when the step function was called and whether it wrote to its run.
 */
async function attemptStep(
  invocation: any,
  world: World,
  specVersion: number | undefined,
  runReadyBarrier: Promise<void> | undefined,
  stopped: () => boolean,
  code: StepCode,
  stateFor: StepState,
  retryOutlives: (retryAtMs: number) => boolean
): Promise<any> {
  const { run, stepId, stepName } = invocation;
  const fn = getStepFunction(stepName) ?? builtinStep(stepName);
  const identities = invocation.stateRecords
    ? undefined
    : new FrozenIdentities();
  // Writes the step's body makes that must land before its outcome, such as
  // the `hook_received` of an abort() in the step (see `serialization.ts`).
  const preCompletionOps: Promise<void>[] = [];
  // The writes the step's body made to its own run (`resume-hook.ts`).
  const ownRunWrites = { count: 0 };
  const settlePreCompletion = async () => {
    if (preCompletionOps.length > 0)
      await Promise.all(preCompletionOps).catch(() => {});
    if (preCompletionOps.length > 0 || ownRunWrites.count > 0)
      code.wroteToRun = true;
  };
  try {
    // The core starts only registered steps, and fails any other itself.
    if (!fn) {
      throw new FatalError(
        `internal error: step "${stepName}" is not registered`
      );
    }
    // The run's key, which the step's streams are encrypted with; the core
    // opens and seals the step's input and output itself.
    const encryptionKey = run.encryption
      ? await memoizeEncryptionKey(world, run.runId)()
      : undefined;
    const ops: Promise<any>[] = [];
    const streamStates: FlushableStreamState[] = [];
    let state = invocation.stateRecords
      ? ((await stateFor(invocation.input, encryptionKey)) ??
        (needsRecovery(invocation.input)
          ? await recoverStateContext(
              run.runId,
              encryptionKey,
              invocation.input
            )
          : undefined))
      : undefined;
    const input = await hydrateStepArguments(
      identities?.prepare(invocation.input) ?? invocation.input,
      run.runId,
      undefined,
      ops,
      globalThis,
      identities?.revivers ?? {},
      run.deploymentId,
      streamStates,
      runReadyBarrier,
      state
    );
    // The output is written through the layer the input is bound to.
    if (invocation.stateRecords) state = stateContextForData(input) ?? state;
    if (stopped()) return { type: 'notRun', after: 0 };
    let result: unknown;
    // The body's duration, as the step execution metric records it.
    const bodyStarted = performance.now();
    let bodyStatus: 'ok' | 'error' = 'ok';
    try {
      result = await contextStorage.run(
        {
          stepMetadata: {
            stepName,
            stepId,
            stepStartedAt: new Date(invocation.startedAt),
            attempt: invocation.attempt,
            maxAttempts: invocation.maxAttempts,
          },
          workflowMetadata: {
            workflowName: run.workflowName,
            workflowRunId: run.runId,
            workflowStartedAt: new Date(run.startedAt),
            url: run.url,
            features: { encryption: run.encryption },
          },
          workflowDeploymentId: run.deploymentId,
          rootRunId: run.rootRunId,
          ops,
          preCompletionOps,
          ownRunWrites,
          streamStates,
          closureVars: input.closureVars,
          encryptionKey,
          runReadyBarrier,
          runSpecVersion: specVersion,
        } as any,
        () => {
          world.telemetry?.recordStepExecution?.(stepId);
          code.startedAt = Date.now();
          return fn.apply(input.thisVal ?? null, input.args);
        }
      );
    } catch (error) {
      bodyStatus = 'error';
      void recordStepExecutionDuration(
        performance.now() - bodyStarted,
        bodyStatus
      );
      markStepBodyReturned(streamStates);
      cancelAbortReaders(...input.args, input.thisVal, input.closureVars);
      // As in the JavaScript orchestrator: the streams the step released drain,
      // within `WORKFLOW_STEP_STREAM_DRAIN_TIMEOUT_MS`, before its failure.
      await settleReleasedStepStreams(streamStates).catch((error) =>
        runtimeLogger.warn(
          'Failed to drain released streams after step error',
          { workflowRunId: run.runId, stepId, error: getErrorMessage(error) }
        )
      );
      throw error;
    }
    markStepBodyReturned(streamStates);
    cancelAbortReaders(...input.args, input.thisVal, input.closureVars);
    void recordStepExecutionDuration(
      performance.now() - bodyStarted,
      bodyStatus
    );
    const output = await dehydrateStepReturnValue(
      result,
      run.runId,
      undefined,
      ops,
      globalThis,
      false,
      false,
      false,
      runReadyBarrier,
      ops,
      true,
      state,
      identities?.reducers ?? {}
    );
    // As in the JavaScript orchestrator: the step's stream writes flush in the
    // background, which the step waits on for half a second, and the streams it
    // released drain before its outcome.
    if (ops.length > 0) {
      const flushed = Promise.all(
        excuseHandledStreamFailures(ops, streamStates, (error) =>
          runtimeLogger.warn(
            'Step body handled a stream write failure; completing the step',
            { workflowRunId: run.runId, stepId, error: getErrorMessage(error) }
          )
        )
      );
      safeWaitUntil(flushed, (error) =>
        runtimeLogger.warn('Background flush of step stream ops failed', {
          workflowRunId: run.runId,
          stepId,
          error: getErrorMessage(error),
        })
      );
      const settled = Promise.race([
        flushed.then(
          () => {},
          (error) => {
            if (!isClientDisconnectError(error)) throw error;
          }
        ),
        new Promise<void>((resolve) => setTimeout(resolve, 500)),
      ]);
      settled.catch(() => {});
      await settleReleasedStepStreams(streamStates);
      await settled;
    }
    await settlePreCompletion();
    return {
      type: 'completed',
      output: identities?.mark(output as Uint8Array) ?? output,
    };
  } catch (error: any) {
    // As in the JavaScript orchestrator: the delivery is retried, not the step
    // failed.
    if (WorkflowStateRecoveryError.is(error)) throw error;
    markThrownPromiseHandled(error);
    await settlePreCompletion();
    // As the JavaScript orchestrator fails a step
    // (`runtime/spec9/step-executor.ts`): an AbortError is fatal, a thrown
    // thenable fails with its reason, and an error that doesn't serialize is
    // recorded as plain errors.
    const effective = promoteAbortErrorToFatal(error);
    const normalized = await normalizeUnknownError(effective);
    const stack = normalized.stack || getErrorStack(effective) || '';
    const thrown =
      'unwrapped' in normalized
        ? promoteAbortErrorToFatal(normalized.unwrapped)
        : effective;
    const text = await dehydrateOrPlainCopy(
      thrown,
      { ...normalizeSyncError(thrown), stack },
      (value) =>
        dehydrateStepError(
          value,
          run.runId,
          undefined,
          [],
          globalThis,
          false
        ) as Promise<Uint8Array>,
      (error) =>
        stepLogger.warn(
          'Step error could not be serialized, recording it as plain errors',
          {
            workflowRunId: run.runId,
            stepName,
            message: getErrorMessage(error),
          }
        )
    );
    logStepFailure(invocation, thrown, stack, retryOutlives);
    const outcome: any = {
      type: 'failed',
      error: text,
      message: normalized.message,
      fatal: FatalError.is(thrown),
      // The core fails an aborted step as the JavaScript orchestrator fails an
      // AbortError.
      aborted: error?.name === 'AbortError',
    };
    // A retry's delay, which the core makes a time by its own clock.
    if (RetryableError.is(thrown) && thrown.retryAfter instanceof Date)
      outcome.retryAfterMs = Math.max(0, +thrown.retryAfter - Date.now());
    return outcome;
  }
}

/**
 * Logs the records the core reports, as the runtime and step loggers log them;
 * a record with a `once` key once per process.
 */
function logRecords(records: LogRecord[] | undefined): void {
  for (const record of records ?? []) {
    if (record.once != null && !claimWarning(record.once)) continue;
    const logger = record.namespace === 'step' ? stepLogger : runtimeLogger;
    logger[record.level](record.message, record.attributes);
  }
}

/**
 * Logs a failed attempt as the JavaScript orchestrator logs it: a fatal error
 * or the last attempt bubbles up to the workflow, any other is retried.
 */
function logStepFailure(
  invocation: any,
  thrown: unknown,
  stack: string,
  retryOutlives: (retryAtMs: number) => boolean
) {
  const { run, stepName, attempt, maxAttempts } = invocation;
  const workflowRunId = run.runId;
  if (FatalError.is(thrown)) {
    stepLogger.error(
      'Encountered FatalError while executing step, bubbling up to parent workflow',
      { workflowRunId, stepName, errorStack: stack }
    );
  } else if (attempt >= maxAttempts) {
    stepLogger.error('Max retries reached, bubbling error to parent workflow', {
      workflowRunId,
      stepName,
      attempt,
      retryCount: attempt - 1,
      errorStack: stack,
    });
  } else if (
    retryOutlives(
      RetryableError.is(thrown)
        ? +new Date(thrown.retryAfter)
        : Date.now() + 1000
    )
  ) {
    // The core fails the step, and logs why.
  } else if (RetryableError.is(thrown)) {
    stepLogger.info('Encountered RetryableError, step will be retried', {
      workflowRunId,
      stepName,
      attempt,
      message: (thrown as Error).message,
    });
  } else {
    stepLogger.info('Encountered Error, step will be retried', {
      workflowRunId,
      stepName,
      attempt,
      errorStack: stack,
    });
  }
}

/**
 * The keys of the calls the core asks the process to make once, such as a
 * near-due timer, newest last: a repeat is answered as a queue answers
 * without sending, and a key whose call failed is forgotten.
 */
const sentOnce = globalSingleton(
  '@workflow/core//native/sentOnce',
  1,
  () => new Set<string>()
);
const SENT_ONCE_MAX = 10_000;

/**
 * The keys of the warnings the core reported that this process logged, as the
 * JavaScript orchestrator remembers its warnings: forgotten all at once past
 * {@link WARNED_MAX}.
 */
const warned = globalSingleton(
  '@workflow/core//native/warned',
  1,
  () => new Set<string>()
);
const WARNED_MAX = 10_000;

/** Records a warning as logged, reporting whether it was not before. */
function claimWarning(key: string): boolean {
  if (warned.has(key)) return false;
  if (warned.size >= WARNED_MAX) warned.clear();
  warned.add(key);
  return true;
}

async function callOnce(
  world: World,
  action: any,
  onError: (thrown: unknown, err: any) => void,
  signal?: AbortSignal
): Promise<any> {
  const key: string | undefined = action.once;
  if (key === undefined) return callWorld(world, action.call, onError, signal);
  if (sentOnce.has(key)) return { ok: { queued: {} } };
  sentOnce.add(key);
  if (sentOnce.size > SENT_ONCE_MAX)
    sentOnce.delete(sentOnce.values().next().value!);
  const result = await callWorld(world, action.call, onError);
  if ('err' in result) sentOnce.delete(key);
  return result;
}

/**
 * The World as a delivery describes it: without the `consumedThrough`
 * capability once it answered a marked write without its mark, as
 * `speculativeDecisions` reads `isRunAheadLiveOrderDisabledFor`.
 */
function describeWorldForDelivery(
  world: World
): ReturnType<typeof describeWorld> {
  const description = describeWorld(world);
  // As the World declares them, its unknown keys included.
  const capabilities = description.capabilities as
    | Record<string, unknown>
    | undefined;
  if (
    capabilities?.consumedThrough === true &&
    isRunAheadLiveOrderDisabledFor(world)
  ) {
    return {
      ...description,
      capabilities: { ...capabilities, consumedThrough: false },
    };
  }
  return description;
}

/** The run of an orchestrator delivery: a workflow queue's run message. */
function orchestratorRunId(
  message: unknown,
  metadata: any
): string | undefined {
  const runId = (message as { runId?: unknown })?.runId;
  if (typeof runId !== 'string' || (message as any).stepId !== undefined)
    return undefined;
  return /wkf_workflow_/.test(String(metadata?.queueName ?? ''))
    ? runId
    : undefined;
}

/** The longest delay `setTimeout` takes; a longer one fires at once. */
const MAX_TIMER_DELAY_MS = 2 ** 31 - 1;
