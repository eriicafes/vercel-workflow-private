/**
 * The workflow a native delivery holds: the workflow function running in the
 * node:vm sandbox, kept between replays. The sandbox gets the workflow globals;
 * each durable operation they make is a command to the core, and the core's
 * jobs settle it, in the order the run's log records them.
 */

import { types } from 'node:util';
import type { ThrownError } from '@eriicafes/workflow-native';
import {
  FatalError,
  HookConflictError,
  HookForceClaimedError,
  LockLostError,
  RateLimitMaxWaitError,
  SerializationError,
  WorkflowNotRegisteredError,
  WorkflowRuntimeError,
} from '@workflow/errors';
import { WORKFLOW_DESERIALIZE } from '@workflow/serde';
import {
  type PromiseWithResolvers,
  parseDurationToDate,
  withResolvers,
} from '@workflow/utils';
import { parseWorkflowName } from '@workflow/utils/parse-name';
import {
  type AttributeChange,
  SPEC_VERSION_SINGLE_ORCHESTRATOR,
} from '@workflow/world';
import { getSerializationClass, RUN_CLASS_ID } from '../class-serialization.js';
import { classifyRunError } from '../classify-error.js';
import type { Hook, HookOptions, SystemHookOptions } from '../create-hook.js';
import type { LockOptions, LockSlot } from '../lock.js';
import { runtimeLogger } from '../logger.js';
import {
  minRetentionOptionName,
  resolveMinRetention,
} from '../min-retention-option.js';
import type { RateLimitOptions } from '../rate-limit.js';
import { devalueCodec } from '../serialization/codec-devalue.js';
import {
  formatSerializationError,
  LOCK_SLOT_BRAND,
} from '../serialization/errors.js';
import {
  bindStateContext,
  registerStateSource,
  STATE_REFS_FIELD,
  StateContext,
  stateSourceId,
} from '../serialization/state-refs.js';
import {
  dehydrateStepError,
  dehydrateWorkflowReturnValue,
  getWorkflowReducers,
  hydrateStepError,
  hydrateStepReturnValue,
  hydrateWorkflowArguments,
  unwrapSerializationCause,
} from '../serialization.js';
import { setErrorStack } from '../set-error-stack.js';
import { remapErrorStack } from '../source-map.js';
import {
  type createUseStep,
  decorateStepFunction,
  serializeArgsAtCallSite,
} from '../step.js';
import {
  ABORT_HOOK_TOKEN,
  ABORT_STREAM_NAME,
  STABLE_ULID,
  WORKFLOW_CREATE_HOOK,
  WORKFLOW_GET_STREAM_ID,
  WORKFLOW_LOCK,
  WORKFLOW_RATE_LIMIT,
  WORKFLOW_SET_ATTRIBUTES,
  WORKFLOW_SLEEP,
  WORKFLOW_USE_STEP,
} from '../symbols.js';
import {
  dehydrateOrPlainCopy,
  formatErrorCauseChain,
  getErrorMessage,
  getErrorName,
  getErrorStack,
  markThrownPromiseHandled,
  normalizeSyncError,
  normalizeUnknownError,
} from '../types.js';
import { annotateUnavailableGlobalError } from '../unavailable-global-error.js';
import { createContext } from '../vm/index.js';
import {
  createAbortSignalConstructor,
  createWorkflowAbortSignalClass,
  registerWorkflowAbortSignalClass,
  type WorkflowAbortSignal,
} from '../workflow/abort-controller.js';
import { WORKFLOW_CONTEXT_SYMBOL } from '../workflow/get-workflow-metadata.js';
import { HOOK_RELEASE_AWAITER } from '../workflow/hook.js';
import { lockFailedError } from '../workflow/lock.js';
import {
  lockSpecVersionMessage,
  resolveLockCall,
} from '../workflow/lock-call.js';
import {
  rateLimitSpecVersionMessage,
  resolveRateLimitCall,
} from '../workflow/rate-limit-call.js';
import {
  compileDynamicWorkflowBundle,
  compileWorkflowBundle,
  installSandboxGlobals,
} from '../workflow.js';
import { FrozenIdentities } from './frozen.js';

const DEVL = new TextEncoder().encode('devl');

/** Devalue text as a value of the core: its `devl` prefix, then the text. */
export function devl(text: Uint8Array | string): Uint8Array {
  const bytes =
    typeof text === 'string' ? new TextEncoder().encode(text) : text;
  const out = new Uint8Array(DEVL.length + bytes.length);
  out.set(DEVL, 0);
  out.set(bytes, DEVL.length);
  return out;
}

const STREAM_AND_REQUEST_KEYS = [
  'ReadableStream',
  'WritableStream',
  'Request',
  'Response',
  'StepFunction',
  'AbortController',
  'AbortSignal',
];

/** The reducers `dehydrateStepArguments` passes the codec, for `global`. */
function stepInputReducers(global: any): Record<string, any> {
  const all = getWorkflowReducers(global) as Record<string, any>;
  const out: Record<string, any> = {};
  for (const key of STREAM_AND_REQUEST_KEYS)
    if (key in all) out[key] = all[key];
  return out;
}

const drain = () => new Promise<void>((resolve) => setImmediate(resolve));

/** Thrown into workflow code once the core answers a command `diverged`. */
export class Diverged extends Error {}

interface HookState {
  token: string;
  /** Payloads and errors no await has taken yet, in log order. */
  payloads: ({ ok: true; value: unknown } | { ok: false; error: unknown })[];
  pending?: PromiseWithResolvers<unknown>;
  created: boolean;
  /** Whether the hook asked for a forced claim. */
  force?: boolean;
  conflict?: Error;
  conflictRun?: unknown;
  claimed?: HookForceClaimedError;
  disposed: boolean;
  conflictWaiters: PromiseWithResolvers<unknown>[];
}

interface HeldLease {
  key: string;
  fencingToken: number;
  leaseExpiresAtMs: number;
}

/** The run a delivery replays, as the core describes it, and what the host adds. */
export interface WorkflowRunInfo {
  runId: string;
  workflowName: string;
  deploymentId: string;
  startedAt: Date | number;
  url: string;
  encryption: boolean;
}

export class HeldWorkflow {
  diverged = false;
  /** Whether the workflow function returned or threw. */
  get returned(): boolean {
    return this.settled !== undefined;
  }

  private settled:
    | { ok: true; value: unknown }
    | { ok: false; error: unknown }
    | undefined;
  /** The replay clock: the `at` of the last job. */
  private now: number;
  private readonly steps = new Map<string, PromiseWithResolvers<unknown>>();
  /**
   * Whether the next step may be one the log holds. Its arguments are then
   * not serialized, as the JavaScript orchestrator doesn't on a replay.
   */
  private replaying = true;
  private readonly waits = new Map<string, () => void>();
  private readonly hooks = new Map<string, HookState>();
  private readonly aborts = new Map<string, WorkflowAbortSignal>();
  private readonly locks = new Map<
    string,
    PromiseWithResolvers<LockSlot> & {
      call: { key: string; concurrency: number };
    }
  >();
  private readonly releases = new Map<
    string,
    PromiseWithResolvers<{ released: boolean; leaseExpired: boolean }>
  >();
  private readonly rates = new Map<
    string,
    PromiseWithResolvers<void> & { key: string }
  >();
  private readonly attributes = new Map<string, () => void>();
  /** The lock slots workflow code holds, by lock call, for the lease rule. */
  private readonly leases = new Map<string, HeldLease>();
  /** The identity of the frozen values the core handed this execution. */
  private readonly identities: FrozenIdentities | undefined;
  /** The run's state versions, when the core leaves their records to the host. */
  readonly state: StateContext | undefined;
  private reducers: Record<string, any> = {};

  /** The workflow's source, which its failures' stacks are mapped to. */
  private workflowCode = '';

  private constructor(
    private readonly run: WorkflowRunInfo,
    private readonly global: any,
    private readonly updateTimestamp: (at: number) => void,
    private readonly send: (command: any) => any,
    private readonly pure: (call: any) => any,
    private readonly specVersion: number | undefined,
    at: number,
    stateRecords: boolean
  ) {
    this.now = at;
    if (stateRecords) {
      this.state = new StateContext();
      bindStateContext(global, this.state);
    } else {
      this.identities = new FrozenIdentities();
    }
  }

  static async start(
    workflowCode: string,
    job: any,
    send: (command: any) => any,
    pure: (call: any) => any,
    specVersion: number | undefined,
    dynamic = false
  ): Promise<HeldWorkflow> {
    const { run } = job;
    const {
      context,
      globalThis: g,
      updateTimestamp,
    } = createContext({
      seed: `${run.runId}:${run.workflowName}:${run.deploymentId ?? ''}`,
      fixedTimestamp: +job.at,
    });
    const workflow = new HeldWorkflow(
      run,
      g,
      updateTimestamp,
      send,
      pure,
      specVersion,
      +job.at,
      job.stateRecords === true
    );
    workflow.install();
    workflow.workflowCode = workflowCode;
    // A dynamic run's source is compiled for the delivery alone, as the
    // JavaScript orchestrator compiles it.
    const { bundleScript, workflowLookupScript } = await (dynamic
      ? compileDynamicWorkflowBundle
      : compileWorkflowBundle)(workflowCode, run.workflowName);
    try {
      bundleScript.runInContext(context);
    } catch (error) {
      // As `runWorkflow`, which fails the run with it.
      annotateUnavailableGlobalError(error);
      workflow.settled = { ok: false, error };
      return workflow;
    }
    const fn = workflowLookupScript.runInContext(context);
    if (typeof fn !== 'function') {
      // As `runWorkflow`, which fails the run with it.
      workflow.settled = {
        ok: false,
        error: new WorkflowNotRegisteredError(run.workflowName),
      };
      return workflow;
    }
    const args = await hydrateWorkflowArguments(
      job.input,
      run.runId,
      undefined,
      g
    );
    // Later state changes may refer to the input's strings.
    registerStateSource(g, stateSourceId('run-input'), args);
    let body: Promise<unknown>;
    try {
      body = Promise.resolve(fn(...args));
    } catch (error) {
      body = Promise.reject(error);
    }
    body.then(
      (value) => {
        workflow.settled = { ok: true, value };
      },
      (error) => {
        markThrownPromiseHandled(error);
        workflow.settled = { ok: false, error };
      }
    );
    await drain();
    return workflow;
  }

  private command(command: any): any {
    if (this.diverged) throw new Diverged('replay diverged');
    const reply = this.send(command);
    if (reply.type === 'diverged') {
      this.diverged = true;
      throw new Diverged(reply.reason);
    }
    return reply;
  }

  /**
   * Serializes a value as the JavaScript orchestrator serializes a step's
   * input.
   */
  private encode(value: unknown): Uint8Array {
    const written = devl(
      devalueCodec.serialize(value, 'step', {
        global: this.global,
        stateInput: true,
        extraReducers: this.reducers,
      } as any)
    );
    return this.identities?.mark(written) ?? written;
  }

  /** Hydrates a value the core handed over, as a step's return value. */
  private decode(value: Uint8Array): Promise<unknown> {
    return hydrateStepReturnValue(
      this.identities?.prepare(value) ?? value,
      this.run.runId,
      undefined,
      this.global,
      this.identities?.revivers ?? {}
    );
  }

  /**
   * The lease rule (`workflow/lock-lease.ts`): once the lease of a slot the
   * run still holds has passed, no more protected work starts.
   */
  private leaseLost(): Error | undefined {
    for (const lease of this.leases.values()) {
      if (this.now >= lease.leaseExpiresAtMs) {
        return new LockLostError(
          lease.key,
          lease.fencingToken,
          new this.global.Date(lease.leaseExpiresAtMs)
        );
      }
    }
    return undefined;
  }

  /** Installs the workflow globals, backed by the core's commands. */
  private install(): void {
    const g = this.global;
    const run = this.run;
    // The run's seeded stream: the core interleaves it with the run's IDs.
    g.Math.random = () => this.command({ type: 'random', count: 1 }).values[0];
    g[STABLE_ULID] = () => this.command({ type: 'ulid' }).ulid;
    // crypto's randomness comes from the run's seed too, drawn by the core.
    const crypto = g.crypto;
    g.crypto = new Proxy(crypto, {
      get: (target, prop) => {
        if (prop === 'getRandomValues')
          return (array: Uint8Array) => {
            const { bytes } = this.command({
              type: 'randomBytes',
              count: array.length,
            });
            array.set(bytes);
            return array;
          };
        if (prop === 'randomUUID')
          return () => this.command({ type: 'uuid' }).uuid;
        return Reflect.get(target, prop);
      },
    });
    // The core names the run's streams.
    g[WORKFLOW_GET_STREAM_ID] = (namespace?: string) =>
      this.pure({ type: 'streamName', runId: run.runId, namespace }).name;
    g[WORKFLOW_CONTEXT_SYMBOL] = {
      workflowName: run.workflowName,
      workflowRunId: run.runId,
      workflowStartedAt: new g.Date(+run.startedAt),
      url: run.url,
      features: { encryption: run.encryption },
    };
    // Abort controllers are the core's system hooks; their signals are the
    // JavaScript orchestrator's.
    const SignalClass = createWorkflowAbortSignalClass();
    registerWorkflowAbortSignalClass(g, SignalClass);
    g.AbortController = this.abortControllerClass(SignalClass);
    g.AbortSignal = createAbortSignalConstructor(g.TypeError, SignalClass);

    const useStep = (
      stepName: string,
      closureVarsFn?: () => Record<string, unknown>
    ) => this.useStep(stepName, closureVarsFn);
    g[WORKFLOW_USE_STEP] = useStep;
    g[WORKFLOW_SLEEP] = (duration: any) => this.sleep(duration);
    g[WORKFLOW_CREATE_HOOK] = (options?: HookOptions) =>
      this.createHook(options);
    g[WORKFLOW_SET_ATTRIBUTES] = (
      changes: AttributeChange[],
      options?: { allowReservedAttributes?: boolean }
    ) => this.setAttributes(changes, options);
    g[WORKFLOW_RATE_LIMIT] = (options: RateLimitOptions) =>
      this.rateLimit(options);
    g[WORKFLOW_LOCK] = (key: string, options?: LockOptions) =>
      this.lock(key, options);
    installSandboxGlobals(g, useStep as ReturnType<typeof createUseStep>);
    this.reducers = { ...stepInputReducers(g), ...this.identities?.reducers };
  }

  private useStep(
    stepName: string,
    closureVarsFn?: () => Record<string, unknown>
  ) {
    const held = this;
    const g = this.global;
    const stepFunction = function (this: unknown, ...callArgs: unknown[]) {
      const args = serializeArgsAtCallSite(callArgs as any[]);
      const lost = held.leaseLost();
      if (lost) return Promise.reject(lost);
      if (held.replaying) {
        const reply = held.command({
          type: 'step',
          stepName,
          input: new Uint8Array(),
          replayOnly: true,
        });
        if (reply.type !== 'stepUnrecorded')
          return held.stepResult(reply.correlationId);
        held.replaying = false;
      }
      // As the JavaScript orchestrator writes a step's input: every key, unset
      // ones undefined.
      const value: any = {
        args,
        closureVars: closureVarsFn?.() || undefined,
        thisVal:
          this !== undefined &&
          this !== null &&
          this !== globalThis &&
          this !== g
            ? this
            : undefined,
        ...(held.state && { [STATE_REFS_FIELD]: 1 }),
      };
      let input: Uint8Array;
      let inputError: Uint8Array | undefined;
      try {
        input = held.encode(value);
      } catch (error) {
        // Arguments that don't serialize fail the step with a
        // SerializationError, which the core records as the step's failure.
        const cause = unwrapSerializationCause(error);
        const { message, hint } = formatSerializationError(
          'step arguments',
          cause
        );
        input = new Uint8Array();
        inputError = held.encodeError(
          new SerializationError(message, { hint, cause })
        );
      }
      const reply = held.command({
        type: 'step',
        stepName,
        input,
        ...(inputError && { inputError }),
      });
      return held.stepResult(reply.correlationId);
    };
    decorateStepFunction(stepFunction, stepName, closureVarsFn as any);
    return stepFunction;
  }

  /** The result of a declared step, which a later job settles. */
  private stepResult(correlationId: string): Promise<unknown> {
    const resolvers = withResolvers<unknown>();
    this.steps.set(correlationId, resolvers);
    return resolvers.promise;
  }

  /**
   * Serializes an error the workflow globals raised, as a step's error.
   */
  private encodeError(error: unknown): Uint8Array {
    try {
      return devl(
        devalueCodec.serialize(error, 'step', { global: globalThis } as any)
      );
    } catch {
      return devl(
        devalueCodec.serialize(
          { name: 'Error', message: String((error as any)?.message ?? error) },
          'step',
          { global: globalThis } as any
        )
      );
    }
  }

  private async sleep(duration: any): Promise<void> {
    const lost = this.leaseLost();
    if (lost) throw lost;
    // As `sleep`: a duration counts from the host's clock.
    const until = parseDurationToDate(duration);
    const reply = this.command({ type: 'sleep', until });
    return new Promise<void>((resolve) =>
      this.waits.set(reply.correlationId, resolve)
    );
  }

  private createHook<T>(options: HookOptions = {}): Hook<T> {
    // The core checks the options as `createHook()` does, in its order
    // (`workflow/hook.ts`).
    const minRetention = resolveMinRetention(options, 'createHook()');
    const system = (options as SystemHookOptions).isSystem === true;
    if (!system) {
      const lost = this.leaseLost();
      if (lost) throw lost;
    }
    const isWebhook = options.isWebhook ?? false;
    const reply = this.command({
      type: 'createHook',
      token: options.token ?? undefined,
      metadata:
        options.metadata === undefined
          ? undefined
          : this.encode(options.metadata),
      webhook: isWebhook,
      force: options.experimental_force === true,
      system: system && !isWebhook,
      tokenRetentionUntil:
        minRetention === undefined
          ? undefined
          : parseDurationToDate(minRetention),
      retentionOption:
        minRetention === undefined
          ? undefined
          : minRetentionOptionName(options),
    });
    if (reply.type === 'rejected') throw rejectedError(reply);
    const hookId: string = reply.hookId;
    // The run's start hook holds the payloads resumed before the workflow
    // opened it, and was created with the run.
    const state = this.hook(hookId);
    state.token = reply.token;
    state.force = options.experimental_force === true;
    if (hookId === `hook_${this.run.runId.replace(/^wrun_/, '')}`)
      state.created = true;
    const held = this;

    const next = (): Promise<unknown> => {
      if (state.conflict) return Promise.reject(state.conflict);
      const payload = state.payloads.shift();
      if (payload)
        return payload.ok
          ? Promise.resolve(payload.value)
          : Promise.reject(payload.error);
      if (state.claimed) return Promise.reject(state.claimed);
      state.pending ??= withResolvers<unknown>();
      return state.pending.promise;
    };
    const dispose = () => {
      if (state.disposed) return;
      state.disposed = true;
      // An awaiter of a disposed hook never settles, as in the JavaScript
      // orchestrator.
      state.pending = undefined;
      held.command({ type: 'disposeHook', hookId });
    };
    const hook: any = {
      token: reply.token,
      getConflict(): Promise<unknown> {
        const resolvers = withResolvers<unknown>();
        if (state.conflict) {
          if (state.conflictRun) resolvers.resolve(state.conflictRun);
          else resolvers.reject(state.conflict);
        } else if (state.created || state.claimed) {
          resolvers.resolve(null);
        } else {
          if (state.conflictWaiters.length === 0)
            held.command({ type: 'awaitHookCreation', hookId });
          state.conflictWaiters.push(resolvers);
        }
        return resolvers.promise;
      },
      // biome-ignore lint/suspicious/noThenProperty: a hook is awaited
      then(onfulfilled?: any, onrejected?: any) {
        if (!system) {
          const lost = held.leaseLost();
          if (lost) return Promise.reject(lost).then(onfulfilled, onrejected);
        }
        return next().then(onfulfilled, onrejected);
      },
      async *[Symbol.asyncIterator]() {
        while (!state.disposed) {
          yield await this;
        }
      },
      dispose,
      [Symbol.dispose]: dispose,
      [HOOK_RELEASE_AWAITER]: () => {
        state.pending = undefined;
      },
    };
    const vmDispose = this.global.Symbol.dispose;
    if (vmDispose && vmDispose !== Symbol.dispose) hook[vmDispose] = dispose;
    return hook as Hook<T>;
  }

  /** The workflow's `AbortController`: a system hook of the core's. */
  private abortControllerClass(
    SignalClass: ReturnType<typeof createWorkflowAbortSignalClass>
  ) {
    const held = this;
    return class AbortController {
      readonly signal: WorkflowAbortSignal;
      readonly [ABORT_STREAM_NAME]: string;
      readonly [ABORT_HOOK_TOKEN]: string;

      constructor() {
        const reply = held.command({ type: 'createAbortController' });
        this[ABORT_STREAM_NAME] = reply.streamName;
        this[ABORT_HOOK_TOKEN] = reply.token;
        this.signal = new SignalClass(reply.streamName, reply.token);
        held.aborts.set(reply.hookId, this.signal);
      }

      abort(reason?: unknown): void {
        if (this.signal.aborted) return;
        this.signal._setAborted(reason);
        held.command({
          type: 'abort',
          token: this[ABORT_HOOK_TOKEN],
          reason: reason === undefined ? undefined : held.encode(reason),
        });
      }
    };
  }

  private async setAttributes(
    changes: AttributeChange[],
    options: { allowReservedAttributes?: boolean } = {}
  ): Promise<void> {
    const reply = this.command({
      type: 'setAttributes',
      changes,
      allowReservedAttributes: options.allowReservedAttributes === true,
    });
    if (reply.type === 'rejected') throw rejectedError(reply);
    return new Promise<void>((resolve) =>
      this.attributes.set(reply.attributesId, resolve)
    );
  }

  private async rateLimit(options: RateLimitOptions): Promise<void> {
    if ((this.specVersion ?? 0) < SPEC_VERSION_SINGLE_ORCHESTRATOR) {
      throw new Error(rateLimitSpecVersionMessage(this.specVersion));
    }
    const call = resolveRateLimitCall(options, this.global.Date.now());
    const lost = this.leaseLost();
    if (lost) throw lost;
    const reply = this.command({
      type: 'rateLimit',
      key: call.key,
      limit: call.limit,
      periodMs: call.periodMs,
      expiresAt: call.expiresAt,
      ...(call.burst !== undefined && { burst: call.burst }),
      allowReservedKey: call.allowReservedKey === true,
    });
    if (reply.type === 'rejected') throw rejectedError(reply);
    const resolvers = Object.assign(withResolvers<void>(), { key: call.key });
    this.rates.set(reply.rateId, resolvers);
    return resolvers.promise;
  }

  private async lock(key: string, options?: LockOptions): Promise<LockSlot> {
    if ((this.specVersion ?? 0) < SPEC_VERSION_SINGLE_ORCHESTRATOR) {
      throw new Error(lockSpecVersionMessage(this.specVersion));
    }
    const call = resolveLockCall(key, options);
    const lost = this.leaseLost();
    if (lost) throw lost;
    const reply = this.command({
      type: 'lock',
      key: call.key,
      concurrency: call.concurrency,
      leaseTtlMs: call.leaseTtlMs,
      allowReservedKey: call.allowReservedKey === true,
    });
    if (reply.type === 'rejected') throw rejectedError(reply);
    const resolvers = Object.assign(withResolvers<LockSlot>(), { call });
    this.locks.set(reply.lockId, resolvers);
    return resolvers.promise;
  }

  /** A held slot, as `slotOf` makes it (`workflow/lock.ts`). */
  private slot(
    lockId: string,
    call: { key: string; concurrency: number },
    fencingToken: number,
    leaseExpiresAt: Date
  ): LockSlot {
    let released:
      | Promise<{ released: boolean; leaseExpired: boolean }>
      | undefined;
    const releaseOnce = () => {
      this.leases.delete(lockId);
      released ??= (() => {
        this.command({ type: 'releaseLock', lockId });
        const resolvers = withResolvers<{
          released: boolean;
          leaseExpired: boolean;
        }>();
        this.releases.set(lockId, resolvers);
        return resolvers.promise;
      })();
      return released;
    };
    Object.defineProperty(releaseOnce, Symbol.for(LOCK_SLOT_BRAND), {
      value: true,
    });
    const slot = {
      key: call.key,
      concurrency: call.concurrency,
      fencingToken,
      leaseExpiresAt,
      release: releaseOnce,
    } as LockSlot;
    const dispose = async () => {
      await releaseOnce();
    };
    const vmSymbol = this.global.Symbol as SymbolConstructor & {
      asyncDispose?: symbol;
    };
    if (vmSymbol.asyncDispose !== undefined)
      Object.defineProperty(slot, vmSymbol.asyncDispose, { value: dispose });
    Object.defineProperty(slot, Symbol.for('Symbol.asyncDispose'), {
      value: dispose,
    });
    return slot;
  }

  /** Applies one job, then lets the workflow run until it suspends again. */
  async apply(job: any): Promise<void> {
    // The core's times are Dates, as cbor-x reads them.
    if (job.at !== undefined) {
      this.now = +job.at;
      this.updateTimestamp(+job.at);
    }
    switch (job.type) {
      case 'stepCompleted':
      case 'stepFailed': {
        const pending = this.steps.get(job.correlationId);
        if (!pending)
          throw new WorkflowRuntimeError(
            `internal error: no step ${job.correlationId}`
          );
        this.steps.delete(job.correlationId);
        if (job.type === 'stepCompleted') {
          pending.resolve(await this.decode(job.output));
        } else {
          pending.reject(
            await hydrateStepError(
              job.error,
              this.run.runId,
              undefined,
              this.global
            )
          );
        }
        break;
      }
      case 'waitCompleted': {
        this.waits.get(job.correlationId)?.();
        this.waits.delete(job.correlationId);
        break;
      }
      case 'hookCreated': {
        const state = this.hook(job.hookId);
        state.created = true;
        for (const waiter of state.conflictWaiters.splice(0))
          waiter.resolve(null);
        break;
      }
      case 'hookConflict': {
        const state = this.hook(job.hookId);
        // A forced hook the World could not force fails loudly, as in the
        // JavaScript orchestrator; any other conflict is the ordinary
        // HookConflictError.
        const forced = state.force === true && job.forceUnsupported != null;
        const error = forced
          ? new FatalError(job.forceUnsupported!)
          : new HookConflictError(state.token, job.conflictingRunId);
        state.conflict = error;
        state.conflictRun = forced
          ? undefined
          : this.conflictingRun(job.conflictingRunId);
        const pending = state.pending;
        state.pending = undefined;
        pending?.reject(error);
        for (const waiter of state.conflictWaiters.splice(0)) {
          if (state.conflictRun) waiter.resolve(state.conflictRun);
          else waiter.reject(error);
        }
        break;
      }
      case 'hookReceived': {
        const state = this.hook(job.hookId);
        let outcome: HookState['payloads'][number];
        try {
          const value = await this.decode(job.payload);
          // Later state changes may refer to this payload's strings.
          registerStateSource(
            this.global,
            stateSourceId({ eventType: 'hook_received', eventId: job.eventId }),
            value
          );
          outcome = { ok: true, value };
        } catch (error) {
          outcome = { ok: false, error };
        }
        const pending = state.pending;
        if (pending) {
          state.pending = undefined;
          if (outcome.ok) pending.resolve(outcome.value);
          else pending.reject(outcome.error);
        } else {
          state.payloads.push(outcome);
        }
        break;
      }
      case 'hookClaimed': {
        const state = this.hook(job.hookId);
        const error = new HookForceClaimedError(
          state.token,
          job.claimedBy.runId,
          job.claimedBy.hookId
        );
        state.claimed = error;
        const pending = state.pending;
        state.pending = undefined;
        pending?.reject(error);
        for (const waiter of state.conflictWaiters.splice(0))
          waiter.resolve(null);
        break;
      }
      case 'attributesSet': {
        this.attributes.get(job.attributesId)?.();
        this.attributes.delete(job.attributesId);
        break;
      }
      case 'rateAcquired':
      case 'rateFailed': {
        const call = this.rates.get(job.rateId);
        if (!call)
          throw new WorkflowRuntimeError(
            `internal error: no rate limit call ${job.rateId}`
          );
        this.rates.delete(job.rateId);
        if (job.type === 'rateAcquired') call.resolve();
        else
          call.reject(
            new RateLimitMaxWaitError(
              call.key,
              job.acquireAt !== undefined ? new Date(+job.acquireAt) : undefined
            )
          );
        break;
      }
      case 'lockAcquired': {
        const call = this.locks.get(job.lockId);
        if (!call)
          throw new WorkflowRuntimeError(
            `internal error: no lock call ${job.lockId}`
          );
        this.locks.delete(job.lockId);
        const fencingToken = Number(job.fencingToken);
        const leaseExpiresAtMs = +job.leaseExpiresAt;
        this.leases.set(job.lockId, {
          key: call.call.key,
          fencingToken,
          leaseExpiresAtMs,
        });
        call.resolve(
          this.slot(
            job.lockId,
            call.call,
            fencingToken,
            new this.global.Date(leaseExpiresAtMs)
          )
        );
        break;
      }
      case 'lockFailed': {
        const call = this.locks.get(job.lockId);
        if (!call)
          throw new WorkflowRuntimeError(
            `internal error: no lock call ${job.lockId}`
          );
        this.locks.delete(job.lockId);
        call.reject(
          lockFailedError(call.call, {
            reason: job.reason,
            maxConcurrency:
              job.maxConcurrency === undefined
                ? undefined
                : Number(job.maxConcurrency),
          })
        );
        break;
      }
      case 'lockReleased': {
        const release = this.releases.get(job.lockId);
        this.releases.delete(job.lockId);
        release?.resolve({
          released: job.released,
          leaseExpired: job.leaseExpired,
        });
        break;
      }
      case 'aborted': {
        const signal = this.aborts.get(job.hookId);
        let reason: unknown;
        if (job.reason !== undefined) {
          try {
            reason = await this.decode(job.reason);
          } catch {
            // An unreadable reason aborts without one, as in the JavaScript
            // orchestrator.
          }
        }
        signal?._setAborted(reason);
        break;
      }
      default:
        throw new WorkflowRuntimeError(
          `internal error: unknown job ${job.type}`
        );
    }
    await drain();
  }

  /**
   * A hook's state. A hook the workflow has not created yet is the run's
   * start hook, whose payloads can arrive before the workflow opens it.
   */
  private hook(hookId: string): HookState {
    let state = this.hooks.get(hookId);
    if (!state) {
      state = {
        token: '',
        payloads: [],
        created: false,
        disposed: false,
        conflictWaiters: [],
      };
      this.hooks.set(hookId, state);
    }
    return state;
  }

  /**
   * The `Run` of the run that holds a hook's token, as `hook.getConflict()`
   * resolves with it: the bundle's `Run` class, through its deserializer.
   */
  private conflictingRun(runId: string | undefined): unknown {
    if (typeof runId !== 'string') return null;
    const RunClass = getSerializationClass(RUN_CLASS_ID, this.global) as any;
    const deserialize = RunClass?.[WORKFLOW_DESERIALIZE];
    if (typeof deserialize !== 'function') return null;
    return deserialize.call(RunClass, { runId });
  }

  /** Where the workflow stopped, as the core reads it. */
  async result(): Promise<any> {
    if (this.diverged) return { type: 'stopped' };
    const settled = this.settled;
    if (!settled) {
      // The hooks whose next payload the workflow waits on, as
      // `hookPayloadAwaiters` reports them.
      const observedHooks = [...this.hooks]
        .filter(([, state]) => state.pending !== undefined && !state.disposed)
        .map(([hookId]) => hookId);
      return { type: 'suspended', observedHooks };
    }
    if (settled.ok) {
      try {
        const output = await dehydrateWorkflowReturnValue(
          settled.value,
          this.run.runId,
          undefined,
          this.global,
          false,
          false
        );
        return { type: 'completed', output };
      } catch (error) {
        // A return value that doesn't serialize fails the run with the
        // JavaScript orchestrator's SerializationError.
        return { type: 'failed', ...(await this.failure(error)) };
      }
    }
    if (settled.error instanceof Diverged) return { type: 'stopped' };
    return { type: 'failed', ...(await this.failure(settled.error)) };
  }

  private failure(error: unknown): Promise<RunFailure> {
    return runFailure(
      error,
      this.run.runId,
      this.run.workflowName,
      this.workflowCode,
      this.global
    );
  }

  discard(): void {
    this.steps.clear();
    this.waits.clear();
    this.hooks.clear();
    this.aborts.clear();
    this.locks.clear();
    this.releases.clear();
    this.rates.clear();
    this.attributes.clear();
  }
}

/** A run's failure as the core takes it. */
export interface RunFailure {
  /** The error as recorded. */
  error: Uint8Array;
  /** The run error code it is classified by. */
  errorCode: string;
  /** What the core logs of it. */
  report: ThrownError;
}

/**
 * The run's failure, as `failRun` records it: a thrown thenable by its settled
 * reason (`WORKFLOW_THROWN_THENABLE_TIMEOUT_MS`), its stack mapped to the
 * workflow's source, an error that doesn't serialize as plain errors, and what
 * the core logs of it.
 */
export async function runFailure(
  error: unknown,
  runId: string,
  workflowName: string,
  workflowCode: string,
  global: any
): Promise<RunFailure> {
  annotateUnavailableGlobalError(error);
  const normalized = await normalizeUnknownError(error);
  const thrown = 'unwrapped' in normalized ? normalized.unwrapped : error;
  let stack = normalized.stack || getErrorStack(thrown);
  if (stack) {
    const parsed = parseWorkflowName(workflowName);
    const filename = parsed?.moduleSpecifier || workflowName;
    stack = remapErrorStack(stack, filename, workflowCode);
  }
  const cause = formatErrorCauseChain(thrown);
  const report: ThrownError = {
    name: normalized.name || getErrorName(thrown),
    message: normalized.message,
    ...(stack ? { stack } : {}),
    ...(cause ? { cause } : {}),
  };
  if (types.isNativeError(thrown) && stack) setErrorStack(thrown, stack);
  const encoded = await dehydrateOrPlainCopy(
    thrown,
    { ...normalizeSyncError(thrown), stack },
    (value) =>
      dehydrateStepError(
        value,
        runId,
        undefined,
        [],
        global,
        false
      ) as Promise<Uint8Array>,
    (error) =>
      runtimeLogger.warn(
        'Run error could not be serialized, recording it as plain errors',
        { workflowRunId: runId, message: getErrorMessage(error) }
      )
  );
  return { error: encoded, errorCode: classifyRunError(thrown), report };
}

/**
 * The error thrown where the workflow made a command the core rejected.
 */
function rejectedError(reply: { message: string; name: string }): Error {
  if (reply.name === 'FatalError') return new FatalError(reply.message);
  if (reply.name === 'RangeError') return new RangeError(reply.message);
  return new Error(reply.message);
}
