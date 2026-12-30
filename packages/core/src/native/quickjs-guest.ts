/**
 * The workflow of a run on the QuickJS VM, held for a delivery the native core
 * drives. The core decides what the run records; this hosts the QuickJS guest,
 * unmodified, and feeds it the events the core hands over (`sandboxReplay`),
 * reporting the operations the workflow holds open as the core's sandbox
 * operations (`sandboxReplayed`).
 */

import type { ThrownError } from '@eriicafes/workflow-native';
import {
  ReplayDivergenceError,
  WorkflowNotRegisteredError,
  WorkflowRuntimeError,
} from '@workflow/errors';
import { parseWorkflowName } from '@workflow/utils/parse-name';
import { classifyRunError } from '../classify-error.js';
import { runtimeLogger } from '../logger.js';
import { getPortLazy } from '../runtime/get-port-lazy.js';
import { QuickJSAssetError } from '../runtime/quickjs-asset-error.js';
import {
  BASELINE_BUNDLE_FILENAME,
  type PendingOperation,
  type QuickJSRuntimeResult,
  type QuickJSWorkflowSession,
  registerPrebuiltQuickJSBaseline,
  startQuickJSWorkflow,
} from '../runtime/quickjs-runtime.js';
import { liveParkingEnabled } from '../runtime/spec9/quickjs-parked-cache.js';
import { devalueCodec } from '../serialization/codec-devalue.js';
import type { StateContext } from '../serialization/state-refs.js';
import { dehydrateRunError, hydrateRunError } from '../serialization.js';
import { remapErrorStack, stripInlineSourceMap } from '../source-map.js';
import type { QuickJSCheckpoints, RestoreFrom } from './quickjs-checkpoint.js';
import { devl, runFailure } from './workflow.js';

export class QuickJSWorkflow {
  private constructor(
    readonly session: QuickJSWorkflowSession,
    private readonly workflowName: string,
    private readonly workflowCode: string,
    private readonly runId: string
  ) {}

  /**
   * Boots the QuickJS VM for `run` and replays it from `events`, or restores it
   * from a checkpoint and hands it `events`, the log after the checkpoint's
   * cursor. Returns the workflow and where it stopped; a checkpoint it can't
   * restore from is `unrestored`, as the JavaScript orchestrator falls back to
   * a full replay.
   */
  static async boot(
    workflowCode: string,
    run: any,
    events: any[],
    capabilities: unknown,
    restore?: RestoreFrom,
    checkpoints?: QuickJSCheckpoints
  ): Promise<{ workflow?: QuickJSWorkflow; result: any }> {
    const assets = checkpoints?.assets;
    // The deployment's prebuilt baseline heap, as the JavaScript orchestrator
    // registers it before it boots the VM.
    registerPrebuiltQuickJSBaseline(assets?.quickjsBaseline, assets?.loadAsset);
    const isVercel = process.env.VERCEL_URL !== undefined;
    const port = isVercel ? undefined : await getPortLazy();
    const workflowRun = toWorkflowRun(run);
    if (restore) {
      let reason = 'restore_failed';
      try {
        let session: QuickJSWorkflowSession;
        if ('live' in restore) {
          const live = restore.live;
          const taken =
            liveParkingEnabled() &&
            live.workflowCode === stripInlineSourceMap(workflowCode) &&
            live.deploymentId === workflowRun.deploymentId
              ? checkpoints?.takeLive(live)
              : undefined;
          if (!taken) {
            if (
              liveParkingEnabled() &&
              live.workflowCode === stripInlineSourceMap(workflowCode) &&
              live.deploymentId === workflowRun.deploymentId
            )
              reason = 'live_checkout_miss';
            throw new Error('Parked QuickJS session is gone');
          }
          try {
            await taken.resumeLive!(undefined, events.map(toSdkEvent));
          } catch (error) {
            taken.dispose();
            throw error;
          }
          session = taken;
        } else {
          session = await startQuickJSWorkflow({
            requireEventClaims: true,
            loadAsset: assets?.loadAsset,
            workflowCode: stripInlineSourceMap(workflowCode),
            workflowId: run.workflowName,
            workflowRun,
            events: events.map(toSdkEvent),
            existingSnapshot: {
              data: restore.data,
              metadata: restore.metadata,
              inlineState: restore.inlineState,
            },
            worldCapabilities: capabilities as any,
            port,
          });
        }
        const workflow = new QuickJSWorkflow(
          session,
          run.workflowName,
          workflowCode,
          run.runId
        );
        return { workflow, result: await workflow.report(session.result) };
      } catch (err) {
        if (ReplayDivergenceError.is(err)) return { result: diverged(err) };
        if (QuickJSAssetError.is(err)) throw err;
        if (reason === 'live_checkout_miss') {
          runtimeLogger.debug(
            'QuickJS runtime: live checkout missed, falling back to full replay',
            { workflowRunId: run.runId }
          );
        } else {
          runtimeLogger.warn(
            'QuickJS runtime: snapshot restore failed, falling back to full replay',
            { workflowRunId: run.runId, message: (err as Error)?.message }
          );
        }
        return { result: { type: 'unrestored', reason } };
      }
    }
    try {
      const session = await startQuickJSWorkflow({
        requireEventClaims: true,
        loadAsset: assets?.loadAsset,
        workflowCode: stripInlineSourceMap(workflowCode),
        workflowId: run.workflowName,
        workflowRun,
        events: events.map(toSdkEvent),
        worldCapabilities: capabilities as any,
        port,
      });
      const workflow = new QuickJSWorkflow(
        session,
        run.workflowName,
        workflowCode,
        run.runId
      );
      return { workflow, result: await workflow.report(session.result) };
    } catch (err) {
      return {
        result: await stopped(err, run.runId, run.workflowName, workflowCode),
      };
    }
  }

  /** Hands the workflow the events since the last, and runs it. */
  async continue(events: any[]): Promise<any> {
    try {
      const clockReads = this.session.clockReads();
      const result = await this.report(
        await this.session.continueWithEvents(events.map(toSdkEvent))
      );
      return result.type === 'suspended'
        ? { ...result, readClock: this.session.clockReads() > clockReads }
        : result;
    } catch (err) {
      return await stopped(
        err,
        this.runId,
        this.workflowName,
        this.workflowCode
      );
    }
  }

  /** Gives the session up to the parked cache, which owns it now. */
  release(): void {
    this.released = true;
  }

  private released = false;

  /**
   * The state context `input`'s records refer to: the guest's, or, for a
   * guest restored without one, what `recover` rebuilds when `input` needs
   * it.
   */
  stateFor(
    input: Uint8Array,
    recover: () => Promise<StateContext | undefined>
  ): StateContext | undefined | Promise<StateContext | undefined> {
    return this.session.inlineState?.forInput(input, recover);
  }

  discard(): void {
    if (this.released) return;
    try {
      this.session.dispose();
    } catch {
      // A VM that trapped is gone already.
    }
  }

  /** Where the workflow stopped, as the core's `SandboxResult`. */
  private async report(result: QuickJSRuntimeResult): Promise<any> {
    if (result.completed) {
      return {
        type: 'completed',
        output: result.completed.result,
        operations: operations(result.completed.drainOperations ?? []),
      };
    }
    if (result.failed) {
      return {
        type: 'failed',
        ...(await this.failure(result.failed)),
        operations: operations(result.failed.drainOperations ?? []),
      };
    }
    return {
      type: 'suspended',
      operations: operations(result.suspended?.pendingOperations ?? []),
      openHooks: this.session.openHooks(),
    };
  }

  /**
   * The run's error and its code, as the JavaScript orchestrator records them:
   * the VM's error with its stacks remapped to the workflow's source,
   * classified by its name.
   */
  private async failure(
    failed: NonNullable<QuickJSRuntimeResult['failed']>
  ): Promise<{ error: Uint8Array; errorCode: string; report: ThrownError }> {
    const remap = (stack: string): string => {
      const parsed = parseWorkflowName(this.workflowName);
      const filename = parsed?.moduleSpecifier || this.workflowName;
      return remapErrorStack(
        remapErrorStack(stack, filename, this.workflowCode),
        BASELINE_BUNDLE_FILENAME,
        this.workflowCode
      );
    };
    const reconstructed: Error =
      failed.name === 'WorkflowNotRegisteredError'
        ? new WorkflowNotRegisteredError(this.workflowName)
        : failed.name === 'Error'
          ? new Error(failed.message)
          : Object.assign(new Error(failed.message), { name: failed.name });
    const errorCode = classifyRunError(reconstructed);
    // The core logs the failure as the JavaScript orchestrator does.
    const report: ThrownError = {
      name: failed.name ?? '',
      message: failed.message,
      ...(failed.stack ? { stack: remap(failed.stack) } : {}),
    };
    const dehydrate = (value: unknown) =>
      dehydrateRunError(value, this.runId, undefined, globalThis, false);
    if (failed.valueBytes) {
      try {
        const hydrated: any = await hydrateRunError(
          failed.valueBytes,
          this.runId,
          undefined
        );
        const seen = new WeakSet<object>();
        let node: any = hydrated;
        while (node && typeof node === 'object' && !seen.has(node)) {
          seen.add(node);
          if (typeof node.stack === 'string') node.stack = remap(node.stack);
          node = node.cause;
        }
        return { error: await dehydrate(hydrated), errorCode, report };
      } catch {
        return { error: failed.valueBytes, errorCode, report };
      }
    }
    if (failed.stack) reconstructed.stack = remap(failed.stack);
    try {
      return { error: await dehydrate(reconstructed), errorCode, report };
    } catch {
      return {
        error: await dehydrate(
          Object.assign(new Error(failed.message), { name: failed.name })
        ),
        errorCode,
        report,
      };
    }
  }
}

/**
 * How the workflow stopped when the engine threw `err`: at a divergence it
 * found, or failed with the error, as the JavaScript orchestrator fails the run
 * with it. An engine the host can't load is the host's failure.
 */
async function stopped(
  err: unknown,
  runId: string,
  workflowName: string,
  workflowCode: string
): Promise<any> {
  if (ReplayDivergenceError.is(err)) return diverged(err);
  if (QuickJSAssetError.is(err)) throw err;
  return {
    type: 'failed',
    ...(await runFailure(err, runId, workflowName, workflowCode, globalThis)),
    operations: [],
  };
}

/** A divergence the VM found. */
function diverged(err: ReplayDivergenceError): any {
  // The core frames the message with the error's docs link, as the JavaScript
  // orchestrator's error does: it takes the message without it.
  const message = err.message.replace(/\n╰▶ docs: \S+$/, '');
  return { type: 'diverged', message, eventId: err.eventId };
}

/** The run as the QuickJS runtime reads it. */
function toWorkflowRun(run: any): any {
  return {
    ...run,
    createdAt: toDate(run.createdAt),
    updatedAt: toDate(run.updatedAt),
    ...(run.startedAt !== undefined && { startedAt: toDate(run.startedAt) }),
    executionContext: run.executionContext ?? {},
  };
}

/** An event of the core's, as the World returns it. */
function toSdkEvent(event: any): any {
  const { data, ...rest } = event;
  return {
    ...rest,
    ...(data !== undefined && { eventData: data }),
    createdAt: toDate(event.createdAt),
  };
}

function toDate(value: unknown): Date | undefined {
  if (value === undefined || value === null) return undefined;
  return value instanceof Date ? value : new Date(value as number);
}

/** The VM's pending operations, as the core's sandbox operations. */
function operations(pending: PendingOperation[]): any[] {
  return pending.map((op): any => {
    switch (op.type) {
      case 'step':
        return {
          type: 'step',
          correlationId: op.correlationId,
          stepId: op.stepId,
          ...(op.input !== undefined && { input: op.input }),
          ...(op.serializationError !== undefined && {
            serializationError: encodeError(op.serializationError),
          }),
          hasCreatedEvent: op.hasCreatedEvent,
        };
      case 'wait':
        return {
          type: 'wait',
          correlationId: op.correlationId,
          resumeAt: new Date(op.resumeAt),
          hasCreatedEvent: op.hasCreatedEvent,
        };
      case 'rate':
        return {
          type: 'rate',
          correlationId: op.correlationId,
          key: op.key,
          limit: op.limit,
          periodMs: op.periodMs,
          ...(op.burst !== undefined && { burst: op.burst }),
          expiresAt: new Date(op.expiresAt),
          allowReservedKey: op.allowReservedKey === true,
          hasCreatedEvent: op.hasCreatedEvent,
          ...(op.resumeAt !== undefined && { resumeAt: new Date(op.resumeAt) }),
          ...(op.createdSlot !== undefined && { createdSlot: op.createdSlot }),
        };
      case 'lock':
        return {
          type: 'lock',
          correlationId: op.correlationId,
          key: op.key,
          concurrency: op.concurrency,
          leaseTtlMs: op.leaseTtlMs,
          allowReservedKey: op.allowReservedKey === true,
          hasCreatedEvent: op.hasCreatedEvent,
          ...(op.retryAt !== undefined && { retryAt: new Date(op.retryAt) }),
          ...(op.createdSlot !== undefined && { createdSlot: op.createdSlot }),
        };
      case 'lock_release':
        return {
          type: 'lockRelease',
          correlationId: op.correlationId,
          key: op.key,
          fencingToken: op.fencingToken,
          ...(op.acquiredSlot !== undefined && {
            acquiredSlot: op.acquiredSlot,
          }),
          hasCreatedEvent: op.hasCreatedEvent,
        };
      case 'hook':
        return {
          type: 'hook',
          correlationId: op.correlationId,
          token: op.token,
          ...(op.tokenRetentionUntil !== undefined && {
            tokenRetentionUntil: new Date(op.tokenRetentionUntil),
          }),
          isWebhook: op.isWebhook === true,
          force: op.force === true,
          ...(op.metadata !== undefined && { metadata: op.metadata }),
          hasCreatedEvent: op.hasCreatedEvent,
          startHook: op.startHook === true,
          isSystem: op.isSystem === true,
          isAbortSignal: op.isAbortSignal === true,
          abortRequested: op.abortRequested === true,
          ...(op.abortPayload !== undefined && {
            abortPayload: op.abortPayload,
          }),
          disposed: op.disposed === true,
          hasGetConflictAwaiter: op.hasGetConflictAwaiter === true,
        };
      case 'attribute':
        return {
          type: 'attribute',
          correlationId: op.correlationId,
          changes: op.changes,
          allowReservedAttributes: op.allowReservedAttributes === true,
          hasCreatedEvent: op.hasCreatedEvent,
        };
      case 'hook_dispose':
        return {
          type: 'hookDispose',
          correlationId: op.correlationId,
          ...(op.token !== undefined && { token: op.token }),
          hasCreatedEvent: op.hasCreatedEvent,
        };
      default:
        throw new WorkflowRuntimeError(
          `internal error: unknown QuickJS operation ${(op as any).type}`
        );
    }
  });
}

/** A step's `SerializationError`, as the core records a step's failure. */
function encodeError(error: unknown): Uint8Array {
  return devl(
    devalueCodec.serialize(error, 'step', { global: globalThis } as any)
  );
}
