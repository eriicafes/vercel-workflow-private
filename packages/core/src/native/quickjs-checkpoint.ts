/**
 * The checkpoints of a run on the QuickJS VM, for a delivery the native core
 * drives. The core decides when a delivery restores, captures, parks, stores
 * and deletes a run's VM heap, as the JavaScript orchestrator decides
 * (`spec9/delivery.ts`, `spec9/quickjs-entrypoint.ts`); this holds the bytes,
 * with the codec, parked cache and latches both use, so a heap stored or parked
 * by either runtime restores in the other.
 */
import type { World } from '@workflow/world';
import {
  eventIdToSlot,
  FIRST_EVENT_SLOT,
  SNAPSHOT_FORMAT_VERSION,
  type SnapshotMetadata,
  type WorkflowRun,
} from '@workflow/world';
import { runtimeLogger } from '../logger.js';
import { isQuickJSBaselineSnapshotEnabled } from '../runtime/constants.js';
import { resolveRunEncryptionKey } from '../runtime/helpers.js';
import { quickjsWasiVersion } from '../runtime/quickjs-assets.generated.js';
import {
  forgetRunAtSnapshotThreshold,
  latchOversizedSnapshotRun,
  liveHeapBytes,
  noteSnapshotThresholdProgress,
  oversizedSnapshotRuns,
  runsAtSnapshotThreshold,
  runsBelowSnapshotThreshold,
} from '../runtime/quickjs-delivery-shared.js';
import {
  getQuickJSBaselineDictionary,
  type PrebuiltQuickJSBaseline,
  type QuickJSWorkflowSession,
  registerPrebuiltQuickJSBaseline,
  type WorkflowAssetLoader,
} from '../runtime/quickjs-runtime.js';
import {
  checkSnapshotMetadataBounds,
  isSnapshotDictionaryCompressionAvailable,
  MAX_SNAPSHOT_PLAINTEXT_BYTES,
  openSnapshot,
  SnapshotRejectedError,
  sealSnapshot,
} from '../runtime/quickjs-snapshot-codec.js';
import {
  warnDictionaryFailure,
  warnOnce,
} from '../runtime/quickjs-snapshot-warnings.js';
import type { RetryExhaustionScan } from '../runtime/retry-exhaustion-warning.js';
import {
  deleteParkedQuickJSSnapshot,
  getParkedQuickJSCacheMaxEntryBytes,
  getParkedQuickJSCacheMinEvents,
  getParkedQuickJSSnapshot,
  isParkedQuickJSCacheEnabled,
  liveParkingEnabled,
  type ParkedLiveVM,
  type ParkedQuickJSSnapshot,
  setParkedQuickJSSnapshot,
  takeLiveVM,
  takeParkedInlineState,
} from '../runtime/spec9/quickjs-parked-cache.js';
import { positionCoveringHeap } from '../runtime/spec9/snapshot-position.js';
import {
  getSnapshotThresholdForHandler,
  isSnapshotThresholdConfigured,
  isUnencryptedSnapshottingAllowed,
  useQuickJSVm,
} from '../runtime/vm-mode.js';
import { safeWaitUntil } from '../runtime/wait-until.js';
import { stripInlineSourceMap } from '../source-map.js';
import * as Attribute from '../telemetry/semantic-conventions.js';
import { trace } from '../telemetry.js';

/** What a QuickJS host passes the delivery to build its baseline heap. */
export interface QuickJSAssets {
  quickjsBaseline?: PrebuiltQuickJSBaseline;
  loadAsset?: WorkflowAssetLoader;
}

/** A heap the delivery restores the workflow from. */
export type RestoreFrom =
  | {
      data: Uint8Array;
      metadata: SnapshotMetadata;
      inlineState?: ParkedQuickJSSnapshot['inlineState'];
    }
  | { live: ParkedLiveVM };

/** The core's `CheckpointCapture`. */
interface Capture {
  persist: boolean;
  park: boolean;
  eventsCursor: string;
  eventCount: number;
  slotTracked: boolean;
  neverMarked: boolean;
  fedThroughSlot?: number;
  eventsSincePersisted: number;
  /** The core's retry-exhaustion scan, which a parked heap carries. */
  scan?: CoreRetryScan;
}

/** The core's `CheckpointDone`. */
interface Done {
  capture?: Capture;
  evict?: boolean;
  delete?: boolean;
  forget?: boolean;
  belowThreshold?: boolean | null;
  parkedMiss?: string | null;
}

export class QuickJSCheckpoints {
  /** The parked entry the delivery's settings named. */
  private parked: ParkedQuickJSSnapshot | undefined;
  /** The stored heap the delivery loaded and opened. */
  private stored: { data: Uint8Array; metadata: SnapshotMetadata } | undefined;
  private key: ReturnType<typeof resolveRunEncryptionKey> | undefined;

  constructor(
    private readonly world: World,
    private readonly runId: string,
    private readonly workflowCode: string,
    /** The deployment's QuickJS files: its baseline heap and route
     * loader. */
    readonly assets: QuickJSAssets = {},
    /** The World the run's key is read from: the delivery's, which reads
     * it once. */
    private readonly keyWorld: World = world
  ) {}

  /** The run's encryption key, read once. */
  private runKey() {
    this.key ??= resolveRunEncryptionKey(this.keyWorld, this.runId);
    return this.key;
  }

  /** The core's `QuickJsSettings`, from this process's latches and cache. */
  settings(): any {
    const world = this.world as any;
    const runId = this.runId;
    this.parked = getParkedQuickJSSnapshot(this.world, runId);
    return {
      ...(process.env.WORKFLOW_SNAPSHOT_THRESHOLD !== undefined && {
        snapshotThreshold: process.env.WORKFLOW_SNAPSHOT_THRESHOLD,
      }),
      unencryptedSnapshots: isUnencryptedSnapshottingAllowed(),
      worldSnapshots: !!world.experimental_snapshots,
      runKeys: typeof world.getEncryptionKeyForRun === 'function',
      belowThreshold: runsBelowSnapshotThreshold.has(runId),
      atThreshold: runsAtSnapshotThreshold.has(runId),
      oversized: oversizedSnapshotRuns.has(runId),
      parking: isParkedQuickJSCacheEnabled(),
      parkingMinEvents: getParkedQuickJSCacheMinEvents(),
      ...(this.parked && { parked: parkedHint(this.parked) }),
    };
  }

  /**
   * Loads the run's stored snapshot and opens it, as the JavaScript
   * orchestrator probes it before it reads the log: reports where it is
   * unusable, with the same warnings, and holds the heap for the boot that
   * restores it.
   */
  /**
   * Whether a delivery uses a snapshot it loaded for `run`.
   */
  private async uses(run: any): Promise<boolean> {
    if (run.status !== 'running') return false;
    const workflowRunValue = workflowRun(run);
    try {
      if (!useQuickJSVm(workflowRunValue)) return false;
    } catch {
      return false;
    }
    return getSnapshotThresholdForHandler(workflowRunValue, () => {}) > 0;
  }

  async load(run: any): Promise<any> {
    const storage = (this.world as any).experimental_snapshots;
    const runId = this.runId;
    let loaded: { data: Uint8Array; metadata: SnapshotMetadata } | null;
    try {
      loaded = await storage.load(runId);
    } catch (err) {
      runtimeLogger.warn(
        'QuickJS runtime: snapshot load failed, falling back to full replay',
        {
          workflowRunId: runId,
          reason: 'load_failed',
          message: (err as Error)?.message,
        }
      );
      return { type: 'unusable', stored: false, reason: 'load_failed' };
    }
    if (loaded === null) return { type: 'missing' };
    // The JavaScript orchestrator uses the snapshot it loaded beside its read
    // of the run only for a running run on QuickJS that snapshots; the core
    // then ignores it.
    if (!(await this.uses(run))) return { type: 'missing' };
    const unusable = (reason?: string) => ({
      type: 'unusable',
      stored: true,
      ...(reason !== undefined && { reason }),
    });
    const key = await this.runKey();
    if (!key && !isUnencryptedSnapshottingAllowed()) {
      if (isSnapshotThresholdConfigured(workflowRun(run))) {
        warnOnce('snapshot-unencrypted', () =>
          runtimeLogger.warn(
            'QuickJS runtime: VM snapshotting is configured but this run has no encryption key; ' +
              'snapshots are disabled. Set WORKFLOW_SNAPSHOT_ALLOW_UNENCRYPTED=1 to store them unencrypted.',
            { workflowRunId: runId }
          )
        );
      }
      return unusable();
    }
    const metadata = loaded.metadata;
    const version = metadata.formatVersion;
    const outOfBounds = checkSnapshotMetadataBounds(metadata);
    if (
      version !== SNAPSHOT_FORMAT_VERSION ||
      metadata.rngDraws === undefined ||
      metadata.serdeRootPtr === undefined ||
      metadata.engineVersion !== quickjsWasiVersion
    ) {
      runtimeLogger.warn(
        'QuickJS runtime: snapshot format/engine mismatch, falling back to full replay',
        {
          workflowRunId: runId,
          snapshotVersion: version,
          expectedVersion: SNAPSHOT_FORMAT_VERSION,
          snapshotEngine: metadata.engineVersion,
          expectedEngine: quickjsWasiVersion,
        }
      );
      return unusable('format_mismatch');
    }
    if (outOfBounds) {
      runtimeLogger.warn(
        'QuickJS runtime: snapshot metadata out of bounds, falling back to full replay',
        { workflowRunId: runId, message: outOfBounds }
      );
      return unusable('out_of_bounds');
    }
    if (
      typeof metadata.eventsCursor !== 'string' ||
      metadata.eventsCursor.length === 0 ||
      metadata.eventCount === undefined ||
      metadata.eventCount < 2
    ) {
      return unusable('invalid_count');
    }
    try {
      const data = await openSnapshot({
        runId,
        stored: loaded.data,
        metadata,
        encryptionKey: key,
        getDictionary: () => this.dictionary(run.workflowName),
      });
      this.stored = { data, metadata };
    } catch (err) {
      const reason =
        err instanceof SnapshotRejectedError ? err.reason : 'load_failed';
      runtimeLogger.warn(
        'QuickJS runtime: snapshot load failed, falling back to full replay',
        { workflowRunId: runId, reason, message: (err as Error)?.message }
      );
      return unusable(reason);
    }
    return {
      type: 'loaded',
      eventsCursor: metadata.eventsCursor,
      eventCount: metadata.eventCount,
    };
  }

  /** The deployment's baseline heap, which snapshots compress against. */
  private dictionary(workflowName: string) {
    registerPrebuiltQuickJSBaseline(
      this.assets.quickjsBaseline,
      this.assets.loadAsset
    );
    if (!isQuickJSBaselineSnapshotEnabled()) return Promise.resolve(undefined);
    return getQuickJSBaselineDictionary(
      stripInlineSourceMap(this.workflowCode),
      workflowName,
      this.assets.loadAsset
    );
  }

  /** The heap a boot restores from `source`. */
  restoreFrom(source: 'parked' | 'storage'): RestoreFrom | undefined {
    if (source === 'storage') return this.stored;
    const parked = this.parked;
    if (!parked) return undefined;
    if ('session' in parked.data) return { live: parked.data };
    return {
      data: parked.data,
      metadata: parked.metadata,
      inlineState: takeParkedInlineState(this.world, this.runId, parked.data),
    };
  }

  /** Takes the live VM a restore resumes, unless another delivery took it. */
  takeLive(live: ParkedLiveVM): QuickJSWorkflowSession | undefined {
    return takeLiveVM(this.world, this.runId, live);
  }

  /** Evicts the parked entry the restore came from. */
  evictParked(): void {
    if (this.parked) {
      deleteParkedQuickJSSnapshot(this.world, this.runId, this.parked.data);
    }
  }

  /**
   * Carries out what the core decided as the delivery ends, while the
   * workflow's session is alive: drops, captures, parks and stores the run's
   * heap as the JavaScript orchestrator does. Returns whether the session went
   * to the parked cache live, which then owns it.
   */
  async done(
    done: Done,
    session: QuickJSWorkflowSession | undefined,
    run: any,
    span?: { addEvent(name: string, attributes?: any): void }
  ): Promise<boolean> {
    const world = this.world;
    const runId = this.runId;
    const storage = (world as any).experimental_snapshots;
    if (done.parkedMiss != null) {
      span?.addEvent('workflow.quickjs.snapshot.parked_miss', {
        reason: done.parkedMiss,
      });
      runtimeLogger.debug(
        'QuickJS runtime: parked snapshot not usable, falling back to a full load',
        { workflowRunId: runId, reason: done.parkedMiss }
      );
    }
    if (done.evict) {
      deleteParkedQuickJSSnapshot(
        world,
        runId,
        done.parkedMiss != null ? this.parked?.data : undefined
      );
    }
    if (done.forget) forgetRunAtSnapshotThreshold(runId);
    if (done.delete && storage) {
      safeWaitUntil(
        Promise.resolve().then(() => storage.delete(runId)),
        (err) => {
          runtimeLogger.debug('QuickJS runtime: snapshot delete failed', {
            workflowRunId: runId,
            message: (err as Error)?.message,
          });
        }
      );
    }
    if (done.belowThreshold != null) {
      noteSnapshotThresholdProgress(runId, done.belowThreshold);
    }
    const capture = done.capture;
    if (!capture || !session) return false;
    if (
      !capture.persist &&
      session.linearMemoryBytes + (session.inlineState?.estimatedBytes ?? 0) >=
        getParkedQuickJSCacheMaxEntryBytes()
    ) {
      return false;
    }
    const covering = {
      eventsCursor: capture.eventsCursor,
      eventsThroughCursor: capture.eventCount,
      slotTracked: capture.slotTracked,
      neverMarked: capture.neverMarked,
      fedThroughSlot: capture.fedThroughSlot,
    };
    try {
      if (
        !capture.persist &&
        liveParkingEnabled() &&
        session.parkLive &&
        session.resumeLive &&
        capture.slotTracked &&
        capture.fedThroughSlot !== undefined
      ) {
        const fedCount = capture.fedThroughSlot - FIRST_EVENT_SLOT + 1;
        const position =
          capture.eventCount === fedCount
            ? {
                eventsCursor: capture.eventsCursor,
                eventCount: capture.eventCount,
              }
            : await heapPosition(world, runId, covering);
        if (!position || position.eventCount !== fedCount) return false;
        return setParkedQuickJSSnapshot(world, runId, {
          data: {
            session,
            byteLength: session.linearMemoryBytes,
            workflowCode: stripInlineSourceMap(this.workflowCode),
            deploymentId: run.deploymentId,
          },
          metadata: {
            ...session.parkLive(),
            ...position,
            createdAt: new Date(),
            formatVersion: SNAPSHOT_FORMAT_VERSION,
          } as SnapshotMetadata,
          cachedAtMs: Date.now(),
          eventsSincePersisted: capture.eventsSincePersisted,
          retryExhaustionScan: scanFromCore(capture.scan),
        });
      }
      const snapshot = {
        ...session.snapshot(),
        ...covering,
        heapBytes: capture.persist ? liveHeapBytes(session) : undefined,
      };
      const persist = capture.persist && !!storage;
      const park =
        capture.park &&
        snapshot.data.byteLength <= getParkedQuickJSCacheMaxEntryBytes();
      if (snapshot.data.byteLength > MAX_SNAPSHOT_PLAINTEXT_BYTES) {
        latchOversizedSnapshotRun(runId);
        if (!this.restored) forgetRunAtSnapshotThreshold(runId);
        runtimeLogger.warn(
          'QuickJS runtime: snapshot exceeds the size ceiling, skipping persist for the rest of this run',
          {
            workflowRunId: runId,
            plaintextBytes: snapshot.data.byteLength,
            maxBytes: MAX_SNAPSHOT_PLAINTEXT_BYTES,
          }
        );
        return false;
      }
      await this.store(snapshot, run, {
        persist,
        park,
        eventsSincePersisted: persist ? 0 : capture.eventsSincePersisted,
        inlineState: session.inlineState,
        retryExhaustionScan: scanFromCore(capture.scan),
      });
    } catch (err) {
      runtimeLogger.warn('QuickJS runtime: snapshot capture failed', {
        workflowRunId: runId,
        message: (err as Error)?.message,
      });
    }
    return false;
  }

  /** The delivery restored the workflow from a heap. */
  restored = false;

  /**
   * Parks the captured heap now when its cursor covers it, and stores it
   * (and parks it when it couldn't yet) after the delivery's response,
   * once `positionCoveringHeap` proved the cursor that covers it.
   */
  private async store(
    snapshot: ReturnType<QuickJSWorkflowSession['snapshot']> & {
      eventsCursor: string;
      eventsThroughCursor: number;
      slotTracked: boolean;
      neverMarked: boolean;
      fedThroughSlot: number | undefined;
      heapBytes?: number;
    },
    run: any,
    how: {
      persist: boolean;
      park: boolean;
      eventsSincePersisted: number;
      inlineState: ParkedQuickJSSnapshot['inlineState'];
      retryExhaustionScan: RetryExhaustionScan | undefined;
    }
  ): Promise<void> {
    const world = this.world;
    const runId = this.runId;
    const storage = (world as any).experimental_snapshots;
    const metadataAt = (
      eventsCursor: string,
      eventCount: number,
      createdAt: Date
    ): SnapshotMetadata => ({
      eventsCursor,
      createdAt,
      eventCount,
      rngDraws: snapshot.rngDraws,
      lastUlid: snapshot.lastUlid,
      serdeRootPtr: snapshot.serdeRootPtr,
      clockMs: snapshot.clockMs,
      engineVersion: snapshot.engineVersion,
      formatVersion: SNAPSHOT_FORMAT_VERSION,
      ...(snapshot.heapBytes !== undefined
        ? { heapBytes: snapshot.heapBytes }
        : {}),
    });
    const parkAt = (metadata: SnapshotMetadata) =>
      setParkedQuickJSSnapshot(world, runId, {
        inlineState: how.inlineState,
        data: snapshot.data,
        metadata,
        cachedAtMs: Date.now(),
        eventsSincePersisted: how.eventsSincePersisted,
        retryExhaustionScan: how.retryExhaustionScan,
      });
    let parked = false;
    if (how.park) {
      const covers =
        !snapshot.slotTracked ||
        snapshot.neverMarked ||
        snapshot.fedThroughSlot === undefined ||
        snapshot.eventsThroughCursor ===
          snapshot.fedThroughSlot - FIRST_EVENT_SLOT + 1;
      if (covers) {
        parkAt(
          metadataAt(
            snapshot.eventsCursor,
            snapshot.eventsThroughCursor,
            new Date()
          )
        );
        parked = true;
      }
    }
    const createdAt = new Date();
    if (how.persist) {
      const alsoPark = how.park && !parked;
      safeWaitUntil(
        trace('workflow.quickjs.snapshot.save', async (span) => {
          await new Promise((resolve) => setImmediate(resolve));
          const t0 = performance.now();
          const position = await heapPosition(world, runId, snapshot);
          if (!position) return;
          const metadata = metadataAt(
            position.eventsCursor,
            position.eventCount,
            createdAt
          );
          if (alsoPark) parkAt(metadata);
          const dictionary =
            isQuickJSBaselineSnapshotEnabled() &&
            isSnapshotDictionaryCompressionAvailable()
              ? await this.dictionary(run.workflowName).catch(
                  warnDictionaryFailure
                )
              : undefined;
          if (dictionary) metadata.baselineDigest = dictionary.digest;
          metadata.plaintextBytes = snapshot.data.byteLength;
          const toStore = await sealSnapshot({
            runId,
            heap: snapshot.data,
            metadata,
            encryptionKey: await this.runKey(),
            dictionary,
          });
          await storage.save(runId, toStore, metadata);
          const status = await world.runs
            .get(runId, { resolveData: 'none' })
            .then((found) => found.status)
            .catch(() => undefined);
          if (
            status === 'completed' ||
            status === 'failed' ||
            status === 'cancelled'
          ) {
            deleteParkedQuickJSSnapshot(world, runId);
            await storage.delete(runId);
          }
          span?.setAttributes({
            ...Attribute.WorkflowRunId(runId),
            ...Attribute.QuickJSSnapshotSaveMs(
              Math.round(performance.now() - t0)
            ),
            ...Attribute.QuickJSSnapshotPlaintextBytes(
              snapshot.data.byteLength
            ),
            ...Attribute.QuickJSSnapshotStoredBytes(toStore.byteLength),
          });
        }),
        (err) => {
          runtimeLogger.warn('QuickJS runtime: snapshot save failed', {
            workflowRunId: runId,
            message: (err as Error)?.message,
          });
        }
      );
    } else if (how.park && !parked) {
      safeWaitUntil(
        (async () => {
          await new Promise((resolve) => setImmediate(resolve));
          const position = await heapPosition(world, runId, snapshot);
          if (!position) return;
          parkAt(
            metadataAt(position.eventsCursor, position.eventCount, createdAt)
          );
        })(),
        (err) => {
          runtimeLogger.debug(
            'QuickJS runtime: parked snapshot position failed',
            { workflowRunId: runId, message: (err as Error)?.message }
          );
        }
      );
    }
  }
}

/** A parked entry as the core's `ParkedCheckpoint`. */
function parkedHint(entry: ParkedQuickJSSnapshot): any {
  const metadata = entry.metadata;
  const valid =
    metadata.formatVersion === SNAPSHOT_FORMAT_VERSION &&
    metadata.rngDraws !== undefined &&
    ('session' in entry.data || metadata.serdeRootPtr !== undefined) &&
    !checkSnapshotMetadataBounds(metadata) &&
    typeof metadata.eventsCursor === 'string' &&
    metadata.eventsCursor.length > 0 &&
    metadata.eventCount !== undefined &&
    metadata.eventCount >= 2;
  const unusable = !valid
    ? 'invalid_metadata'
    : metadata.engineVersion !== quickjsWasiVersion
      ? 'format_mismatch'
      : undefined;
  return {
    eventsCursor:
      typeof metadata.eventsCursor === 'string' ? metadata.eventsCursor : '',
    eventCount: metadata.eventCount ?? 0,
    ...(unusable !== undefined && { unusable }),
    eventsSincePersisted: entry.eventsSincePersisted,
    ...(entry.retryExhaustionScan && {
      scan: scanToCore(entry.retryExhaustionScan),
    }),
  };
}

/**
 * The core's `RetryScan`: a parked heap's scan with each map as an object.
 */
interface CoreRetryScan {
  counts: Record<string, number>;
  retried: Record<string, string | null>;
  lastStepEvent: Record<string, string>;
  starts: Record<string, { bare: number; byOwner: Record<string, number> }>;
  throughSlot?: number;
}

/** The core's scan of a capture as a parked heap's. */
function scanFromCore(
  scan: CoreRetryScan | undefined
): RetryExhaustionScan | undefined {
  if (!scan) return undefined;
  return {
    counts: new Map(Object.entries(scan.counts ?? {})),
    retried: new Map(
      Object.entries(scan.retried ?? {}).map(([id, name]) => [
        id,
        name ?? undefined,
      ])
    ),
    lastStepEvent: new Map(Object.entries(scan.lastStepEvent ?? {})),
    starts: new Map(
      Object.entries(scan.starts ?? {}).map(([id, counts]) => [
        id,
        {
          bare: counts.bare ?? 0,
          byOwner: new Map(Object.entries(counts.byOwner ?? {})),
        },
      ])
    ),
    throughSlot: scan.throughSlot,
  };
}

/** A parked heap's scan as the core's. */
function scanToCore(scan: RetryExhaustionScan): CoreRetryScan {
  return {
    counts: Object.fromEntries(scan.counts),
    retried: Object.fromEntries(
      [...scan.retried].map(([id, name]) => [id, name ?? null])
    ),
    lastStepEvent: Object.fromEntries(scan.lastStepEvent),
    starts: Object.fromEntries(
      [...scan.starts].map(([id, counts]) => [
        id,
        { bare: counts.bare, byOwner: Object.fromEntries(counts.byOwner) },
      ])
    ),
    ...(scan.throughSlot !== undefined && { throughSlot: scan.throughSlot }),
  };
}

/** The run as the snapshot helpers read it. */
function workflowRun(run: any): WorkflowRun {
  return { ...run, executionContext: run.executionContext ?? {} };
}

/**
 * The cursor after exactly the positions the heap consumed, read with a
 * page that ends there, when the captured cursor lags them: `undefined`
 * when it doesn't, or the log doesn't hold those positions one after the
 * other.
 */
async function exactPosition(
  world: World,
  runId: string,
  captured: Parameters<typeof positionCoveringHeap>[2]
): Promise<{ eventsCursor: string; eventCount: number } | undefined> {
  const fed = captured.fedThroughSlot;
  if (!captured.slotTracked || fed === undefined) return undefined;
  const through = captured.eventsThroughCursor;
  const want = fed - FIRST_EVENT_SLOT + 1 - through;
  if (want <= 0) return undefined;
  const page = await world.events.list({
    runId,
    pagination: {
      sortOrder: 'asc',
      cursor: captured.eventsCursor,
      limit: want,
    },
    resolveData: 'none',
  } as any);
  if (page.data.length !== want || page.cursor == null) return undefined;
  let expected = through + FIRST_EVENT_SLOT;
  for (const event of page.data) {
    if (eventIdToSlot(event.eventId) !== expected) return undefined;
    expected++;
  }
  return { eventsCursor: page.cursor, eventCount: through + want };
}

/**
 * The log position that covers the captured heap: its exact position when the
 * captured cursor lags it, else `positionCoveringHeap`. The JavaScript
 * orchestrator moves its read cursor with its writes' inline deltas; the core's
 * cursor is its last read's.
 */
async function heapPosition(
  world: World,
  runId: string,
  captured: Parameters<typeof positionCoveringHeap>[2]
): Promise<{ eventsCursor: string; eventCount: number } | undefined> {
  const fed = captured.fedThroughSlot;
  if (
    captured.slotTracked &&
    fed !== undefined &&
    captured.eventsThroughCursor === fed - FIRST_EVENT_SLOT + 1
  ) {
    // A cursor through exactly the heap's positions covers it, whatever
    // the log holds after them.
    return {
      eventsCursor: captured.eventsCursor,
      eventCount: captured.eventsThroughCursor,
    };
  }
  return (
    (await exactPosition(world, runId, captured)) ??
    positionCoveringHeap(world, runId, captured)
  );
}
