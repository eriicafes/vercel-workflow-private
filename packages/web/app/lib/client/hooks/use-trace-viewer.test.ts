import { act, renderHook, waitFor } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { useWorkflowTraceViewerData } from './use-trace-viewer';

vi.mock('@workflow/web-shared', () => ({
  hydrateResourceIO: <T>(x: T): T => x,
}));

vi.mock('~/lib/rpc-client', () => ({
  fetchRun: vi.fn(),
  fetchEvents: vi.fn(),
}));

import type { WorkflowRun } from '@workflow/world';
import { fetchEvents, fetchRun } from '~/lib/rpc-client';

const env = { SOME_VAR: 'test' };

const WORKFLOW_RUN: WorkflowRun = {
  runId: 'run-1',
  deploymentId: 'deployment-1',
  workflowName: 'workflow-1',
  input: {},
  createdAt: new Date(),
  updatedAt: new Date(),
  status: 'running',
  output: undefined,
  error: undefined,
  completedAt: undefined,
  specVersion: 1,
  executionContext: {},
  expiredAt: undefined,
  startedAt: undefined,
};

function emptyPage() {
  return Promise.resolve({
    success: true as const,
    data: { data: [], cursor: undefined, hasMore: false },
  });
}

// Mirrors AUTO_LOAD_MAX_EVENTS in use-trace-viewer.ts. Keep in sync.
const AUTO_LOAD_MAX_EVENTS = 500;

function makeEvents(start: number, count: number) {
  return Array.from({ length: count }, (_, i) => ({
    eventId: `evt-${start + i}`,
    runId: 'run-1',
    eventType: 'step_created',
    correlationId: `step-${start + i}`,
    createdAt: new Date(),
    eventData: {},
  })) as any;
}

function eventsPage(
  data: unknown[],
  { cursor, hasMore }: { cursor?: string; hasMore: boolean }
) {
  return { success: true as const, data: { data, cursor, hasMore } };
}

// `withData: true` is the one-shot encryption probe in fetchAllData — never a
// pagination fetch. Tests count only the real (withData: false) page fetches.
function isProbe(call: unknown[]): boolean {
  return Boolean((call[2] as { withData?: boolean } | undefined)?.withData);
}
function pageFetchCount(): number {
  return vi.mocked(fetchEvents).mock.calls.filter((c) => !isProbe(c)).length;
}

function deferred<T>() {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>((r) => {
    resolve = r;
  });
  return { promise, resolve };
}

describe('useWorkflowTraceViewerData', () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  it('shows complete trace data on load', async () => {
    vi.mocked(fetchRun).mockResolvedValue({
      success: true,
      data: WORKFLOW_RUN,
    });
    vi.mocked(fetchEvents).mockReturnValue(emptyPage());

    const { result } = renderHook(() =>
      useWorkflowTraceViewerData(env, 'run-1')
    );

    await waitFor(() => {
      expect(result.current.loading).toBe(false);
    });

    expect(result.current.run).toEqual(WORKFLOW_RUN);
    expect(result.current.events).toEqual([]);
    expect(result.current.error).toBeNull();
  });

  it('shows error when run cannot be loaded', async () => {
    vi.mocked(fetchRun).mockResolvedValue({
      success: false,
      error: {
        message: 'run not found',
        layer: 'API' as const,
        cause: 'missing',
        request: { operation: 'fetchRun', params: {} },
      },
    });
    vi.mocked(fetchEvents).mockReturnValue(emptyPage());

    const { result } = renderHook(() =>
      useWorkflowTraceViewerData(env, 'run-1')
    );

    await waitFor(() => {
      expect(result.current.loading).toBe(false);
    });

    expect(result.current.error?.message).toBe('run not found');
  });

  it('shows events associated with the run', async () => {
    vi.mocked(fetchRun).mockResolvedValue({
      success: true,
      data: WORKFLOW_RUN,
    });
    vi.mocked(fetchEvents).mockResolvedValue({
      success: true,
      data: {
        data: [
          {
            eventId: 'evt-1',
            runId: 'run-1',
            eventType: 'step_created',
            correlationId: 'step-1',
            createdAt: new Date(),
            eventData: { stepName: 'myStep' },
          },
        ] as any,
        cursor: undefined,
        hasMore: false,
      },
    });

    const { result } = renderHook(() =>
      useWorkflowTraceViewerData(env, 'run-1')
    );

    await waitFor(() => {
      expect(result.current.loading).toBe(false);
    });

    expect(result.current.events).toHaveLength(1);
    expect(result.current.events[0]).toMatchObject({ eventId: 'evt-1' });
  });

  it('uses correct page sizes for initial load', async () => {
    vi.mocked(fetchRun).mockResolvedValue({
      success: true,
      data: WORKFLOW_RUN,
    });
    vi.mocked(fetchEvents).mockReturnValue(emptyPage());

    const { result } = renderHook(() =>
      useWorkflowTraceViewerData(env, 'run-1')
    );

    await waitFor(() => {
      expect(result.current.loading).toBe(false);
    });

    // Initial fetch should use INITIAL_PAGE_SIZE
    expect(vi.mocked(fetchEvents)).toHaveBeenCalledWith(
      env,
      'run-1',
      expect.objectContaining({
        sortOrder: 'asc',
        withData: false,
      })
    );
  });

  it('reports hasMoreTraceData when events have more pages', async () => {
    vi.mocked(fetchRun).mockResolvedValue({
      success: true,
      data: WORKFLOW_RUN,
    });
    vi.mocked(fetchEvents).mockResolvedValue({
      success: true,
      data: {
        data: [],
        cursor: 'next-cursor',
        hasMore: true,
      },
    });

    const { result } = renderHook(() =>
      useWorkflowTraceViewerData(env, 'run-1')
    );

    await waitFor(() => {
      expect(result.current.loading).toBe(false);
    });

    expect(result.current.hasMoreTraceData).toBe(true);
  });

  it('auto-backfills pages only until events reach AUTO_LOAD_MAX_EVENTS', async () => {
    vi.mocked(fetchRun).mockResolvedValue({
      success: true,
      data: WORKFLOW_RUN,
    });

    // Every page reports more is available, so the only thing that can stop the
    // auto-backfill is the event cap itself.
    let next = 0;
    vi.mocked(fetchEvents).mockImplementation((_env, _runId, opts: any) => {
      if (opts?.withData) {
        return Promise.resolve(eventsPage([], { hasMore: false }));
      }
      const page = makeEvents(next, 100);
      next += 100;
      return Promise.resolve(
        eventsPage(page, { cursor: `c-${next}`, hasMore: true })
      );
    });

    const { result } = renderHook(() =>
      useWorkflowTraceViewerData(env, 'run-1')
    );

    await waitFor(() => {
      expect(result.current.events).toHaveLength(AUTO_LOAD_MAX_EVENTS);
    });

    // Stopped exactly at the cap: initial page + 4 backfill pages (100 each),
    // even though hasMore is still true.
    expect(pageFetchCount()).toBe(5);
    expect(result.current.events).toHaveLength(AUTO_LOAD_MAX_EVENTS);
    expect(result.current.hasMoreTraceData).toBe(true);
  });

  it('does not load more once there are no more pages', async () => {
    vi.mocked(fetchRun).mockResolvedValue({
      success: true,
      data: WORKFLOW_RUN,
    });
    vi.mocked(fetchEvents).mockImplementation((_env, _runId, opts: any) => {
      if (opts?.withData) {
        return Promise.resolve(eventsPage([], { hasMore: false }));
      }
      return Promise.resolve(eventsPage(makeEvents(0, 1), { hasMore: false }));
    });

    const { result } = renderHook(() =>
      useWorkflowTraceViewerData(env, 'run-1')
    );

    await waitFor(() => {
      expect(result.current.loading).toBe(false);
    });
    expect(result.current.hasMoreTraceData).toBe(false);

    const before = pageFetchCount();
    await act(async () => {
      await result.current.loadMoreTraceData();
    });

    // !eventsHasMore short-circuits loadMoreTraceData — no extra fetch.
    expect(pageFetchCount()).toBe(before);
  });

  it('does not load more while a load is already in flight', async () => {
    vi.mocked(fetchRun).mockResolvedValue({
      success: true,
      data: WORKFLOW_RUN,
    });

    const pending = deferred<ReturnType<typeof eventsPage>>();
    let initialDone = false;
    vi.mocked(fetchEvents).mockImplementation((_env, _runId, opts: any) => {
      if (opts?.withData) {
        return Promise.resolve(eventsPage([], { hasMore: false }));
      }
      if (!initialDone) {
        initialDone = true;
        // Initial page already at the cap so auto-backfill never fires; the
        // only load-more calls are the explicit ones below.
        return Promise.resolve(
          eventsPage(makeEvents(0, AUTO_LOAD_MAX_EVENTS), {
            cursor: 'c1',
            hasMore: true,
          })
        );
      }
      // The load-more fetch hangs so we can observe the in-flight guard.
      return pending.promise;
    });

    const { result } = renderHook(() =>
      useWorkflowTraceViewerData(env, 'run-1')
    );

    await waitFor(() => {
      expect(result.current.events).toHaveLength(AUTO_LOAD_MAX_EVENTS);
    });

    // Kick off a load-more that stays in flight.
    act(() => {
      void result.current.loadMoreTraceData();
    });
    await waitFor(() => {
      expect(result.current.isLoadingMoreTraceData).toBe(true);
    });
    expect(pageFetchCount()).toBe(2); // initial + first load-more

    // A second call while the first is in flight is a no-op.
    await act(async () => {
      await result.current.loadMoreTraceData();
    });
    expect(pageFetchCount()).toBe(2);

    // Let the in-flight load settle so there are no dangling state updates.
    await act(async () => {
      pending.resolve(eventsPage([], { hasMore: false }));
      await pending.promise;
    });
    await waitFor(() => {
      expect(result.current.isLoadingMoreTraceData).toBe(false);
    });
  });
});

// Mirrors LIVE_UPDATE_INTERVAL_MS in use-trace-viewer.ts.
const POLL_MS = 5000;

/**
 * A World whose run grows between polls. Pages are served from `log` as a
 * World serves them: strictly after the cursor, which names the last event of
 * a page, and which an empty page leaves out.
 */
function liveWorld(initialEvents: number) {
  const world = {
    log: makeEvents(0, initialEvents) as { eventId: string }[],
    completed: false,
    grow(count: number) {
      world.log.push(...makeEvents(world.log.length, count));
    },
    /** Set to intercept a page read; return undefined to serve it as usual. */
    onPage: undefined as undefined | (() => unknown),
  };
  vi.mocked(fetchRun).mockImplementation(async () => ({
    success: true,
    data: {
      ...WORKFLOW_RUN,
      ...(world.completed
        ? { status: 'completed', completedAt: new Date() }
        : {}),
    } as WorkflowRun,
  }));
  vi.mocked(fetchEvents).mockImplementation(async (_env, _runId, opts) => {
    const { cursor, limit = 1000, withData } = opts;
    if (withData) return eventsPage([], { hasMore: false }) as any;
    const intercepted = await world.onPage?.();
    if (intercepted) return intercepted as any;
    const from = cursor
      ? world.log.findIndex((e) => e.eventId === cursor) + 1
      : 0;
    const data = world.log.slice(from, from + limit);
    return eventsPage(data, {
      cursor: data.at(-1)?.eventId,
      hasMore: from + limit < world.log.length,
    }) as any;
  });
  return world;
}

describe('useWorkflowTraceViewerData live polling', () => {
  beforeEach(() => {
    vi.resetAllMocks();
    vi.useFakeTimers();
  });

  afterEach(() => {
    vi.useRealTimers();
  });

  const advance = (ms: number) =>
    act(async () => {
      await vi.advanceTimersByTimeAsync(ms);
    });

  async function open() {
    const view = renderHook(
      ({ runId }) => useWorkflowTraceViewerData(env, runId, { live: true }),
      { initialProps: { runId: 'run-1' } }
    );
    await advance(0);
    return view;
  }

  /** Event ids shown, checked to be the first `count` of the log in order. */
  function expectShown(
    view: Awaited<ReturnType<typeof open>>,
    world: ReturnType<typeof liveWorld>,
    count = world.log.length
  ) {
    expect(view.result.current.events.map((e) => e.eventId)).toEqual(
      world.log.slice(0, count).map((e) => e.eventId)
    );
  }

  it('goes on from the end of the first page instead of from the start', async () => {
    const world = liveWorld(480);
    const view = await open();
    world.grow(5);
    await advance(POLL_MS);

    expectShown(view, world);
    expect(fetchEvents).toHaveBeenLastCalledWith(
      env,
      'run-1',
      expect.objectContaining({ cursor: 'evt-479' })
    );
  });

  it('reads every new page in one poll', async () => {
    const world = liveWorld(10);
    const view = await open();
    world.grow(2500);
    await advance(POLL_MS);

    expectShown(view, world);
    expect(view.result.current.hasMoreTraceData).toBe(false);
  });

  it('bounds one poll and goes on in the next, also once completed', async () => {
    const world = liveWorld(10);
    const view = await open();
    world.grow(12_000);
    world.completed = true;
    await advance(POLL_MS);
    expectShown(view, world, 10_010);

    await advance(POLL_MS);
    expectShown(view, world);

    const calls = vi.mocked(fetchEvents).mock.calls.length;
    await advance(POLL_MS * 3);
    expect(fetchEvents).toHaveBeenCalledTimes(calls);
  });

  it('shows the last events of a run that completed between polls, then stops', async () => {
    const world = liveWorld(10);
    const view = await open();
    world.grow(300);
    world.completed = true;
    await advance(POLL_MS);

    expect(view.result.current.run.status).toBe('completed');
    expectShown(view, world);

    const calls = vi.mocked(fetchEvents).mock.calls.length;
    await advance(POLL_MS * 3);
    expect(fetchEvents).toHaveBeenCalledTimes(calls);
  });

  it('reads events written while the poll that saw the completion was reading', async () => {
    const world = liveWorld(10);
    const view = await open();
    world.completed = true;
    // The run answers as completed; its last events land just after the page
    // read alongside it was taken.
    world.onPage = () => {
      world.onPage = undefined;
      const page = eventsPage([], { hasMore: false });
      world.grow(3);
      return page;
    };
    await advance(POLL_MS);
    expectShown(view, world);
  });

  it('retries the end of a completed run when reading it failed midway', async () => {
    const world = liveWorld(10);
    const view = await open();
    world.grow(2500);
    world.completed = true;
    let pages = 0;
    world.onPage = () => {
      pages++;
      if (pages === 2) {
        return {
          success: false,
          error: { message: 'connection lost', layer: 'API' },
        };
      }
    };
    await advance(POLL_MS);
    expectShown(view, world, 1010);
    expect(view.result.current.error?.message).toBe('connection lost');

    await advance(POLL_MS);
    expectShown(view, world);
    expect(view.result.current.error).toBeNull();
  });

  it('does not run through history the user has not loaded', async () => {
    const world = liveWorld(5000);
    const view = await open();
    expectShown(view, world, 500);

    await advance(POLL_MS);
    // One page of 100, however much history there is.
    expectShown(view, world, 600);
    expect(view.result.current.hasMoreTraceData).toBe(true);

    world.completed = true;
    await advance(POLL_MS);
    expectShown(view, world, 700);
    await advance(POLL_MS * 5);
    expectShown(view, world, 700);
    expect(view.result.current.hasMoreTraceData).toBe(true);
  });

  it('follows the log once the user has loaded its history', async () => {
    const world = liveWorld(550);
    const view = await open();
    expectShown(view, world, 500);
    await act(() => view.result.current.loadMoreTraceData());
    expectShown(view, world);

    world.grow(2500);
    await advance(POLL_MS);
    expectShown(view, world);
  });

  it('recovers from a first page that failed, without running through history', async () => {
    const world = liveWorld(5000);
    world.onPage = () => {
      world.onPage = undefined;
      return { success: false, error: { message: 'down', layer: 'API' } };
    };
    const view = await open();
    expectShown(view, world, 0);

    await advance(POLL_MS);
    // As on a normal open: filled up to the first 500, the rest on scroll.
    expect(view.result.current.events.length).toBeGreaterThanOrEqual(500);
    expect(view.result.current.events.length).toBeLessThan(1500);
    expect(view.result.current.hasMoreTraceData).toBe(true);
  });

  it('does not start a poll while one is in flight', async () => {
    const world = liveWorld(10);
    const view = await open();
    const pending = deferred<undefined>();
    world.grow(5);
    world.onPage = () => pending.promise;
    const before = pageFetchCount();
    await advance(POLL_MS * 4);
    expect(pageFetchCount()).toBe(before + 1);

    world.onPage = undefined;
    await act(async () => pending.resolve(undefined));
    expectShown(view, world);
    world.grow(5);
    await advance(POLL_MS);
    expectShown(view, world);
  });

  it('stops reading when unmounted in the middle of a poll', async () => {
    const world = liveWorld(10);
    const view = await open();
    world.grow(5000);
    const pending = deferred<undefined>();
    world.onPage = () => pending.promise;
    await advance(POLL_MS);
    const before = pageFetchCount();

    view.unmount();
    world.onPage = undefined;
    await act(async () => pending.resolve(undefined));
    await advance(POLL_MS * 3);
    expect(pageFetchCount()).toBe(before);
  });

  it('drops a page of the previous run when another run is opened', async () => {
    const world = liveWorld(10);
    const view = await open();
    const pending = deferred<undefined>();
    world.onPage = () => pending.promise;
    await advance(POLL_MS);

    world.onPage = undefined;
    world.log = makeEvents(9000, 3);
    view.rerender({ runId: 'run-2' });
    await advance(0);
    world.log.push(...makeEvents(9003, 1));
    await act(async () => pending.resolve(undefined));
    expectShown(view, world, 3);

    await advance(POLL_MS);
    expectShown(view, world);
  });
});
