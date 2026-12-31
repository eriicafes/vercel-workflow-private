import { hasEncryptedFields, hydrateResourceIO } from '@workflow/web-shared';
import type { Event, WorkflowRun } from '@workflow/world';
import { useCallback, useEffect, useRef, useState } from 'react';
import { unwrapServerActionResult } from '~/lib/client/workflow-errors';
import { mergeById, pollResource } from '~/lib/client/workflow-primitives';
import { fetchEvents, fetchRun } from '~/lib/rpc-client';
import type { EnvMap } from '~/lib/types';

/** Page size of a poll while there is history the user has not loaded. */
const LIVE_POLL_LIMIT = 100;
/**
 * Page size and most pages of a poll that follows the end of the log. Together
 * they bound what one poll reads after a burst; the next one goes on from there.
 */
const LIVE_FOLLOW_LIMIT = 1000;
const LIVE_FOLLOW_MAX_PAGES = 10;
const INITIAL_PAGE_SIZE = 500;
const LOAD_MORE_PAGE_SIZE = 100;
const LIVE_UPDATE_INTERVAL_MS = 5000;
const AUTO_LOAD_MAX_EVENTS = 500;

/**
 * How far the event log has been read:
 * - `behind`: not to its end. There is history the user has not loaded, or
 *   the first page failed.
 * - `following`: to its end while the run was still going, so polls read
 *   everything new.
 * - `complete`: to its end after the run had completed. Nothing more comes.
 */
type LogPosition = 'behind' | 'following' | 'complete';

/**
 * Returns (and keeps up-to-date) the Run and Events for a workflow run.
 * The trace viewer builds spans entirely from events — Steps and Hooks
 * are fetched on-demand by the detail sidebar, not here.
 */
export function useWorkflowTraceViewerData(
  env: EnvMap,
  runId: string,
  options: { live?: boolean } = {}
) {
  const { live = false } = options;

  const [run, setRun] = useState<WorkflowRun | null>(null);
  const [events, setEvents] = useState<Event[]>([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<Error | null>(null);

  const [eventsCursor, setEventsCursor] = useState<string | undefined>();
  const [eventsHasMore, setEventsHasMore] = useState(false);
  const [isLoadingMoreTraceData, setIsLoadingMoreTraceData] = useState(false);
  const [hasEncryptedData, setHasEncryptedData] = useState(false);

  const [logPosition, setLogPosition] = useState<LogPosition>('behind');

  const isFetchingRef = useRef(false);
  // One object per run on screen. A poll that finds another one in its place
  // belongs to a run that is no longer shown, or to an unmounted view.
  const sessionRef = useRef<{ polling: boolean } | null>(null);
  const mountedRef = useRef(true);
  const [initialLoadCompleted, setInitialLoadCompleted] = useState(false);

  // Fetch Run + first page of Events. These are the only two resources
  // needed to render the trace viewer.
  const fetchAllData = useCallback(async () => {
    if (isFetchingRef.current) {
      return;
    }

    isFetchingRef.current = true;
    setLoading(true);
    setError(null);

    const [runResult, eventsResult] = await Promise.all([
      unwrapServerActionResult(fetchRun(env, runId, 'none')),
      unwrapServerActionResult(
        fetchEvents(env, runId, {
          sortOrder: 'asc',
          limit: INITIAL_PAGE_SIZE,
          withData: false,
        })
      ),
    ]);

    if (runResult.error) {
      setError(runResult.error);
    } else {
      setRun(hydrateResourceIO(runResult.result));
    }

    const initialEvents = eventsResult.error
      ? []
      : eventsResult.result.data.map(hydrateResourceIO);

    setEvents(mergeById<Event>([], initialEvents, 'eventId'));
    // Kept on the last page too: polls go on from it.
    setEventsCursor(eventsResult.result?.cursor);
    setEventsHasMore(
      Boolean(!eventsResult.error && eventsResult.result.hasMore)
    );
    if (eventsResult.error || eventsResult.result.hasMore) {
      setLogPosition('behind');
    } else {
      setLogPosition(runResult.result?.completedAt ? 'complete' : 'following');
    }

    setLoading(false);
    setInitialLoadCompleted(true);
    isFetchingRef.current = false;

    if (!runResult.error && eventsResult.error) {
      setError(eventsResult.error);
    }

    // Detect encryption: newer runs store a flag in executionContext.
    // For older runs that lack the flag, fall back to a probe fetch.
    if (!runResult.error) {
      const ctx = runResult.result.executionContext as
        | Record<string, unknown>
        | undefined;
      if (
        ctx?.features &&
        (ctx.features as Record<string, unknown>).encryption
      ) {
        setHasEncryptedData(true);
      } else {
        unwrapServerActionResult(
          fetchEvents(env, runId, {
            sortOrder: 'asc',
            limit: 1,
            withData: true,
          })
        )
          .then((probeResult) => {
            if (
              mountedRef.current &&
              !probeResult.error &&
              probeResult.result.data.some((e) =>
                hasEncryptedFields(hydrateResourceIO(e))
              )
            ) {
              setHasEncryptedData(true);
            }
          })
          .catch(() => {});
      }
    }
  }, [env, runId]);

  const loadMoreTraceData = useCallback(async () => {
    if (
      isFetchingRef.current ||
      !initialLoadCompleted ||
      isLoadingMoreTraceData ||
      !eventsHasMore
    ) {
      return;
    }

    setIsLoadingMoreTraceData(true);
    try {
      const nextEventsResult = await unwrapServerActionResult(
        fetchEvents(env, runId, {
          cursor: eventsCursor,
          sortOrder: 'asc',
          limit: LOAD_MORE_PAGE_SIZE,
          withData: false,
        })
      );

      if (nextEventsResult.error) {
        setError(nextEventsResult.error);
      } else {
        const nextEvents = nextEventsResult.result.data.map(hydrateResourceIO);

        if (nextEvents.length > 0) {
          setEvents((prev) => mergeById(prev, nextEvents, 'eventId'));
        }

        setEventsHasMore(Boolean(nextEventsResult.result.hasMore));
        if (nextEventsResult.result.cursor) {
          setEventsCursor(nextEventsResult.result.cursor);
        }
        if (!nextEventsResult.result.hasMore) {
          setLogPosition(run?.completedAt ? 'complete' : 'following');
        }
      }
    } finally {
      setIsLoadingMoreTraceData(false);
    }
  }, [
    env,
    runId,
    initialLoadCompleted,
    isLoadingMoreTraceData,
    eventsHasMore,
    eventsCursor,
    run?.completedAt,
  ]);

  useEffect(() => {
    if (events.length >= AUTO_LOAD_MAX_EVENTS) {
      return;
    }
    loadMoreTraceData();
  }, [events.length, loadMoreTraceData]);

  // Returns whether the run is known to have completed.
  const pollRun = useCallback(
    async (isStale: () => boolean): Promise<boolean> => {
      if (run?.completedAt) {
        return true;
      }
      const { error, result } = await unwrapServerActionResult(
        fetchRun(env, runId, 'none')
      );
      if (isStale()) {
        return false;
      }
      if (error) {
        setError(error);
        return false;
      }
      setError(null);
      setRun(hydrateResourceIO(result));
      return Boolean(result.completedAt);
    },
    [env, runId, run?.completedAt]
  );

  // Poll for new events. Everything new is read only when following the log:
  // otherwise the pages after the cursor are history the user has not asked
  // for, and a poll takes one small page of it.
  const pollEvents = useCallback(
    (from: string | undefined, isStale: () => boolean) => {
      const following = logPosition !== 'behind';
      let lastCursor = from;
      return pollResource<Event>({
        fetchFn: (cursor) =>
          unwrapServerActionResult(
            fetchEvents(env, runId, {
              cursor,
              sortOrder: 'asc',
              limit: following ? LIVE_FOLLOW_LIMIT : LIVE_POLL_LIMIT,
              withData: false,
            })
          ),
        cursor: from,
        maxPages: following ? LIVE_FOLLOW_MAX_PAGES : 1,
        setItems: setEvents,
        // Loading more history can overtake a poll. Don't move back then.
        setCursor: (cursor) => {
          const previous = lastCursor;
          lastCursor = cursor;
          setEventsCursor((current) =>
            current === previous ? cursor : current
          );
        },
        setError,
        idKey: 'eventId',
        transform: hydrateResourceIO,
        isStale,
      });
    },
    [env, runId, logPosition]
  );

  // Update function for live polling
  const update = useCallback(async (): Promise<{ foundNewItems: boolean }> => {
    if (isFetchingRef.current || !initialLoadCompleted) {
      return { foundNewItems: false };
    }

    let foundNewItems = false;
    const session = sessionRef.current;
    const isStale = () => sessionRef.current !== session;

    try {
      const wasCompleted = Boolean(run?.completedAt);
      let [isCompleted, polled] = await Promise.all([
        pollRun(isStale),
        pollEvents(eventsCursor, isStale),
      ]);
      foundNewItems = polled.foundNewItems;

      // The events were read alongside the run, so the last ones may have been
      // written in between. Read on once now that nothing more can follow.
      if (isCompleted && !wasCompleted && polled.hasMore === false) {
        polled = await pollEvents(polled.cursor, isStale);
        foundNewItems ||= polled.foundNewItems;
      }

      if (isStale() || polled.hasMore === undefined) {
        return { foundNewItems };
      }
      if (wasCompleted) {
        setError(null);
      }
      if (!polled.hasMore) {
        setEventsHasMore(false);
        setLogPosition(isCompleted ? 'complete' : 'following');
      } else if (logPosition === 'behind' && !eventsHasMore) {
        // The first page had failed, and this one stands in for it.
        setEventsHasMore(true);
      }
    } catch (err) {
      console.error('Update error:', err);
    }

    return { foundNewItems };
  }, [
    pollEvents,
    pollRun,
    initialLoadCompleted,
    run?.completedAt,
    eventsCursor,
    eventsHasMore,
    logPosition,
  ]);

  // biome-ignore lint/correctness/useExhaustiveDependencies: a new session per run
  useEffect(() => {
    sessionRef.current = { polling: false };
    return () => {
      sessionRef.current = null;
    };
  }, [env, runId]);

  // Initial load
  useEffect(() => {
    fetchAllData();
  }, [fetchAllData]);

  // Cleanup: mark unmounted so fire-and-forget probes don't update state.
  useEffect(() => {
    mountedRef.current = true;
    return () => {
      mountedRef.current = false;
    };
  }, []);

  // Live polling. It goes on after the run has completed until the end of the
  // log is read, unless what is left is history for the user to load.
  const isSettled =
    Boolean(run?.completedAt) && (eventsHasMore || logPosition === 'complete');
  useEffect(() => {
    if (!live || !initialLoadCompleted || isSettled) {
      return;
    }

    const interval = setInterval(async () => {
      const session = sessionRef.current;
      if (!session || session.polling) {
        return;
      }
      session.polling = true;
      await update();
      session.polling = false;
    }, LIVE_UPDATE_INTERVAL_MS);

    return () => {
      clearInterval(interval);
    };
  }, [live, initialLoadCompleted, update, isSettled]);

  return {
    run: run ?? ({} as WorkflowRun),
    events,
    loading,
    error,
    update,
    loadMoreTraceData,
    hasMoreTraceData: eventsHasMore,
    isLoadingMoreTraceData,
    hasEncryptedData,
  };
}
