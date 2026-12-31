import { act, cleanup, render } from '@testing-library/react';
import { TraceViewer } from '@workflow/web-shared';
import type { Event, WorkflowRun } from '@workflow/world';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';

/** Delivers entries to every observer on the page, oldest first. */
let deliver: (...isIntersecting: boolean[]) => void;

beforeEach(() => {
  const callbacks = new Set<IntersectionObserverCallback>();
  deliver = (...isIntersecting) => {
    const entries = isIntersecting.map(
      (value) => ({ isIntersecting: value }) as IntersectionObserverEntry
    );
    act(() => {
      for (const callback of callbacks) {
        callback(entries, {} as IntersectionObserver);
      }
    });
  };
  vi.stubGlobal(
    'IntersectionObserver',
    class {
      constructor(private callback: IntersectionObserverCallback) {}
      observe() {
        callbacks.add(this.callback);
      }
      disconnect() {
        callbacks.delete(this.callback);
      }
    }
  );
  vi.stubGlobal(
    'ResizeObserver',
    class {
      observe() {}
      unobserve() {}
      disconnect() {}
    }
  );
  // jsdom has no canvas; the minimap then draws nothing.
  vi.spyOn(HTMLCanvasElement.prototype, 'getContext').mockReturnValue(null);
  vi.stubGlobal('matchMedia', () => ({
    matches: false,
    addEventListener() {},
    removeEventListener() {},
  }));
});

afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
});

const createdAt = new Date('2026-01-01T00:00:00.000Z');
const run = {
  runId: 'wrun_1',
  workflowName: 'workflow//./order.ts//processOrder',
  status: 'running',
  createdAt,
  startedAt: createdAt,
} as WorkflowRun;
const events = [
  { eventId: 'evnt_1', runId: 'wrun_1', eventType: 'run_started', createdAt },
] as Event[];

function renderTrace() {
  const onLoadMore = vi.fn();
  render(
    <TraceViewer
      run={run}
      events={events}
      sidebarData={{ run, events } as never}
      onLoadMore={onLoadMore}
      hasMore
    />
  );
  return onLoadMore;
}

it('loads more when the end of the trace leaves and re-enters view in one batch', () => {
  const onLoadMore = renderTrace();
  deliver(true);
  expect(onLoadMore).toHaveBeenCalledTimes(1);

  // The page that arrived pushed the end out of view, and the user reached
  // the new end before the browser reported either.
  deliver(false);
  deliver(false, true);
  expect(onLoadMore).toHaveBeenCalledTimes(2);
});

it('does not load more when the end of the trace is out of view again', () => {
  const onLoadMore = renderTrace();
  deliver(true, false);
  expect(onLoadMore).not.toHaveBeenCalled();
});
