// @vitest-environment jsdom
import type { Event, Step, WorkflowRun } from '@workflow/world';
import { act, createElement } from 'react';
import { createRoot } from 'react-dom/client';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { SidebarDataContextValue } from '../sidebar/sidebar-data-context';
import { TraceViewer } from '../trace-viewer';

/** Renders of the open details, and of rows in the span list. */
const renders = vi.hoisted(() => ({ details: 0, rows: 0 }));

vi.mock('../sidebar/entity-detail-panel', async (importOriginal) => {
  const actual =
    await importOriginal<typeof import('../sidebar/entity-detail-panel')>();
  return {
    ...actual,
    EntityDetailPanel: (
      props: Parameters<typeof actual.EntityDetailPanel>[0]
    ) => {
      renders.details++;
      return createElement(actual.EntityDetailPanel, props);
    },
  };
});

vi.mock('./components/middle-truncate/middle-truncate', () => ({
  MiddleTruncate: ({ value }: { value: string }) => {
    renders.rows++;
    return value;
  },
}));

const RUN_ID = 'wrun_1';
const T0 = Date.UTC(2026, 0, 1);

const run = {
  runId: RUN_ID,
  status: 'running',
  workflowName: 'workflow//./src/order//processOrder',
  deploymentId: 'dpl_1',
  createdAt: new Date(T0),
  startedAt: new Date(T0),
  updatedAt: new Date(T0),
} as WorkflowRun;

const event = (
  seq: number,
  eventType: Event['eventType'],
  correlationId: string,
  eventData: Record<string, unknown> = {}
) =>
  ({
    eventId: `evnt_${seq}`,
    runId: RUN_ID,
    eventType,
    correlationId,
    eventData,
    createdAt: new Date(T0 + seq * 1000),
  }) as unknown as Event;

const stepName = (name: string) => `step//./src/order//${name}`;
const charge = [
  event(1, 'step_created', 'step_a', { stepName: stepName('chargeCard') }),
  event(2, 'step_started', 'step_a'),
];
const email = [
  event(3, 'step_created', 'step_b', { stepName: stepName('sendEmail') }),
  event(4, 'step_started', 'step_b'),
  event(5, 'step_completed', 'step_b'),
];
const EVENTS = [...charge, ...email];

let container: HTMLDivElement;
let root: ReturnType<typeof createRoot>;

beforeEach(() => {
  globalThis.IS_REACT_ACT_ENVIRONMENT = true;
  // jsdom has no layout: give the timeline a width the pointer can move over.
  vi.spyOn(Element.prototype, 'getBoundingClientRect').mockReturnValue(
    new DOMRect(0, 0, 1000, 400)
  );
  vi.spyOn(HTMLCanvasElement.prototype, 'getContext').mockReturnValue(null);
  vi.stubGlobal(
    'ResizeObserver',
    class {
      observe() {}
      unobserve() {}
      disconnect() {}
    }
  );
  // Reduced motion applies a zoom at once instead of over animation frames.
  vi.stubGlobal('matchMedia', () => ({
    matches: true,
    addEventListener() {},
    removeEventListener() {},
  }));
  container = document.createElement('div');
  document.body.append(container);
  root = createRoot(container);
});

afterEach(async () => {
  await act(() => root.unmount());
  container.remove();
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
});

const sidebarData = (
  events: Event[],
  overrides: Partial<SidebarDataContextValue> = {}
): SidebarDataContextValue => ({
  run,
  events,
  // Never settles, so the details come from the trace alone.
  fetchSpanDetail: () => new Promise(() => {}),
  ...overrides,
});

const show = (
  events: Event[],
  sidebar: SidebarDataContextValue = sidebarData(events)
) =>
  act(async () =>
    root.render(
      createElement(TraceViewer, { run, events, sidebarData: sidebar })
    )
  );

const query = <T extends Element = HTMLElement>(selector: string) => {
  const el = container.querySelector<T>(selector);
  if (!el) throw new Error(`No element matches ${selector}`);
  return el;
};
const panel = () => container.querySelector('#trace-detail-panel');
const rows = () =>
  Array.from(container.querySelectorAll<HTMLElement>('#event-list > li'));
const row = (name: string) => {
  const el = rows().find((r) => r.textContent?.includes(name));
  if (!el) throw new Error(`No row for ${name}`);
  return el;
};
const click = (el: Element) =>
  act(async () => {
    el.dispatchEvent(new MouseEvent('click', { bubbles: true }));
  });
const hoverTimeline = (clientX: number) =>
  act(async () => {
    query('#trace-timeline').dispatchEvent(
      new MouseEvent('mousemove', { bubbles: true, clientX, clientY: 20 })
    );
  });

describe('TraceViewer', () => {
  it('does not re-render the span list or the open details on hover and zoom', async () => {
    await show(EVENTS);
    await click(row('chargeCard'));
    expect(panel()?.textContent).toContain('chargeCard');

    renders.details = 0;
    renders.rows = 0;
    const seen = new Set<string>();
    for (const x of [200, 400, 600]) {
      await hoverTimeline(x);
      seen.add(query('#trace-parent').innerHTML);
    }
    await click(query('[aria-label="Zoom in"]'));
    seen.add(query('#trace-parent').innerHTML);

    // Every one of those did redraw the timeline.
    expect(seen.size).toBe(4);
    expect(renders).toEqual({ details: 0, rows: 0 });
  });

  it('follows the selection from row clicks, the panel buttons and close', async () => {
    await show(EVENTS);
    await click(row('chargeCard'));
    expect(row('chargeCard').getAttribute('aria-selected')).toBe('true');

    await click(query('[aria-label="Navigate down"]'));
    expect(panel()?.textContent).toContain('sendEmail');
    expect(row('chargeCard').getAttribute('aria-selected')).toBe('false');
    expect(row('sendEmail').getAttribute('aria-selected')).toBe('true');

    // Clicking the selected row again closes the panel.
    await click(row('sendEmail'));
    expect(panel()).toBeNull();
    expect(row('sendEmail').getAttribute('aria-selected')).toBe('false');
  });

  it('updates the open details and the row when the selected span changes', async () => {
    await show(EVENTS);
    await click(row('chargeCard'));
    expect(panel()?.textContent).not.toContain('step_completed');
    const before = row('chargeCard').textContent;

    await show([...EVENTS, event(60, 'step_completed', 'step_a')]);
    expect(panel()?.textContent).toContain('step_completed');
    expect(row('chargeCard').textContent).not.toBe(before);
  });

  it('shows decrypted values in the open details once the host has a key', async () => {
    const step = (output: unknown) => async () =>
      ({
        runId: RUN_ID,
        stepId: 'step_b',
        stepName: stepName('sendEmail'),
        status: 'completed',
        attempt: 1,
        output,
      }) as unknown as Step;

    await show(
      EVENTS,
      sidebarData(EVENTS, { fetchSpanDetail: step('locked-value') })
    );
    await click(row('sendEmail'));
    expect(panel()?.textContent).toContain('locked-value');

    // Decrypting changes only the host's data: same run, events and trace.
    await show(
      EVENTS,
      sidebarData(EVENTS, {
        fetchSpanDetail: step('decrypted-value'),
        encryptionKey: new Uint8Array(32),
      })
    );
    expect(panel()?.textContent).toContain('decrypted-value');
    expect(panel()?.textContent).not.toContain('locked-value');
  });

  it('re-renders the span list for a search, which dims what it does not match', async () => {
    await show(EVENTS);
    renders.rows = 0;
    const input = query<HTMLInputElement>('#trace-viewer-search');
    await act(async () => {
      Object.getOwnPropertyDescriptor(
        HTMLInputElement.prototype,
        'value'
      )?.set?.call(input, 'charge');
      input.dispatchEvent(new window.Event('input', { bubbles: true }));
    });
    expect(renders.rows).toBeGreaterThan(0);
  });

  it('closes the details when the selected span is gone', async () => {
    await show(EVENTS);
    await click(row('chargeCard'));
    expect(panel()).not.toBeNull();

    await show(email);
    expect(panel()).toBeNull();
    expect(rows().some((r) => r.textContent?.includes('chargeCard'))).toBe(
      false
    );
    expect(row('sendEmail').getAttribute('aria-selected')).toBe('false');
  });
});
