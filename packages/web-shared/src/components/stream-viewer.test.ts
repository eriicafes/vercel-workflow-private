// @vitest-environment jsdom
import { act, createElement, forwardRef, useImperativeHandle } from 'react';
import { createRoot } from 'react-dom/client';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { StreamViewer } from './stream-viewer';

const { scrollToIndex } = vi.hoisted(() => ({ scrollToIndex: vi.fn() }));

// jsdom has no layout, so the virtual list would render no rows.
vi.mock('react-virtuoso', () => ({
  Virtuoso: forwardRef(function Virtuoso(props: { totalCount: number }, ref) {
    useImperativeHandle(ref, () => ({ scrollToIndex }));
    return createElement('ul', { 'data-rows': props.totalCount });
  }),
}));

let container: HTMLDivElement;
let root: ReturnType<typeof createRoot>;

beforeEach(() => {
  globalThis.IS_REACT_ACT_ENVIRONMENT = true;
  scrollToIndex.mockClear();
  container = document.createElement('div');
  document.body.append(container);
  root = createRoot(container);
});

afterEach(async () => {
  await act(() => root.unmount());
  container.remove();
});

function render(count: number, isLoading: boolean) {
  const chunks = Array.from({ length: count }, (_, id) => ({ id, value: id }));
  return act(() =>
    root.render(
      createElement(StreamViewer, {
        streamId: 'strm',
        chunks,
        isLive: false,
        isLoading,
      })
    )
  );
}

describe('StreamViewer while a long stream loads', () => {
  it('keeps the view in place until the first read ends', async () => {
    await render(0, true);
    expect(container.querySelector('[aria-busy="true"]')).not.toBeNull();

    await render(500, true);
    await render(1500, true);
    expect(container.querySelector('[data-rows="1500"]')).not.toBeNull();
    expect(container.textContent).toContain('Loading more');

    await render(1700, false);
    expect(container.textContent).not.toContain('Loading more');
    expect(scrollToIndex).not.toHaveBeenCalled();
  });

  it('scrolls to the chunks of a later poll', async () => {
    await render(500, true);
    await render(900, false);
    await render(901, false);
    expect(scrollToIndex.mock.calls).toEqual([[{ index: 900, align: 'end' }]]);
  });
});
