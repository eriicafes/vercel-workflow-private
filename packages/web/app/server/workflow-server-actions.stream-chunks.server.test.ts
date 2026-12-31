// @vitest-environment node
import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';

// The key `handler.js` registers `createWorkflowWebHandler({ world })` under.
const PROVIDED_WORLD_KEY = Symbol.for('@workflow/web//world');
const globals = globalThis as Record<symbol, unknown>;

/** A World whose stream holds `count` chunks of two bytes each. */
function streamWorld(count: number) {
  return {
    streams: {
      getChunks: vi.fn(
        async (
          _runId: string,
          _name: string,
          { limit, cursor }: { limit: number; cursor?: string }
        ) => {
          const start = Number(cursor ?? 0);
          const end = Math.min(count, start + limit);
          return {
            data: Array.from({ length: end - start }, (_, i) => ({
              index: start + i,
              data: Uint8Array.of((start + i) >> 8, (start + i) & 0xff),
            })),
            cursor: end < count ? String(end) : null,
            hasMore: end < count,
            done: false,
          };
        }
      ),
    },
  };
}

describe('readStreamChunksServerAction', () => {
  let actions: typeof import('./workflow-server-actions.server');
  let loader: typeof import('../routes/api.stream.$streamId').loader;

  // Loading the server actions module takes seconds; see the queue-auth test.
  beforeAll(async () => {
    vi.stubEnv('WORKFLOW_TARGET_WORLD', 'local');
    actions = await import('./workflow-server-actions.server');
    ({ loader } = await import('../routes/api.stream.$streamId'));
  }, 120_000);

  afterAll(() => {
    delete globals[PROVIDED_WORLD_KEY];
    vi.unstubAllEnvs();
  });

  it.each([
    { count: 0, start: undefined, cursor: null, cursorOffset: 0 },
    { count: 500, start: undefined, cursor: null, cursorOffset: 0 },
    { count: 1200, start: undefined, cursor: '1000', cursorOffset: 2000 },
    { count: 1200, start: '1000', cursor: '1000', cursorOffset: 0 },
    { count: 1600, start: '1000', cursor: '1500', cursorOffset: 1000 },
  ])('says where the data after the cursor starts: $count chunks from $start', async ({
    count,
    start,
    cursor,
    cursorOffset,
  }) => {
    globals[PROVIDED_WORLD_KEY] = streamWorld(count);
    const read = (from?: string) =>
      actions.readStreamChunksServerAction({}, 'strm', 'wrun', from);

    const result = await read(start);
    expect(result).toMatchObject({ cursor, cursorOffset, done: false });

    // The next poll returns exactly the bytes from that offset on.
    const next = await read(cursor ?? undefined);
    if (!('buffer' in result && 'buffer' in next)) throw new Error('read');
    expect(result.buffer.subarray(cursorOffset)).toEqual(next.buffer);
  });

  const request = (query: string) =>
    loader({
      params: { streamId: 'strm' },
      request: new Request(`http://localhost/api/stream/strm?${query}`),
    } as unknown as Parameters<typeof loader>[0]);

  it('sends the offset next to the cursor', async () => {
    globals[PROVIDED_WORLD_KEY] = streamWorld(1200);
    const response = await request('runId=wrun');

    expect(response.headers.get('X-Stream-More')).toBe('false');
    expect(response.headers.get('X-Stream-Cursor')).toBe('1000');
    expect(response.headers.get('X-Stream-Cursor-Offset')).toBe('2000');
    expect((await response.arrayBuffer()).byteLength).toBe(2400);
  });

  it.each([
    { query: 'pages=1', chunks: 500, more: 'true', cursor: '500' },
    { query: 'pages=2', chunks: 1000, more: 'true', cursor: '1000' },
    { query: 'pages=2&cursor=500', chunks: 700, more: 'false', cursor: '1000' },
    { query: 'pages=9', chunks: 1200, more: 'false', cursor: '1000' },
    { query: 'pages=0', chunks: 1200, more: 'false', cursor: '1000' },
    { query: 'pages=x', chunks: 1200, more: 'false', cursor: '1000' },
  ])('limits a response to the pages asked for: $query', async ({
    query,
    chunks,
    more,
    cursor,
  }) => {
    const world = streamWorld(1200);
    globals[PROVIDED_WORLD_KEY] = world;
    const response = await request(`runId=wrun&${query}`);

    expect((await response.arrayBuffer()).byteLength).toBe(chunks * 2);
    expect(response.headers.get('X-Stream-More')).toBe(more);
    expect(response.headers.get('X-Stream-Cursor')).toBe(cursor);
    expect(world.streams.getChunks).toHaveBeenCalledTimes(
      Math.ceil(chunks / 500)
    );
  });
});
