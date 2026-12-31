import { webcrypto } from 'node:crypto';
import { setTimeout as realDelay } from 'node:timers/promises';
import { act, cleanup, renderHook, waitFor } from '@testing-library/react';
import { importKey } from '@workflow/core/encryption';
import {
  deriveRunPayloadKeys,
  encodeWithFormatPrefix,
  encryptEnvelope,
  SerializationFormat,
  sealTo,
} from '@workflow/core/serialization-format';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { StreamResponse } from '~/lib/client/workflow-streams';
import { readStream } from '~/lib/workflow-api-client';
import { useStreamReader } from './use-stream-reader';

vi.mock('~/lib/workflow-api-client', () => ({
  readStream: vi.fn(),
}));

const env = {};
const RUN_KEY = Uint8Array.from({ length: 32 }, (_, index) => index);
const ABORT_PACKET = { aborted: true, reason: 'Cancelled\nby the user' };
const ENCRYPTION_MODES = ['symmetric', 'sealed'] as const;

function serializeAbortPacket(): Uint8Array {
  return encodeWithFormatPrefix(
    SerializationFormat.DEVALUE_V1,
    Uint8Array.from(
      new TextEncoder().encode(
        JSON.stringify([{ aborted: 1, reason: 2 }, true, ABORT_PACKET.reason])
      )
    )
  ) as Uint8Array;
}

async function encryptedPacket(mode: (typeof ENCRYPTION_MODES)[number]) {
  const key =
    mode === 'symmetric'
      ? await importKey(RUN_KEY)
      : sealTo((await deriveRunPayloadKeys(RUN_KEY)).keyPair.publicKey);
  return (await encryptEnvelope(serializeAbortPacket(), key)) as Uint8Array;
}

function frame(payload: Uint8Array): Uint8Array {
  const framed = new Uint8Array(4 + payload.byteLength);
  new DataView(framed.buffer).setUint32(0, payload.byteLength, false);
  framed.set(payload, 4);
  return framed;
}

function mockStreamResponse(payload: Uint8Array) {
  vi.mocked(readStream).mockResolvedValue({
    body: new ReadableStream<Uint8Array>({
      start(controller) {
        // Split both the format/length prefix and the encrypted payload.
        for (const part of [
          payload.slice(0, 2),
          payload.slice(2, 7),
          payload.slice(7, 19),
          payload.slice(19),
        ]) {
          controller.enqueue(part);
        }
        controller.close();
      },
    }),
    cursor: null,
    cursorOffset: 0,
    done: true,
    more: false,
  });
}

function renderReader(key?: Uint8Array, streamId = 'strm_test_system_abort') {
  return renderHook(() =>
    useStreamReader(env, streamId, 'wrun_test', key, 'completed')
  );
}

function emptyStreamResponse(done: boolean): StreamResponse {
  return {
    body: new ReadableStream({
      start(controller) {
        controller.close();
      },
    }),
    cursor: null,
    cursorOffset: 0,
    done,
    more: false,
  };
}

describe('useStreamReader payloads', () => {
  beforeEach(() => {
    vi.clearAllMocks();
    vi.stubGlobal('crypto', webcrypto);
  });

  afterEach(() => {
    cleanup();
    vi.unstubAllGlobals();
  });

  it.each(
    ENCRYPTION_MODES
  )('recognizes an unframed %s abort packet as encrypted', async (mode) => {
    mockStreamResponse(await encryptedPacket(mode));
    const { result } = renderReader();

    await waitFor(() => expect(result.current.isInitialLoading).toBe(false));

    expect(result.current.error).toContain('Click Decrypt');
    expect(result.current.chunks).toEqual([]);
  });

  it.each(
    ENCRYPTION_MODES.flatMap((mode) => [
      { mode, framed: false },
      { mode, framed: true },
    ])
  )('decrypts a $mode packet (framed: $framed)', async ({ mode, framed }) => {
    const packet = await encryptedPacket(mode);
    mockStreamResponse(framed ? frame(packet) : packet);
    const { result } = renderReader(
      RUN_KEY,
      framed ? 'strm_test_user' : 'strm_test_system_abort'
    );

    await waitFor(() => expect(result.current.isInitialLoading).toBe(false));

    expect(result.current.error).toBeNull();
    expect(result.current.chunks.map(({ value }) => value)).toEqual([
      ABORT_PACKET,
    ]);
  });

  it.each([
    'x',
    'ab',
    'encrypted text',
    'encp is plain text',
    'devl is plain text',
  ])('keeps legacy user text readable: %s', async (text) => {
    mockStreamResponse(new TextEncoder().encode(`${text}\nnext line`));
    const { result } = renderReader(undefined, 'strm_test_user');
    await waitFor(() => expect(result.current.isInitialLoading).toBe(false));
    expect(result.current.error).toBeNull();
    expect(result.current.chunks.map(({ value }) => value)).toEqual([
      text,
      'next line',
    ]);
  });

  it('hydrates an unframed plaintext serialized abort packet', async () => {
    mockStreamResponse(serializeAbortPacket());
    const { result } = renderReader();

    await waitFor(() => expect(result.current.isInitialLoading).toBe(false));

    expect(result.current.chunks.map(({ value }) => value)).toEqual([
      ABORT_PACKET,
    ]);
  });

  it('continues to read legacy JSON lines and plain text', async () => {
    mockStreamResponse(
      new TextEncoder().encode('{"index":1}\nplain text\n{"index":3}')
    );
    const { result } = renderReader();

    await waitFor(() => expect(result.current.isInitialLoading).toBe(false));

    expect(result.current.chunks.map(({ value }) => value)).toEqual([
      { index: 1 },
      'plain text',
      { index: 3 },
    ]);
  });
});

describe('useStreamReader status', () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  it.each([
    [0x89, 0x50, 0x4e, 0x47, 13, 10, 26, 10],
    [0xff, 0xd8, 0xff, 0xe0],
    [...new TextEncoder().encode('GIF89a')],
    [...new TextEncoder().encode('RIFF1234WEBP')],
  ])('preserves raw image bytes across network chunks: %j', async (...header) => {
    const payload = Uint8Array.from([...header, 10, 0xff, 0, 1, 2, 3, 4, 5]);
    vi.mocked(readStream).mockResolvedValue({
      body: new ReadableStream({
        start(controller) {
          for (let offset = 0; offset < payload.length; offset += 2)
            controller.enqueue(payload.slice(offset, offset + 2));
          controller.close();
        },
      }),
      cursor: null,
      cursorOffset: 0,
      done: true,
      more: false,
    });
    const { result } = renderHook(() =>
      useStreamReader(env, 'image', 'run-1', null, 'completed')
    );
    await waitFor(() => expect(result.current.isInitialLoading).toBe(false));
    expect(result.current.error).toBeNull();
    expect(result.current.chunks.map(({ value }) => value)).toEqual([payload]);
  });

  it.each([
    2, 7, 12,
  ])('refreshes a growing image after a %i-byte initial snapshot', async (length) => {
    const signature = Uint8Array.from([
      0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 1, 2, 3, 4,
    ]);
    const partial = signature.slice(0, length);
    const complete = Uint8Array.from([...signature, 10, 0xff, 5, 6]);
    const response = (bytes: Uint8Array, done: boolean): StreamResponse => ({
      body: new ReadableStream({
        start(controller) {
          controller.enqueue(bytes);
          controller.close();
        },
      }),
      cursor: 'storage-cursor',
      cursorOffset: 0,
      done,
      more: false,
    });
    vi.mocked(readStream)
      .mockResolvedValueOnce(response(partial, false))
      .mockResolvedValueOnce(response(complete, true));
    const { result } = renderHook(() =>
      useStreamReader(env, 'image', 'run-1', null, 'running')
    );
    await waitFor(() => expect(result.current.isInitialLoading).toBe(false));
    expect(result.current.chunks.map(({ value }) => value)).toEqual(
      length >= 12 ? [partial] : []
    );
    const id = result.current.chunks[0]?.id;
    await waitFor(
      () =>
        expect(result.current.chunks.map(({ value }) => value)).toEqual([
          complete,
        ]),
      { timeout: 5000 }
    );
    if (id !== undefined) expect(result.current.chunks[0].id).toBe(id);
    expect(vi.mocked(readStream).mock.calls[1][4]).toBeUndefined();
    expect(result.current.isLive).toBe(false);
  });

  it('keeps the current image when a poll returns the same bytes', async () => {
    const image = Uint8Array.from([
      0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 1, 2, 3, 4,
    ]);
    vi.mocked(readStream).mockImplementation(async () => ({
      body: new ReadableStream({
        start(controller) {
          controller.enqueue(image.slice());
          controller.close();
        },
      }),
      cursor: null,
      cursorOffset: 0,
      done: false,
      more: false,
    }));
    const { result } = renderHook(() =>
      useStreamReader(env, 'image', 'run-1', null, 'running')
    );
    await waitFor(() => expect(result.current.isInitialLoading).toBe(false));
    const initial = result.current.chunks;
    await waitFor(() => expect(readStream).toHaveBeenCalledTimes(2), {
      timeout: 5000,
    });
    // Let the poll's state update settle before comparing identities.
    await new Promise((resolve) => setTimeout(resolve, 50));
    expect(result.current.chunks).toBe(initial);
  });

  it('reads a serialized frame shorter than the longest image signature', async () => {
    const payload = encodeWithFormatPrefix(
      SerializationFormat.DEVALUE_V1,
      Uint8Array.from(new TextEncoder().encode('[0]'))
    ) as Uint8Array;
    const framed = new Uint8Array(4 + payload.length);
    new DataView(framed.buffer).setUint32(0, payload.length, false);
    framed.set(payload, 4);
    vi.mocked(readStream).mockResolvedValue({
      body: new ReadableStream({
        start(controller) {
          controller.enqueue(framed);
          controller.close();
        },
      }),
      cursor: null,
      cursorOffset: 0,
      done: true,
      more: false,
    });
    const { result } = renderHook(() =>
      useStreamReader(env, 'stream', 'run-1', null, 'completed')
    );
    await waitFor(() => expect(result.current.isInitialLoading).toBe(false));
    expect(result.current.chunks.map(({ value }) => value)).toEqual([0]);
  });

  it('does not report live while the initial request is loading', async () => {
    let resolveRead: (response: StreamResponse) => void = () => {};
    vi.mocked(readStream).mockReturnValue(
      new Promise((resolve) => {
        resolveRead = resolve;
      })
    );

    const { result, unmount } = renderHook(() =>
      useStreamReader(env, 'stream-1', 'run-1', null, 'running')
    );

    expect(result.current.isInitialLoading).toBe(true);
    expect(result.current.isLive).toBe(false);

    resolveRead(emptyStreamResponse(false));

    await waitFor(() => {
      expect(result.current.isInitialLoading).toBe(false);
    });
    expect(result.current.isLive).toBe(true);

    unmount();
  });

  it('does not report a completed stream as live', async () => {
    vi.mocked(readStream).mockResolvedValue(emptyStreamResponse(true));

    const { result } = renderHook(() =>
      useStreamReader(env, 'stream-1', 'run-1', null, 'running')
    );

    await waitFor(() => {
      expect(result.current.isInitialLoading).toBe(false);
    });
    expect(result.current.isLive).toBe(false);
  });

  it('does not report an open stream as live after the run completes', async () => {
    vi.mocked(readStream).mockResolvedValue(emptyStreamResponse(false));

    const { result } = renderHook(() =>
      useStreamReader(env, 'stream-1', 'run-1', null, 'completed')
    );

    await waitFor(() => {
      expect(result.current.isInitialLoading).toBe(false);
    });
    expect(result.current.isLive).toBe(false);
  });
});

describe('useStreamReader reading a stream of several pages', () => {
  const PAGE_SIZE = 4;
  const text = (value: string) => new TextEncoder().encode(value);
  const plainFrame = (value: number) =>
    frame(
      encodeWithFormatPrefix(
        SerializationFormat.DEVALUE_V1,
        Uint8Array.from(text(JSON.stringify([value])))
      ) as Uint8Array
    );

  beforeEach(() => {
    vi.clearAllMocks();
    vi.stubGlobal('crypto', webcrypto);
    vi.useFakeTimers();
  });

  afterEach(() => {
    cleanup();
    vi.useRealTimers();
    vi.unstubAllGlobals();
  });

  /**
   * Answers like the stream route: the pages from `cursor` in one body, at
   * most `maxPages` of them. `beforeReply` can hold or fail a request.
   */
  function serveChunks(
    stored: Uint8Array[],
    done = false,
    beforeReply?: (request: number) => Promise<void> | void
  ) {
    let requests = 0;
    vi.mocked(readStream).mockImplementation(
      async (_env, _streamId, _runId, _signal, cursor, maxPages = Infinity) => {
        await beforeReply?.(++requests);
        const start = Number(cursor ?? 0);
        const rest = stored.slice(start);
        const parts = rest.slice(0, maxPages * PAGE_SIZE);
        const more = parts.length < rest.length;
        const next = more
          ? parts.length
          : Math.floor(Math.max(0, parts.length - 1) / PAGE_SIZE) * PAGE_SIZE;
        return {
          body: new ReadableStream<Uint8Array>({
            start(controller) {
              const body = Uint8Array.from(parts.flatMap((p) => [...p]));
              // Network reads line up with neither chunks nor pages.
              for (let i = 0; i < body.length; i += 7)
                controller.enqueue(body.slice(i, i + 7));
              controller.close();
            },
          }),
          cursor: next > 0 ? String(start + next) : (cursor ?? null),
          cursorOffset: parts
            .slice(0, next)
            .reduce((size, part) => size + part.length, 0),
          done,
          more,
        };
      }
    );
  }

  /** The values shown after a first read and one poll per later batch. */
  async function readBatches(
    batches: Uint8Array[][],
    streamId = 'strm_test_user',
    key?: Uint8Array
  ) {
    const stored = [...batches[0]];
    serveChunks(stored);
    const { result } = renderHook(() =>
      useStreamReader(env, streamId, 'wrun_test', key, 'running')
    );
    // Each read ends by scheduling the next poll.
    const readEnds = () =>
      act(async () => {
        while (vi.getTimerCount() === 0) await realDelay(1);
      });
    await readEnds();
    for (const batch of batches.slice(1)) {
      stored.push(...batch);
      await act(() => vi.advanceTimersByTimeAsync(3000));
      await readEnds();
    }
    expect(result.current.error).toBeNull();
    return result.current.chunks.map(({ value }) => value);
  }

  it.each([
    { name: 'more pages than one', sizes: [10, 3, 0, 2] },
    { name: 'full pages', sizes: [8, 4, 4, 1] },
    { name: 'a page boundary crossed by a poll', sizes: [3, 2, 9, 1, 1] },
    { name: 'a single page', sizes: [1, 1, 1] },
  ])('shows every frame once with $name', async ({ sizes }) => {
    let next = 1;
    const batches = sizes.map((size) =>
      Array.from({ length: size }, () => plainFrame(next++))
    );
    expect(await readBatches(batches)).toEqual(
      Array.from({ length: next - 1 }, (_, index) => index + 1)
    );
  });

  it('shows every encrypted frame once', async () => {
    const packets = await Promise.all(
      Array.from({ length: 11 }, async () =>
        frame(await encryptedPacket('symmetric'))
      )
    );
    const values = await readBatches(
      [packets.slice(0, 6), packets.slice(6, 9), packets.slice(9)],
      'strm_test_user',
      RUN_KEY
    );
    expect(values).toEqual(packets.map(() => ABORT_PACKET));
  });

  it('shows every legacy line once when lines and chunks differ', async () => {
    const heart = text('\u2764');
    // The second page starts inside a character, then inside a line.
    const values = await readBatches([
      [
        text('one\ntwo\n'),
        text('three\n'),
        text('\n'),
        Uint8Array.from([...text('love '), ...heart.slice(0, 1)]),
        Uint8Array.from([...heart.slice(1), ...text(' you\nfive\n')]),
      ],
      [text('six\nseven\n'), text('eight '), text('8\n'), text('nine\n')],
      [text('ten\n')],
    ]);
    expect(values).toEqual(
      'one,two,three,love \u2764 you,five,six,seven,eight 8,nine,ten'.split(',')
    );
  });

  it('reads on after a page too short to tell its encoding', async () => {
    const line = (value: string) => text(`${value}\n`);
    const values = await readBatches([
      ['first', 'second', 'third', 'fourth', 'a'].map(line),
      [],
      ['b'].map(line),
    ]);
    expect(values).toEqual(['first', 'second', 'third', 'fourth', 'a', 'b']);
  });

  /** Holds every request after the first until `release` is called. */
  function holdRequests() {
    let release: () => void = () => {};
    const held = new Promise<void>((resolve) => {
      release = resolve;
    });
    return {
      release,
      wait: (request: number) => (request > 1 ? held : undefined),
    };
  }

  const renderClosed = (key?: Uint8Array) =>
    renderHook(() =>
      useStreamReader(env, 'strm_test_user', 'wrun_test', key, 'completed')
    );

  it('shows the first page while the rest loads, in few requests', async () => {
    vi.useRealTimers();
    const frames = Array.from({ length: 40 }, (_, i) => plainFrame(i + 1));
    const { release, wait } = holdRequests();
    serveChunks(frames, true, wait);
    const { result } = renderClosed();

    await waitFor(() => expect(result.current.chunks).toHaveLength(PAGE_SIZE));
    expect(result.current.isInitialLoading).toBe(true);
    const firstRow = result.current.chunks[0];

    release();
    await waitFor(() => expect(result.current.isInitialLoading).toBe(false));
    expect(result.current.chunks.map(({ value }) => value)).toEqual(
      frames.map((_, i) => i + 1)
    );
    expect(result.current.chunks[0]).toBe(firstRow);
    expect(
      vi.mocked(readStream).mock.calls.map(([, , , , ...rest]) => rest)
    ).toEqual([
      [undefined, 1],
      ['4', 2],
      ['12', 4],
      ['28', 8],
    ]);
  });

  it('joins frames, lines and characters cut by a page', async () => {
    vi.useRealTimers();
    const encoded = [1, 2, 3, 4, 5, 6].map(plainFrame);
    const legacy = text('{"a":1}\nlove \u2764 you\nlast one\n\u2764');
    const joined = Uint8Array.from(encoded.flatMap((part) => [...part]));
    for (const [bytes, expected] of [
      [joined, [1, 2, 3, 4, 5, 6]],
      [legacy, [{ a: 1 }, 'love \u2764 you', 'last one', '\u2764']],
    ] as const) {
      // Every size of chunk moves the page boundaries elsewhere.
      for (const size of [1, 2, 3, 5]) {
        const parts: Uint8Array[] = [];
        for (let i = 0; i < bytes.length; i += size)
          parts.push(bytes.slice(i, i + size));
        serveChunks(parts, true);
        const { result, unmount } = renderClosed();
        await waitFor(() =>
          expect(result.current.isInitialLoading).toBe(false)
        );
        expect(result.current.chunks.map(({ value }) => value)).toEqual(
          expected
        );
        unmount();
      }
    }
  });

  it('shows an image only once it is complete', async () => {
    vi.useRealTimers();
    const image = Uint8Array.from([
      ...[0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a],
      ...Array.from({ length: 30 }, (_, i) => i),
    ]);
    const parts = Array.from({ length: 19 }, (_, i) =>
      image.slice(i * 2, i * 2 + 2)
    );
    const shown: unknown[] = [];
    serveChunks(parts, true);
    const { result } = renderHook(() => {
      const state = useStreamReader(env, 'image', 'run-1', null, 'completed');
      shown.push(...state.chunks.map(({ value }) => value));
      return state;
    });
    await waitFor(() => expect(result.current.isInitialLoading).toBe(false));
    expect(shown.length).toBeGreaterThan(0);
    for (const value of shown) expect(value).toEqual(image);
  });

  it('asks to decrypt after the first page of an encrypted stream', async () => {
    vi.useRealTimers();
    const packet = frame(await encryptedPacket('symmetric'));
    serveChunks(
      Array.from({ length: 40 }, () => packet),
      true
    );
    const { result } = renderClosed();
    await waitFor(() => expect(result.current.isInitialLoading).toBe(false));
    expect(result.current.error).toContain('Click Decrypt');
    expect(result.current.chunks).toEqual([]);
    expect(readStream).toHaveBeenCalledTimes(1);
  });

  it('reports a request that fails after rows were shown', async () => {
    vi.useRealTimers();
    serveChunks(
      Array.from({ length: 40 }, (_, i) => plainFrame(i + 1)),
      true,
      (request) => {
        if (request === 3) throw new Error('connection lost');
      }
    );
    const { result } = renderClosed();
    await waitFor(() => expect(result.current.isInitialLoading).toBe(false));
    expect(result.current.error).toBe('connection lost');
    expect(result.current.isLive).toBe(false);
  });

  it('stops requesting pages after unmount', async () => {
    vi.useRealTimers();
    const { release, wait } = holdRequests();
    serveChunks(
      Array.from({ length: 40 }, (_, i) => plainFrame(i + 1)),
      true,
      wait
    );
    const { result, unmount } = renderClosed();
    await waitFor(() => expect(readStream).toHaveBeenCalledTimes(2));
    await waitFor(() => expect(result.current.chunks).toHaveLength(PAGE_SIZE));
    unmount();
    release();
    await realDelay(30);
    expect(readStream).toHaveBeenCalledTimes(2);
    expect(vi.mocked(readStream).mock.calls[1][3]?.aborted).toBe(true);
  });
});
