import { afterEach, describe, expect, it, vi } from 'vitest';
import {
  getByteUnframingStream,
  getDeserializeStream,
  getSerializeStream,
} from '../serialization.js';
import { FRAME_HEADER_SIZE, FrameBuffer } from './frame-buffer.js';

/** Deterministic pseudo-random integers in `[0, max)`. */
function makeRandom(seed: number): (max: number) => number {
  let state = seed;
  return (max) => {
    state = (Math.imul(state, 1664525) + 1013904223) >>> 0;
    return Math.floor((state / 2 ** 32) * max);
  };
}

function encodeFrame(payload: Uint8Array): Uint8Array {
  const out = new Uint8Array(FRAME_HEADER_SIZE + payload.length);
  new DataView(out.buffer).setUint32(0, payload.length, false);
  out.set(payload, FRAME_HEADER_SIZE);
  return out;
}

function concat(parts: Uint8Array[]): Uint8Array {
  return new Uint8Array(Buffer.concat(parts));
}

function splitEvery(bytes: Uint8Array, size: number): Uint8Array[] {
  const reads: Uint8Array[] = [];
  for (let i = 0; i < bytes.length; i += size) {
    reads.push(bytes.slice(i, i + size));
  }
  return reads;
}

function readableFrom(reads: Uint8Array[]): ReadableStream<Uint8Array> {
  let i = 0;
  return new ReadableStream<Uint8Array>({
    pull(controller) {
      if (i < reads.length) controller.enqueue(reads[i++]);
      else controller.close();
    },
  });
}

/** Everything a stream delivers, and the message it fails with, if it does. */
async function collect<T>(
  stream: ReadableStream<T>
): Promise<{ chunks: T[]; error?: string }> {
  const chunks: T[] = [];
  const reader = stream.getReader();
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) return { chunks };
      chunks.push(value);
    }
  } catch (error) {
    return { chunks, error: (error as Error).message };
  }
}

describe('FrameBuffer', () => {
  it('returns the same bytes as one contiguous buffer, however reads and takes fall', () => {
    const random = makeRandom(1);
    for (let round = 0; round < 200; round++) {
      const buffer = new FrameBuffer();
      let expected = new Uint8Array(0);
      const maxRead = [3, 50, 1024, 5000][random(4)];
      for (let step = 0; step < 60; step++) {
        const read = new Uint8Array(random(maxRead + 1)).map(() => random(256));
        // Transports deliver plain arrays and Node.js Buffers alike.
        buffer.append(random(2) ? read : Buffer.from(read));
        expected = concat([expected, read]) as Uint8Array<ArrayBuffer>;
        if (random(2)) {
          const count = random(expected.length + 1);
          expect(buffer.take(count)).toEqual(expected.slice(0, count));
          expected = expected.slice(count);
        }
        expect(buffer.length).toBe(expected.length);
        expect(buffer.peekFrameLength()).toBe(
          expected.length < FRAME_HEADER_SIZE
            ? undefined
            : new DataView(expected.buffer).getUint32(0, false)
        );
      }
    }
  });

  it('is unaffected by the producer reusing the memory of a read', () => {
    const pool = Buffer.alloc(4096, 1);
    const buffer = new FrameBuffer();
    buffer.append(pool.subarray(0, 2000));
    buffer.append(pool.subarray(2000, 2010));
    buffer.append(pool.subarray(2010, 2020));
    pool.fill(9);

    expect(buffer.take(2020)).toEqual(new Uint8Array(2020).fill(1));
  });

  it('returns arrays that each own their whole ArrayBuffer', () => {
    const buffer = new FrameBuffer();
    buffer.append(Buffer.from('abcdef'));
    const first = buffer.take(6);
    buffer.append(Buffer.from('abcdef'));
    const second = buffer.take(2);

    for (const taken of [first, second]) {
      expect(taken.byteOffset).toBe(0);
      expect(taken.buffer.byteLength).toBe(taken.byteLength);
    }
    // Transferring one must not disturb what is still buffered.
    structuredClone(second, { transfer: [second.buffer] });
    expect(buffer.take(4)).toEqual(new Uint8Array(Buffer.from('cdef')));
  });

  it('starts over after clear, mid-frame', () => {
    const buffer = new FrameBuffer();
    buffer.append(encodeFrame(new Uint8Array(3000)).subarray(0, 2000));
    buffer.take(FRAME_HEADER_SIZE);
    buffer.clear();
    expect(buffer.length).toBe(0);
    expect(buffer.peekFrameLength()).toBeUndefined();

    buffer.append(encodeFrame(new Uint8Array([7])));
    expect(buffer.take(5)).toEqual(encodeFrame(new Uint8Array([7])));
  });
});

describe('frame decoding is independent of transport chunking', () => {
  it('getByteUnframingStream emits the original chunks, empty ones included, or the exact truncation error', async () => {
    const random = makeRandom(2);
    for (let round = 0; round < 100; round++) {
      const payloads = Array.from({ length: random(8) }, () =>
        new Uint8Array([0, 1, random(40), random(9000)][random(4)]).map(() =>
          random(256)
        )
      );
      const whole = concat(payloads.map(encodeFrame));
      const wire = whole.slice(0, random(2) ? undefined : random(whole.length));
      let end = 0;
      const complete: Uint8Array[] = [];
      for (const payload of payloads) {
        const next = end + FRAME_HEADER_SIZE + payload.length;
        if (next > wire.length) break;
        complete.push(payload);
        end = next;
      }
      const left = wire.length - end;

      const result = await collect(
        readableFrom(splitEvery(wire, 1 + random(3000))).pipeThrough(
          getByteUnframingStream()
        )
      );
      if (left === 0) {
        expect(result).toEqual({ chunks: complete });
      } else {
        expect(result.error).toContain(
          `Byte-stream ended with ${left} bytes of incomplete frame data.`
        );
      }
    }
  });

  it('getDeserializeStream yields the same values for any read size', async () => {
    const values = ['', 'a', { n: 1 }, 'x'.repeat(5000), ['last']];
    const frames = await collect(
      readableFrom(values as never[]).pipeThrough(
        getSerializeStream({}, undefined)
      )
    );
    const wire = concat(frames.chunks);
    for (const size of [4, 5, 7, 1000, 1024, wire.length]) {
      const result = await collect(
        readableFrom(splitEvery(wire, size)).pipeThrough(
          getDeserializeStream({}, undefined)
        )
      );
      expect(result).toEqual({ chunks: values });
    }
  });
});

describe('decoding cost', () => {
  afterEach(() => {
    vi.restoreAllMocks();
  });

  /** Bytes copied by `set` and `slice` while `run` executes. */
  async function countCopiedBytes(run: () => Promise<unknown>) {
    let copied = 0;
    const { set, slice } = Uint8Array.prototype;
    vi.spyOn(Uint8Array.prototype, 'set').mockImplementation(function (
      this: Uint8Array,
      source,
      offset
    ) {
      copied += source.length;
      set.call(this, source, offset);
    });
    vi.spyOn(Uint8Array.prototype, 'slice').mockImplementation(function (
      this: Uint8Array,
      ...args
    ) {
      const result = slice.apply(this, args) as Uint8Array<ArrayBuffer>;
      copied += result.length;
      return result;
    });
    await run();
    vi.restoreAllMocks();
    return copied;
  }

  it.each([
    { name: 'one large frame in many reads', frames: 1, size: 1e6, read: 1000 },
    {
      name: 'many small frames in one read',
      frames: 5000,
      size: 20,
      read: 1e6,
    },
  ])('stays proportional to the stream for $name', async (testCase) => {
    const frame = encodeFrame(new Uint8Array(testCase.size));
    const wire = concat(Array.from({ length: testCase.frames }, () => frame));
    const reads = splitEvery(wire, testCase.read);

    const copied = await countCopiedBytes(async () => {
      const { chunks } = await collect(
        readableFrom(reads).pipeThrough(getByteUnframingStream())
      );
      expect(chunks).toHaveLength(testCase.frames);
    });

    expect(copied).toBeLessThan(wire.length * 4);
  });
});
