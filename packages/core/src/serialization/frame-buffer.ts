/**
 * Frame format for stream chunks:
 *   [4-byte big-endian length][format-prefixed payload]
 *
 * Each chunk is independently framed so the deserializer can find
 * chunk boundaries even when multiple chunks are concatenated or
 * split across transport reads.
 */
export const FRAME_HEADER_SIZE = 4;

/**
 * Neighbouring reads that fit in this many bytes together share one part. It
 * caps both the copying per read and the per-part overhead when a frame
 * trickles in a few bytes at a time.
 */
const MIN_PART_BYTES = 1024;

/**
 * Collects transport reads until they hold a whole length-prefixed frame.
 *
 * A frame can span thousands of reads, and one read can hold thousands of
 * frames, so neither appending a read nor taking a frame may copy all the other
 * bytes held: that would make decoding quadratic.
 */
export class FrameBuffer {
  /** None is empty. The first `#offset` bytes of the first are already taken. */
  #parts: Uint8Array[] = [];
  #offset = 0;
  #length = 0;

  /** Number of bytes held. */
  get length(): number {
    return this.#length;
  }

  /** Copies the read in, so its producer may reuse or transfer its buffer. */
  append(data: Uint8Array): void {
    if (data.length === 0) return;
    this.#length += data.length;
    const last = this.#parts.at(-1);
    if (last && last.length + data.length <= MIN_PART_BYTES) {
      const merged = new Uint8Array(last.length + data.length);
      merged.set(last);
      merged.set(data, last.length);
      this.#parts[this.#parts.length - 1] = merged;
      return;
    }
    // Not `data.slice()`: on a Node.js `Buffer` that returns a view.
    this.#parts.push(new Uint8Array(data));
  }

  /**
   * Payload length from the header at the front, or `undefined` while the
   * header is incomplete.
   */
  peekFrameLength(): number | undefined {
    if (this.#length < FRAME_HEADER_SIZE) return undefined;
    let value = 0;
    let read = 0;
    let offset = this.#offset;
    for (const part of this.#parts) {
      while (offset < part.length) {
        value = value * 256 + part[offset++];
        if (++read === FRAME_HEADER_SIZE) return value;
      }
      offset = 0;
    }
    return undefined;
  }

  /**
   * Removes the first `count` bytes (at most `length`) and returns them in an
   * `ArrayBuffer` of their own.
   */
  take(count: number): Uint8Array<ArrayBuffer> {
    const out = new Uint8Array(count);
    let filled = 0;
    let index = 0;
    while (filled < count) {
      const part = this.#parts[index];
      const end = Math.min(part.length, this.#offset + count - filled);
      out.set(part.subarray(this.#offset, end), filled);
      filled += end - this.#offset;
      if (end === part.length) {
        index++;
        this.#offset = 0;
      } else {
        this.#offset = end;
      }
    }
    if (index > 0) this.#parts.splice(0, index);
    this.#length -= count;
    return out;
  }

  /** Drops all bytes held. */
  clear(): void {
    this.#parts = [];
    this.#offset = 0;
    this.#length = 0;
  }
}
