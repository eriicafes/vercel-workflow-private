/**
 * The identity of the frozen values the native core hands over.
 *
 * A frozen value handed to a workflow or step is known by object identity:
 * passed on, it is written as a reference to the version it is. The core keeps
 * that identity in its state context and, with `DeliveryStart.frozenIdentity`,
 * hands each object of a value it rebuilds from state as devalue's `["Frozen",
 * index, token]`. A {@link FrozenIdentities} remembers the token of each such
 * object, and wraps the object with its token when it is written again, so the
 * core knows it for the object it handed over. Deeply frozen plain objects and
 * arrays without a token are wrapped as `["Frozen", index]`: values the
 * workflow or step froze anew, which the core writes as state, as the
 * JavaScript orchestrator writes them. One serves a workflow's execution or one
 * step attempt, as the core's tokens are good only within the context that
 * handed them out.
 */
import { isFrozenState } from '../serialization/state-refs.js';
import { isPlainObject } from '../state.js';

/** devalue's type of a frozen value (`FROZEN_TAG`). */
const FROZEN = 'Frozen';
/**
 * The type a tokened object is reduced to while writing: `[copy, token]`,
 * which {@link FrozenIdentities.mark} rewrites as `["Frozen", copy, token]`.
 */
const FROZEN_TOKEN = 'FrozenToken';
const DEVL = 'devl';
const encoder = new TextEncoder();
const decoder = new TextDecoder();

export class FrozenIdentities {
  private readonly tokens = new WeakMap<object, string>();
  /** The object each token was handed over as first. */
  private readonly objects = new Map<string, object>();

  /**
   * devalue reducers marking frozen values: an object the core handed over
   * with its token, and a deeply frozen plain object or array without one.
   * The mark wraps a shallow copy, which devalue writes in the object's
   * place.
   */
  readonly reducers: Record<string, (value: any) => unknown> = {
    [FROZEN_TOKEN]: (value: unknown) => {
      if (!markable(value)) return false;
      const token = this.tokens.get(value);
      return token === undefined ? false : [shallowCopy(value), token];
    },
    [FROZEN]: (value: unknown) =>
      markable(value) && !this.tokens.has(value) && isFrozenState(value)
        ? shallowCopy(value)
        : false,
  };

  /**
   * The devalue reviver of a payload {@link prepare} rewrote: keeps the token
   * of each object and freezes it, as the JavaScript orchestrator freezes the
   * values it rebuilds from state. A token handed over again is the object it
   * named first, as the JavaScript orchestrator's versions share what they have
   * in common.
   */
  readonly revivers: Record<string, (value: any) => unknown> = {
    [FROZEN]: ([value, token]: [unknown, string]) => {
      if (value !== null && typeof value === 'object') {
        const known = this.objects.get(token);
        if (known) return known;
        this.objects.set(token, value);
        this.tokens.set(value, token);
        if (!ArrayBuffer.isView(value)) Object.freeze(value);
      }
      return value;
    },
  };

  /**
   * Rewrites a `devl` value the core handed over so devalue's reviver sees
   * each `["Frozen", index, token]` with its token: as `["Frozen", pair]`,
   * the pair being `[index, token]`.
   */
  prepare(value: Uint8Array): Uint8Array {
    const flat = parsed(value, `"${FROZEN}"`);
    if (flat === undefined) return value;
    const length = flat.length;
    for (let at = 0; at < length; at++) {
      const item = flat[at];
      if (
        Array.isArray(item) &&
        item.length === 3 &&
        item[0] === FROZEN &&
        typeof item[1] === 'number' &&
        typeof item[2] === 'string'
      ) {
        const pair = flat.length;
        flat.push([item[1], pair + 1], item[2]);
        flat[at] = [FROZEN, pair];
      }
    }
    return written(flat);
  }

  /**
   * Rewrites a `devl` value written with {@link reducers} so each tokened
   * object reads `["Frozen", index, token]`. The pairs it leaves unreferenced
   * are dropped by the core, which writes the payload again.
   */
  mark(value: Uint8Array): Uint8Array {
    const flat = parsed(value, `"${FROZEN_TOKEN}"`);
    if (flat === undefined) return value;
    for (let at = 0; at < flat.length; at++) {
      const item = flat[at];
      if (Array.isArray(item) && item[0] === FROZEN_TOKEN) {
        const [inner, token] = flat[item[1]] as [number, number];
        flat[at] = [FROZEN, inner, flat[token]];
      }
    }
    return written(flat);
  }
}

/** Plain objects and arrays: what the core tracks and hands over tokened. */
function markable(value: unknown): value is object {
  return Array.isArray(value) || isPlainObject(value);
}

function shallowCopy(value: object): object {
  // slice(), not spread: holes in a sparse array must stay holes.
  if (Array.isArray(value)) return value.slice();
  return Object.getPrototypeOf(value) === null
    ? Object.assign(Object.create(null), value)
    : { ...value };
}

/** The flattened devalue items of a `devl` value holding `needle`. */
function parsed(value: Uint8Array, needle: string): unknown[] | undefined {
  if (
    !(value instanceof Uint8Array) ||
    decoder.decode(value.subarray(0, DEVL.length)) !== DEVL
  )
    return undefined;
  const text = decoder.decode(value.subarray(DEVL.length));
  if (!text.includes(needle)) return undefined;
  const flat: unknown = JSON.parse(text);
  return Array.isArray(flat) ? flat : undefined;
}

function written(flat: unknown[]): Uint8Array {
  return encoder.encode(DEVL + JSON.stringify(flat));
}
