/**
 * Run IDs for tests that name their runs with fixed strings.
 *
 * The SDK's runtime tests name runs freely (`'wrun_waiter'`,
 * `` `wrun_so_${random}` ``), but the native core only takes a run ID that is
 * `wrun_` and a ULID, as `@workflow/world`'s `validateUlidTimestamp` does, and
 * derives the run's seed and creation time from it. The test transform in
 * `vitest.config.ts` passes every string literal of a runtime test that names
 * a run through {@link toTestRunIds}, so the same tests run on the SDK and on
 * the native core unchanged.
 *
 * Each name maps to one ULID for the whole test file: its time is the clock's
 * when the name is first seen, so a test on fake timers gets an ID its clock
 * accepts, and its random part is a hash of the name, so different names get
 * different IDs. A name that already is a ULID, and a bare `wrun_` prefix,
 * are left alone. The SDK anchors a run's VM clock and seed time at the time
 * of a ULID run ID, and at the run's `createdAt` for any other ID, so a test
 * that gives a named run a fixed `createdAt` lists it in {@link RUN_TIMES}.
 */
import { createHash } from 'node:crypto';

/** Crockford's base32, the alphabet of ULIDs. */
const ENCODING = '0123456789ABCDEFGHJKMNPQRSTVWXYZ';

/** A run name in text: `wrun_` and at least one name character. */
const RUN_NAME = /(?<![A-Za-z0-9_])wrun_[A-Za-z0-9_]+/g;

/** A run ID the core takes as it is: `wrun_` and a ULID. */
const RUN_ULID = /^wrun_[0-7][0-9A-HJKMNP-TV-Z]{25}$/i;

/**
 * The time of the runs whose tests date them: the `createdAt` they give the
 * run, which the SDK reads for a run ID that is no ULID.
 */
const RUN_TIMES: ReadonlyMap<string, number> = new Map([
  // resume-latency.runtime.test.ts (both copies): `startedAt`.
  ['wrun_resume_ttr', Date.parse('2026-05-19T12:00:00.000Z')],
  ['wrun_resume_ttr_fallback', Date.parse('2026-05-19T12:00:00.000Z')],
]);

/** The ULID run ID of each name seen in this test file. */
// per-copy-ok: test state, of the one copy a test process loads.
const runIds = new Map<string, string>();

/**
 * Returns `text` with every run name in it replaced by its ULID run ID, the
 * same ID each time for the same name.
 */
export function toTestRunIds(text: string): string {
  return text.replace(RUN_NAME, (name) => {
    if (RUN_ULID.test(name)) return name;
    let id = runIds.get(name);
    if (id === undefined) {
      id = `wrun_${encodeTime(RUN_TIMES.get(name) ?? Date.now())}${encodeRandom(name)}`;
      runIds.set(name, id);
    }
    return id;
  });
}

/** The ten time characters of a ULID made at `ms`. */
function encodeTime(ms: number): string {
  let out = '';
  for (let i = 0; i < 10; i++) {
    out = ENCODING[ms % 32] + out;
    ms = Math.floor(ms / 32);
  }
  return out;
}

/** Sixteen random-part characters drawn from a hash of `name`. */
function encodeRandom(name: string): string {
  const hash = createHash('sha256').update(name).digest();
  let out = '';
  for (let i = 0; i < 16; i++) out += ENCODING[hash[i] % 32];
  return out;
}
