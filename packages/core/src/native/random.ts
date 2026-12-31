/** The most values one `randomBytes` command draws, as the core limits it. */
const MAX_DRAWS_PER_COMMAND = 1 << 16;
/**
 * How far the host's generator is searched for the core's position. The core
 * itself draws at most 34 values for a command (a hook's token), so only
 * `crypto.getRandomValues` calls for more bytes than this go past it.
 */
const MAX_SEARCH = 4096;

/**
 * `Math.random` of a workflow on the core: the run's seeded stream, which the
 * core also draws the run's IDs, tokens and `crypto` values from.
 *
 * A command for each value costs far more than the value, so values are drawn
 * from `local`, the sandbox's generator, seeded as the core's is. The core
 * catches up on them before its next command (`settle`), so both draw each
 * value of the stream once and in the same order. A command may draw values
 * of its own, so the first value after one comes from the core, and `local`
 * moves to where it is.
 */
export class RunRandom {
  /** Whether `local` is where the core's generator is, `owed` values on. */
  private aligned = true;
  /** The values drawn from `local` since the core's last command. */
  private owed = 0;
  /** Whether `local` still follows the core's stream. */
  private follows = true;

  constructor(
    private readonly local: () => number,
    private readonly send: (command: any) => any
  ) {}

  next(): number {
    if (this.aligned) {
      this.owed++;
      return this.local();
    }
    const value: number = this.send({ type: 'random', count: 1 }).values[0];
    if (this.follows) this.align(value);
    return value;
  }

  /** Moves the core past the values drawn here, before it draws its own. */
  settle(): void {
    while (this.owed > 0) {
      const count = Math.min(this.owed, MAX_DRAWS_PER_COMMAND);
      // Each byte takes one value of the stream, and is the shortest answer.
      this.send({ type: 'randomBytes', count });
      this.owed -= count;
    }
    this.aligned = false;
  }

  /** Moves `local` past `value`, which the core just drew. */
  private align(value: number): void {
    for (let i = 0; i < MAX_SEARCH; i++) {
      if (this.local() === value) {
        this.aligned = true;
        return;
      }
    }
    this.follows = false;
  }
}
