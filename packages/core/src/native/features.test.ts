/**
 * Abort controllers, attributes, locks, rate limits and failures on the native
 * core match the JavaScript orchestrator on the Local World.
 */
import { afterEach, describe, it, vi } from 'vitest';
import { contextStorage } from '../step/context-storage.js';
import {
  bundle,
  cleanup,
  expectSameRun,
  registerStep,
  runBoth,
} from './test-harness.js';

vi.mock('@vercel/functions', () => ({ waitUntil: vi.fn() }));

registerStep('nft_id', async (v: unknown) => v);
registerStep(
  'nft_url',
  async () => contextStorage.getStore()?.workflowMetadata.url
);
registerStep('nft_signal', async (signal: AbortSignal) => signal.aborted);
registerStep('nft_abort', async (controller: AbortController) => {
  controller.abort('from the step');
  return controller.signal.aborted;
});
registerStep(
  'nft_unserializable_error',
  async () => {
    const error: any = new Error('carries a function');
    error.fn = () => {};
    throw error;
  },
  0
);
registerStep(
  'nft_thenable',
  async () => {
    throw Promise.reject(new Error('the reason'));
  },
  0
);

const CODE = bundle(
  `const useStep = globalThis[Symbol.for("WORKFLOW_USE_STEP")];
   const id = useStep("nft_id");
   const readSignal = useStep("nft_signal");
   const abortInStep = useStep("nft_abort");
   const stepUrl = useStep("nft_url");
   const unserializableError = useStep("nft_unserializable_error");
   const thenable = useStep("nft_thenable");
   const setAttributes = (attrs) => globalThis[Symbol.for("WORKFLOW_SET_ATTRIBUTES")](
     Object.entries(attrs).map(([key, value]) => ({ key, value })), {});
   const lock = (key, options) => globalThis[Symbol.for("WORKFLOW_LOCK")](key, options);
   const rateLimit = (options) => globalThis[Symbol.for("WORKFLOW_RATE_LIMIT")](options);`,
  {
    metadata: `async function metadata() {
      return [globalThis[Symbol.for("WORKFLOW_CONTEXT")].url, await stepUrl()];
    }`,
    randomBytes: `async function randomBytes() {
      const draw = (n) => {
        const bytes = crypto.getRandomValues(new Uint8Array(n));
        return [bytes[0], bytes[n - 1], bytes.reduce((a, b) => a + b, 0)];
      };
      return [draw(65536), draw(65537), draw(200_000), await id(Math.random()),
        crypto.getRandomValues(new Uint8Array(0)).length];
    }`,
    aborts: `async function aborts() {
      const controller = new AbortController();
      const before = await readSignal(controller.signal);
      controller.abort('stop');
      const after = await readSignal(controller.signal);
      return [before, after, controller.signal.aborted, controller.signal.reason];
    }`,
    stepAborts: `async function stepAborts() {
      const controller = new AbortController();
      const inStep = await abortInStep(controller);
      await id(1);
      return [inStep, controller.signal.aborted, controller.signal.reason];
    }`,
    attributes: `async function attributes() {
      await setAttributes({ stage: 'one' });
      await id(1);
      await setAttributes({ stage: 'two', other: 'x' });
      return 'ok';
    }`,
    locks: `async function locks() {
      const slot = await lock('nft-key', { concurrency: 2 });
      const value = await id(slot.fencingToken > 0);
      const released = await slot.release();
      return [value, released.released];
    }`,
    rates: `async function rates() {
      await rateLimit({ key: 'nft-rate', limit: 5, period: '1m' });
      return id('rated');
    }`,
    unserializableArgs: `async function unserializableArgs() {
      try {
        await id(() => {});
        return 'passed';
      } catch (error) {
        return [error.name, error.message.split('\\n')[0]];
      }
    }`,
    unserializableStepError: `async function unserializableStepError() {
      try {
        await unserializableError();
      } catch (error) {
        return [error.name, error.message];
      }
    }`,
    thenableStepError: `async function thenableStepError() {
      try {
        await thenable();
      } catch (error) {
        return [error.name, error.message];
      }
    }`,
    throwsThenable: `async function throwsThenable() {
      await id(1);
      throw Promise.reject(new Error('thrown from the workflow'));
    }`,
    throwsUnserializable: `async function throwsUnserializable() {
      await id(1);
      const error = new Error('unserializable');
      error.fn = () => {};
      throw error;
    }`,
  }
);

/**
 * Known differences of the core: it labels the first step after a lock or rate
 * limit call of a first delivery `preclaimedStart` where the JavaScript
 * orchestrator keeps `optimisticStart`, and it writes a step whose arguments
 * don't serialize failed without `workflowName`, as the release its vectors pin
 * does.
 */
const KNOWN: Record<string, string[]> = {
  locks: ['optimizations'],
  rates: ['optimizations'],
  unserializableArgs: ['workflowName'],
};

describe('the native core runs these features as the JavaScript orchestrator does', () => {
  afterEach(cleanup);

  for (const name of [
    'metadata',
    'randomBytes',
    'aborts',
    'stepAborts',
    'attributes',
    'locks',
    'rates',
    'unserializableArgs',
    'unserializableStepError',
    'thenableStepError',
    'throwsThenable',
    'throwsUnserializable',
  ]) {
    it(name, async () => {
      const { js, native } = await runBoth(CODE, name, [], {
        timeout: 15_000,
      });
      expectSameRun(js, native, KNOWN[name]);
    });
  }
});
