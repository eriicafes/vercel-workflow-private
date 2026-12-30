/**
 * Streams workflow and step code write on the native core match the JavaScript
 * orchestrator's.
 */
import { afterEach, describe, expect, it, vi } from 'vitest';
import { getRun } from '../runtime/run.js';
import { getWritable } from '../step/writable-stream.js';
import {
  bundle,
  cleanup,
  expectSameRun,
  registerStep,
  runBoth,
} from './test-harness.js';

vi.mock('@vercel/functions', () => ({ waitUntil: vi.fn() }));

registerStep('nss_write', async (writable: WritableStream<string>) => {
  const writer = writable.getWriter();
  await writer.write('a');
  await writer.write('b');
  await writer.close();
  return 'written';
});
registerStep('nss_own', async () => {
  const writer = getWritable<string>({ namespace: 'own' }).getWriter();
  await writer.write('c');
  await writer.close();
  return 'own';
});

const CODE = bundle(
  `const useStep = globalThis[Symbol.for("WORKFLOW_USE_STEP")];
   const write = useStep("nss_write");
   const own = useStep("nss_own");
   const getWritable = (namespace) => Object.create(globalThis.WritableStream.prototype, {
     [Symbol.for("WORKFLOW_STREAM_NAME")]: { value: globalThis[Symbol.for("WORKFLOW_GET_STREAM_ID")](namespace) },
   });`,
  {
    streams: `async function streams() {
      return [await write(getWritable()), await own(), typeof Response, typeof ReadableStream];
    }`,
  }
);

async function readAll(runId: string, namespace?: string) {
  const chunks: unknown[] = [];
  for await (const chunk of getRun(runId).getReadable({ namespace }) as any)
    chunks.push(chunk);
  return chunks;
}

describe('the native core writes streams as the JavaScript orchestrator does', () => {
  afterEach(cleanup);

  it('a workflow writable a step writes, and a step writable', async () => {
    const read: unknown[] = [];
    const { js, native } = await runBoth(CODE, 'streams', [], {
      drive: async (_world, runId) => {
        read.push([await readAll(runId), await readAll(runId, 'own')]);
      },
    });
    expectSameRun(js, native);
    expect(read[0]).toEqual([['a', 'b'], ['c']]);
    expect(read[1]).toEqual(read[0]);
  });
});
