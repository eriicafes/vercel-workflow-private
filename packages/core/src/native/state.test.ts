/**
 * Frozen state on the native core keeps its values, their identity and the
 * size of their records as on the JavaScript orchestrator.
 */
import { afterEach, describe, expect, it, vi } from 'vitest';
import { resumeHook } from '../runtime/resume-hook.js';
import {
  bundle,
  cleanup,
  type RunOutcome,
  registerStep,
  runBoth,
  waitForHook,
} from './test-harness.js';

vi.mock('@vercel/functions', () => ({ waitUntil: vi.fn() }));

function deepFreeze<T>(value: T): T {
  if (value !== null && typeof value === 'object') {
    for (const child of Object.values(value)) deepFreeze(child);
    Object.freeze(value);
  }
  return value;
}

const message = (i: number) => ({
  id: `m${i}`,
  text: `message ${i} `.repeat(9),
});

registerStep('nst_chat', async (n: number) =>
  deepFreeze({
    turn: 0,
    messages: Array.from({ length: n }, (_, i) => message(i)),
  })
);
registerStep('nst_turn', async (chat: any) =>
  deepFreeze({
    turn: chat.turn + 1,
    messages: [...chat.messages, message(chat.messages.length)],
  })
);
registerStep('nst_same', async (value: unknown) => value);
const failed = new Set<unknown>();
registerStep('nst_flaky', async (chat: any, runId: string) => {
  if (!failed.has(runId)) {
    failed.add(runId);
    throw new Error('the first attempt fails');
  }
  return chat;
});

const CODE = bundle(
  `const useStep = globalThis[Symbol.for("WORKFLOW_USE_STEP")];
   const sleep = globalThis[Symbol.for("WORKFLOW_SLEEP")];
   const createHook = globalThis[Symbol.for("WORKFLOW_CREATE_HOOK")];
   const start = useStep("nst_chat");
   const turn = useStep("nst_turn");
   const same = useStep("nst_same");
   const flaky = useStep("nst_flaky");
   const shape = (chat) => [chat.turn, chat.messages.length, chat.messages.at(-1).id,
     Object.isFrozen(chat), Object.isFrozen(chat.messages[0])];`,
  {
    appended: `async function appended() {
      const first = await start(50);
      let chat = first;
      for (let i = 0; i < 8; i++) chat = await turn(chat);
      return [shape(chat), chat.messages[0] === first.messages[0]];
    }`,
    passed: `async function passed() {
      const chat = await start(50);
      const copies = await Promise.all([same(chat), same(chat.messages), same(chat.messages[3])]);
      return [copies[0] === chat, copies[1] === chat.messages, copies[2] === chat.messages[3]];
    }`,
    frozenByWorkflow: `async function frozenByWorkflow() {
      const own = Object.freeze({ list: Object.freeze([Object.freeze({ a: 1 })]) });
      const back = await same(own);
      const next = Object.freeze({ list: Object.freeze([...back.list, Object.freeze({ a: 2 })]) });
      return [back, await same(next), Object.isFrozen(back.list)];
    }`,
    slept: `async function slept() {
      let chat = await turn(await start(50));
      await sleep(5);
      chat = await turn(chat);
      return shape(chat);
    }`,
    retried: `async function retried(key) {
      const chat = await turn(await start(50));
      const back = await flaky(chat, key + globalThis[Symbol.for("WORKFLOW_CONTEXT")].workflowRunId);
      return [shape(back), shape(await turn(back))];
    }`,
    hooked: `async function hooked(token) {
      const hook = createHook({ token });
      let chat = await start(50);
      for await (const payload of hook) {
        chat = await turn(Object.freeze({ ...chat, note: payload.note }));
        if (payload.last) return shape(chat);
      }
    }`,
    unfrozen: `async function unfrozen() {
      const value = { list: [{ a: 1 }], at: new Date(0) };
      const back = await same(value);
      back.list.push({ a: 2 });
      return [await same(back), Object.isFrozen(back)];
    }`,
  }
);

/** The bytes of the payloads the run's events hold. */
function payloadBytes({ events }: RunOutcome): number {
  return events
    .flatMap((event: any) => Object.values(event.eventData ?? {}))
    .reduce<number>((n, v) => n + (v instanceof Uint8Array ? v.length : 0), 0);
}

function expectSameState(js: RunOutcome, native: RunOutcome) {
  expect(js.status).toBe('completed');
  expect(native.error).toBeUndefined();
  expect(native.value).toEqual(js.value);
  expect(native.events.map((e) => e.eventType)).toEqual(
    js.events.map((e) => e.eventType)
  );
  // Version IDs are random, so the records' sizes are compared, not the bytes.
  expect(payloadBytes(native)).toBeLessThan(payloadBytes(js) * 1.1);
}

describe('frozen state on the native core', () => {
  afterEach(async () => {
    vi.unstubAllEnvs();
    failed.clear();
    await cleanup();
  });

  for (const name of [
    'appended',
    'passed',
    'frozenByWorkflow',
    'slept',
    'unfrozen',
  ]) {
    it(name, async () => {
      const { js, native } = await runBoth(CODE, name, []);
      expectSameState(js, native);
    });
  }

  it('retried', async () => {
    const { js, native } = await runBoth(CODE, 'retried', ['key'], {
      prepare: () => failed.clear(),
    });
    expectSameState(js, native);
  });

  it('hooked, with a delivery for each payload', async () => {
    vi.stubEnv('WORKFLOW_ORCHESTRATOR_HOOK_LINGER_MS', '0');
    const { js, native } = await runBoth(CODE, 'hooked', ['nst-hook'], {
      drive: async (world) => {
        await waitForHook(world, 'nst-hook');
        const note = 'a note the next state keeps '.repeat(20);
        await resumeHook('nst-hook', { note });
        await new Promise((resolve) => setTimeout(resolve, 400));
        await resumeHook('nst-hook', { note, last: true });
      },
    });
    expectSameState(js, native);
  });
});
