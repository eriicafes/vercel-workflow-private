/**
 * The native core traces deliveries and steps with the JavaScript
 * orchestrator's spans.
 */
import { trace as otelTrace } from '@opentelemetry/api';
import {
  BasicTracerProvider,
  InMemorySpanExporter,
  SimpleSpanProcessor,
} from '@opentelemetry/sdk-trace-base';
import {
  afterAll,
  afterEach,
  beforeAll,
  describe,
  expect,
  it,
  vi,
} from 'vitest';
import {
  bundle,
  cleanup,
  registerStep,
  runOn,
  runUlid,
} from './test-harness.js';

vi.mock('@vercel/functions', () => ({ waitUntil: vi.fn() }));

const spanExporter = new InMemorySpanExporter();
const tracerProvider = new BasicTracerProvider({
  spanProcessors: [new SimpleSpanProcessor(spanExporter)],
});

beforeAll(() => {
  otelTrace.setGlobalTracerProvider(tracerProvider);
});

afterAll(async () => {
  await tracerProvider.shutdown();
  otelTrace.disable();
});

registerStep('ntl_id', async (v: unknown) => v);

const CODE = bundle(
  `const id = globalThis[Symbol.for("WORKFLOW_USE_STEP")]("ntl_id");`,
  { traced: `async function traced() { return id(await id(1)); }` }
);

/**
 * The names of a run's spans, with the attributes the JavaScript orchestrator
 * sets.
 */
function spansOf(runId: string) {
  return spanExporter
    .getFinishedSpans()
    .filter((span) => span.attributes['workflow.run.id'] === runId)
    .map((span) => ({
      name: span.name.split(' ')[0],
      kind: span.kind,
      links: span.links.length,
      keys: Object.keys(span.attributes)
        // The JavaScript orchestrator's own counters, which the core has no
        // counterpart of.
        .filter(
          (key) =>
            !key.includes('latency') &&
            !key.includes('_ms') &&
            !key.startsWith('workflow.run_ahead') &&
            !key.startsWith('workflow.out_of_band') &&
            key !== 'workflow.turbo'
        )
        .sort(),
    }))
    .sort((a, b) => (a.name < b.name ? -1 : a.name > b.name ? 1 : 0));
}

describe('the native core traces as the JavaScript orchestrator does', () => {
  afterEach(cleanup);

  it('workflow.execute and step.execute spans', async () => {
    const js = await runOn('js', CODE, 'traced', [], { ulid: runUlid() });
    const native = await runOn('native', CODE, 'traced', [], {
      ulid: runUlid(),
    });
    const names = (runId: string) =>
      [...new Set(spansOf(runId).map((span) => span.name))].sort();
    expect(names(native.runId)).toEqual(
      expect.arrayContaining(['step.execute', 'workflow.execute'])
    );
    const execute = (runId: string) =>
      spansOf(runId).find((span) => span.name === 'workflow.execute');
    expect(execute(native.runId)).toEqual(execute(js.runId));
    const steps = (runId: string) =>
      spansOf(runId).filter((span) => span.name === 'step.execute');
    expect(steps(native.runId)).toEqual(steps(js.runId));
  });

  it('the QuickJS attributes of workflow.execute spans', async () => {
    vi.stubEnv('WORKFLOW_VM', 'quickjs');
    try {
      const js = await runOn('js', CODE, 'traced', [], {
        ulid: runUlid(),
      });
      const native = await runOn('native', CODE, 'traced', [], {
        ulid: runUlid(),
      });
      // Each delivery's `workflow.quickjs.*` attributes, by name.
      const quickjs = (runId: string) =>
        spanExporter
          .getFinishedSpans()
          .filter(
            (span) =>
              span.attributes['workflow.run.id'] === runId &&
              span.name.startsWith('workflow.execute')
          )
          .map((span) =>
            Object.keys(span.attributes)
              .filter((key) => key.startsWith('workflow.quickjs.'))
              .sort()
          );
      expect(quickjs(js.runId).flat()).not.toEqual([]);
      expect(quickjs(native.runId)).toEqual(quickjs(js.runId));
    } finally {
      vi.unstubAllEnvs();
    }
  });
});
