import { execSync } from 'node:child_process';
import { PostgreSqlContainer } from '@testcontainers/postgresql';
import {
  StepStatusSchema,
  type Storage,
  WorkflowRunStatusSchema,
} from '@workflow/world';
import { inArray } from 'drizzle-orm';
import type { Pool } from 'pg';
import { afterAll, beforeAll, describe, expect, test, vi } from 'vitest';
import { createClient, type Drizzle } from '../src/drizzle/index.js';
import * as Schema from '../src/drizzle/schema.js';
import {
  createHooksStorage,
  createRecoverableRunsList,
  createRunsStorage,
  createStepsStorage,
} from '../src/storage.js';
import { TestPool } from './pool.js';

type RunRow = typeof Schema.runs.$inferInsert;
type PayloadColumn = 'input' | 'inputJson' | 'output' | 'outputJson';
type StepRow = typeof Schema.steps.$inferInsert;

const NOW = new Date('2026-01-02T03:04:05.678Z');
const BINARY = new Uint8Array([1, 2, 3]) as any;

/** How a payload can be stored: absent, binary, legacy JSON, or both. */
function payloads(
  key: 'input' | 'output'
): Partial<Pick<RunRow, PayloadColumn>>[] {
  return [
    {},
    { [key]: BINARY },
    { [`${key}Json`]: ['legacy', { a: 1 }] },
    { [`${key}Json`]: 'legacy string' },
    { [key]: BINARY, [`${key}Json`]: ['legacy'] },
    // Falsy values, which fall back to the legacy column when they are read.
    { [key]: 0 as any, [`${key}Json`]: false },
  ];
}

/** Every other column a run can have, set and unset. */
const RUN_EXTRAS: Partial<RunRow>[] = [
  {},
  {
    specVersion: 1,
    executionContextJson: { legacy: true },
    errorJson: '{"message":"legacy"}',
  },
  {
    specVersion: 11,
    executionContext: { workflowCoreVersion: '5.0.0' },
    attributes: { team: 'a' },
    encryptionPublicKey: 'key',
    dynamicWorkflowCode: BINARY,
    jobPrefix: 'app_',
    appPrefix: 'app_',
    startHook: { hookId: 'hook_1', token: 'token' } as any,
    startedAt: NOW,
    expiredAt: NOW,
  },
];

/** Every combination of one entry of each list, merged. */
function combinations<T>(...lists: Partial<T>[][]): Partial<T>[] {
  return lists.reduce((rows, list) =>
    rows.flatMap((row) => list.map((entry) => ({ ...row, ...entry })))
  );
}

/** What a read returns or throws, so that two reads can be compared. */
async function outcome<T>(read: Promise<T>) {
  try {
    return { value: await read };
  } catch (error) {
    return { error: String(error) };
  }
}

/** `resolveData: 'none'` by its definition: a full read without the payloads. */
function withoutData(entity: any) {
  const { input: _i, output: _o, dynamicWorkflowCode: _c, ...rest } = entity;
  return { input: undefined, output: undefined, ...rest };
}

async function mapOutcome(read: Promise<unknown>, fn: (value: any) => unknown) {
  const result = await outcome(read);
  return 'value' in result ? { value: fn(result.value) } : result;
}

describe("resolveData: 'none'", () => {
  if (process.platform === 'win32') {
    test.skip('skipped on Windows since it relies on a docker container', () => {});
    return;
  }

  let container: Awaited<ReturnType<PostgreSqlContainer['start']>>;
  let pool: Pool;
  let drizzle: Drizzle;
  let bytesRead = 0;

  beforeAll(async () => {
    container = await new PostgreSqlContainer('postgres:15-alpine').start();
    const dbUrl = container.getConnectionUri();
    execSync('pnpm db:push', {
      stdio: 'inherit',
      cwd: process.cwd(),
      env: {
        ...process.env,
        DATABASE_URL: dbUrl,
        WORKFLOW_POSTGRES_URL: dbUrl,
      },
    });
    pool = new TestPool({ connectionString: dbUrl });
    pool.on('connect', (client) => {
      (client as any).connection.stream.on('data', (chunk: Buffer) => {
        bytesRead += chunk.length;
      });
    });
    drizzle = createClient(pool);
  }, 120_000);

  afterAll(async () => {
    await pool.end();
    await container.stop();
  });

  /** One run per combination of status, payloads and other columns. */
  function runRows(): (RunRow & { runId: string })[] {
    return combinations<RunRow>(
      WorkflowRunStatusSchema.options.map((status) => ({ status })),
      payloads('input'),
      payloads('output'),
      [{}, { error: BINARY }],
      [{}, { completedAt: NOW }],
      RUN_EXTRAS
    ).map((row, i) => ({
      runId: `wrun_${String(i).padStart(26, '0')}`,
      deploymentId: 'dpl_1',
      workflowName: `workflow-${row.status}`,
      status: 'pending',
      ...row,
    }));
  }

  test.each([
    true,
    false,
  ])('reads runs as a full read without the payloads, valid or not (prepared statements: %s)', async (preparedStatements) => {
    await drizzle.delete(Schema.runs);
    const rows = runRows();
    for (let i = 0; i < rows.length; i += 500)
      await drizzle.insert(Schema.runs).values(rows.slice(i, i + 500));
    const runs = createRunsStorage(drizzle, undefined, { preparedStatements });
    const getMany = runs.getMany as NonNullable<Storage['runs']['getMany']>;

    let valid = 0;
    const validIds: string[] = [];
    const invalidIds: string[] = [];
    for (const { runId } of rows) {
      const expected = await mapOutcome(runs.get(runId), withoutData);
      const none = await outcome(runs.get(runId, { resolveData: 'none' }));
      // `toStrictEqual` also compares which keys are present as `undefined`.
      expect(none).toStrictEqual(expected);
      if ('value' in none) {
        valid++;
        validIds.push(runId);
        expect(Object.keys(none.value)).toEqual(
          Object.keys((expected as { value: object }).value)
        );
      } else {
        invalidIds.push(runId);
      }
    }
    // Both kinds are covered.
    expect(valid).toBeGreaterThan(100);
    expect(rows.length - valid).toBeGreaterThan(100);

    expect(await getMany(validIds, { resolveData: 'none' })).toStrictEqual(
      (await getMany(validIds)).map(withoutData)
    );
    for (const runId of [invalidIds[0], invalidIds.at(-1) as string])
      expect(
        await outcome(getMany([runId], { resolveData: 'none' }))
      ).toStrictEqual(await outcome(getMany([runId])));

    // A page fails if one of its rows is invalid, so list the valid ones.
    await drizzle
      .delete(Schema.runs)
      .where(inArray(Schema.runs.runId, invalidIds));
    let cursor: string | undefined;
    let listed = 0;
    do {
      const pagination = { limit: 100, cursor };
      const all = await runs.list({ pagination });
      const none = await runs.list({ pagination, resolveData: 'none' });
      expect(none).toStrictEqual({ ...all, data: all.data.map(withoutData) });
      listed += none.data.length;
      cursor = all.hasMore ? (all.cursor ?? undefined) : undefined;
    } while (cursor);
    expect(listed).toBe(valid);
  });

  test('startup recovery skips and logs the same invalid rows', async () => {
    await drizzle.delete(Schema.runs);
    const rows = runRows().filter(
      (row) => row.status === 'running' && row.jobPrefix
    );
    await drizzle.insert(Schema.runs).values(rows);
    const log = vi.spyOn(console, 'error').mockImplementation(() => {});
    try {
      const list = createRecoverableRunsList(drizzle, 'app_', undefined);
      const params = { pagination: { limit: rows.length } };
      const all = await list(params);
      const allLogs = log.mock.calls.splice(0);
      const none = await list({ ...params, resolveData: 'none' });
      expect(none).toStrictEqual({ ...all, data: all.data.map(withoutData) });
      expect(log.mock.calls).toEqual(allLogs);
      expect(all.data.length).toBeGreaterThan(0);
      expect(allLogs.length).toBeGreaterThan(0);
    } finally {
      log.mockRestore();
    }
  });

  test('reads steps as a full read without the payloads', async () => {
    const rows = combinations<StepRow>(
      StepStatusSchema.options.map((status) => ({ status })),
      payloads('input'),
      payloads('output'),
      [
        {},
        { errorJson: 'legacy', specVersion: 1, retryAfter: NOW },
        { error: BINARY, startedAt: NOW, completedAt: NOW },
      ]
    ).map((row, i) => ({
      runId: 'wrun_steps',
      stepId: `step_${String(i).padStart(26, '0')}`,
      stepName: 'step',
      attempt: 1,
      status: 'pending' as const,
      ...row,
    }));
    await drizzle.insert(Schema.steps).values(rows);
    const steps = createStepsStorage(drizzle);
    const params = { runId: 'wrun_steps', pagination: { limit: rows.length } };
    const all = await steps.list(params);
    const none = await steps.list({ ...params, resolveData: 'none' });
    expect(none).toStrictEqual({ ...all, data: all.data.map(withoutData) });
    expect(none.data).toHaveLength(rows.length);
    for (const { stepId } of none.data.slice(0, 50))
      expect(
        await steps.get('wrun_steps', stepId, { resolveData: 'none' })
      ).toStrictEqual(withoutData(await steps.get('wrun_steps', stepId)));
  });

  test('reads hooks as a full read without the metadata', async () => {
    const rows = [
      {},
      { metadata: BINARY },
      { metadataJson: ['legacy'] },
      { metadata: BINARY, isWebhook: null, specVersion: 11 },
    ].map((extra, i) => ({
      runId: 'wrun_hooks',
      hookId: `hook_${i}`,
      token: `token_${i}`,
      ownerId: 'owner',
      projectId: 'project',
      environment: 'test',
      ...(extra as object),
    }));
    await drizzle.insert(Schema.hooks).values(rows);
    const hooks = createHooksStorage(drizzle);
    const withoutMetadata = (hook: object) => ({
      ...hook,
      metadata: undefined,
    });
    const all = await hooks.list({ runId: 'wrun_hooks' });
    const none = await hooks.list({ runId: 'wrun_hooks', resolveData: 'none' });
    expect(none).toStrictEqual({ ...all, data: all.data.map(withoutMetadata) });
    expect(none.data).toHaveLength(rows.length);
    for (const { hookId } of rows)
      expect(await hooks.get(hookId, { resolveData: 'none' })).toStrictEqual(
        withoutMetadata(await hooks.get(hookId))
      );
  });

  test('does not read payloads from the database', async () => {
    await drizzle.delete(Schema.runs);
    const payload = new Uint8Array(1_000_000).fill(7) as any;
    const runId = 'wrun_large';
    await drizzle.insert(Schema.runs).values({
      runId,
      deploymentId: 'dpl_1',
      workflowName: 'large',
      status: 'completed',
      completedAt: NOW,
      input: payload,
      output: payload,
      dynamicWorkflowCode: payload,
    });
    await drizzle.insert(Schema.steps).values({
      runId,
      stepId: 'step_large',
      stepName: 'step',
      status: 'completed',
      attempt: 1,
      input: payload,
      output: payload,
    });
    // Of another run: a finished run's hooks are not listed.
    await drizzle.insert(Schema.hooks).values({
      runId: 'wrun_large_hook',
      hookId: 'hook_large',
      token: 'token_large',
      ownerId: 'owner',
      projectId: 'project',
      environment: 'test',
      metadata: payload,
    });
    const runs = createRunsStorage(drizzle);
    const steps = createStepsStorage(drizzle);
    const hooks = createHooksStorage(drizzle);
    const none = { resolveData: 'none' } as const;

    bytesRead = 0;
    await runs.get(runId);
    expect(bytesRead).toBeGreaterThan(3_000_000);

    bytesRead = 0;
    await runs.get(runId, none);
    await runs.getMany?.([runId], none);
    await runs.list(none);
    await runs.waitForTerminalStatus?.(runId, none);
    await steps.get(runId, 'step_large', none);
    await steps.list({ runId, ...none });
    await hooks.get('hook_large', none);
    await hooks.list({ runId: 'wrun_large_hook', ...none });
    expect(bytesRead).toBeGreaterThan(0);
    expect(bytesRead).toBeLessThan(100_000);
  });
});
