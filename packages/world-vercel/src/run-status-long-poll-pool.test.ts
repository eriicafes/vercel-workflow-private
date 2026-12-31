import { createServer, type Server, type ServerResponse } from 'node:http';
import type { AddressInfo } from 'node:net';
import { NODE_HTTP_ENV_VAR } from '@workflow/world';
import { Agent } from 'undici';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import {
  _resetNodeHttpAgentsForTests,
  DEFAULT_AGENT_OPTIONS,
} from './http-client.js';
import {
  _resetRunStatusLongPollSupportForTests,
  getWorkflowRun,
  waitForWorkflowRunTerminalStatus,
} from './runs.js';

const runId = (n: number) => `wrun_01JB${String(n).padStart(22, '0')}`;

const runBody = (id: string, status: string) =>
  JSON.stringify({
    runId: id,
    status,
    deploymentId: 'dpl_1',
    workflowName: 'test-workflow',
    createdAt: '2026-01-01T00:00:00.000Z',
    updatedAt: '2026-01-01T00:00:00.000Z',
  });

/** More waits than the control-plane pool has connections. */
const WAITS = DEFAULT_AGENT_OPTIONS.connections + 4;

/**
 * Drives real sockets against a loopback backend that holds every
 * `GET /v2/runs/:runId/status` until the test releases it.
 */
describe('run-status long-poll connections', () => {
  let server: Server;
  let held: { id: string; response: ServerResponse }[];
  let statusResponses: number[];

  beforeEach(async () => {
    held = [];
    statusResponses = [];
    server = createServer((request, response) => {
      const [, id, status] =
        /\/v2\/runs\/([^/?]+)(\/status)?/.exec(request.url ?? '') ?? [];
      response.setHeader('content-type', 'application/json');
      if (!status) {
        response.end(runBody(id, 'running'));
        return;
      }
      const failure = statusResponses.shift();
      if (failure) {
        response.writeHead(failure).end('{}');
        return;
      }
      const entry = { id, response };
      held.push(entry);
      response.on('close', () => {
        held = held.filter((other) => other !== entry);
      });
    });
    await new Promise<void>((resolve) =>
      server.listen(0, '127.0.0.1', resolve)
    );
    const { port } = server.address() as AddressInfo;
    vi.stubEnv('VERCEL_WORKFLOW_SERVER_URL', `http://127.0.0.1:${port}`);
    vi.stubEnv(NODE_HTTP_ENV_VAR, '0');
    _resetRunStatusLongPollSupportForTests();
    _resetNodeHttpAgentsForTests();
  });

  afterEach(async () => {
    vi.unstubAllEnvs();
    _resetNodeHttpAgentsForTests();
    server.closeAllConnections();
    await new Promise((resolve) => server.close(resolve));
  });

  const releaseAll = () => {
    for (const { id, response } of [...held]) {
      response.end(runBody(id, 'completed'));
    }
  };

  const startWaits = (config?: { dispatcher: Agent }) =>
    Array.from({ length: WAITS }, (_, i) =>
      waitForWorkflowRunTerminalStatus(
        runId(i),
        { timeoutMs: 25_000 },
        { token: 'test-token', ...config }
      )
    );

  it.each([
    ['undici', '0'],
    ['node:http', '1'],
  ])('leaves other reads a connection while waits are held (%s)', async (_transport, flag) => {
    vi.stubEnv(NODE_HTTP_ENV_VAR, flag);
    const waits = startWaits();
    await vi.waitFor(() => expect(held).toHaveLength(WAITS));

    // Nothing has been released, so this can only resolve on a connection
    // that no wait holds.
    const run = await getWorkflowRun(runId(99), undefined, {
      token: 'test-token',
    });
    expect(run.status).toBe('running');
    expect(held).toHaveLength(WAITS);

    releaseAll();
    const results = await Promise.all(waits);
    expect(results.map((r) => r.runId)).toEqual(
      results.map((_, i) => runId(i))
    );
    expect(results.every((r) => r.status === 'completed')).toBe(true);
  });

  it('sends waits through a caller-supplied dispatcher, within its limits', async () => {
    const dispatcher = new Agent({ connections: 2 });
    const dispatch = vi.spyOn(dispatcher, 'dispatch');
    const waits = startWaits({ dispatcher });
    await vi.waitFor(() => expect(dispatch).toHaveBeenCalledTimes(WAITS));
    await vi.waitFor(() => expect(held).toHaveLength(2));

    const releasing = setInterval(releaseAll, 5);
    try {
      await Promise.all(waits);
    } finally {
      clearInterval(releasing);
      await dispatcher.close();
    }
  });

  it('retries a 5xx on a wait in-process, like the default dispatcher', async () => {
    statusResponses = [503];
    const wait = waitForWorkflowRunTerminalStatus(
      runId(1),
      { timeoutMs: 25_000 },
      { token: 'test-token' }
    );
    await vi.waitFor(() => expect(held).toHaveLength(1), { timeout: 5_000 });
    releaseAll();
    expect((await wait).status).toBe('completed');
  });

  it('gives the connection back when the caller aborts', async () => {
    const controller = new AbortController();
    const wait = waitForWorkflowRunTerminalStatus(
      runId(1),
      { timeoutMs: 25_000, signal: controller.signal },
      { token: 'test-token' }
    );
    const rejected = expect(wait).rejects.toThrow();
    await vi.waitFor(() => expect(held).toHaveLength(1));
    controller.abort();
    await rejected;
    await vi.waitFor(() => expect(held).toHaveLength(0));
  });
});

// Two releases of this package can share a process, and the pools object
// belongs to whichever loaded first. One from before long polls had a pool has
// none of their fields.
describe('pools object created by an older copy of the package', () => {
  const key = Symbol.for('@workflow/world-vercel//httpPools/v1');
  const store = globalThis as unknown as Record<symbol, unknown>;
  const original = store[key];

  afterEach(() => {
    store[key] = original;
    vi.unstubAllEnvs();
    vi.resetModules();
  });

  it('is filled in without disturbing the pools the older copy uses', async () => {
    const olderDefault = {};
    const olderNodeAgents = {};
    const older = {
      dispatcher: olderDefault,
      queueDispatcher: undefined,
      streamDispatcher: undefined,
      streamCloseDispatcher: undefined,
      nodeHttpAgents: olderNodeAgents,
    };
    store[key] = older;
    vi.resetModules();
    const client = await import('./http-client.js');

    vi.stubEnv(NODE_HTTP_ENV_VAR, '0');
    expect(client.getDispatcher()).toBe(olderDefault);
    const longPoll = client.getLongPollDispatcher();
    expect(longPoll).toBeDefined();
    expect(longPoll).not.toBe(olderDefault);
    expect(client.getLongPollDispatcher()).toBe(longPoll);

    vi.stubEnv(NODE_HTTP_ENV_VAR, '1');
    expect(client.getNodeHttpAgents()).toBe(olderNodeAgents);
    expect(client.getLongPollNodeHttpAgents()).toBeDefined();
    expect(client.getLongPollNodeHttpAgents()).not.toBe(olderNodeAgents);
    expect(older.dispatcher).toBe(olderDefault);
    expect(older.nodeHttpAgents).toBe(olderNodeAgents);
  });
});
