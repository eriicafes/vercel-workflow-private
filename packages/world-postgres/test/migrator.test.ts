import {
  copyFileSync,
  cpSync,
  mkdtempSync,
  readFileSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import {
  PostgreSqlContainer,
  type StartedPostgreSqlContainer,
} from '@testcontainers/postgresql';
import { drizzle } from 'drizzle-orm/node-postgres';
import { migrate as drizzleMigrate } from 'drizzle-orm/node-postgres/migrator';
import { Pool } from 'pg';
import { afterAll, beforeAll, describe, expect, test } from 'vitest';
import {
  MIGRATIONS_SCHEMA,
  MIGRATIONS_TABLE,
  migrate,
} from '../src/migrator.js';

/**
 * Upgrading a database that an earlier release set up must leave it with the
 * schema a fresh database gets.
 *
 * The 4.x release line shipped 0000-0010, then 0015 (4.3) and 0027 (4.4), so
 * its databases record migrations out of journal order. Drizzle's own migrator
 * applies only entries newer than the newest recorded one and skips the rest.
 */

const MIGRATIONS = fileURLToPath(
  new URL('../src/drizzle/migrations', import.meta.url)
);
/**
 * The 0027 that 4.4 shipped. It converts only the tables 4.4 had, so it
 * predates `workflow_invocations` (0020) and `workflow_snapshots` (0025).
 */
const V4_4_0027 = fileURLToPath(
  new URL(
    './fixtures/migrations-4.4/0027_timestamps_with_time_zone.sql',
    import.meta.url
  )
);

interface JournalEntry {
  idx: number;
  when: number;
  tag: string;
}

const journal: JournalEntry[] = JSON.parse(
  readFileSync(join(MIGRATIONS, 'meta', '_journal.json'), 'utf8')
).entries;
const entry = (prefix: string) => {
  const found = journal.find((e) => e.tag.startsWith(`${prefix}_`));
  if (!found) throw new Error(`no migration ${prefix} in the journal`);
  return found;
};
const tag = (prefix: string) => entry(prefix).tag;

const V4_2 = journal.filter((e) => e.idx <= 10).map((e) => e.tag);
const V4_3 = [...V4_2, tag('0015')];
const V4_4 = [...V4_3, tag('0027')];
/** 5.0-5.5, whose bootstrap still used drizzle's migrator. */
const V5_5 = journal
  .filter((e) => e.when < entry('0034').when)
  .map((e) => e.tag);

/**
 * A migrations folder holding only `tags`, with their SQL files from this
 * release unless `replace` gives another file for a tag.
 */
function migrationsFolder(
  tags: string[],
  replace: Record<string, string> = {}
): string {
  const dir = mkdtempSync(join(tmpdir(), 'world-postgres-migrator-'));
  cpSync(MIGRATIONS, dir, { recursive: true });
  for (const [name, file] of Object.entries(replace)) {
    copyFileSync(file, join(dir, `${name}.sql`));
  }
  const journalPath = join(dir, 'meta', '_journal.json');
  const parsed = JSON.parse(readFileSync(journalPath, 'utf8'));
  parsed.entries = parsed.entries.filter((e: JournalEntry) =>
    tags.includes(e.tag)
  );
  writeFileSync(journalPath, JSON.stringify(parsed, null, 2));
  return dir;
}

if (process.platform === 'win32') {
  // These tests rely on a docker container.
  test.skip('skipped on Windows since it relies on a docker container', () => {});
} else {
  describe('migrate', () => {
    let container: StartedPostgreSqlContainer;
    let databases = 0;
    let fresh: string;
    const pools: Pool[] = [];

    /** A new, empty database and a pool on it. */
    async function createDatabase(): Promise<{ name: string; pool: Pool }> {
      const name = `migrator_${++databases}`;
      const admin = new Pool({
        connectionString: container.getConnectionUri(),
      });
      try {
        await admin.query(`CREATE DATABASE "${name}"`);
      } finally {
        await admin.end();
      }
      const url = new URL(container.getConnectionUri());
      url.pathname = `/${name}`;
      const pool = new Pool({ connectionString: url.toString(), max: 4 });
      // Stopping the container terminates idle connections (57P01).
      pool.on('error', (error: Error & { code?: string }) => {
        if (error.code !== '57P01') throw error;
      });
      pools.push(pool);
      return { name, pool };
    }

    /** What a release whose bootstrap used drizzle's migrator left behind. */
    async function drizzleBootstrap(pool: Pool, folder: string) {
      await drizzleMigrate(drizzle(pool), {
        migrationsFolder: folder,
        migrationsTable: MIGRATIONS_TABLE,
        migrationsSchema: MIGRATIONS_SCHEMA,
      });
    }

    /**
     * The `workflow` schema as `pg_dump` prints it, one line per entry and
     * sorted, so two databases compare equal when they hold the same tables,
     * columns, types, defaults, constraints and indexes, whatever order the
     * columns were added in.
     */
    async function schemaOf(database: string): Promise<string[]> {
      const { output, exitCode } = await container.exec([
        'pg_dump',
        '--username',
        container.getUsername(),
        '--dbname',
        database,
        '--schema-only',
        '--schema=workflow',
        '--no-owner',
      ]);
      expect(exitCode).toBe(0);
      return output
        .split('\n')
        .filter(
          (line) =>
            line.trim() !== '' &&
            !line.startsWith('--') &&
            !/^\\(un)?restrict /.test(line)
        )
        .map((line) => line.replace(/,$/, ''))
        .sort();
    }

    async function recorded(pool: Pool): Promise<number[]> {
      const { rows } = await pool.query<{ created_at: string }>(
        `SELECT created_at FROM "${MIGRATIONS_SCHEMA}"."${MIGRATIONS_TABLE}" ORDER BY id`
      );
      return rows.map((row) => Number(row.created_at));
    }

    const byValue = (a: number, b: number) => a - b;
    const allWhens = journal.map((e) => e.when).sort(byValue);
    const missingFrom = (tags: string[]) =>
      journal.map((e) => e.tag).filter((t) => !tags.includes(t));

    beforeAll(async () => {
      container = await new PostgreSqlContainer('postgres:15-alpine').start();
      const db = await createDatabase();
      fresh = db.name;
      const { applied } = await migrate(db.pool, {
        migrationsFolder: MIGRATIONS,
      });
      expect(applied).toEqual(journal.map((e) => e.tag));
    }, 120_000);

    afterAll(async () => {
      await Promise.all(pools.map((pool) => pool.end()));
      await container?.stop();
    });

    test('upgrades a 5.5 database', async () => {
      const { name, pool } = await createDatabase();
      await drizzleBootstrap(pool, migrationsFolder(V5_5));

      const { applied } = await migrate(pool, { migrationsFolder: MIGRATIONS });

      expect(applied).toEqual(missingFrom(V5_5));
      expect(await schemaOf(name)).toEqual(await schemaOf(fresh));
    });

    test('applies nothing to a database that is up to date', async () => {
      const { name, pool } = await createDatabase();
      await migrate(pool, { migrationsFolder: MIGRATIONS });
      const before = await recorded(pool);

      expect(await migrate(pool, { migrationsFolder: MIGRATIONS })).toEqual({
        applied: [],
      });
      expect(await recorded(pool)).toEqual(before);
      expect(await schemaOf(name)).toEqual(await schemaOf(fresh));
    });

    test('upgrades a 4.2 database', async () => {
      const { name, pool } = await createDatabase();
      await drizzleBootstrap(pool, migrationsFolder(V4_2));

      const { applied } = await migrate(pool, { migrationsFolder: MIGRATIONS });

      expect(applied).toEqual(missingFrom(V4_2));
      expect((await recorded(pool)).sort(byValue)).toEqual(allWhens);
      expect(await schemaOf(name)).toEqual(await schemaOf(fresh));
    });

    test('upgrades a 4.3 database, which drizzle fails to upgrade', async () => {
      const v4 = migrationsFolder(V4_3);
      const skipped = await createDatabase();
      await drizzleBootstrap(skipped.pool, v4);
      await expect(
        drizzleBootstrap(skipped.pool, migrationsFolder(V5_5))
      ).rejects.toThrow();

      const { name, pool } = await createDatabase();
      await drizzleBootstrap(pool, v4);

      const { applied } = await migrate(pool, { migrationsFolder: MIGRATIONS });

      expect(applied).toEqual(missingFrom(V4_3));
      expect(applied).toContain(tag('0011'));
      expect((await recorded(pool)).sort(byValue)).toEqual(allWhens);
      expect(await schemaOf(name)).toEqual(await schemaOf(fresh));
    });

    test('upgrades a 4.4 database, which drizzle leaves incomplete', async () => {
      const v4 = migrationsFolder(V4_4, { [tag('0027')]: V4_4_0027 });
      const skipped = await createDatabase();
      await drizzleBootstrap(skipped.pool, v4);
      await drizzleBootstrap(skipped.pool, migrationsFolder(V5_5));
      expect(await schemaOf(skipped.name)).not.toEqual(await schemaOf(fresh));

      const { name, pool } = await createDatabase();
      await drizzleBootstrap(pool, v4);

      const { applied } = await migrate(pool, { migrationsFolder: MIGRATIONS });

      // 4.4 recorded its own 0027, which is not applied again.
      expect(applied).toEqual(missingFrom(V4_4));
      expect((await recorded(pool)).sort(byValue)).toEqual(allWhens);
      expect(await schemaOf(name)).toEqual(await schemaOf(fresh));
    });

    test('repairs a 4.4 database that drizzle already upgraded', async () => {
      const { name, pool } = await createDatabase();
      await drizzleBootstrap(
        pool,
        migrationsFolder(V4_4, { [tag('0027')]: V4_4_0027 })
      );
      await drizzleBootstrap(pool, migrationsFolder(V5_5));
      const upgraded = await recorded(pool);

      const { applied } = await migrate(pool, { migrationsFolder: MIGRATIONS });

      expect(applied.length).toBe(journal.length - upgraded.length);
      expect(applied).toContain(tag('0011'));
      expect((await recorded(pool)).sort(byValue)).toEqual(allWhens);
      expect(await schemaOf(name)).toEqual(await schemaOf(fresh));
    });

    test('gives up on 0036 while a reader holds off its lock', async () => {
      const { name, pool } = await createDatabase();
      const before = journal
        .filter((e) => e.when < entry('0036').when)
        .map((e) => e.tag);
      await migrate(pool, { migrationsFolder: migrationsFolder(before) });

      // A transaction that has only read the table 0036 alters.
      const reader = await pool.connect();
      try {
        await reader.query('BEGIN');
        await reader.query('SELECT 1 FROM workflow.workflow_events LIMIT 1');
        await expect(
          migrate(pool, { migrationsFolder: MIGRATIONS })
        ).rejects.toMatchObject({ cause: { code: '55P03' } });
      } finally {
        await reader.query('ROLLBACK');
        reader.release();
      }
      expect(await recorded(pool)).not.toContain(entry('0036').when);

      const { applied } = await migrate(pool, { migrationsFolder: MIGRATIONS });

      expect(applied).toEqual(missingFrom(before));
      expect(await schemaOf(name)).toEqual(await schemaOf(fresh));
    }, 60_000);

    describe('0039', () => {
      const before = journal
        .filter((e) => e.when < entry('0039').when)
        .map((e) => e.tag);
      const built = [
        'workflow_runs_name_id_index',
        'workflow_runs_status_id_index',
        'workflow_steps_run_id_step_id_index',
      ];

      /** A database at 0038 with rows, one run and its steps older than the rest. */
      async function populatedDatabase() {
        const { name, pool } = await createDatabase();
        await migrate(pool, { migrationsFolder: migrationsFolder(before) });
        await pool.query(
          `INSERT INTO workflow.workflow_runs (id, deployment_id, status, name)
           SELECT 'wrun_' || lpad(i::text, 5, '0'), 'd',
                  (CASE WHEN i <= 300 THEN 'cancelled' ELSE 'completed' END)::workflow.status,
                  CASE WHEN i <= 300 THEN 'old' ELSE 'new' END
             FROM generate_series(1, 5000) i`
        );
        await pool.query(
          `INSERT INTO workflow.workflow_steps (run_id, step_id, step_name, status, attempt)
           SELECT CASE WHEN i <= 300 THEN 'wrun_00001' ELSE 'wrun_00002' END,
                  'step_' || lpad(i::text, 5, '0'), 's', 'completed', 1
             FROM generate_series(1, 5000) i`
        );
        await pool.query('ANALYZE workflow.workflow_runs');
        await pool.query('ANALYZE workflow.workflow_steps');
        return { name, pool };
      }

      /** The storage file of each index `built` names, and whether it is valid. */
      async function indexes(pool: Pool) {
        const { rows } = await pool.query<{
          name: string;
          file: string;
          valid: boolean;
        }>(
          `SELECT c.relname AS name, pg_relation_filenode(c.oid)::text AS file,
                  i.indisvalid AS valid
             FROM pg_class c JOIN pg_index i ON i.indexrelid = c.oid
            WHERE c.relname = ANY($1) ORDER BY c.relname`,
          [built]
        );
        return rows;
      }

      test('lets a page of old rows be read from its index', async () => {
        const { name, pool } = await populatedDatabase();
        const page = async (table: string, where: string, id: string) => {
          const query = `SELECT ${id} AS id FROM workflow.${table}
            WHERE ${where} ORDER BY ${id} DESC LIMIT 21`;
          const plan = await pool.query(`EXPLAIN ${query}`);
          return {
            plan: plan.rows.map((row) => row['QUERY PLAN']).join('\n'),
            ids: (await pool.query(query)).rows.map((row) => row.id),
          };
        };
        const pages = () =>
          Promise.all([
            page('workflow_runs', `name = 'old'`, 'id'),
            page('workflow_runs', `status = 'cancelled'`, 'id'),
            page('workflow_steps', `run_id = 'wrun_00001'`, 'step_id'),
          ]);
        const old = await pages();

        await migrate(pool, { migrationsFolder: MIGRATIONS });

        const now = await pages();
        expect(now.map(({ ids }) => ids)).toEqual(old.map(({ ids }) => ids));
        for (const [i, { plan }] of now.entries()) {
          expect(plan).toContain(built[i]);
          expect(plan).not.toContain('Sort');
        }
        expect(await schemaOf(name)).toEqual(await schemaOf(fresh));
      });

      test('keeps indexes built beforehand, and rebuilds an invalid one', async () => {
        const { name, pool } = await populatedDatabase();
        await pool.query(
          'CREATE INDEX CONCURRENTLY workflow_runs_name_id_index ON workflow.workflow_runs (name, id)'
        );
        await pool.query(
          'CREATE INDEX CONCURRENTLY workflow_runs_status_id_index ON workflow.workflow_runs (status, id)'
        );
        await pool.query(
          'CREATE INDEX CONCURRENTLY workflow_steps_run_id_step_id_index ON workflow.workflow_steps (run_id, step_id)'
        );
        // What a concurrent build that failed leaves behind.
        await pool.query(
          `UPDATE pg_index SET indisvalid = false
            WHERE indexrelid = 'workflow.workflow_steps_run_id_step_id_index'::regclass`
        );
        const [byName, byStatus, invalid] = await indexes(pool);

        await migrate(pool, { migrationsFolder: MIGRATIONS });

        const after = await indexes(pool);
        expect(after.slice(0, 2)).toEqual([byName, byStatus]);
        expect(after[2]).toMatchObject({ name: invalid?.name, valid: true });
        expect(after[2]?.file).not.toBe(invalid?.file);
        expect(await schemaOf(name)).toEqual(await schemaOf(fresh));
      });

      test('does not deadlock with a transaction that reads and then writes', async () => {
        const { name, pool } = await populatedDatabase();
        const writer = await pool.connect();
        let migrated: Promise<unknown>;
        try {
          await writer.query('BEGIN');
          await writer.query('SELECT 1 FROM workflow.workflow_steps LIMIT 1');
          migrated = migrate(pool, { migrationsFolder: MIGRATIONS });
          await expect
            .poll(async () => {
              const { rows } = await pool.query(
                'SELECT 1 FROM pg_locks WHERE NOT granted AND database = (SELECT oid FROM pg_database WHERE datname = current_database())'
              );
              return rows.length;
            })
            .toBeGreaterThan(0);
          await writer.query(
            `UPDATE workflow.workflow_steps SET attempt = 2 WHERE step_id = 'step_00001'`
          );
          await writer.query('COMMIT');
        } finally {
          writer.release();
        }

        await migrated;

        expect(await schemaOf(name)).toEqual(await schemaOf(fresh));
      });
    });

    test('applies each migration once when two callers race', async () => {
      const { name, pool } = await createDatabase();
      await drizzleBootstrap(pool, migrationsFolder(V4_3));

      const results = await Promise.all([
        migrate(pool, { migrationsFolder: MIGRATIONS }),
        migrate(pool, { migrationsFolder: MIGRATIONS }),
      ]);

      expect(results.map((r) => r.applied.length).sort(byValue)).toEqual([
        0,
        missingFrom(V4_3).length,
      ]);
      expect((await recorded(pool)).sort(byValue)).toEqual(allWhens);
      expect(await schemaOf(name)).toEqual(await schemaOf(fresh));
    });
  });
}
