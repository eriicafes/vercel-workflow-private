import ts from 'typescript';
import type { Plugin } from 'vitest/config';
import { defineConfig, mergeConfig } from 'vitest/config';
import rootConfig from '../../vitest.config.js';

/**
 * The files whose run names {@link runIdsPlugin} rewrites: the runtime tests
 * (`*.runtime.test.ts`, `runtime.test.ts` and the runtime's
 * `*.contract.test.ts`) and the test support they share.
 */
const RUN_ID_FILES =
  /\/src\/(?:(?:.*[./])?runtime\.test\.ts|runtime\/.*\.contract\.test\.ts|test-support\/(?!run-ids\.ts$)[^/]+(?<!\.test)\.ts)$/;

/**
 * Whether {@link runIdsPlugin} rewrites run names: on the native core,
 * unless `WORKFLOW_TEST_RUN_IDS=0`, and on the JavaScript orchestrator
 * (`WORKFLOW_NATIVE=0`) with `WORKFLOW_TEST_RUN_IDS=1`. The SDK takes a run's creation time
 * from a ULID run ID and from the run's `createdAt` otherwise, so a test
 * whose `createdAt` is not the time it names its run at depends on the ID
 * it uses: running the SDK with the rewrite shows which tests do.
 */
const REWRITE_RUN_IDS =
  process.env.WORKFLOW_TEST_RUN_IDS !== undefined
    ? process.env.WORKFLOW_TEST_RUN_IDS === '1'
    : process.env.WORKFLOW_NATIVE !== '0';

/** A run name in source text, as `toTestRunIds` finds it. */
const RUN_NAME = /(?<![A-Za-z0-9_])wrun_[A-Za-z0-9_]/;

/**
 * Passes every string and template literal that names a run in the runtime
 * tests through `toTestRunIds` (src/test-support/run-ids.ts), so a run named
 * `'wrun_waiter'` gets a ULID run ID, which the native core requires, and the
 * same one wherever the file names it.
 */
function runIdsPlugin(): Plugin {
  return {
    name: 'workflow-test-run-ids',
    enforce: 'pre',
    transform(code, id) {
      if (!RUN_ID_FILES.test(id) || !RUN_NAME.test(code)) return null;
      const source = ts.createSourceFile(
        id,
        code,
        ts.ScriptTarget.Latest,
        true
      );
      const spans: Array<[number, number]> = [];
      const visit = (node: ts.Node): void => {
        if (isRunNameLiteral(node)) {
          spans.push([node.getStart(source), node.getEnd()]);
          return;
        }
        ts.forEachChild(node, visit);
      };
      visit(source);
      if (spans.length === 0) return null;
      let out = code;
      for (const [start, end] of spans.reverse()) {
        out = `${out.slice(0, start)}globalThis.__workflowTestRunIds(${out.slice(start, end)})${out.slice(end)}`;
      }
      return { code: out, map: null };
    },
  };
}

/** Whether `node` is a literal value naming a run, outside a type or key. */
function isRunNameLiteral(node: ts.Node): boolean {
  if (
    !ts.isStringLiteral(node) &&
    !ts.isNoSubstitutionTemplateLiteral(node) &&
    !ts.isTemplateExpression(node)
  ) {
    return false;
  }
  if (!RUN_NAME.test(node.getText())) return false;
  const parent = node.parent;
  if (
    ts.isLiteralTypeNode(parent) ||
    ts.isImportDeclaration(parent) ||
    ts.isExportDeclaration(parent) ||
    ts.isTaggedTemplateExpression(parent) ||
    ts.isExternalModuleReference(parent) ||
    (ts.isPropertyAssignment(parent) && parent.name === node) ||
    (ts.isPropertySignature(parent) && parent.name === node)
  ) {
    return false;
  }
  return true;
}

// The unit tests (`pnpm test`). The e2e suites keep the root config.
export default mergeConfig(
  rootConfig,
  defineConfig({
    plugins: REWRITE_RUN_IDS ? [runIdsPlugin()] : [],
    test: {
      setupFiles: ['./vitest.setup.ts'],
    },
  })
);
