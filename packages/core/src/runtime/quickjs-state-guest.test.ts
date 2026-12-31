import { readFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { QuickJS } from 'quickjs-wasi';
import { expect, it, vi } from 'vitest';
import { StateContext } from '../serialization/state-refs.js';
import { deserialize, serialize } from '../serialization/workflow.js';
import { createQuickJSSerde } from './quickjs-serde.js';

it('passes the payload into the guest once for many whole records and preserves aliases', async () => {
  const wasm = readFileSync(
    createRequire(import.meta.url).resolve('quickjs-wasi/quickjs.wasm')
  );
  const vm = await QuickJS.create({ wasm });
  const serde = createQuickJSSerde(vm);
  try {
    const states = Array.from({ length: 200 }, (_, i) =>
      Object.freeze({ child: Object.freeze({ i }) })
    );
    const bytes = serialize(
      { states, alias: states[199].child },
      { stateContext: new StateContext() }
    );
    const payload = new TextDecoder().decode(bytes.subarray(4));
    expect(payload.match(/"StateRefV1"/g)).toHaveLength(200);
    const strings = vi.spyOn(vm, 'newString');
    using result = serde.deserialize(bytes);
    expect(strings.mock.calls.filter(([s]) => s === payload)).toHaveLength(1);
    using check = vm.evalCode(
      '(x) => x.states.every(Object.isFrozen) && x.states[199].child === x.alias'
    );
    using ok = vm.callFunction(check, vm.undefined, result);
    expect(ok.toBoolean()).toBe(true);
  } finally {
    serde.dispose();
    vm.dispose();
  }
});

it('writes a row taken out of a frozen map whole, so a step reads it without the log', async () => {
  const wasm = readFileSync(
    createRequire(import.meta.url).resolve('quickjs-wasi/quickjs.wasm')
  );
  const vm = await QuickJS.create({ wasm });
  const serde = createQuickJSSerde(vm);
  try {
    const rows = Object.freeze(
      Object.fromEntries(
        Array.from({ length: 200 }, (_, i) => [
          `row_${i}`,
          Object.freeze({ i, at: Object.freeze({ city: 'c' }) }),
        ])
      )
    );
    using given = serde.deserialize(
      serialize({ rows }, { stateContext: new StateContext() })
    );
    using take = vm.evalCode(
      '(x) => ({ args: [x.rows.row_7], closureVars: {} })'
    );
    using call = vm.callFunction(take, vm.undefined, given);
    const input = serde.serialize(call, true);
    const payload = new TextDecoder().decode(input);
    expect(payload).toContain('"full"');
    expect(payload).not.toContain('row_');
    expect(
      deserialize(input, { stateContext: new StateContext(), stateInput: true })
    ).toMatchObject({ args: [{ i: 7, at: { city: 'c' } }] });
  } finally {
    serde.dispose();
    vm.dispose();
  }
});
