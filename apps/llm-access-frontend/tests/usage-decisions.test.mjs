import assert from 'node:assert/strict';
import test from 'node:test';
import { decisionRuns, decisionLabel } from '../src/console/usage-decisions.ts';

test('account switches are counted within a tool and stage, not across verdict stages', () => {
  const call = (stage, account_name) => ({ tool_use_id: 'action', stage, account_name });
  const runs = decisionRuns({
    calls: [call(1, 'a'), call(1, 'a'), call(1, 'b'), call(2, 'a')],
    runs: [{ tool_use_id: 'action', stage: 1, routing: { stop_reason: 'completed' } }],
  });
  assert.equal(runs.length, 2);
  assert.equal(runs[0].switches, 1);
  assert.equal(runs[0].calls.length, 3);
  assert.equal(runs[1].switches, 0);
  assert.equal(runs[0].routing.stop_reason, 'completed');
});

test('zero-call exhaustion and historical records retain their actual evidence', () => {
  const [empty] = decisionRuns({ runs: [{ tool_use_id: 'x', stage: 1, routing: { stop_reason: 'no_available_account' } }] });
  assert.equal(empty.calls.length, 0);
  assert.equal(decisionLabel(empty.routing.stop_reason), '没有可用账号');
  const [legacy] = decisionRuns({ calls: [{ tool_use_id: 'x', stage: 1, outcome: 'safe' }, { tool_use_id: 'x', stage: 1, outcome: 'unsafe' }] });
  assert.equal(legacy.switches, 0);
  assert.deepEqual(legacy.routing, {});
  assert.deepEqual(decisionRuns({ calls: null, runs: false }), []);
  assert.equal(decisionLabel('new_reason'), 'new_reason');
});
