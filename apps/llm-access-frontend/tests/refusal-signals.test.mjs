import assert from "node:assert/strict";
import test from "node:test";
import {refusalSignals} from "../src/console/refusal-signals.ts";

test("only independently observed catalog events count as changes", () => {
  const at = 123000000;
  const sample = { account_name: "a", session_tag:"a".repeat(16), tool_signature:"0".repeat(24),
    observed_at_ms:at-300, reason:"conversation", scope:"inference" };
  const lost = { kind:"claude_lost", account_name:"a", observed_at_ms:at-200 };
  const recovered = { ...lost, kind:"claude_recovered", observed_at_ms:at-10 };
  const {changes, sessions, tools, restrictions} = refusalSignals([
    sample, {...sample, account_name:"b"}, {...sample,reason:"model_restricted",observed_at_ms:at-100},
    {...sample, scope:"decision", account_name:"c"},
    {...sample, observed_at_ms:at+100,account_name:"d"},
    {...sample, observed_at_ms:at-86401000,account_name:"e"},
    {...sample, session_tag:undefined,tool_signature:"invalid", account_name:"f"},
  ],[lost,{...lost,kind:"auth_warning"},recovered],at);
  assert.deepEqual(changes,[{event:lost,count:1,restrictions:0},{event:recovered,count:2,restrictions:1}]);
  assert.deepEqual(sessions,[{tag:sample.session_tag,accounts:2}]);
  assert.deepEqual(tools,[{tag:sample.tool_signature,accounts:2}]);
  assert.deepEqual(restrictions,["a"]);
  assert.deepEqual(refusalSignals([{...sample,reason:"excessive_refusals"}],[],at).changes,[]);
});
