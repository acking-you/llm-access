import assert from "node:assert/strict";
import test from "node:test";
import { formatCredit } from "../src/console/model.ts";

test("incomplete credit totals round outwards rather than overstating their precision", () => {
  assert.equal(formatCredit(1678.896319702285, "lower"), "1678.89");
  assert.equal(formatCredit(18321.103680297715, "upper"), "18321.11");
  assert.equal(formatCredit(0, "lower"), "0.00");
  assert.equal(formatCredit(0, "upper"), "0.00");
  assert.equal(formatCredit(1678.896319702285), "1678.90");
});
