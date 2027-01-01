import test from "node:test";
import assert from "node:assert/strict";
import { chatSize, preferredKey, readChat } from "../src/console/chat-stream.ts";
import { balance, beijing, credits, hourCredits, metered, usageByKey } from "../src/console/kiro-credits.ts";

test("archive totals do not invent a per-receipt count or an hourly charge", () => {
  const k = {catalog_records:12,credits:78.25,metered:0,metered_reviews:0,review_credits:0,requests:10,reviews:2};
  assert.equal(metered(k),"78.25");
  assert.equal(metered(k,true),"—");
  const d = {archive:{incomplete_hours:[true,true,false]}, hourly:[{}, {...k,metered:1}, {...k,metered:1}]};
  assert.equal(hourCredits(d,0),"缺明细");
  assert.equal(hourCredits(d,1),"≥ 78.25 积分");
  assert.equal(hourCredits(d,2),"78.25 积分");
});

test("credit labels never present an unobserved balance as zero", () => {
  assert.equal(balance({ identities: 1, provider_missing: 1, provider_remaining: 0 }), "—");
  assert.equal(balance({ identities: 1, provider_missing: 0, provider_remaining: 0 }), "0");
  assert.equal(metered({requests:1,reviews:0,metered:0,credits:0}),"—");
  assert.equal(metered({requests:1,reviews:0,metered:1,credits:0}),"0");
  assert.equal(credits(0.00071), "0.00071");
  assert.equal(credits(12000.05), "12,000.05");
  const start = Date.UTC(2026, 11, 31, 16);
  assert.equal(beijing(start, true),"2027-01-01");
  assert.equal(beijing(start-1),"23:59:59");
  const url = new URL(usageByKey("foo+1", { start_ms:start, end_ms:start+86400000 }),"http://localhost");
  assert.equal(url.searchParams.get("key"), "foo+1");
  assert.equal(url.searchParams.get("source"), "all");
  assert.equal(Date.parse(url.searchParams.get("start")), start);
  assert.equal(Date.parse(url.searchParams.get("end")), start+86400000);
});

test("internal keys require concrete selection, no implicit substitution", () => {
  const list = [{id:"audit",available:true,reviewer:true},{id:"empty",available:false},{id:"biz",available:true}];
  assert.equal(preferredKey(list,null),"biz");
  assert.equal(preferredKey(list,"audit"),"audit");
  assert.equal(preferredKey(list,"stale"),"");
  assert.equal(preferredKey(list,"empty"),"");
  assert.equal(preferredKey(list.slice(0,1),null),"");
  const input = {key_id:"on",model:"one",messages:[{role:"user",content:"🐚\n换行"}]};
  assert.equal(chatSize(input), Buffer.byteLength(JSON.stringify(input)));
});

function sse(events) {
  const payload = events.map(event => ": keepalive\r\nevent: " + event.type + "\r\ndata: " + JSON.stringify(event)).join("\r\n\r\n");
  const stream = new ReadableStream({
    start(controller) {
      for (const byte of new TextEncoder().encode(payload)) controller.enqueue(Uint8Array.of(byte));
      controller.close();
    },
  });
  return new Response(stream,{headers:{"content-type":"text/event-stream; charset=utf-8","x-llm-usage-id":"test-usage"}});
}

test("streaming chat handles UTF-8 splits and renders only visible answer text",async () => {
  const wire = sse([
    {type:"message_start"},
    {type:"content_block_start",content_block:{type:"text",text:"你"}},
    {type:"content_block_delta",delta:{type:"thinking_delta",thinking:"not-reply"}},
    {type:"content_block_delta",delta:{type:"input_json_delta",partial_json:"private"}},
    {type:"content_block_delta",delta:{type:"text_delta",text:"好🐚"}},
    {type:"message_delta",delta:{stop_reason:"end_turn"},usage:{output_tokens:5}},
    {type:"message_stop"},
  ]);
  const out=[];
  await readChat(wire,event=>out.push(event));
  assert.deepEqual(out,[{usageId:"test-usage"},{text:"你"},{text:"好🐚"},{output:5,stop:"end_turn"}]);
});

test("incomplete streams, structured errors and empty replies are not successful turns",async () => {
  const delta={type:"content_block_delta",delta:{type:"text_delta",text:"a"}};
  const ignore = () => {};
  await assert.rejects(readChat(sse([delta]),ignore), /提前关闭/);
  await assert.rejects(readChat(sse([delta,{type:"error",error:{message:"interrupted"}}]),ignore), /interrupted/);
  await assert.rejects(readChat(sse([{type:"message_stop"}]),ignore), /没有返回文字/);
  await assert.rejects(readChat(new Response("html",{status:502}),ignore), /502/);
  await assert.rejects(readChat(Response.json({error:"key expired"},{status:403}),ignore), /key expired/);
  const updates=[];
  await readChat(Response.json({content:[{type:"text",text:"ok"}],stop_reason:"end_turn"}),x=>updates.push(x));
  assert.equal(updates[0].text,"ok");
});
