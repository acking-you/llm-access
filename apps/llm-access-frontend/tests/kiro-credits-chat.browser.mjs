// Requires a loopback Vite or embedded console origin. Every API is a fixture.
import assert from "node:assert/strict";
import { mkdir } from "node:fs/promises";
import { join } from "node:path";

const { chromium } = await import(process.env.PLAYWRIGHT_MODULE ?? "playwright");
const base = new URL(process.env.CONSOLE_ORIGIN);
assert.equal(base.protocol,"http:");
assert.equal(base.hostname,"127.0.0.1");
const start = Date.UTC(2026,11,30,16);
const now = start + 19*3600_000 + 1720_000;
const group = (identities,remaining,funded) => ({
  identities, funded, provider_limit: identities*300, provider_remaining:remaining,
  remaining, manual:0, missing:0, incomplete:0, provider_missing:0, stale:0, limited:0,
  above_floor:remaining-funded*8, oldest_ms:now-700000, latest_ms:now-104000,
});
const balance = {
  enabled_rows: 172, disabled_rows:9, aliases:2, as_of_ms:now, unidentified:0,
  total:{...group(170,28487.65,156),stale:2}, claude:group(78,14760.15,73),
  absent:group(88,13619.45,82), limited:group(0,0,0), unknown:group(4,108.05,1),
  disabled:group(8,112,0),
};
const names=["workbench-dev","api-staging","research-local","review-team","demo-web"];
const keys=names.map((name,i)=>({id:"example-key-1000"+i,name,reviewer:i===3,available:i<4}));
const models = ["claude-opus-5.5","claude-sonnet-5.5","gpt-5.6"].map((id,i)=>({
  id, name:["Claude Opus 5.5","Claude Sonnet 5.5","GPT 5.6"][i], context_window:200000, default:i===0, multiplier:i?1:2.2,
}));
function day(offset) {
  const start_ms = start - offset*86400000;
  const spend=[918.53,548.35,211.77,51.72,24.16].map((credits,i)=>({
    key_id:keys[i].id,key_name:names[i],credits:credits/(offset+1),
    metered:i===3?208:1,metered_reviews:i===3?208:0,
    review_credits:i===3 ? credits/(offset+1):0,missing:i===1?4:0,reviews:i===3?208:0,
    requests:[647,338,184,0,28][i],last_at_ms:start_ms+19*3600000 - i*94557,
  }));
  const sum=k=>spend.reduce((v,row)=>v+row[k],0);
  const totals=Object.fromEntries(["requests","reviews","missing","metered","metered_reviews","credits","review_credits"].map(k=>[k,sum(k)]));
  const data=[12,7,2,1,4,6,8,11,18,26,39,50,22,26,39,62,76,45,32,43,0,0,0,0];
  const scale=data.reduce((a,b)=>a+b);
  const hourly=data.map(n=>({metered:1,metered_reviews:1,credits:n*totals.credits/scale,review_credits:n*totals.review_credits/scale}));
  const report={as_of_ms:now,start_ms,end_ms:start_ms+86400000,totals,keys:spend,hourly};
  if (offset===1) {
    const unallocated={catalog_records:12,credits:50,requests:12,reviews:0};
    for(const row of [report.totals,spend[0]]) {
      row.credits+=unallocated.credits;
      row.requests+=unallocated.requests;
      row.catalog_records=unallocated.catalog_records;
    }
    report.archive={recovered_segments:1,unavailable_segments:0,incomplete_hours:hourly.map((_,i)=>i<5),unallocated};
  }
  return report;
}
const browser=await chromium.launch({headless:true,executablePath:process.env.CHROME_BIN||undefined});
if (process.env.SHOTS) await mkdir(process.env.SHOTS,{recursive:true});
const errors=[];
try {
  for (const [width,height,colorScheme] of [[1600,1040,"light"],[390,844,"light"],[1280,880,"dark"],[768,980,"dark"]]) {
    const ctx=await browser.newContext({viewport:{width,height},colorScheme,reducedMotion:"reduce",timezoneId:"America/Los_Angeles"});
    const page=await ctx.newPage();
    page.setDefaultTimeout(7500);
    page.on("pageerror",e=>errors.push(e.message));
    page.on("console",m=>{if(m.type()==="error") errors.push(m.text().slice(0,135));});
    let reportCalls=0, ledgerCalls=0;
    const turns=[];
    await ctx.route("**/*", async route=>{
      const req=route.request(), url=new URL(req.url());
      const p=url.pathname;
      if(url.origin!==base.origin) return route.abort();
      if (!/^\/(admin\/|api\/|healthz|version)/.test(p)) return route.continue();
      if (p.endsWith("/credit-overview")) {
        reportCalls++; return route.fulfill({json:balance});
      }
      if (p.endsWith("/usage/kiro-credits")) {
        ledgerCalls++; return route.fulfill({json:day(Number(url.searchParams.get("days_ago")))});
      }
      if (p.endsWith("/chat/keys")) return route.fulfill({json:keys});
      if (p.endsWith("/chat/models")) {
        assert.equal(req.method(),"POST");
        const key=req.postDataJSON().key_id;
        return route.fulfill({json:{observed:true,models:key===keys[3].id?[models[2]]:models}});
      }
      if (p.endsWith("/chat/turn")) {
        const input=req.postDataJSON();
        turns.push(input);
        assert.deepEqual(Object.keys(input).sort(),["key_id","messages","model"]);
        assert.equal(req.headers()["authorization"],undefined);
        assert.equal(req.headers()["x-api-key"],undefined);
        if(input.messages.at(-1).content==="cancel-demo") return new Promise(resolve=>setTimeout(()=>resolve(route.abort().catch(()=>{})),900));
        const frames=[
          {type:"message_start"},
          {type:"content_block_delta",delta:{type:"text_delta",text:"这份测试数据中，业务流量在北京时间 16 点达到峰值。\n"}},
          {type:"content_block_delta",delta:{type:"text_delta",text:"可以按 Key 查看分时消耗，再点「追踪」核对具体请求。"}},
          {type:"message_delta",delta:{stop_reason:"end_turn"},usage:{output_tokens:46}},
          {type:"message_stop"},
        ];
        return route.fulfill({status:200,headers:{"content-type":"text/event-stream","x-llm-usage-id":"synthetic-"+turns.length},
          body:frames.map(v=>"data: "+JSON.stringify(v)+"\n\n").join("")});
      }
      if(p.startsWith("/admin/")) errors.push("unexpected API "+p);
      return route.fulfill({json:{status:"ok"}});
    });
    const shot=async name=>{
      await page.evaluate(()=>document.fonts.ready);
      await page.waitForTimeout(240);
      const overflow=await page.evaluate(()=>{
        const all=[".console-main",".kc-page",".kc-panel",".kc-keys",".kt-page",".kt-desk",".kt-history",".kt-controls",".kt-footer"];
        return [...document.querySelectorAll(all.join(","))].filter(el=>el.scrollWidth>el.clientWidth+2)
          .map(el=>[el.className,el.scrollWidth-el.clientWidth]);
      });
      assert.deepEqual(overflow,[],name+" overflow "+width+" "+JSON.stringify(overflow));
      if (process.env.SHOTS) await page.screenshot({path:join(process.env.SHOTS,name+"-"+width+".png")});
    };
    const open=async path=>{await page.goto(new URL("/console/kiro/"+path,base).href);};
    await open("credits");
    await page.locator(".kc-spent").first().waitFor();
    assert.equal(await page.locator(".kc-primary strong").first().innerText(),"28,487.65");
    assert.equal(await page.locator(".kc-keys tbody tr").count(),5);
    const usage = new URL(await page.locator(".kc-row-actions a").first().getAttribute("href"),base);
    assert.equal(usage.searchParams.get("key"),keys[0].id);
    assert.equal(usage.searchParams.get("source"),"all");
    await shot("credits");
    await page.locator(".kc-details summary").click();
    await page.getByText("已停用",{exact:true}).waitFor();
    await shot("balance");
    await page.locator(".kc-details summary").click();
    await page.getByRole("button",{name:"前一天"}).click();
    await page.getByText("2026-12-30 · 全天").waitFor();
    await page.getByText(/按 Key 补入 12 条记录/).waitFor();
    assert.equal(await page.locator(".kc-bars button[data-gap]").count(),5);
    await page.locator(".kc-bars button[data-gap]").first().focus();
    await page.getByText(/00:00 · ≥/).waitFor();
    assert.equal(await page.locator(".kc-keys tbody tr").first().getByRole("link",{name:"追踪"}).count(),0);
    await shot("recovered");
    await page.getByRole("button",{name:"今天"}).click();
    await page.getByText(/2026-12-31 · 读取于/).waitFor();
    assert.equal(reportCalls,1);
    assert.equal(ledgerCalls,3);
    await page.getByRole("searchbox",{name:"查找 Key"}).fill("research");
    assert.equal(await page.locator(".kc-keys tbody tr").count(),1);
    await shot("key");
    await page.getByRole("link",{name:"用 research-local 对话"}).click();
    await page.getByText("和 Claude Opus 5.5 对话").waitFor();
    const keyBox=page.getByLabel("对话 Key",{exact:true}),modelBox=page.getByLabel("对话模型",{exact:true});
    const area=page.getByLabel("输入消息",{exact:true});
    assert.equal(await keyBox.inputValue(),keys[2].id);
    assert.equal(turns.length,0);
    await shot("empty");
    await area.fill("这份示例里，哪个时段用得最多？");
    await area.press("Shift+Enter");
    assert.equal(turns.length,0);
    await area.press("Enter");
    await page.getByText("46 tokens").waitFor();
    assert.equal(turns[0].key_id,keys[2].id);
    assert.equal(turns[0].model,models[0].id);
    assert.match(await page.locator(".kt-stats a").first().getAttribute("href"),/usage_id=synthetic-1/);
    await shot("chat");
    await area.fill("继续说明");
    await page.getByRole("button",{name:"发送"}).click();
    await page.locator(".kt-stats").nth(1).waitFor();
    assert.equal(turns[1].messages.length,3);
    await modelBox.selectOption(models[1].id);
    await page.getByText("和 Claude Sonnet 5.5 对话").waitFor();
    assert.equal(await page.locator(".kt-turn").count(),0);
    await area.fill("换模型");
    await area.press("Enter");
    await page.locator(".kt-stats").waitFor();
    assert.equal(turns[2].messages.length,1);
    assert.equal(turns[2].model,models[1].id);
    await keyBox.selectOption(keys[3].id);
    await page.getByText("和 GPT 5.6 对话").waitFor();
    await page.locator(".kt-review").waitFor();
    assert.equal(await page.locator(".kt-turn").count(),0);
    await shot("review-key");
    await area.fill("cancel-demo");
    await area.press("Enter");
    await page.getByRole("button",{name:"停止"}).click();
    await page.getByText(/已停止/).waitFor();
    await area.fill("restarted");
    await area.press("Enter");
    await page.getByText("46 tokens").waitFor();
    assert.deepEqual(turns.at(-1).messages,[{role:"user",content:"restarted"}]);
    assert.equal(turns.at(-1).key_id,keys[3].id);
    assert(!await page.evaluate(()=>JSON.stringify([localStorage,sessionStorage]).includes("restarted")));
    await page.getByRole("button",{name:"新建对话"}).click();
    await page.getByText("和 GPT 5.6 对话").waitFor();
    await open("chat?key=deleted");
    await page.getByText(/原 Key 不可用/).waitFor();
    assert(await area.isDisabled());
    await ctx.close();
    console.log(width,colorScheme,"credit overview, day windows, key navigation, SSE, reset and cancellation passed");
  }
  assert.deepEqual(errors,[]);
} finally {await browser.close();}
