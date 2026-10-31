// Execute the published IDE helpers, never a reimplementation of the oracle.
// Usage: node scripts/kiro-protocol/generate-classifier-fixtures.cjs BUNDLE OUTPUT
const fs = require('node:fs');
const vm = require('node:vm');
const crypto = require('node:crypto');
const ts = require('../../apps/llm-access-frontend/node_modules/typescript');
const [bundle, output] = process.argv.slice(2);
const source = fs.readFileSync(bundle, 'utf8');
const sha256 = text => crypto.createHash('sha256').update(text).digest('hex');
const digest = sha256(source);
if (digest !== '68d2a63c6af4e8b8bc7283ccdf5c32d73776d1baec522046630c427731e37358') throw Error('Expected Kiro IDE 1.4.62 bundle');
const wanted = new Set(['cE','fZ','bfr','Pfr','Ofr','UYe','ffr','sDs','h2p','Nfr','g2p','uDs','A2p','y2p']);
const definitions = [];
const ast = ts.createSourceFile(bundle, source, ts.ScriptTarget.Latest, false, ts.ScriptKind.JS);
function visit(node) {
  if (ts.isFunctionDeclaration(node) && wanted.has(node.name?.text)) {
    definitions.push(node.getText(ast)); wanted.delete(node.name.text);
  }
  ts.forEachChild(node, visit);
}
visit(ast);
if (wanted.size) throw Error(`Missing ${[...wanted]}`);
const context = vm.createContext({});
vm.runInContext('const c=f=>f, XLp=20000, KDs=20000, Azt=4000, rDs=80000, m2p=["newStr","content","text"];\n'+definitions.join('\n'), context);
const recipes = [
  {name:'unicode_and_escaping',budget:160000,groups:[{kind:'user',count:5,repeat:3000,text:'中😀"\n\\'},{kind:'tool',count:3,repeat:900,text:'中😀"\n\\'}]},
  {name:'user_pool_borrows_idle_tool_pool',budget:160000,groups:[{kind:'user',count:15,repeat:18000,text:'u'}]},
  {name:'tool_pool_borrows_idle_user_pool',budget:160000,groups:[{kind:'tool',write:true,count:12,repeat:19000,text:'x'}]},
  {name:'mixed_newest_and_write_refit',budget:85000,groups:[{kind:'user',count:6,repeat:16000,text:'u'},{kind:'tool',write:true,count:6,repeat:25000,text:'x'},{kind:'user',count:1,repeat:2000,text:'new'}]},
  {name:'sibling_share_and_omission',budget:120000,toolShare:4000,droppedSiblings:7,groups:[{kind:'tool',count:50,repeat:3900,text:'x'},{kind:'user',count:8,repeat:18000,text:'u'}]},
  {name:'tight_budget',budget:60,groups:[{kind:'user',count:3,repeat:20000,text:'x'},{kind:'tool',write:true,count:3,repeat:20000,text:'x'}]},
];
const canonical = value => Array.isArray(value) ? value.map(canonical) : value && typeof value === 'object' ? Object.fromEntries(Object.entries(value).sort(([a],[b])=>a<b?-1:a>b?1:0).map(([k,v])=>[k,canonical(v)])) : value;
for (const recipe of recipes) {
  const rows=[];
  for (const group of recipe.groups) for (let i=0;i<group.count;i++) {
    const text=`${rows.length}:`+group.text.repeat(group.repeat);
    rows.push(group.kind==='user'?{kind:'user',text}:{kind:'tool',toolName:group.write?'Write':'Bash',args:group.write?{path:'/tmp/proof',content:text}:{command:text},write:!!group.write});
  }
  context.rows=rows; context.recipe=recipe;
  const result=vm.runInContext('y2p(rows,recipe.budget,{toolShare:recipe.toolShare,droppedSiblings:recipe.droppedSiblings})',context);
  recipe.expected={chars:result.chars,userChars:result.userChars,trim:result.trim,note:result.note??null,lines:result.lines.length,sha256:sha256(JSON.stringify(canonical(result.lines.map(JSON.parse))))};
}
context.rows=Array.from({length:40},(_,i)=>({toolName:'Bash',args:{command:`${i}:`+'x'.repeat(3900)}}));
const sibling=vm.runInContext('A2p(rows)',context);
fs.writeFileSync(output,JSON.stringify({source:{version:'1.4.62',sha256:digest,functions:[...definitions.map(x=>x.match(/^function (\w+)/)[1])]},history:recipes,siblings:{count:40,repeat:3900,expected:{chars:sibling.chars,dropped:sibling.dropped,truncated:sibling.truncated,sha256:sha256(JSON.stringify(canonical(sibling.lines.map(JSON.parse))))}}},null,2)+'\n');
console.log(`Wrote ${recipes.length} history cases and sibling case`);
