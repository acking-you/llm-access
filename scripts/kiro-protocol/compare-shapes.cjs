// Compare published Smithy definitions without executing either IDE bundle.
// Usage: node scripts/kiro-protocol/compare-shapes.cjs OLD_BUNDLE NEW_BUNDLE
const fs = require('node:fs');
const crypto = require('node:crypto');
const ts = require('../../apps/llm-access-frontend/node_modules/typescript');
function extract(path) {
  const source=fs.readFileSync(path,'utf8');
  const ast=ts.createSourceFile(path,source,ts.ScriptTarget.Latest,false,ts.ScriptKind.JS);
  const literals=new Map(), arrays=[], names=new Map();
  function visit(node) {
    let key,value;
    if (ts.isVariableDeclaration(node) && ts.isIdentifier(node.name)) {key=node.name.text;value=node.initializer;}
    if (ts.isBinaryExpression(node) && node.operatorToken.kind===ts.SyntaxKind.EqualsToken && ts.isIdentifier(node.left)) {key=node.left.text;value=node.right;}
    if (value) {
      if (ts.isStringLiteral(value)) literals.set(key,value.text);
      if (ts.isArrayLiteralExpression(value)) arrays.push([key,value]);
    }
    ts.forEachChild(node,visit);
  }
  visit(ast);
  function scalar(node) {
    if (!node) return undefined;
    if (ts.isStringLiteral(node)) return node.text;
    if (ts.isNumericLiteral(node)) return Number(node.text);
    if (ts.isPrefixUnaryExpression(node) && node.operator===ts.SyntaxKind.MinusToken) return -scalar(node.operand);
    if (ts.isIdentifier(node)) return literals.get(node.text) ?? names.get(node.text) ?? node.text;
    return undefined;
  }
  for (const [key,node] of arrays) {
    const e=node.elements;
    if ([-3,0,1,2,3,4,9].includes(scalar(e[0])) && String(scalar(e[1])).startsWith('com.amazon.')) names.set(key,`${scalar(e[1])}#${scalar(e[2])}`);
  }
  function norm(node) {
    if (!node) return null;
    const value=scalar(node); if (value!==undefined) return value;
    if (ts.isArrayLiteralExpression(node)) return node.elements.map(norm);
    if (ts.isArrowFunction(node)) return {$ref:norm(node.body)};
    if (ts.isObjectLiteralExpression(node)) return Object.fromEntries(node.properties.map(p=>[norm(ts.isComputedPropertyName(p.name)?p.name.expression:p.name),norm(p.initializer)]));
    return node.getText(ast);
  }
  return {sha256:crypto.createHash('sha256').update(source).digest('hex'),shapes:Object.fromEntries(arrays.filter(([key])=>names.has(key)).map(([key,node])=>[names.get(key),norm(node)]))};
}
const [oldPath,newPath]=process.argv.slice(2), old=extract(oldPath), next=extract(newPath);
const result={old_sha256:old.sha256,new_sha256:next.sha256,namespaces:[]};
for (const ns of ['com.amazon.kiro.runtimeservice','com.amazon.kiro.controlplane']) {
  const before=Object.keys(old.shapes).filter(k=>k.startsWith(ns+'#')).sort();
  const after=Object.keys(next.shapes).filter(k=>k.startsWith(ns+'#')).sort();
  result.namespaces.push({namespace:ns,old_count:before.length,new_count:after.length,added:after.filter(k=>!old.shapes[k]),removed:before.filter(k=>!next.shapes[k]),changed:after.filter(k=>old.shapes[k]&&JSON.stringify(old.shapes[k])!==JSON.stringify(next.shapes[k])).map(k=>({name:k,old:old.shapes[k],new:next.shapes[k]}))});
}
console.log(JSON.stringify(result,null,2));
