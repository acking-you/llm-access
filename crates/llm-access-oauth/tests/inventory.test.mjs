import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';
import vm from 'node:vm';

// Run the actual browser entrypoint with an inert DOM and controlled HTTP
// responses. No provider requests, credentials, browser package or timer waits.
class Element {
  value = ''; dataset = {}; open = false;
  append() {} replaceChildren() {} addEventListener() {} setAttribute() {}
}
const session = (provider, status = 'available') => ({ id: provider, provider,
  status: 'active', binding: null,
  metadata: { has_access_token: true, availability: { state: status } } });

test('partial gateway outages retain only failed-plane entries until recovery', async () => {
  const elements = new Map();
  let response = { sessions: ['codex', 'cursor', 'grok', 'grok_bot'].map((p) => session(p)), errors: [] };
  let fail = false;
  const context = vm.createContext({
    Node: Element, URL, URLSearchParams, setTimeout() {}, clearTimeout() {}, setInterval() {},
    document: { hidden: false, addEventListener() {}, createElement: () => new Element(),
      createTextNode: () => new Element(), getElementById(id) {
        if (!elements.has(id)) elements.set(id, new Element());
        return elements.get(id);
      } },
    location: { search: '', hash: '', pathname: '/' }, history: { replaceState() {} },
    sessionStorage: { getItem: () => null },
    fetch: async () => { if (fail) throw new Error('gateway offline');
      return { ok: true, json: async () => ({ ...structuredClone(response), console_url: 'http://console.example.test' }) }; },
  });
  vm.runInContext(readFileSync(new URL('../web/app.js', import.meta.url), 'utf8'), context);
  await new Promise(setImmediate);
  const inventory = () => JSON.parse(vm.runInContext(
    'JSON.stringify(Object.fromEntries(state.sessions.map(s => [s.provider, availability(s).state])))', context));
  assert.deepEqual(inventory(), { codex: 'available', cursor: 'available', grok: 'available', grok_bot: 'available' });

  for (const providers of [['codex'], ['cursor', 'grok', 'grok_bot'], ['codex', 'cursor', 'grok', 'grok_bot']]) {
    response = { sessions: ['codex', 'cursor', 'grok', 'grok_bot'].filter(p => !providers.includes(p)).map(p => session(p)),
      errors: [{ provider: 'test plane', providers, error: 'unreachable' }] };
    await vm.runInContext('load()', context);
    assert.deepEqual(inventory(), Object.fromEntries(['codex', 'cursor', 'grok', 'grok_bot'].map(p =>
      [p, providers.includes(p) ? 'unknown' : 'available'])));
    assert.equal(vm.runInContext('state.sessions.length', context), 4);
  }
  fail = true;
  await vm.runInContext('load()', context);
  assert.deepEqual(inventory(), { codex: 'unknown', cursor: 'unknown', grok: 'unknown', grok_bot: 'unknown' });
  fail = false;
  response = { sessions: [session('codex', 'unavailable'), session('grok')], errors: [] };
  await vm.runInContext('load()', context);
  assert.deepEqual(inventory(), { codex: 'unavailable', grok: 'available' });
  assert.equal(vm.runInContext('state.failedProviders.size', context), 0);
  assert.equal(vm.runInContext('state.syncFailed', context), false);
});

test('a durable unbound Antigravity login can create an account after manager restart', async () => {
  class DomElement extends Element {
    children = []; listeners = {};
    append(...children) { this.children.push(...children); }
    replaceChildren(...children) { this.children = children; }
    addEventListener(name, callback) { this.listeners[name] = callback; }
    querySelector() { return null; }
    showModal() { this.open = true; } close() { this.open = false; }
  }
  const elements = new Map(), requests = [];
  const context = vm.createContext({
    Node: DomElement, URL, URLSearchParams, setTimeout() {}, clearTimeout() {}, setInterval() {},
    document: { hidden: false, addEventListener() {}, createElement: () => new DomElement(), createTextNode: (text) => text,
      getElementById(id) { if (!elements.has(id)) elements.set(id, new DomElement()); return elements.get(id); } },
    location: { search: '', hash: '', pathname: '/' }, history: { replaceState() {} }, sessionStorage: { getItem: () => null },
    fetch: async (url, options) => { requests.push({url, options}); return { ok: true, json: async () => ({sessions:[session('antigravity')],errors:[],console_url:'http://console.example.test'}) }; },
  });
  vm.runInContext(readFileSync(new URL('../web/app.js', import.meta.url), 'utf8'), context);
  await new Promise(setImmediate);
  vm.runInContext('createManagedAccountDialog(state.sessions[0])', context);
  function walk(element) { return [element,...(element.children || []).flatMap(walk)]; }
  const button = walk(elements.get('dialog-content')).find(e => e.children?.includes('保存账号'));
  assert.ok(button);
  await button.listeners.click();
  const request = requests.find(r => r.url === '/api/sessions/antigravity/managed-account');
  assert.deepEqual(JSON.parse(request.options.body), {provider:'antigravity',account_name:'antigravity-antigravity'});
  assert.equal(elements.get('dialog').open,false);
  assert.ok(!requests.some(r => r.url === '/api/login'));
});
