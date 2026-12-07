const assert = require('node:assert/strict');
const {readFileSync} = require('node:fs');
const vm = require('node:vm');

const html = readFileSync(0, 'utf8');
assert.match(html, /id="runner-list"/);
const [, script] = html.match(/<script>([\s\S]*?)<\/script>/);
let timer;
let next;
let requests = 0;
function runner(search, health, capacity) {
  return {dataset: {search, project: search.split(' ')[1]}, querySelector: selector => ({
    dataset: {status: selector === '.health' ? health : capacity},
  })};
}
function runnerList(rows) {
  const table = {tBodies: [{rows}]};
  const empty = {};
  return {
    querySelector: selector => selector === 'table' ? table : empty,
    querySelectorAll: () => rows,
    isEqualNode(node) { return node === this; },
    contains(element) { return element === this; },
    replaceWith(node) { displayed = node; },
  };
}
const rows = [
  runner('team/linux team/builds', 'Ready', 'Busy'),
  runner('team/windows team/builds', 'Ready', 'Idle'),
  runner('ops/linux ops/builds', 'Unknown', 'Unknown'),
];
const list = runnerList(rows);
let displayed = list;
const count = {};
const clear = {addEventListener(type, fn) { this[type] = fn; }};
const project = {
  value: '', options: [],
  replaceChildren(...options) { this.options = options; },
  addEventListener(type, fn) { this[type] = fn; },
};
const filters = {
  elements: {project, search: {value: '', focus() {}}, health: {value: ''}, capacity: {value: ''}},
  addEventListener(type, fn) { this[type] = fn; },
  reset() { for (const field of Object.values(this.elements)) field.value = ''; },
};
const document = {getElementById: id => ({
  'runner-list': displayed, 'runner-count': count, 'runner-filters': filters, 'clear-runner-filters': clear,
})[id]};
vm.runInNewContext(script, {
  document,
  Option: class { constructor(text, value) { this.value = value; } },
  window: {getSelection: () => null},
  setTimeout(callback, delay) {
    assert.equal(delay, 5000);
    assert.equal(timer, undefined);
    timer = callback;
  },
  async fetch(url, options) {
    assert.equal(url, '/runners');
    assert.equal(options.cache, 'no-store');
    requests++;
    return {ok: Boolean(next), text: async () => '<main></main>'};
  },
  DOMParser: class {
    parseFromString() { return {getElementById: id => id === 'runner-list' && next}; }
  },
});

async function poll() {
  const run = timer;
  timer = undefined;
  await run();
  assert.equal(typeof timer, 'function');
}

(async () => {
  assert.equal(count.textContent, 3);
  assert.deepEqual(project.options.map(o => o.value), ['', 'ops/builds', 'team/builds']);
  project.value = 'ops/builds';
  filters.input();
  assert.deepEqual(rows.map(row => row.hidden), [true, true, false]);
  assert.equal(clear.hidden, false);
  project.value = 'team/builds';
  filters.elements.search.value = ' BUILDS ';
  filters.elements.health.value = 'Ready';
  filters.elements.capacity.value = 'Idle';
  filters.input();
  assert.deepEqual(rows.map(row => row.hidden), [true, false, true]);
  assert.equal(count.textContent, 1);
  assert.equal(clear.hidden, false);
  filters.elements.search.value = 'ops';
  filters.input();
  assert.equal(list.querySelector('.empty').hidden, false);
  assert.equal(count.textContent, 0);
  clear.click();
  assert.equal(clear.hidden, true);
  assert.deepEqual(rows.map(row => row.hidden), [false, false, false]);
  filters.elements.capacity.value = 'Busy';
  filters.input();
  document.hidden = true;
  await poll();
  assert.equal(requests, 0);
  document.hidden = false;
  await poll();
  assert.equal(requests, 1);
  assert.equal(displayed, list);
  project.value = 'ops/builds';
  filters.input();
  const updated = [runner('team/linux team/test', 'Ready', 'Busy')];
  next = runnerList(updated);
  document.activeElement = list;
  await poll();
  assert.equal(displayed, list);
  document.activeElement = null;
  await poll();
  assert.equal(displayed, next);
  assert.equal(updated[0].hidden, true);
  assert.equal(count.textContent, 0);
  assert.equal(next.querySelector('.empty').hidden, false);
  assert.equal(project.value, 'ops/builds');
  assert.deepEqual(project.options.map(o => o.value), ['', 'ops/builds', 'team/test']);
  clear.click();
  assert.deepEqual(project.options.map(o => o.value), ['', 'team/test']);
  assert.equal(updated[0].hidden, false);
})().catch(error => { console.error(error); process.exitCode = 1; });
