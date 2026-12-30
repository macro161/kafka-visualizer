import test from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import * as k from '../public/js/kafka.js';
import { snippets } from '../public/js/snippets.js';
import { chapters } from '../public/js/chapters/index.js';

test('hash matches vectors made with Kafka 4.3.1 Utils.murmur2', () => {
  const vectors = JSON.parse(readFileSync(new URL('./murmur2-vectors.json', import.meta.url)));
  for (const [key, hash] of Object.entries(vectors)) assert.equal(k.positiveHash(key), hash, key);
});

test('range piles leftovers on the first member, uniform does not', () => {
  const range = k.assignRange(3, 4, ['a', 'b', 'c']).map(x => x.length);
  assert.deepEqual(range, [6, 3, 3]);
  assert.deepEqual(k.assignUniform(3, 4, ['a', 'b', 'c']).map(x => x.length), [4, 4, 4]);
});

test('sticky assignment moves the minimum', () => {
  const before = ['a', 'a', 'a', 'b', 'b', 'b'];
  const after = k.assignSticky(before, 6, ['a', 'b', 'c']);
  assert.equal(after.filter((o, i) => o !== before[i]).length, 2);
  for (const m of ['a', 'b', 'c']) assert.equal(after.filter(o => o === m).length, 2);
});

test('batching: linger decides at low rates, size at high rates', () => {
  const slow = k.batching({ rate: 1000, recordKb: 1, lingerMs: 5, batchKb: 16 });
  assert.equal(slow.full, false); assert.equal(slow.records, 6); assert.equal(slow.waitMs, 5);
  const fast = k.batching({ rate: 10000, recordKb: 1, lingerMs: 5, batchKb: 16 });
  assert.equal(fast.full, true); assert.equal(fast.records, 16); assert.equal(fast.waitMs, 1.5);
  assert.equal(k.batching({ rate: 1000, recordKb: 1, lingerMs: 0, batchKb: 16 }).records, 1);
});

test('compaction keeps the last value per key and the active segment', () => {
  const r = (offset, key, value) => ({ offset, key, value });
  const log = [[r(0, 'a', 1), r(1, 'b', 1)], [r(2, 'a', 2), r(3, 'b', null)], [r(4, 'a', 3)]];
  const once = k.compact(log);
  assert.deepEqual(once.flat().map(x => x.offset), [2, 3, 4]);
  assert.deepEqual(k.compact(once).flat().map(x => x.offset), [2, 4]);
});

test('read_committed stops at the first open transaction', () => {
  const d = (offset, tx) => ({ offset, tx, type: 'data' });
  const open = [d(0, null), d(1, 1), d(2, null)];
  assert.deepEqual(k.visible(open, 'read_committed').map(x => x.offset), [0]);
  assert.deepEqual(k.visible([...open, { offset: 3, tx: 1, type: 'abort' }], 'read_committed').map(x => x.offset), [0, 2]);
  assert.deepEqual(k.visible([...open, { offset: 3, tx: 1, type: 'commit' }], 'read_committed').map(x => x.offset), [0, 1, 2]);
});

test('every chapter is complete', () => {
  const ids = new Set();
  for (const c of chapters) {
    assert.ok(c.title && c.lead && c.intro && c.quiz.length >= 3, c.id);
    assert.ok(!ids.has(c.id)); ids.add(c.id);
    for (const s of c.java ?? []) assert.ok(snippets[s.snippet], s.snippet);
    for (const q of c.quiz) assert.ok(q.options[q.answer], q.q);
  }
});
