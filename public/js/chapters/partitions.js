import { btn, esc, stats, tape, tapes } from '../core.js';
import { partitionFor, positiveHash } from '../kafka.js';

const NAMES = ['anna', 'ben', 'cleo', 'dan', 'eva', 'finn'];
const colour = key => { const i = NAMES.indexOf(key); return i < 0 ? (key === null ? 7 : 6) : i; };

function send(s, key, api) {
  let p, how;
  if (key === null) {
    // Sticky: fill a batch for one partition, then pick another.
    if (s.sticky === null || s.sticky >= s.n || s.inBatch >= 3) {
      s.sticky = s.sticky === null ? 0 : (s.sticky + 1) % s.n;
      s.inBatch = 0;
    }
    p = s.sticky;
    s.inBatch++;
    how = `No key, so the producer keeps filling a batch for <b>P${p}</b>. After a few records it moves to another partition.`;
  } else {
    p = partitionFor(key, s.n);
    how = `murmur2("${esc(key)}") gives ${positiveHash(key).toLocaleString('en')}. Divided by ${s.n}, the remainder is ${p}, so it goes to <b>P${p}</b>.`;
  }
  s.lanes[p].push({ o: s.lanes[p].length, t: key === null ? '?' : [...key][0].toUpperCase(), c: colour(key) });
  s.last = p;
  if (key === null) return api.say(how);

  const before = s.homes[key] ?? [];
  s.homes[key] = [...new Set([...before, p])];
  s.streak[key] = before.at(-1) === p || !before.length ? (s.streak[key] ?? 0) + 1 : 1;

  if (before.length && !before.includes(p)) {
    api.done('moved');
    return api.say(`${how} Its older records are in P${before.join(' and P')}. Two consumers may now handle this key at the same time, so <b>its order is no longer guaranteed</b>.`, 'bad');
  }
  if (s.streak[key] >= 3) api.done('same');
  const neighbour = Object.keys(s.homes).find(k => k !== key && s.homes[k].includes(p));
  if (neighbour) {
    api.done('shared');
    how += ` It shares P${p} with "${esc(neighbour)}". That's normal: a partition holds many keys.`;
  }
  api.say(how);
}

export default {
  id: 'partitions',
  title: 'Topics and partitions',
  blurb: 'The key picks the partition, and order only holds inside a partition.',
  lead: 'One log on one machine has a limit. So Kafka splits a topic into several logs, called partitions, and that split decides both speed and order.',
  intro: `<p>A <b>topic</b> is a name, such as <code>orders</code>. A <b>partition</b> is one real log inside it, with its own offsets starting at 0. Partitions can live on different brokers and be read by different consumers, which is how Kafka scales.</p>
    <p>The price is order. Kafka guarantees the order of records <b>within one partition</b>, never across a whole topic. The producer picks the partition from the record's key, so records with the same key stay together.</p>`,

  lab: {
    title: 'Send keys and see where they land',
    hint: 'This uses the same hash function as the Java client, so the results are real.',
    start: 'Pick a key. The producer hashes it and takes the remainder.',
    tasks: [
      ['same', 'Send the same key three times and check that it stays in one partition.'],
      ['shared', 'Find two different keys that share a partition.'],
      ['moved', 'Add a partition, then send keys you already used until one moves.'],
    ],
    init: () => ({ n: 3, lanes: [[], [], []], homes: {}, streak: {}, sticky: null, inBatch: 0, last: null, typed: 'order-42' }),
    view: s => tapes(s.lanes.map((lane, p) => tape(`P${p}`,
      lane.map((r, i) => ({ ...r, cls: p === s.last && i === lane.length - 1 ? 'new' : '' })), { end: true, next: lane.length })))
      + stats([[s.n, 'partitions'], [s.lanes.flat().length, 'records sent'],
        [Object.values(s.homes).filter(h => h.length > 1).length, 'keys split over partitions']]),
    controls: s => NAMES.map(k => btn('send', k, { v: k, alt: true })).join('')
      + btn('none', 'No key', { alt: true })
      + `<label class="ctl wide">Your own key<input type="text" id="p-typed" data-field="typed" value="${esc(s.typed)}" maxlength="24" autocomplete="off" autocapitalize="none" spellcheck="false"></label>`
      + btn('own', 'Send your key') + btn('grow', 'Add a partition', { off: s.n >= 6 }) + btn('reset', 'Start over', { alt: true }),
    on: {
      send(s, key, api) { send(s, key, api); },
      none(s, _, api) { send(s, null, api); },
      own(s, _, api) {
        const key = s.typed.trim();
        if (!key) return api.say('Type a key first, or use the "No key" button.');
        send(s, key, api);
      },
      grow(s, _, api) {
        s.n++;
        s.lanes.push([]);
        s.last = null;
        api.say(`The topic now has ${s.n} partitions. Existing records stay where they are, but the remainder is now taken from ${s.n}. Send the same keys again.`);
      },
    },
  },

  body: `<h2>How to choose a key</h2>
    <ul class="points">
      <li><b>Ask what must stay in order.</b> If "created", "paid" and "shipped" of one order must be handled in sequence, the order ID is the key.</li>
      <li><b>Pick something with many values.</b> A key such as <code>country</code> gives a few huge partitions and many empty ones.</li>
      <li><b>Leave it out when order doesn't matter.</b> Without a key, the producer spreads batches over partitions and also favours brokers that respond faster.</li>
    </ul>
    <h2 style="margin:40px 0 14px">How many partitions</h2>
    <p>The partition count is the upper limit for parallel reading in one group: 6 partitions can keep at most 6 consumers busy. Start with a few more than you need today, because adding partitions later moves keys, as you just saw. You can never reduce the count, only create a new topic.</p>`,

  java: [
    { text: 'This is the whole rule for records with a key:', snippet: 'partition-for-key' },
    { text: 'You normally never call it yourself. You set a key and the producer does the rest:', snippet: 'keyed-send' },
  ],

  settings: [
    ['num.partitions', 'broker, default 1', 'Used when a topic is created without a partition count. Don\'t rely on it: name the count when you create the topic.'],
    ['partitioner.class', 'default not set', 'The built-in logic hashes the key, or fills one batch at a time when there is no key. Set your own class only for special cases, such as giving one very large customer its own partition.'],
    ['partitioner.ignore.keys', 'default false', 'Set to true to keep the key in the record but spread records as if there was none. You give up ordering per key.'],
    ['auto.create.topics.enable', 'broker, default true', 'Creates a topic the first time someone uses an unknown name. Switch it off in production, or a typo becomes a topic with the wrong settings.'],
  ],

  edges: [
    ['You need more partitions, but order per key matters. What do you do?', '<p>Create a new topic with the new count and move over: stop or drain the producers, let the consumers finish the old topic, then switch both to the new one. Or accept a short window without order guarantees if your consumers can cope, for example because each record carries a version number.</p>'],
    ['One customer sends 60% of all records. What happens?', '<p>All of them land in one partition, and one consumer has to handle it. That is a <b>hot partition</b>, and adding consumers doesn\'t help. Options: a finer key such as customer plus order, a "salt" (<code>customer-7#0</code> to <code>#3</code>) if you can live with four separate sequences, or a dedicated topic for that customer.</p>'],
    ['Can a retry change the order inside a partition?', '<p>It could in the past. If batch 1 fails and batch 2 succeeds, a retry of batch 1 lands after it. The idempotent producer, on by default since Kafka 3.0, numbers its batches so the broker keeps the order, with up to 5 requests in flight.</p>'],
    ['A Java service and a Python service send the same key. Same partition?', '<p>Not necessarily. Clients based on librdkafka (Python, Go, .NET) use a different default hash than Java. Set their <code>partitioner</code> to <code>murmur2_random</code> to match. This matters when you join two topics by key.</p>'],
    ['How do you get total order over a whole topic?', '<p>Use one partition, and accept that one consumer per group does all the work. In an interview, ask back first: most "total order" needs turn out to be order per customer or per order.</p>'],
  ],

  quiz: [
    { q: 'What does Kafka guarantee about order?', options: ['Records are in order across the topic', 'Records are in order within a partition', 'Records are in order only if the topic has replicas'], answer: 1, why: 'Each partition is its own log. Between partitions there is no defined order.', hint: 'Each lane in the simulation had its own offsets.' },
    { q: 'You go from 3 to 4 partitions. What happens to records that are already stored?', options: ['They stay in their old partition', 'Kafka moves them to match the new count', 'They are deleted'], answer: 0, why: 'Kafka never moves records between partitions. Only new records use the new count, so a key can end up in two places.', hint: 'Watch the lanes when you press "Add a partition".' },
    { q: 'Which key fits a topic of bank account transactions?', options: ['The transaction type, such as "deposit"', 'A random ID per record', 'The account number'], answer: 2, why: 'Transactions of one account must be applied in order, and there are many accounts, so the load spreads well.', hint: 'What must stay in order here?' },
    { q: 'A topic has 6 partitions. How many consumers of one group can work at the same time?', options: ['As many as you start', 'At most 6', 'Exactly 1'], answer: 1, why: 'Within a consumer group a partition has one reader, so the partition count is the ceiling. Extra consumers wait.', hint: 'Each partition goes to one consumer in the group.' },
  ],
};
