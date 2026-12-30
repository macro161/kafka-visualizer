import { card, plural, seg, stats, stepper, tag, tape, tapes } from '../core.js';
import { assignRange, assignUniform } from '../kafka.js';

const TOPICS = ['orders', 'payments', 'clicks'];
const members = s => Array.from({ length: s.consumers }, (_, i) => `C${i + 1}`);
const assign = s => (s.how === 'range' ? assignRange : assignUniform)(s.topics, s.partitions, members(s));
const spread = a => (a.length ? Math.max(...a.map(x => x.length)) - Math.min(...a.map(x => x.length)) : 0);

function check(s, api) {
  const a = assign(s), idle = a.filter(x => !x.length).length, gap = spread(a);
  if (s.topics === 1 && s.partitions < s.consumers) api.done('idle');
  if (s.second) api.done('second');
  if (s.topics === 3 && s.how === 'range' && gap >= 2) { api.done('skew'); s.wasSkewed = true; }
  if (s.topics === 3 && s.how === 'uniform' && gap <= 1 && s.wasSkewed && s.consumers > 1) api.done('even');
  return { a, idle, gap };
}
function tell(s, api, first = '') {
  const { a, idle, gap } = check(s, api), total = s.topics * s.partitions;
  let text, mood = '';
  if (!s.consumers) { text = 'Nobody in Billing is reading. Records stay in the log and wait. Nothing is lost as long as someone is back before retention deletes them.'; mood = 'bad'; }
  else if (s.how === 'range' && s.topics === 3 && gap >= 2) {
    text = `The range strategy splits <b>each topic on its own</b>, and the leftovers always go to the first members. C1 has ${a[0].length} partitions, C${a.length} has ${a.at(-1).length}.`; mood = 'bad';
  } else if (idle) {
    text = `${idle === 1 ? 'One consumer has' : `${idle} consumers have`} nothing to do. A partition has only one reader per group, so ${total} partitions keep at most ${total} consumers busy. The spare one takes over if another fails.`; mood = 'bad';
  } else if (s.how === 'uniform' && s.topics === 3) text = 'The uniform strategy looks at all topics together, so nobody has more than one partition extra.';
  else if (s.consumers === 1) text = `C1 reads all ${total} partitions on its own.`;
  else text = `${total} partitions are shared by ${s.consumers} consumers. Each partition has exactly one reader.`;
  api.say(first + text, mood);
}

const row = (s, a, label, name, base) => TOPICS.slice(0, s.topics).map((topic, t) =>
  tape(s.topics > 1 || !label ? topic : label, Array.from({ length: s.partitions }, (_, p) => {
    const i = a.findIndex(list => list.some(([x, y]) => x === t && y === p));
    return { t: `P${p}`, o: i < 0 ? 'none' : `${name}${i + 1}`, c: i < 0 ? 7 : base + i, cls: i < 0 ? 'dim' : '' };
  })));

export default {
  id: 'groups',
  title: 'Consumer groups',
  blurb: 'Same group: share the work. Different group: everyone gets everything.',
  lead: 'Start two copies of your service with the same group name, and Kafka splits the partitions between them. That is the whole scaling model.',
  intro: `<p>Consumers with the same <code>group.id</code> form a <b>consumer group</b>. Kafka gives each partition to exactly one member. Because a partition has one reader, that reader sees its records in order.</p>
    <p>Another group is a separate subscription. It gets its own full copy of the stream and has its own offsets. So one mechanism gives you both patterns: a queue inside a group and publish/subscribe between groups.</p>`,

  lab: {
    title: 'Change the group and watch the split',
    hint: 'Each block is a partition. Its colour and the name below it show who reads it.',
    start: '4 partitions are shared by 2 consumers. Each partition has exactly one reader.',
    tasks: [
      ['idle', 'Make a consumer sit idle.'],
      ['second', 'Add a second group and compare what it reads.'],
      ['skew', 'Subscribe to three topics and find a setup where the range strategy is unfair.'],
      ['even', 'Fix that with the uniform strategy.'],
    ],
    init: () => ({ partitions: 4, consumers: 2, topics: 1, how: 'range', second: false, wasSkewed: false }),
    view(s) {
      const a = assign(s), total = s.topics * s.partitions;
      const b = s.second ? assignUniform(s.topics, s.partitions, ['R1', 'R2']) : null;
      const people = (list, name, base) => list.map((mine, i) => card(`${name}${i + 1}`,
        !mine.length ? 'Idle, on standby' : s.topics > 1 ? `Reads ${plural(mine.length, 'partition')}`
          : mine.map(([, p]) => tag(`P${p}`, base + i)).join(''),
        { c: base + i, cls: mine.length ? '' : 'off' })).join('');
      return `<h3 style="margin:4px 0 8px">Group "billing"</h3>${tapes(row(s, a, 'orders', 'C', 0))}<div class="cards">${people(a, 'C', 0)}</div>`
        + (b ? `<h3 style="margin:22px 0 8px">Group "reporting"</h3>${tapes(row(s, b, 'orders', 'R', 6))}` : '')
        + stats([[total, 'partitions to read'], [a.filter(x => x.length).length, 'busy in billing'], [a.length ? Math.max(...a.map(x => x.length)) : 0, 'most for one consumer']]);
    },
    controls: s => stepper('consumers', 'Consumers', s.consumers, 0, 6) + stepper('partitions', 'Partitions', s.partitions, 1, 6)
      + seg('topics', 'Topics in the subscription', [[1, 'One'], [3, 'Three']], s.topics)
      + seg('how', 'Assignment strategy', [['range', 'Range'], ['uniform', 'Uniform']], s.how)
      + seg('second', 'Second group', [[false, 'Off'], [true, 'On']], s.second),
    on: {
      consumers(s, d, api) {
        s.consumers += +d;
        tell(s, api, s.consumers ? (+d > 0 ? `C${s.consumers} joined and the group rebalanced. ` : `C${s.consumers + 1} left and the group rebalanced. `) : '');
      },
      partitions(s, d, api) { s.partitions += +d; tell(s, api); },
    },
    set(s, name, api) {
      if (name !== 'second') return tell(s, api);
      check(s, api);
      api.say(s.second ? `Reporting reads all ${s.topics * s.partitions} partitions too, with its own offsets. Billing was not affected.` : 'The second group is gone. Billing never noticed it.');
    },
  },

  body: `<h2>Who runs the group</h2>
    <ul class="points">
      <li><b>The group coordinator</b> is a broker. Kafka hashes the group name to find which one. It tracks members through heartbeats and stores the offsets.</li>
      <li><b>Offsets</b> live in an internal topic, <code>__consumer_offsets</code>, with 50 partitions by default. A group's progress is saved there under group, topic and partition.</li>
      <li><b>The assignment</b> comes from a strategy. With the older "classic" protocol one of the consumers calculates it, with the newer "consumer" protocol the broker does.</li>
    </ul>
    <p>A consumer always polls from one thread. The <code>poll()</code> loop fetches records, and it also tells the group that your code is still making progress. If you stop calling it, you lose your partitions.</p>`,

  java: [
    { text: 'What makes a consumer part of a group is one line, <code>group.id</code>:', snippet: 'group-config' },
    { text: 'The poll loop, with a clean way to stop. Start this program twice and the partitions are split:', snippet: 'group-loop' },
  ],

  settings: [
    ['group.id', 'no default', 'The name of the group. Use the name of the application. Two different services with the same name by accident steal each other\'s partitions.'],
    ['auto.offset.reset', 'default latest', 'Only applies when the group has no valid saved offset. A brand new service that must process everything needs <code>earliest</code>.'],
    ['partition.assignment.strategy', 'default Range, CooperativeSticky', 'Classic protocol only. The first one that all members support is used, so out of the box that is Range.'],
    ['group.protocol', 'default classic', 'Set it to <code>consumer</code> for the newer protocol, where the broker assigns partitions and Uniform is the default strategy.'],
    ['max.poll.records', 'default 500', 'The most records one <code>poll()</code> returns. Lower it if each record takes long to process.'],
  ],

  edges: [
    ['Reading is too slow with 4 partitions and 4 consumers. What now?', '<p>A fifth consumer would be idle. Make each consumer faster first: process in batches, call other systems in parallel, fetch more at once. If that isn\'t enough, add partitions, knowing that keys move. A share group is a third option when order doesn\'t matter.</p>'],
    ['Can you use one KafkaConsumer from several threads?', '<p>No. It checks for that and throws <code>ConcurrentModificationException</code>. Only <code>wakeup()</code> is safe from another thread. Use one consumer per thread, or one polling thread that hands work to a pool. In the second case you must track yourself what is finished before you commit.</p>'],
    ['When is the range strategy useful?', '<p>When you join two topics. If both have the same partition count and the same keys, Range gives partition 3 of both topics to the same consumer, so matching records meet in one place.</p>'],
    ['What is the difference between subscribe() and assign()?', '<p><code>subscribe()</code> joins the group and Kafka hands out partitions. <code>assign()</code> picks partitions by hand, with no group membership and no takeover when a consumer dies. Don\'t mix both under one <code>group.id</code>.</p>'],
    ['A new service with a new group starts and processes nothing. Why?', '<p>Most often <code>auto.offset.reset</code> is <code>latest</code>, so it starts at the end and only sees records sent after it joined. Other suspects: a group name that is already used elsewhere, or more consumers than partitions.</p>'],
  ],

  quiz: [
    { q: '3 partitions, one group with 5 consumers. What happens?', options: ['Two consumers are idle', 'Partitions are shared by two consumers each', 'Kafka creates two more partitions'], answer: 0, why: 'A partition has one reader per group. The two extra consumers wait as standby.', hint: 'Set it up in the simulation.' },
    { q: 'Email and Billing must both see every order. How do you configure them?', options: ['Same group.id', 'Different group.id', 'Two copies of the topic'], answer: 1, why: 'Each group has its own offsets and receives the full stream.', hint: 'What did the second group read?' },
    { q: 'Why does a partition have only one reader per group?', options: ['To save network traffic', 'Because brokers accept one connection', 'So its records are processed in order'], answer: 2, why: 'With two readers on one partition, record 2 could be finished before record 1.', hint: 'Think of what the partition guarantees.' },
    { q: 'Which consumer method may another thread call?', options: ['poll()', 'wakeup()', 'commitSync()'], answer: 1, why: 'wakeup() makes a blocked poll() throw WakeupException, which is the standard way to shut down.', hint: 'Look at the stop() method in the Java example.' },
  ],
};
