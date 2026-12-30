import { btn, plural, seg, stats, tape } from '../core.js';
import { compact } from '../kafka.js';

const SEGMENT = 4, KEEP_DAYS = 3;
const KEYS = [['A', 'Ada', 0], ['B', 'Ben', 2], ['C', 'Cleo', 3]];
const startCompact = 'Each record is a customer\'s current balance. Only the newest one per customer matters.';
const startDelete = `The topic gets four records a day and keeps ${KEEP_DAYS} days. A slow reader starts at offset 0.`;

function append(s, key, value) {
  if (s.segments.at(-1).length >= SEGMENT) s.segments.push([]);
  s.segments.at(-1).push({ offset: s.next++, key, value });
}
function appendDay(s) {
  s.days.push({ day: s.day, from: s.end, n: SEGMENT });
  s.end += SEGMENT;
}

function initial() {
  const s = { policy: 'compact', segments: [[]], next: 0, count: { A: 0, B: 0, C: 0 }, removed: 0,
    days: [], day: 1, end: 0, reader: 0, reset: 'latest', skipped: 0, seenGone: false };
  for (const k of ['A', 'B', 'A', 'C', 'A', 'B']) append(s, k, ++s.count[k] * 10);
  appendDay(s);
  return s;
}

const compactView = s => `<div class="tapes">${s.segments.map((seg, i) => {
  const active = i === s.segments.length - 1;
  return tape(active ? 'Active' : 'Closed', seg.map(r => ({
    o: r.offset, t: r.value === null ? '✕' : r.value, c: KEYS.find(k => k[0] === r.key)[2],
    ptr: [{ t: KEYS.find(k => k[0] === r.key)[1], c: KEYS.find(k => k[0] === r.key)[2] }],
  })), { end: active && seg.length < SEGMENT, next: s.next });
}).join('')}</div>`
  + stats([[s.segments.flat().length, 'records kept'], [s.removed, 'cleaned away'], [s.next, 'next offset']]);

const deleteView = s => {
  const at = o => (s.reader === o ? [{ t: 'Reader', c: 1 }] : undefined);
  return `<div class="tapes">${s.days.map((d, i) => {
    const last = i === s.days.length - 1;
    return tape(`Day ${d.day}`, Array.from({ length: d.n }, (_, k) => ({ o: d.from + k, t: '', c: 6, cls: d.from + k < s.reader ? 'dim' : '', ptr: at(d.from + k) })),
      { end: last ? at(s.end) ?? true : false, next: s.end });
  }).join('')}</div>`
    + stats([[s.end - s.days[0].from, 'records kept'], [s.end - s.reader, 'left to read'], [s.skipped, 'skipped, never read']]);
};

export default {
  id: 'retention',
  title: 'Retention and compaction',
  blurb: 'When old records leave, and how a topic can keep the latest value per key forever.',
  lead: 'A log that only grows would fill any disk. Kafka has two ways to clean up: drop everything older than a limit, or keep just the newest record for each key.',
  intro: `<p>On disk, a partition is a row of files called <b>segments</b>. New records go to the last one, the <b>active</b> segment. When it's full or old enough, Kafka closes it and opens another. Clean-up only ever touches closed segments.</p>
    <p><b>Delete</b> is the default and suits events: clicks, orders, log lines. <b>Compact</b> suits current state: a customer's address, a product's price, an account's settings.</p>`,

  lab: {
    title: 'Clean up a topic, two ways',
    start: startCompact,
    tasks: [
      ['clean', 'Compact: run the cleaner and see outdated values disappear.'],
      ['tombstone', 'Compact: delete a customer completely, including the delete marker.'],
      ['expired', 'Delete: let time pass until the slow reader misses records.'],
    ],
    init: initial,
    view: s => (s.policy === 'compact' ? compactView(s) : deleteView(s)),
    controls: s => seg('policy', 'cleanup.policy', [['compact', 'Compact'], ['delete', 'Delete']], s.policy)
      + (s.policy === 'compact'
        ? KEYS.map(k => btn('write', `Update ${k[1]}`, { v: k[0], alt: true })).join('')
          + btn('tomb', 'Delete Ben', { alt: true }) + btn('clean', 'A day later: run the cleaner')
        : btn('nextDay', 'Next day') + btn('read', 'Reader reads two', { alt: true, off: s.reader >= s.end })
          + seg('reset', 'auto.offset.reset', [['earliest', 'earliest'], ['latest', 'latest']], s.reset)),
    set(s, name, api) {
      if (name === 'policy') api.say(s.policy === 'compact' ? startCompact : startDelete);
      if (name === 'reset') api.say(`If the reader's offset has been deleted, it will continue at the ${s.reset === 'earliest' ? 'oldest record still there' : 'end of the log'}.`);
    },
    on: {
      write(s, key, api) {
        const rolled = s.segments.at(-1).length >= SEGMENT, name = KEYS.find(k => k[0] === key)[1];
        append(s, key, ++s.count[key] * 10);
        api.say(`${name}'s balance is now ${s.count[key] * 10}. The older values are still in the log.${rolled ? ' The last segment was full, so Kafka closed it and opened a new one.' : ''}`);
      },
      tomb(s, _, api) {
        append(s, 'B', null);
        api.say('A record with Ben\'s key and a <code>null</code> value: a delete marker, or <b>tombstone</b>. It has to sit in a closed segment before the cleaner acts on it, so write a few more records.');
      },
      clean(s, _, api) {
        const before = s.segments.flat();
        s.segments = compact(s.segments);
        const after = new Set(s.segments.flat().map(r => r.offset));
        const gone = before.filter(r => !after.has(r.offset));
        s.removed += gone.length;
        const tomb = gone.some(r => r.value === null && r.seen);
        if (gone.some(r => r.value !== null)) api.done('clean');
        const waits = s.segments.slice(0, -1).flat().some(r => r.value === null);
        if (tomb) {
          api.done('tombstone');
          return api.say('The delete marker is gone too, because <code>delete.retention.ms</code> has passed. A reader that starts now finds no trace of the deleted value.', 'good');
        }
        if (!gone.length) return api.say('Nothing to clean. The closed segments already hold one record per key, and the active segment is never touched.');
        api.say(`Removed ${plural(gone.length, 'outdated record')}. The others kept their offsets, so there are gaps now.${waits ? ' Ben\'s delete marker stays for another day, so that slower readers also learn about it.' : ''}`, 'good');
      },
      nextDay(s, _, api) {
        s.day++;
        appendDay(s);
        const old = s.days.filter(d => s.day - d.day >= KEEP_DAYS);
        s.days = s.days.filter(d => s.day - d.day < KEEP_DAYS);
        const start = s.days[0].from;
        if (s.reader < start) {
          const target = s.reset === 'earliest' ? start : s.end, lost = target - s.reader;
          s.skipped += lost;
          api.done('expired');
          api.say(`Day ${old.at(-1).day} was deleted before the reader got there. Its offset no longer exists, so <code>auto.offset.reset=${s.reset}</code> moved it to ${target}. It missed ${plural(lost, 'record')}${s.reset === 'latest' ? ', including ones that are still on disk' : ''}.`, 'bad');
          s.reader = target;
        } else {
          api.say(old.length ? `Day ${old.at(-1).day} is past its ${KEEP_DAYS} days. Kafka deleted the whole segment. The reader was already beyond it.` : `Day ${s.day}: four more records. Nothing is old enough to delete yet.`);
        }
      },
      read(s, _, api) {
        const n = Math.min(2, s.end - s.reader);
        s.reader += n;
        api.say(`The reader handled ${plural(n, 'record')} and stands at offset ${s.reader}.${s.reader === s.end ? ' It has caught up.' : ' Four new records arrive every day.'}`);
      },
    },
  },

  body: `<h2>Details that explain odd behaviour</h2>
    <ul class="points">
      <li><b>Whole segments are deleted, not single records.</b> A segment goes when its <em>newest</em> record is too old. A quiet topic can therefore keep records well past <code>retention.ms</code>.</li>
      <li><b>Compaction runs in the background.</b> It starts when enough of the log is new since the last run. Until then, readers see several values per key, so always let the last one win.</li>
      <li><b>Order and offsets never change.</b> Records disappear, but nothing is renumbered or moved past another record.</li>
      <li><b>You can combine both.</b> <code>cleanup.policy=compact,delete</code> keeps the latest value per key and also drops keys that haven't changed for a long time.</li>
    </ul>
    <p>Kafka uses compaction itself. Committed consumer offsets live in the compacted topic <code>__consumer_offsets</code>, with one key per group and partition.</p>`,

  java: [
    { text: 'A compacted topic for customer data. The last three settings decide how soon old values really disappear:', snippet: 'compacted-topic' },
  ],

  settings: [
    ['cleanup.policy', 'default delete', '<code>delete</code>, <code>compact</code> or both. Every record on a compacted topic needs a key. The broker rejects those without one.'],
    ['retention.ms', 'default 7 days', 'Age limit. Choose it from the longest outage you want to survive: a consumer that is broken over a long weekend needs more than three days.'],
    ['retention.bytes', 'default no limit', 'Size limit <em>per partition</em>. Whichever limit is hit first applies.'],
    ['segment.bytes', 'default 1 GB', 'When to close a segment by size.'],
    ['segment.ms', 'default 7 days', 'When to close a segment by time, even if it isn\'t full. Lower it on small compacted topics, or the cleaner has nothing to work on.'],
    ['min.cleanable.dirty.ratio', 'default 0.5', 'How much of the log must be new before the cleaner starts. Lower cleans more often and costs more disk work.'],
    ['delete.retention.ms', 'default 1 day', 'How long delete markers stay. A consumer that needs longer than this to read the topic from the start can miss a delete.'],
  ],

  edges: [
    [`Personal data must be erased within 30 days. How?`, `<p>On a <code>delete</code> topic, the worst case is retention <em>plus</em> the time a segment stays open. With 25 days of retention and the default 7 days for <code>segment.ms</code>, a quiet topic can reach 32. Lower <code>segment.ms</code>.</p>
<p>On a compacted topic, send a tombstone for the key and set <code>max.compaction.lag.ms</code>. Without it, no upper limit applies to when the cleaner gets there.</p>
<p>Then the part that gets missed: other topics, dead letter topics, consumers' databases, backups and tiered storage hold copies too. That is why many teams choose <b>crypto-shredding</b>: encrypt each person's data with their own key, keep the keys in one place and delete the key. Every copy becomes unreadable at once.</p>`],
    [`The compacted topic still has old values. Is it broken?`, `<p>Usually not. Work through it in this order:</p>
<ul class="points"><li>Are they in the <b>active segment</b>? It is never cleaned. On a small topic it can stay active for 7 days.</li>
<li>Has the <b>dirty ratio</b> been reached? By default, half of the log must be new before the cleaner starts.</li>
<li>Is <b><code>min.compaction.lag.ms</code></b> protecting recent records?</li>
<li>Is the <b>cleaner alive</b>? Check the <code>time-since-last-run-ms</code> metric. A failed cleaner means compacted topics grow without limit, <code>__consumer_offsets</code> among them.</li></ul>
<p>Consumers must never rely on seeing one record per key. Compaction promises <em>at least</em> the latest value.</p>`],
    [`How can a consumer miss a delete?`, `<p>A tombstone stays for <code>delete.retention.ms</code>, one day by default. Say a consumer keeps a local copy of the topic and is offline for three days. The value and its tombstone are both gone when it returns, so nothing tells it to drop that key, and it serves the deleted customer forever.</p>
<p>Set the time above the longest outage you expect. After a longer one, throw the local copy away and rebuild it from offset 0. The same applies to a first load that takes longer than the limit.</p>`],
    [`When do you combine compact and delete?`, `<p>When you want the latest value per key, but not for keys that nobody touches any more: sessions, shopping carts, device status. <code>cleanup.policy=compact,delete</code> compacts, and also drops segments older than <code>retention.ms</code>.</p>
<p>The trap is using it for data that must stay. A customer who didn't change anything for the retention time disappears, without a tombstone. Consumers with a local copy keep the value while new ones never see it. Streams uses this combination for windowed stores, where old windows really are worthless.</p>`],
    [`We need a year of data. Won't the brokers run out of disk?`, `<p>Work it out first: 10 MB/s for 365 days with three copies is about 950 TB. On broker disks that is expensive, and replacing a broker means copying its share again.</p>
<p><b>Tiered storage</b> moves closed segments to object storage and keeps only <code>local.retention.ms</code> on the brokers. One remote copy replaces three local ones, and a new broker is ready much sooner. The limits: it needs a storage plugin, it doesn't work with compacted topics, and reading old data has a higher latency.</p>
<p>Also ask whether Kafka is the right home for it. If people query the history, a sink into Parquet or Iceberg tables serves them better.</p>`],
    [`Disks are filling up right now. What do you do?`, `<p>A broker whose log directory runs out of space takes it offline, and the replicas move their load to the others, which fill up faster. So act early.</p>
<ul class="points"><li>Find the topic: <code>kafka-log-dirs.sh --describe</code> gives the size per partition.</li>
<li>Lower <code>retention.ms</code> on that topic. It's a live change, but only closed segments go, and they are checked every five minutes by default. Make sure no slow consumer still needs the data.</li>
<li>Then prevent it: set <code>retention.bytes</code> as a safety net. It counts <em>per partition</em> and per replica, so 10 GB with 50 partitions and three copies is 1.5 TB.</li></ul>
<p>Never delete segment files by hand while the broker runs.</p>`],
    [`Can I use compaction for event sourcing?`, `<p>Not for the events. Compaction removes the steps in between, so an order that was created, paid and shipped would be left with "shipped". Keep events on a <code>delete</code> topic with long or unlimited retention.</p>
<p>Compaction fits the <b>snapshot</b> next to it: current state per order, so that a new service doesn't have to replay years of events. Both can live side by side, with the event topic as the source of truth.</p>`],
    [`Does a consumer lose its place if it is away for a while?`, `<p>It can, in two ways. The records may have expired, or the <em>offset</em> itself: once a group has no active members, its commits are deleted after <code>offsets.retention.minutes</code>, 7 days by default. When it returns, <code>auto.offset.reset</code> decides, even if every record is still there.</p>
<p>With the default <code>latest</code>, that is silent data loss. For important consumers, use <code>none</code> so that it fails loudly and a person decides, or set <code>earliest</code> if processing is idempotent.</p>`],
  ],

  quiz: [
    { q: 'retention.ms is 1 day, but you still find records from 3 days ago. What is the most likely reason?', options: ['A consumer hasn’t read them yet', 'Their segment is still active or has newer records in it', 'Retention only applies to compacted topics'], answer: 1, why: 'Kafka deletes whole closed segments, and only once the newest record in them has expired.', hint: 'What is the smallest unit that Kafka deletes?' },
    { q: 'How do you delete a key from a compacted topic?', options: ['Send a record with that key and a null value', 'Call deleteRecords with the key', 'Send a record with an empty string'], answer: 0, why: 'That is a tombstone. After compaction the older values are gone, and later the marker itself goes too.', hint: 'You did it to Ben.' },
    { q: 'Which topic should be compacted?', options: ['Page views', 'Payments for the audit trail', 'The latest delivery address per customer'], answer: 2, why: 'Only the current value per key matters there. For the others, every single event counts.', hint: 'Ask yourself: do I need the history or just the latest value?' },
    { q: 'What happens to offsets after compaction?', options: ['Records are renumbered from 0', 'Remaining records keep their offsets, with gaps in between', 'Committed offsets have to be reset'], answer: 1, why: 'An offset belongs to its record forever. Consumers simply move on to the next one that exists.', hint: 'Compare the numbers before and after cleaning.' },
  ],
};
