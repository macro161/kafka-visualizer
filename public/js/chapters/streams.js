import { btn, card, plural, seg, stats, tape, tapes } from '../core.js';

// Seconds at which each click happened, in the order they arrive.
const CLICKS = [2, 7, 12, 4, 14, 21, 9, 26, 31, 18, 36, 42];

const span = w => `${w.start}–${w.start + w.size}`;
const colour = s => t => Math.floor(t / s.size) % 6;
const streamTime = s => Math.max(0, ...s.log.map(r => r.time));
const closed = (s, end) => streamTime(s) >= end + s.grace;

export default {
  id: 'streams',
  title: 'Stateful processing with Kafka Streams',
  blurb: 'Windows, late records, state that survives a crash, and when to use something else.',
  lead: 'Counting, joining and deduplicating all need memory of earlier records. Kafka Streams is a Java library that keeps that memory next to your code and backs it up in Kafka.',
  intro: `<p>It isn’t a cluster you install. Your service adds a library, and running more copies of the service spreads the work. Underneath are ordinary consumers and producers.</p>
    <p>There are three views of a topic:</p>
    <ul class="points">
      <li><b>KStream:</b> every record is a separate event. "Anna clicked" twice means two clicks.</li>
      <li><b>KTable:</b> each record replaces the previous one with the same key. "Anna lives in Vilnius" is overwritten when she moves. Each instance holds only the partitions it reads.</li>
      <li><b>GlobalKTable:</b> like a KTable, but every instance holds all partitions. That’s good for small lookup data such as countries or products.</li>
    </ul>`,

  lab: {
    title: 'Count clicks when they arrive late',
    hint: 'Each record shows the second at which the click <b>happened</b>. They arrive out of order. The app counts clicks per window, and <b>Changes</b> is its changelog topic.',
    start: 'Nothing has arrived yet. Process a few records and watch which window each one lands in.',
    tasks: [
      ['drop', 'See a late click dropped because its window was already closed.'],
      ['grace', 'Give windows more grace, start again, and get a click counted after its window had ended.'],
      ['crash', 'Collect at least five counted clicks, crash without a standby and wait for the state to come back.'],
      ['standby', 'Do the same with a standby and compare what has to be replayed.'],
    ],
    init: () => ({ size: 10, grace: 0, standby: false, log: [], changes: [], counts: {}, phase: 'up', todo: 0, total: 0 }),
    view(s) {
      const of = colour(s), now = streamTime(s);
      const windows = [...new Set(s.log.map(r => Math.floor(r.time / s.size) * s.size))].sort((a, b) => a - b);
      const down = s.phase !== 'up';
      return tapes([
        tape('Clicks', s.log.map((r, i) => ({ o: i, t: `${r.time}s`, c: of(r.time), cls: r.dropped ? 'gone' : r.late ? 'ok' : i === s.log.length - 1 && s.fresh ? 'new' : '' })), { end: true }),
        tape('Changes', s.changes.map((r, i) => ({ o: i, t: r.count, c: of(r.start), cls: down && i >= s.total - s.todo ? 'wait' : i === s.changes.length - 1 && s.fresh ? 'new' : '' })), { end: true }),
      ])
      + stats([[`${now}s`, 'stream time (latest click seen)'], [s.log.filter(r => r.dropped).length, 'dropped'], [s.changes.length, 'changelog records']])
      + `<div class="cards">${windows.map(w => {
        const done = closed(s, w + s.size);
        const count = down ? '?' : s.counts[w] ?? 0;
        return card(`${w}–${w + s.size}s`, `${down ? 'State not loaded' : plural(count, 'click')}<br>${done ? 'Closed, result is final' : now >= w + s.size ? 'Ended, still in grace' : 'Open'}`, { c: of(w), cls: down ? 'off' : '' });
      }).join('')}</div>`;
    },
    controls: s => btn('next', s.log.length < CLICKS.length ? 'Process next click' : 'No more clicks', { off: s.phase !== 'up' || s.log.length >= CLICKS.length })
      + btn('crash', 'Crash the instance', { alt: true, off: s.phase !== 'up' || !s.changes.length })
      + btn('reset', 'Start again', { alt: true, off: s.phase !== 'up' || !s.log.length })
      + seg('size', 'Window size', [[10, '10 s'], [20, '20 s']], s.size)
      + seg('grace', 'Grace period', [[0, 'None'], [5, '5 s'], [20, '20 s']], s.grace)
      + seg('standby', 'num.standby.replicas', [[false, '0'], [true, '1']], s.standby),
    set(s, name, api) {
      if (name === 'standby') {
        return api.say(s.standby ? 'A second instance now reads the changelog all the time and keeps its own copy of the counts.' : 'Only one instance has the counts. The changelog topic is the only backup.');
      }
      if (s.phase !== 'up') return;
      Object.assign(s, { log: [], changes: [], counts: {}, fresh: false });
      api.say(name === 'size' ? `Windows are now ${s.size} seconds long. Started again from the first click.`
        : s.grace ? `Windows stay open ${s.grace} more seconds of stream time. Started again from the first click.`
          : 'Windows close the moment stream time reaches their end. Started again from the first click.');
    },
    on: {
      next(s, _, api) {
        const time = CLICKS[s.log.length], from = Math.floor(time / s.size) * s.size, w = { start: from, size: s.size };
        const before = streamTime(s), first = !s.log.length;
        // The clock moves first, so a record can never close its own window.
        const now = Math.max(before, time), end = from + s.size;
        const r = { time, dropped: now >= end + s.grace, late: now >= end };
        s.log.push(r);
        s.fresh = true;
        if (r.dropped) {
          api.done('drop');
          api.say(`This click happened at ${time}s, but stream time is ${now}s and window ${span(w)} closed at ${end + s.grace}s. Streams skips it and only counts it in the <code>dropped-records</code> metric.`, 'bad');
          return;
        }
        s.counts[from] = (s.counts[from] ?? 0) + 1;
        s.changes.push({ start: from, count: s.counts[from] });
        if (r.late) {
          api.done('grace');
          api.say(`Window ${span(w)} had ended, but it’s still in its grace period until ${end + s.grace}s. The late click from ${time}s counts.`, 'good');
        } else if (time < before) {
          api.say(`${time}s arrived after ${before}s. That’s out of order but not a problem, because window ${span(w)} is still open.`);
        } else {
          api.say(`${first ? 'Stream time starts at' : 'Stream time moves to'} ${now}s. Window ${span(w)} is now ${s.counts[from]}, and the new count goes to the changelog too.`);
        }
      },
      crash(s, _, api) {
        const all = s.changes.length;
        s.fresh = false;
        s.phase = 'down';
        s.total = all;
        s.todo = s.standby ? 1 : all;
        const standby = s.standby;
        api.say(standby ? 'The instance is gone. The standby already has almost all counts and only needs the last change.'
          : `The instance and its disk are gone. A new one has to replay ${plural(all, 'change')} before it may process anything.`, 'bad');
        const step = (st, a) => {
          st.todo--;
          if (st.todo > 0) return a.later(320, step);
          st.phase = 'up';
          if (all >= 5) a.done(standby ? 'standby' : 'crash');
          a.say(standby ? `Back after replaying 1 change instead of ${all}. In production, that’s seconds instead of minutes or hours.`
            : `All ${plural(all, 'change')} replayed and the counts are right again. Now imagine 50 GB of state: these partitions stand still the whole time.`, 'good');
        };
        api.later(standby ? 700 : 500, step);
      },
    },
  },

  body: `<h2>How the work is split</h2>
    <ul class="points">
      <li><b>Tasks.</b> Streams creates one task per input partition. Twelve partitions give twelve tasks, spread over all threads of all instances. A thirteenth thread has nothing to do, as in any consumer group. A repartition topic splits the app into two parts, and each part has its own set of tasks.</li>
      <li><b>State stores.</b> Each task has its own store, on local disk in RocksDB by default. A read costs microseconds because there’s no network call.</li>
      <li><b>Changelog topics.</b> Every change to a store also goes to a compacted topic. If the disk is lost, the store is rebuilt from there. The local disk is only a cache.</li>
      <li><b>Repartition topics.</b> If you change the key and then group or join, the records are in the wrong partitions. Streams writes them to an internal topic with the new key and reads them back. It’s automatic, but costs network, disk and delay.</li>
    </ul>
    <h2 style="margin-top:36px">Time and windows</h2>
    <p><b>Event time</b> is when something happened, and it travels in the record’s timestamp. <b>Processing time</b> is when your code sees it. Streams uses event time by default, so replaying yesterday’s data puts clicks in yesterday’s windows.</p>
    <p><b>Stream time</b> is the highest timestamp a task has seen. It only moves when records arrive, and it never goes back.</p>
    <dl class="settings">
      <div><dt>Tumbling<span>fixed size, no overlap</span></dt><dd>Orders per hour. Each record is in exactly one window.</dd></div>
      <div><dt>Hopping<span>fixed size, overlapping</span></dt><dd>The last 10 minutes, updated every minute. Each record is in 10 windows, so state and writes grow tenfold.</dd></div>
      <div><dt>Sliding<span>moves with the records</span></dt><dd>"More than five payments within any 60 seconds". A burst can’t hide on the border between two windows.</dd></div>
      <div><dt>Session<span>ends after a pause</span></dt><dd>One visit to a website: activity with no gap longer than 30 minutes. A late record can merge two sessions into one.</dd></div>
    </dl>
    <h2 style="margin-top:36px">Joins</h2>
    <dl class="settings">
      <div><dt>KStream with KStream<span>needs a time window</span></dt><dd>Match a click to an ad shown in the last 10 minutes. Both sides are kept in state for the length of the window.</dd></div>
      <div><dt>KStream with KTable<span>lookup</span></dt><dd>Add the current customer to each order. Only the order side triggers output, so a customer who arrives a moment after their order is missed.</dd></div>
      <div><dt>KTable with KTable<span>both sides trigger</span></dt><dd>Keep one combined view current. A foreign-key variant joins on a field of the value.</dd></div>
      <div><dt>KStream with GlobalKTable<span>any field, any partition count</span></dt><dd>No repartitioning needed, but every instance stores the whole table.</dd></div>
    </dl>
    <p>Apart from global tables and foreign-key joins, both sides must be <b>co-partitioned</b>: same key, same number of partitions and the same partitioner. Streams checks the number. It can’t check the partitioner.</p>
    <h2 style="margin-top:36px">Is Streams the right tool?</h2>
    <dl class="settings">
      <div><dt>Plain consumer</dt><dd>One record in, one action out: call an API, write a row. No memory of other records needed.</dd></div>
      <div><dt>Kafka Streams</dt><dd>Input and output are in Kafka, the team writes Java, and you want to deploy it like any other service.</dd></div>
      <div><dt>Flink</dt><dd>Very large state, sources other than Kafka, complex event-time logic, SQL for analysts. It has its own cluster and its state snapshots go to object storage, so somebody has to run it.</dd></div>
      <div><dt>A database</dt><dd>You need ad-hoc queries, or the volume is small enough that <code>UPDATE … SET n = n + 1</code> keeps up. Don’t bring in stream processing for 50 records a second.</dd></div>
    </dl>`,

  java: [
    { text: 'Clicks per user and minute, with ten seconds of grace and one final result per window:', snippet: 'streams-topology' },
    { text: 'Adding customer names to orders. Changing the key forces a repartition topic:', snippet: 'streams-join' },
    { text: 'The settings to have ready for production:', snippet: 'streams-config' },
  ],

  settings: [
    ['application.id', 'required', 'Names the group, the internal topics and the state folder. A new id means a new application that starts from scratch with empty state.'],
    ['processing.guarantee', 'default at_least_once', '<code>exactly_once_v2</code> wraps output, changelog and input offsets in one Kafka transaction. It covers Kafka only. A REST call inside <code>mapValues</code> can still happen twice.'],
    ['num.standby.replicas', 'default 0', 'Warm copies of the state on other instances. With 1, you need at least two instances and twice the disk, and failover no longer waits for a full restore.'],
    ['commit.interval.ms', 'default 30 s, or 100 ms with exactly-once', 'How often progress is committed and cached results are passed on. It explains why the first output of an aggregation can take half a minute.'],
    ['statestore.cache.max.bytes', 'default 10 MB', 'Merges several updates of one key before they are written on. A larger cache means fewer writes, and 0 shows you every update.'],
    ['num.stream.threads', 'default 1', 'Threads per instance. More threads than tasks don’t help.'],
    ['state.dir', 'default in the temp folder', 'Put it on a persistent volume. After a clean restart, the store is still there and only the missing changes are replayed.'],
  ],

  edges: [
    ['Restarting takes 40 minutes. Why, and what do you do?', '<p>The stores are being rebuilt from the changelog. Give each instance a persistent volume (a StatefulSet in Kubernetes), so a restart only replays what’s missing. Add a standby for lost machines. Then make the state smaller: shorter windows, fewer fields, or more partitions so that more instances restore in parallel.</p><p>With exactly-once, there’s an extra trap: after an unclean stop, Streams deletes the local store and restores it completely. So shut down properly with <code>close()</code>.</p>'],
    ['The last window never produces a result with suppress(). Is that a bug?', '<p>No. <code>untilWindowCloses</code> waits for stream time to pass the window’s end plus grace, and stream time only moves when a new record arrives. On a quiet topic the result waits for the next click. Tests hit this all the time: send one more record with a later timestamp.</p>'],
    ['One device sends timestamps from the year 2040. What happens?', '<p>Stream time jumps to 2040 for that task and never goes back. Every normal record after it is late and dropped. Protect yourself with a custom <code>TimestampExtractor</code> that rejects impossible times, or let the broker do it: <code>message.timestamp.after.max.ms</code> refuses timestamps more than an hour ahead by default since Kafka 4.0.</p>'],
    ['Can you add partitions to the input topic of a Streams app?', '<p>Not safely when it has state. The number of tasks changes, keys move to other partitions, and the old state stays with the old ones. The changelog and repartition topics also have the old count, and Streams stops with an error when they no longer match. Create a new topic with more partitions, and start the app under a new <code>application.id</code> to rebuild its state.</p>'],
    ['How do you change the topology of a running app?', '<p>Internal topics are named after the steps, and generated names contain a number. Add one step in the middle and the numbers shift, so the app looks for state under a different name. Name your stores, joins and repartitions from day one. For a change that really alters the state, run the new version beside the old one with a new <code>application.id</code>, compare the results, then switch.</p>'],
    ['Grace is a trade-off between what and what?', '<p>Completeness against delay and state. Ten minutes of grace catches phones that were in a tunnel, but final results come ten minutes later and every window stays in the store that much longer. The alternative is to send early results and correct them later. Then the consumer of your output must replace values, not add them up.</p>'],
    ['Does exactly_once_v2 make a Streams app free of duplicates?', '<p>Within Kafka, yes: a crash rolls back the output, state and offsets together. It needs brokers from 2.5 on, readers of the output need <code>read_committed</code>, and results only become visible at each commit, so there’s extra delay. Duplicates that were already in the input are counted twice. For those you need a business id and a store of the ids you’ve seen.</p>'],
    ['Can another service query the state directly?', '<p>Yes, that’s called interactive queries. You read the local store, and if the key belongs to another instance, Streams tells you which host to ask. You write the HTTP layer yourself. During a rebalance or restore, a store may be unavailable, unless you accept slightly old data from a standby. Many teams write the results to Redis or PostgreSQL instead, because that’s easier to run.</p>'],
  ],

  quiz: [
    { q: 'A window covers 10:00 to 10:05 with one minute of grace. A record from 10:04 arrives, and the latest timestamp seen so far is 10:05:30. What happens?', options: ['It’s dropped because the window has ended', 'It’s counted in the 10:00 window', 'It’s counted in the 10:05 window'], answer: 1, why: 'The window closes when stream time reaches 10:06. Until then, late records are placed by their own timestamp.', hint: 'When exactly does the window close?' },
    { q: 'You join orders (12 partitions, key customerId) with customers (6 partitions, key customerId) as KStream and KTable. What happens?', options: ['It works because the key is the same', 'Streams silently drops half the matches', 'It fails at start-up because the topics aren’t co-partitioned'], answer: 2, why: 'Streams checks the partition counts and refuses. Fix it by repartitioning one side, or by using a GlobalKTable for a small table.', hint: 'The same key has to land in the same partition number on both sides.' },
    { q: 'What protects the state when an instance and its disk are lost?', options: ['A RocksDB snapshot on the brokers', 'The changelog topic in Kafka', 'The committed consumer offsets'], answer: 1, why: 'Each store change is also a record in a compacted topic. Standbys only make the recovery faster.', hint: 'Look at the strip called Changes in the simulation.' },
    { q: 'You need a list of 300 countries to enrich a stream keyed by order id. What fits best?', options: ['A GlobalKTable', 'A KTable with a repartition of the orders', 'A windowed KStream join'], answer: 0, why: 'The table is tiny, so each instance can hold all of it. You can look up by any field without moving the orders through another topic.', hint: 'How much would it cost to keep the full table on every instance?' },
    { q: 'An app counts events per key and calls a payment API in the same step, with exactly_once_v2. After a crash, what can happen?', options: ['Nothing is repeated', 'The API can be called twice, while the count stays right', 'Both the count and the call can be doubled'], answer: 1, why: 'The transaction covers Kafka topics, state and offsets. An outside call can’t be rolled back, so it needs an idempotency key.', hint: 'Which of the two is inside the Kafka transaction?' },
  ],
};
