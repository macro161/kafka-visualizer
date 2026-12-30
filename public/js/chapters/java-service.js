import { btn, card, plural, seg, stats, tag, tape } from '../core.js';

const KEYS = ['A', 'B', 'A', 'C', 'B', 'A', 'C', 'B', 'C'];
const keyOf = o => KEYS[o % KEYS.length];
const colour = k => 'ABC'.indexOf(k);
const FULL = 6;

const unfinished = s => Object.keys(s.state).filter(o => s.state[o] !== 'done').map(Number);
const safe = s => Math.min(s.pos, ...unfinished(s));
const highest = s => Math.max(s.base, ...Object.keys(s.state).filter(o => s.state[o] === 'done').map(o => +o + 1));
const target = s => (s.rule === 'safe' ? safe(s) : highest(s));

/** Give waiting records to free workers. */
function dispatch(s) {
  s.workers.forEach((busy, w) => {
    if (busy !== null) return;
    const running = s.workers.filter(o => o !== null).map(keyOf);
    const next = unfinished(s).filter(o => s.state[o] === 'waiting')
      .find(o => s.pool === 'any' || !running.includes(keyOf(o)));
    if (next === undefined) return;
    s.workers[w] = next;
    s.state[next] = 'running';
  });
}

export default {
  id: 'java-service',
  title: 'Kafka in a Java service',
  blurb: 'Threads, backpressure, clean shutdown, Spring Kafka and tests.',
  lead: 'The poll loop looks simple until the work gets slow. Then you need threads, and threads finish in the wrong order. This is where senior interviews dig in.',
  intro: `<p><code>KafkaProducer</code> is thread-safe, and sharing one per service is the normal setup. <code>KafkaConsumer</code> isn't: a second thread that calls it gets a <code>ConcurrentModificationException</code>. The only exception is <code>wakeup()</code>.</p>
    <p>That leaves two designs. <b>One consumer per thread</b> is simple and keeps the order, but you can't have more busy threads than partitions. <b>One poll thread with workers</b> goes beyond that limit, but the commits, the order and the backpressure become your job.</p>`,

  lab: {
    title: 'One poll thread, three workers',
    hint: 'The letter is the key, for example a customer. A dashed record is waiting for a worker. The service has room for six unfinished records.',
    start: 'Poll to fetch three records and hand them to the workers.',
    tasks: [
      ['gap', 'Finish a later record first and see why the commit can\'t move.'],
      ['crash', 'Crash with each commit rule while there is a gap. One rule repeats work, the other loses it.'],
      ['order', 'Let a customer\'s second record overtake the first. Then switch to one worker at a time per key.'],
      ['pause', 'Fill the service, pause the partition and keep polling. Then resume once there is room.'],
    ],
    init: () => ({ pos: 0, base: 0, committed: 0, state: {}, ever: {}, lost: [], repeats: 0, workers: [null, null, null],
      pool: 'any', rule: 'safe', paused: false, polledPaused: false, overtook: false, crashes: {} }),

    view: s => {
      const from = Math.max(0, Math.min(s.pos - 10, s.committed));
      const cells = [];
      for (let o = from; o < s.pos; o++) {
        const w = s.workers.indexOf(o);
        const ptr = [];
        if (o === s.committed) ptr.push({ t: 'commit', c: 7 });
        if (w >= 0) ptr.push({ t: `W${w + 1}`, c: 6 });
        const cls = s.lost.includes(o) ? 'bad' : s.state[o] === 'waiting' ? 'wait' : s.state[o] === 'running' ? '' : 'dim';
        cells.push({ o, t: keyOf(o), c: colour(keyOf(o)), cls, ptr });
      }
      const busy = unfinished(s).length;
      return tape('P0', cells, { next: s.pos, end: s.committed === s.pos ? [{ t: 'commit', c: 7 }] : true })
        + `<div class="cards" style="grid-template-columns:repeat(3,minmax(0,1fr))">${s.workers.map((o, w) => card(`W${w + 1}`,
          o === null ? 'Idle' : `${tag(keyOf(o), colour(keyOf(o)))} offset ${o}`, { cls: o === null ? 'off' : '', c: 6 })).join('')}</div>`
        + `<p style="margin:12px 0 4px;font-size:15px;font-weight:700">Unfinished: ${busy} of ${FULL}${s.paused ? ', partition paused' : ''}</p>
          <div class="meter"><i style="width:${Math.min(100, busy / FULL * 100)}%"></i></div>`
        + stats([[s.committed, 'committed offset'], [s.repeats, 'done twice'], [s.lost.length, 'lost']]);
    },

    controls: s => btn('poll', 'Poll')
      + s.workers.map((o, w) => btn('finish', `W${w + 1} finishes`, { v: w, alt: true, off: o === null })).join('')
      + btn('pause', s.paused ? 'Resume partition' : 'Pause partition', { alt: true })
      + btn('crash', 'Crash and restart', { alt: true, off: !s.pos })
      + seg('rule', 'What to commit', [['safe', 'Up to the oldest unfinished'], ['highest', 'Highest finished']], s.rule)
      + seg('pool', 'Workers take', [['any', 'Any record'], ['key', 'One record per key']], s.pool)
      + btn('reset', 'Start over', { alt: true }),

    set(s, name, api) {
      if (name === 'pool') {
        dispatch(s);
        api.say(s.pool === 'key'
          ? 'Two records with the same key never run at the same time now. Different keys still run in parallel.'
          : 'Any free worker takes the next record, whatever its key.');
        if (s.pool === 'key' && s.overtook) api.done('order');
      } else {
        api.say(s.rule === 'safe'
          ? 'The commit stops at the oldest record that is still running or waiting.'
          : 'The commit jumps to the newest finished record and ignores anything still running below it.');
      }
    },

    on: {
      poll(s, _, api) {
        if (s.paused) {
          s.polledPaused = true;
          return api.say('This poll returned nothing for the paused partition. It still told Kafka that you are alive, so <code>max.poll.interval.ms</code> starts again.', 'good');
        }
        if (unfinished(s).length >= FULL) {
          return api.say('There is no room. If the poll thread waits here for longer than <code>max.poll.interval.ms</code>, the consumer leaves the group. Pause the partition and keep polling.', 'bad');
        }
        for (let i = 0; i < 3; i++) s.state[s.pos++] = 'waiting';
        dispatch(s);
        const left = unfinished(s).filter(o => s.state[o] === 'waiting').length;
        api.say(`Fetched offsets ${s.pos - 3} to ${s.pos - 1}. ${left ? `${plural(left, 'record')} waiting for a worker.` : 'Every record has a worker.'}`);
      },
      finish(s, w, api) {
        const o = s.workers[w], key = keyOf(o);
        const earlier = unfinished(s).filter(x => x < o && keyOf(x) === key);
        s.state[o] = 'done';
        s.workers[w] = null;
        if (s.ever[o]) s.repeats++;
        s.ever[o] = true;
        dispatch(s);
        const before = s.committed;
        s.committed = Math.max(before, target(s));
        const gap = safe(s) <= o;
        if (gap) api.done('gap');
        if (earlier.length) {
          s.overtook = true;
          return api.say(`Offset ${o} finished before offset ${earlier[0]}, and both belong to ${key}. If they were "paid" and "created", your database just went backwards. ${s.rule === 'safe' ? `The commit waits at ${s.committed}.` : `The commit jumped to ${s.committed} as well.`}`, 'bad');
        }
        if (gap && s.rule === 'safe') return api.say(`Offset ${o} is done, but ${safe(s)} isn't. The commit stays at ${s.committed}, because committing ${o + 1} would also claim offset ${safe(s)}.`);
        if (gap) return api.say(`Committed ${s.committed}, although offset ${safe(s)} is still unfinished. Crash now and it's gone.`, 'bad');
        api.say(s.committed > before ? `Everything below ${s.committed} is finished, so ${s.committed} is committed.` : `Offset ${o} is done.`);
      },
      pause(s, _, api) {
        if (s.paused) {
          if (unfinished(s).length > FULL / 2) return api.say('Still more than half full. Resuming now would fill it again straight away. Finish some records first.', 'bad');
          s.paused = false;
          if (s.polledPaused) api.done('pause');
          s.polledPaused = false;
          return api.say('Resumed. Pausing when full and resuming at half stops the consumer from switching on every record.', 'good');
        }
        if (unfinished(s).length < FULL) return api.say('There is still room, so there is nothing to pause for. Poll until six records are unfinished.');
        s.paused = true;
        api.say('Paused. The consumer keeps the partition but fetches nothing from it. Poll now to see the difference.');
      },
      crash(s, _, api) {
        const lost = unfinished(s).filter(o => o < s.committed);
        const again = Object.keys(s.state).filter(o => s.state[o] === 'done' && o >= s.committed).length;
        s.lost.push(...lost.filter(o => !s.ever[o]));
        for (const o of Object.keys(s.state)) if (o >= s.committed) delete s.state[o]; else s.state[o] = 'done';
        s.workers = [null, null, null];
        s.pos = s.base = s.committed;
        s.paused = s.polledPaused = false;
        if (lost.length) s.crashes.lost = true;
        else if (again) s.crashes.repeat = true;
        if (s.crashes.lost && s.crashes.repeat) api.done('crash');
        if (lost.length) return api.say(`Restarted at ${s.committed}. ${lost.length === 1 ? `Offset ${lost[0]} was` : `Offsets ${lost.join(' and ')} were`} never finished and nobody will read ${lost.length === 1 ? 'it' : 'them'} again. No error, no log line.`, 'bad');
        if (again) return api.say(`Restarted at ${s.committed}. ${plural(again, 'finished record')} will run a second time, but nothing is lost. An idempotent handler makes that harmless.`, 'good');
        api.say(`Restarted at ${s.committed}. There was no gap, so nothing is lost and no finished record runs again. Finish a later record first, then crash.`);
      },
    },
  },

  body: `<h2>Choosing a threading model</h2>
    <ul class="points">
      <li><b>Start with one consumer per thread.</b> The order per partition is free and commits are simple. Add partitions and members until it's fast enough. This is also what Spring's <code>concurrency</code> does.</li>
      <li><b>Add workers when the work waits.</b> If each record spends 200 ms on an HTTP call, one thread handles 5 a second. Workers let 24 partitions carry hundreds of calls at once.</li>
      <li><b>Batch before you thread.</b> One bulk insert for 500 records often beats 500 parallel inserts, and it keeps the order.</li>
    </ul>
    <p><b>Virtual threads</b> make workers cheap, so you no longer size a pool. They don't make your database faster: hundreds of them still queue for the same 20 connections. Put the limit where the scarce thing is, with a semaphore or the connection pool. They also don't help CPU-heavy work.</p>
    <h2>Shutting down in Kubernetes</h2>
    <p>On every deploy Kubernetes sends SIGTERM, waits <code>terminationGracePeriodSeconds</code> (30 by default) and then kills the process. A clean exit goes like this:</p>
    <ol class="points">
      <li>The shutdown hook calls <code>wakeup()</code>, so <code>poll()</code> throws and the loop ends.</li>
      <li>Running work gets a time limit, shorter than the grace period.</li>
      <li>The finished offsets are committed.</li>
      <li><code>close()</code> leaves the group, so the partitions move at once instead of after the 45 second session timeout.</li>
    </ol>
    <p>Skip it and every deploy repeats some work and stops some partitions. The hook must also <b>wait</b> for the poll thread, because the JVM exits as soon as the hooks return.</p>
    <h2>Testing</h2>
    <ul class="points">
      <li><b>The handler:</b> plain unit tests. Keep Kafka classes out of your business code and most tests need nothing else.</li>
      <li><b>The loop:</b> <code>MockConsumer</code> and <code>MockProducer</code> ship with <code>kafka-clients</code>. You add records, trigger a rebalance or make a send fail with <code>errorNext()</code>, then check what was committed.</li>
      <li><b>The configuration:</b> a real broker with Testcontainers. Mocks can't tell you that a serializer, a transaction or an ACL is wrong. Test the unhappy paths: kill the consumer halfway, send a poison pill, deliver a record twice.</li>
    </ul>
    <h2>What to put on a dashboard</h2>
    <ul class="points">
      <li><b>Lag per partition</b>, and the age of the oldest unprocessed record. People understand "four minutes behind" better than "81,000 records".</li>
      <li><code>time-between-poll-max</code> against <code>max.poll.interval.ms</code>: it warns you before the consumer gets thrown out.</li>
      <li><code>rebalance-latency-max</code> and <code>failed-rebalance-total</code>, plus your own numbers for handler time, retries and dead letters.</li>
      <li><b>For the producer:</b> <code>record-error-rate</code>, <code>record-retry-rate</code>, <code>request-latency-avg</code> and <code>buffer-available-bytes</code>.</li>
    </ul>`,

  java: [
    { text: 'The heart of a parallel consumer. Each key has a chain, so its records run one after another. An offset leaves the set only after success:', snippet: 'parallel-offsets' },
    { text: 'The poll thread never waits for work. It pauses full partitions and commits what is safe:', snippet: 'parallel-loop' },
    { text: 'When partitions move away, finish what is running and commit it. If they are already lost, commit nothing:', snippet: 'parallel-handover' },
    { text: '<b>The Spring version.</b> The container owns the poll loop, the commits and the shutdown:', snippet: 'spring-yaml' },
    { text: 'The listener only holds the work. Throwing an exception means "not done":', snippet: 'spring-listener' },
    { text: 'Retries that keep the order. The partition waits, then the record goes to a dead letter topic:', snippet: 'spring-errors' },
    { text: 'Retries that don\'t block. The record moves to retry topics and loses its place in the order:', snippet: 'spring-retry-topic' },
  ],

  settings: [
    ['max.poll.interval.ms', 'default 5 minutes', 'The longest allowed time between two polls. If your worst batch needs longer, lower <code>max.poll.records</code> or move the work to other threads before you raise this. A higher value also means that a stuck consumer is noticed later.'],
    ['max.poll.records', 'default 500', 'How many records one poll hands you. It doesn\'t change how much is fetched over the network. 500 records at 1 second each is over 8 minutes, which is already too long.'],
    ['enable.auto.commit', 'default true', 'Turn it off as soon as other threads do the work. Auto-commit covers everything <code>poll()</code> returned, finished or not. Spring turns it off for you unless you set it yourself.'],
    ['spring.kafka.listener.ack-mode', 'default batch', '<code>record</code> commits after each record: fewer repeats, more commits. <code>batch</code> commits after everything from one poll. With <code>manual</code> you call <code>acknowledge()</code>, and if other threads do that, set <code>asyncAcks</code> on the container so that commits wait for gaps.'],
    ['spring.kafka.listener.concurrency', 'default 1', 'Consumers per application instance. Instances × concurrency should not be higher than the number of partitions, because the rest sit idle.'],
    ['group.instance.id', 'not set by default', 'Static membership. With a stable name per pod, such as a StatefulSet pod name, a quick restart doesn\'t trigger a rebalance.'],
  ],

  edges: [
    ['You have 12 partitions and 12 consumers, and lag still grows. What do you do?', '<p>First find out what the time is spent on. If the handler waits for I/O, batch the calls or add workers per consumer. If it uses CPU, you need more partitions and more machines. If one partition holds most of the lag, the key is skewed and neither helps.</p><p>Also check the other side: a slow database gets slower when you add consumers.</p>'],
    ['Why not commit from the worker threads?', '<p><code>commitSync()</code> from another thread throws, because the consumer belongs to the poll thread. Even without that rule it would be wrong: a worker knows about its own record, not about the older one that is still running next door. Workers report "done" and the poll thread decides what to commit.</p>'],
    ['One record hangs for an hour in a parallel consumer. What happens?', '<p>The safe offset stays at that record while everything after it finishes. Lag looks as if it\'s growing, the partition eventually pauses, and a crash repeats everything since. So every handler needs a timeout, followed by a retry or a dead letter.</p>'],
    ['Does auto-commit lose records?', '<p>Not in a simple loop. It commits inside <code>poll()</code>, so by then the previous batch is finished. It does lose records once you hand them to another thread or an <code>@Async</code> method: the next poll commits work that hasn\'t happened yet.</p>'],
    ['What does Spring do with a failing record if you configure nothing?', '<p><code>DefaultErrorHandler</code> tries 10 times in total with no delay, writes the error to the log and <b>moves on</b>. The record is skipped. In production, define a back-off and a <code>DeadLetterPublishingRecoverer</code>.</p><p>A bad payload fails earlier, inside <code>poll()</code>, before your listener sees it. Wrap your deserializer in <code>ErrorHandlingDeserializer</code>, or the consumer meets the same record forever.</p>'],
    ['Which other Spring Kafka traps are worth knowing?', '<ul class="points"><li>The <code>id</code> of a <code>@KafkaListener</code> replaces the configured <code>group.id</code> by default. Rename the id and you have a new group with no committed offsets.</li><li>Dead letters go to the <b>same partition number</b> of the <code>-dlt</code> topic. Give it as many partitions as the source, otherwise Spring logs a warning and lets the producer choose.</li><li><code>@RetryableTopic</code> gives up ordering. Don\'t put it on a listener where order matters.</li><li><code>@Transactional</code> on the database doesn\'t include Kafka. See the outbox chapter.</li></ul>'],
    ['Should the liveness probe fail when lag is high?', '<p>No. Kubernetes would restart healthy pods, each restart causes a rebalance, and the lag gets worse. Alert on lag. Let liveness check that the poll thread is still running, for example with <code>last-poll-seconds-ago</code>. Readiness doesn\'t stop a consumer either: it controls traffic through a Service and the pace of a rollout.</p>'],
    ['Are virtual threads safe with the Kafka clients?', '<p>Yes for workers. On Java 21 to 23, a virtual thread that blocks inside a <code>synchronized</code> block also blocks its carrier thread. Java 24 removed most of that. Spring Boot can run listener containers on virtual threads as well, but a container has few threads, so you gain little there. The gain is in the workers.</p>'],
  ],

  quiz: [
    { q: 'Offsets 10, 11 and 13 are finished. 12 is still running. What do you commit?', options: ['14, the newest finished plus one', '12', '13', 'Nothing until 12 is done'], answer: 1, why: 'Committing 12 says that everything below 12 is finished and 12 is the next one to read. After a crash 13 runs again, but nothing is lost.', hint: 'A committed offset is the next record to read, and it speaks for everything before it.' },
    { q: 'Your worker queue is full. What should the poll thread do?', options: ['Block until there is room', 'Stop polling and raise max.poll.interval.ms', 'Pause the partitions and keep polling', 'Drop the oldest record'], answer: 2, why: 'A paused consumer fetches nothing but stays in the group. Blocking works only until the poll interval runs out, and then you get a rebalance as well.', hint: 'Which call tells Kafka that you are still making progress?' },
    { q: 'Orders must be handled in sequence per customer. You use worker threads. What do you need?', options: ['One partition', 'Records with the same key handled one after another', 'A single worker', 'read_committed'], answer: 1, why: 'Order matters only within a key, so different customers can run in parallel. That also needs the customer id as the record key, so all of a customer\'s records are in one partition.', hint: 'Two customers don\'t depend on each other.' },
    { q: 'A deploy sends SIGTERM, and your service calls System.exit() without closing the consumer. What do others in the group see?', options: ['Nothing, the partitions move at once', 'The partitions stand still until the session timeout', 'The whole group restarts', 'The committed offsets are deleted'], answer: 1, why: 'Without a leave request, the group waits for heartbeats that never come: 45 seconds by default. close() avoids that.', hint: 'How would the group know that the member is gone?' },
    { q: 'With Spring\'s default error handling, a record fails every time. What happens in the end?', options: ['The application stops', 'The partition is blocked forever', 'After 10 attempts it is logged and skipped', 'It goes to a dead letter topic'], answer: 2, why: 'The default recoverer only writes to the log. A dead letter topic needs a DeadLetterPublishingRecoverer, or @RetryableTopic.', hint: 'The default avoids a blocked partition, but not in the way you would want for payments.' },
  ],
};
