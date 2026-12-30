import { btn, plural, seg, stats, tape, tapes } from '../core.js';

const COLOURS = { A: 0, B: 2, C: 3, D: 5, E: 4 };
const START = ['A1', 'B1', 'C1', 'A2', 'C2', 'B2'];
const BAD = 'C1';
const MODES = [['stop', 'Retry forever'], ['skip', 'Skip it'], ['dlq', 'Dead letters'], ['retry', 'Retry topic']];

const fresh = (mode, cause) => ({
  mode, cause, running: false, log: [...START], pos: 0, attempts: 0, added: 0,
  done: [], skipped: [], dead: [], later: [], laterPos: 0,
});
const rec = (t, o, cls = '') => ({ t, o, c: COLOURS[t[0]], cls });

export default {
  id: 'failures',
  title: 'When a record fails',
  blurb: 'One bad record can stop a whole partition. Four ways to deal with it.',
  lead: 'Sooner or later a consumer meets a record it can’t process. What you do next decides whether you lose data, lose order, or stop completely.',
  intro: `<p>A partition is read in order, and a consumer group stores a single number per partition: the next offset. There is no way to say "everything except offset 2 is done". So a record that keeps failing holds up every record behind it.</p>
    <p>Such a record is called a <b>poison pill</b>. First ask which kind of failure you have:</p>
    <ul class="points">
      <li><b>Permanent:</b> the bytes can’t be parsed, or a rule says no. Trying again gives the same result.</li>
      <li><b>Temporary:</b> a database or service is down for a moment. Trying again later will probably work.</li>
    </ul>`,

  lab: {
    title: 'One record goes wrong',
    hint: 'C1 fails. The letter is the order, the number is the step, so C1 must come before C2.',
    start: 'Pick a strategy and start the consumer.',
    tasks: [
      ['block', 'Let a broken record block the partition until the lag reaches 6.'],
      ['dlq', 'Use dead letters to park the broken record and finish all the others.'],
      ['order', 'Use a retry topic for a temporary failure and watch C finish out of order.'],
    ],
    init: () => fresh('stop', 'broken'),
    view: s => tapes([
      topicTape(s),
      ...(s.mode === 'retry' ? [tape('Retry topic', s.later.map((t, i) => rec(t, i, i < s.laterPos ? 'dim' : 'wait')), { end: true })] : []),
      ...(s.mode === 'dlq' || s.mode === 'retry' ? [tape('Dead letters', s.dead.map((t, i) => rec(t, i, 'bad')), { end: true })] : []),
      tape('Finished', s.done.map(t => rec(t, '', 'ok')), { end: true }),
    ]) + stats([[s.log.length - s.pos, 'lag'], [s.attempts, 'failed tries on this record'], [s.skipped.length, 'thrown away']]),
    controls: s => seg('mode', 'When a record fails', MODES, s.mode)
      + seg('cause', 'Why C1 fails', [['broken', 'Permanent: can’t be parsed'], ['down', 'Temporary: service is down']], s.cause)
      + btn('toggle', s.running ? 'Stop consumer' : 'Start consumer', { off: finished(s) })
      + btn('again', 'Start over', { alt: true }),
    set(s, name, api) {
      Object.assign(s, fresh(s.mode, s.cause));
      api.say({
        stop: 'The consumer will try the same record until it works.',
        skip: 'The consumer will log the error, commit and move on.',
        dlq: 'Three tries, then the record goes to a second topic, and the consumer moves on.',
        retry: 'The record goes to a retry topic straight away. A second consumer tries it later.',
      }[s.mode]);
    },
    on: {
      toggle(s, _, api) { s.running = !s.running; if (s.running) api.say('Reading from offset ' + s.pos + '.'); },
      again(s, _, api) { Object.assign(s, fresh(s.mode, s.cause)); api.say('Back at offset 0.'); },
    },
    every: [750, (s, api) => {
      if (!s.running) return;
      if (s.pos === s.log.length) return retryTick(s, api);
      const t = s.log[s.pos];
      const fails = t === BAD && (s.cause === 'broken' || s.attempts < 2);
      if (!fails) {
        const tries = s.attempts;
        s.done.push(t); s.pos++; s.attempts = 0;
        api.say(tries ? `Try ${tries + 1} worked. The service was back, so a short retry was enough.` : `${t} processed.`, tries ? 'good' : '');
        if (finished(s)) finish(s, api);
        return;
      }
      s.attempts++;
      if (s.mode === 'skip') {
        s.skipped.push(t); s.pos++; s.attempts = 0;
        return api.say(`${t} failed and was skipped. The partition keeps moving, and that record’s work never happens.`, 'bad');
      }
      if (s.mode === 'retry') {
        s.later.push(t); s.pos++; s.attempts = 0;
        return api.say(`${t} failed and moved to the retry topic. C2 is next in line, although C1 isn’t finished.`);
      }
      if (s.mode === 'dlq' && s.attempts === 3) {
        s.dead.push(t); s.pos++; s.attempts = 0;
        return api.say(`${t} failed three times. It’s in the dead letter topic with the error attached, and the partition moves again.`, 'good');
      }
      if (s.mode === 'stop' && s.attempts % 2 === 0) s.log.push('DEAB'[s.added % 4] + (3 + (s.added++ >> 2)));
      const lag = s.log.length - s.pos;
      api.say(`${t} failed, try ${s.attempts}. ${s.mode === 'stop' ? `New records keep arriving behind it: lag is ${lag}.` : 'Waiting a little before the next try.'}`, 'bad');
      if (s.mode === 'stop' && s.cause === 'broken' && lag >= 6) {
        api.done('block');
        api.say(`Lag is ${lag} and growing. ${plural(lag - 1, 'healthy record')} wait behind one broken record.`, 'bad');
      }
      if (lag >= 14) s.running = false;
    }],
  },

  body: `<h2>Choosing a strategy</h2>
    <ul class="points">
      <li><b>Retry in place</b> keeps the order and suits short outages. If the database is down, every record would fail, so waiting is right and a dead letter topic would only fill up.</li>
      <li><b>Dead letter topic (DLQ)</b> suits records that will never work. Someone has to watch it, fix the cause and replay it. A dead letter topic that nobody reads is a slow way to lose data.</li>
      <li><b>Retry topics</b> suit slow, independent work. You give up the order between the parked record and later ones with the same key.</li>
      <li><b>Skipping</b> is fine only when losing a record is fine, such as a metrics sample. Count what you skip.</li>
    </ul>
    <p>If order matters <i>and</i> you can’t block, park by key: once a key has a record in the retry topic, send its later records there too. It needs a place to remember which keys are parked, so do it only when you must.</p>`,

  java: [
    { text: 'A few tries with a growing pause, then the dead letter topic. The original is committed only after the dead letter is safely stored:', snippet: 'dead-letter' },
  ],

  settings: [
    ['max.poll.interval.ms', 'default 5 minutes', 'The longest allowed time between two <code>poll()</code> calls. Retries with sleeps count towards it. Go over, and the consumer is removed from the group and its partitions move to someone else, who meets the same bad record.'],
    ['max.poll.records', 'default 500', 'Fewer records per poll means less work between polls, so there is more time left for retries.'],
    ['key.deserializer, value.deserializer', 'required', 'If the deserializer throws, <code>poll()</code> itself fails and you never get a record to park. Read raw bytes and parse in your own code, or use a wrapper such as Spring Kafka’s <code>ErrorHandlingDeserializer</code>.'],
    ['errors.tolerance', 'Kafka Connect, default none', 'In Connect a dead letter queue is configuration, for sink connectors: set this to <code>all</code> and name a topic in <code>errors.deadletterqueue.topic.name</code>.'],
  ],

  edges: [
    ['The dead letter write fails too. Now what?', '<p>Don’t commit. Stop the consumer, or keep trying the dead letter write. If you commit first and write the dead letter second, a crash in between loses the record. The order is always: dead letter confirmed, then commit.</p>'],
    ['A record fails inside poll() and the consumer is stuck. Why?', '<p>The deserializer threw. The position doesn’t move past the bad record, so the next <code>poll()</code> fails the same way. The exception is a <code>RecordDeserializationException</code>, which carries the partition and offset, so you can <code>seek()</code> to the offset after it. Reading bytes avoids the problem.</p>'],
    ['How long can I sleep between retries?', '<p>All the work and pauses for one poll must fit inside <code>max.poll.interval.ms</code>. For longer waits, call <code>pause()</code> on the partition and keep calling <code>poll()</code>. That returns nothing for paused partitions but shows the group you’re alive.</p>'],
    ['What do you put in a dead letter record?', '<p>The original key and value, byte for byte, and headers with the source topic, partition, offset, error and time. That is enough to find the cause and to replay the record later.</p>'],
    ['Can the dead letter topic get duplicates?', '<p>Yes. If the consumer crashes after writing the dead letter and before committing, it processes the record again and parks it again. Use topic, partition and offset from the headers to spot repeats, or write the dead letter and the offset in one transaction.</p>'],
    ['Retry topics: how do you build the delay?', '<p>Kafka has no delayed delivery. The usual design is one topic per delay, such as <code>orders.retry.1m</code> and <code>orders.retry.10m</code>. The consumer looks at the record’s timestamp, pauses the partition until the time has come, and keeps polling. One topic per delay matters: with mixed delays, a 10-minute record blocks a 1-minute record behind it.</p><p><b>Trade-off:</b> more topics to watch, and every step adds a write and a chance of duplicates. Spring Kafka can create this setup with <code>@RetryableTopic</code>.</p>'],
    ['How do you replay a dead letter topic safely?', '<p>Fix the cause first, then try one record. Send records back with a header that counts replays, so they can’t circle for ever. Decide what happens when a newer record of the same key was already processed: compare a version or timestamp, and drop the older one. Send them to a topic that only your group reads. If you put them back into the original topic, every other group gets them a second time.</p>'],
    ['A dependency is down and 200,000 records land in the dead letter topic. What went wrong?', '<p>The consumer treated a temporary failure as a permanent one. Tell them apart by exception type: parsing and validation errors go to dead letters at once, timeouts and connection errors stop the partition and wait. Add a circuit breaker: if many records in a row fail for the same reason, the problem isn’t the records.</p>'],
    ['You poll 500 records and number 300 fails. What do you commit?', '<p>Commit up to and including the 299 that worked, by partition, then handle the failure. If you commit nothing, the 299 run again. If you call <code>commitSync()</code> without arguments, you commit the position after all 500 and lose the rest when you crash. Keeping track per partition is the part people get wrong.</p>'],
  ],

  quiz: [
    { q: 'The payment database is down for two minutes. Which reaction fits best?', options: ['Send every record to the dead letter topic', 'Pause and keep trying the same record', 'Skip records until the database is back'], answer: 1, why: 'Every record would fail, so none of them is the problem. Waiting keeps order and loses nothing.', hint: 'Is the record broken, or is something else?' },
    { q: 'In which order do you do these for a poison pill?', options: ['Write the dead letter and confirm it, then commit the offset', 'Commit the offset, then write the dead letter', 'The order doesn’t matter'], answer: 0, why: 'A crash between the two steps then causes a duplicate dead letter, not a lost record.', hint: 'Imagine a crash between the two steps.' },
    { q: 'What do you give up with a retry topic?', options: ['The records themselves', 'Order between the parked record and later ones with the same key', 'The ability to run several consumers'], answer: 1, why: 'Later records continue while the parked one waits, as C2 did.', hint: 'Look at the Finished row in the simulation.' },
  ],
};

/** A window of the topic that always shows the record the consumer is on. */
function topicTape(s) {
  const size = 4, from = Math.max(0, Math.min(s.pos - 1, s.log.length - size)), rest = s.log.length - from - size;
  const cells = s.log.map((t, i) => ({ ...rec(t, i, i < s.pos ? 'dim' : i === s.pos && s.attempts ? 'bad' : ''),
    ptr: i === s.pos ? [{ t: 'Consumer', c: 7 }] : [] })).slice(from, from + size);
  if (rest > 0) cells.push({ t: `+${rest}`, c: 6 });
  return tape('Topic', cells, rest > 0 ? {} : { next: s.log.length, end: s.pos === s.log.length ? [{ t: 'Consumer', c: 7 }] : true });
}

function finished(s) {
  return s.pos === s.log.length && s.laterPos === s.later.length;
}

function finish(s, api) {
  s.running = false;
  if (s.mode === 'dlq' && s.dead.length) {
    api.done('dlq');
    api.say(`Lag is 0. ${s.done.length} records are done and one is parked for a person to look at.`, 'good');
  } else if (s.skipped.length) {
    api.say('Lag is 0 and the dashboards look healthy, but C1 is gone for good.', 'bad');
  } else if (!s.dead.length && !s.later.length) {
    api.say('Everything is processed, in order.', 'good');
  }
}

/** The second consumer, which works through the retry topic. */
function retryTick(s, api) {
  if (s.laterPos === s.later.length) return finish(s, api);
  const t = s.later[s.laterPos++];
  s.running = false;
  if (s.cause === 'broken') {
    s.dead.push(t);
    return api.say(`${t} failed in the retry topic as well. Waiting can’t fix a broken record, so it ends up in dead letters.`, 'bad');
  }
  s.done.push(t);
  api.done('order');
  api.say('C1 worked this time, but C2 was finished before it. If C1 is "created" and C2 is "cancelled", you may have just revived a cancelled order.', 'bad');
}
