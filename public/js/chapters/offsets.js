import { btn, seg, stats, tape, tapes } from '../core.js';

const N = 4;
const fresh = () => ({ committed: 0, pos: 0, cur: null, phase: 0, up: true, emails: Array(N).fill(0), skipped: 0 });
const letter = o => String.fromCharCode(65 + o);
const lost = s => s.emails.map((n, o) => o).filter(o => !s.emails[o] && o < s.committed && o !== s.cur);

function handle(s, api) {
  const o = s.cur;
  if (s.idem && s.emails[o]) {
    s.skipped++;
    api.done('idem');
    return api.say(`Offset ${o} arrived again, but the handler looked up order ${letter(o)}, saw it was done and <b>skipped it</b>. The customer got one email.`, 'good');
  }
  s.emails[o]++;
  if (s.emails[o] > 1) {
    api.done('twice');
    return api.say(`Order ${letter(o)} was processed again, and the customer got a <b>second email</b>. This is at-least-once delivery.`, 'bad');
  }
  api.say(`Processed order ${letter(o)}: the email is out.${s.mode === 'after' ? ' The commit has not happened yet.' : ''}`);
}
function commit(s, api) {
  s.committed = s.cur + 1;
  api.say(`Committed offset ${s.committed}, the <b>next</b> one to read.${s.mode === 'before' ? ` Order ${letter(s.cur)} has not been processed yet.` : ''}`);
}

export default {
  id: 'offsets',
  title: 'Commits and crashes',
  blurb: 'Commit early and lose records, or commit late and see some twice.',
  lead: 'A consumer crashes and another takes over. Where does it continue? At the last committed offset, and that small detail decides whether you lose work or repeat it.',
  intro: `<p>There are two numbers per partition. The <b>position</b> is where the running consumer reads next, and it lives in memory. The <b>committed offset</b> is saved in Kafka, and it is all that survives a crash.</p>
    <p>Your code does two things for each record: it processes it, and it commits. A crash can hit between the two, so the order matters.</p>`,

  lab: {
    title: 'Crash at the worst moment',
    hint: 'This consumer sends one email per order. "Saved" marks the committed offset, "next" the position in memory.',
    start: 'Press "Next step" to call poll().',
    tasks: [
      ['twice', 'With "Process first", make an order send two emails.'],
      ['lose', 'With "Commit first", make an order get no email at all.'],
      ['idem', 'Switch on the duplicate check and survive a crash with one email per order.'],
    ],
    init: () => ({ mode: 'after', idem: false, ...fresh() }),
    view(s) {
      const gone = lost(s), marks = o => [
        ...(s.committed === o ? [{ t: 'saved', c: 3 }] : []),
        ...(s.up && s.pos === o ? [{ t: 'next', c: 0 }] : [])];
      return tapes([
        tape('Orders', Array.from({ length: N }, (_, o) => ({ o, t: letter(o), c: 6, cls: o === s.cur ? 'wait' : '', ptr: marks(o) })), { next: N, end: marks(N) }),
        tape('Emails', s.emails.map((n, o) => gone.includes(o) ? { t: 'none', o: 'lost', c: 1, cls: 'bad' }
          : n > 1 ? { t: `${n}×`, o: 'twice', c: 1 } : n ? { t: '1', o: 'ok', c: 2 } : { t: '', o: letter(o), c: 7, cls: 'gone' })),
      ]) + stats([[s.committed, 'committed offset'], [s.emails.filter(n => n > 1).length, 'sent twice'], [gone.length, 'never sent']]);
    },
    controls: s => (s.up
      ? btn('step', 'Next step', { off: s.cur === null && s.pos >= N }) + btn('crash', 'Crash', { alt: true })
      : btn('restart', 'Restart consumer'))
      + btn('again', 'Start over', { alt: true })
      + seg('mode', 'Order in the code', [['after', 'Process first, then commit'], ['before', 'Commit first, then process']], s.mode)
      + seg('idem', 'Check for duplicates before sending', [[false, 'Off'], [true, 'On']], s.idem),
    on: {
      step(s, _, api) {
        if (s.cur === null) {
          s.cur = s.pos++;
          s.phase = 1;
          return api.say(`poll() returned order ${letter(s.cur)} at offset ${s.cur}. Next: ${s.mode === 'after' ? 'process it' : 'commit it'}.`);
        }
        const processNow = (s.phase === 1) === (s.mode === 'after');
        (processNow ? handle : commit)(s, api);
        if (s.phase === 2) s.cur = null; else s.phase = 2;
      },
      crash(s, _, api) {
        s.up = false;
        s.cur = null;
        s.phase = 0;
        api.say(`The consumer is gone, and so is its position. What is left in Kafka is the committed offset, ${s.committed}.`, 'bad');
      },
      restart(s, _, api) {
        s.up = true;
        s.pos = s.committed;
        const gone = lost(s);
        if (gone.length) {
          api.done('lose');
          return api.say(`It continues at offset ${s.committed}. Order ${gone.map(letter).join(' and ')} counts as done, but its email never went out. <b>The record is lost</b> to this group. This is at-most-once delivery.`, 'bad');
        }
        const redo = s.emails.findIndex((n, o) => n && o >= s.committed);
        api.say(redo >= 0
          ? `It continues at offset ${s.committed}. Order ${letter(redo)} was already processed, but that was never saved, so <b>it will be read again</b>.`
          : `It continues at offset ${s.committed}. The crash hit at a harmless moment. Try it between processing and committing.`);
      },
      again(s, _, api) { Object.assign(s, fresh()); api.say('Back to offset 0. Press "Next step" to call poll().'); },
    },
    set(s, name, api) {
      if (name === 'mode') {
        Object.assign(s, fresh());
        api.say(s.mode === 'after' ? 'Now the code processes first and commits after. Back to offset 0.' : 'Now the code commits first and processes after. Back to offset 0.');
      } else {
        api.say(s.idem ? 'The handler now remembers which orders it has done, for example in a database table with a unique order ID.' : 'The handler sends an email every time it is called.');
      }
    },
  },

  body: `<h2>The three delivery promises</h2>
    <ul class="points">
      <li><b>At most once.</b> Commit, then process. A crash can lose records. Fine for metrics where a gap doesn't hurt.</li>
      <li><b>At least once.</b> Process, then commit. A crash can repeat records. This is the normal choice, together with a handler that can safely run twice.</li>
      <li><b>Exactly once.</b> Kafka transactions give you this when the result also goes to Kafka. For an email or a payment outside Kafka, you still need a duplicate check.</li>
    </ul>
    <p>The simulation reads one record at a time. A real <code>poll()</code> returns up to 500, so after a crash you may repeat a whole batch, not one record.</p>
    <h2 style="margin:40px 0 14px">Making a handler safe to repeat</h2>
    <ul class="points">
      <li><b>Unique ID.</b> Store the order ID with a unique constraint, in the same database transaction as the result.</li>
      <li><b>Set, don't add.</b> "Set balance to 40" can run twice, "add 10" can't.</li>
      <li><b>Idempotency key.</b> Many payment APIs accept a key and ignore a second call that has the same one.</li>
    </ul>`,

  java: [
    { text: 'At-least-once by hand: finish a partition\'s records, then commit the next offset:', snippet: 'commit-after' },
  ],

  settings: [
    ['enable.auto.commit', 'default true', 'Commits in the background of <code>poll()</code>. Convenient and usually at-least-once. Turn it off when you want to decide the moment yourself.'],
    ['auto.commit.interval.ms', 'default 5000', 'With auto-commit, up to 5 seconds of work can be repeated after a crash.'],
    ['max.poll.records', 'default 500', 'Smaller batches mean less repeated work and more frequent commits.'],
    ['offsets.retention.minutes', 'broker, default 7 days', 'Once a group has no members left, its offsets are kept this long. After that, <code>auto.offset.reset</code> decides where it starts.'],
  ],

  edges: [
    ['Is auto-commit safe?', '<p>If you process everything inside the poll loop, yes: <code>poll()</code> only commits records from earlier calls, which your code has finished. It becomes unsafe when you hand records to other threads and poll again, because then Kafka commits work that may still be running, and a crash loses it.</p>'],
    ['Why commit offset + 1?', '<p>The committed offset means "read this next", not "I finished this". If you commit the offset of the last record itself, it is processed again after every restart.</p>'],
    ['commitSync() or commitAsync()?', '<p><code>commitSync()</code> waits and retries. <code>commitAsync()</code> is faster but doesn\'t retry, because an old commit arriving late could overwrite a newer one. A common pattern is async inside the loop and one sync commit when shutting down.</p>'],
    ['You commit offset 10 while record 7 failed. What happens to 7?', '<p>It is skipped. A commit is one number per partition, so it says everything before it is done. You can\'t commit 8 and 9 and leave 7 open. Retry it, or move it to a dead letter topic before you commit.</p>'],
    ['A service was switched off for two weeks and now processes old or no data. Why?', '<p>Its offsets were deleted after 7 days without members, so <code>auto.offset.reset</code> took over: <code>latest</code> skips what was missed, <code>earliest</code> reads everything still stored. Raise the retention of offsets, or set the position with <code>kafka-consumer-groups.sh --reset-offsets</code> before starting.</p>'],
  ],

  quiz: [
    { q: 'A consumer processed offsets 0 to 9 and committed 5. It crashes. What does the next one read first?', options: ['Offset 5', 'Offset 6', 'Offset 10'], answer: 0, why: 'The committed offset is the next one to read, so 5 to 9 are processed again.', hint: 'Only the committed number survives.' },
    { q: 'Which order of steps can lose a record?', options: ['Process, then commit', 'Commit, then process', 'Neither'], answer: 1, why: 'After the commit, Kafka considers the record done. A crash before processing means nobody handles it.', hint: 'You did this in the second task.' },
    { q: 'You use at-least-once delivery. What does the handler need?', options: ['It must be fast', 'It must be safe to run twice for the same record', 'It must run in a single thread'], answer: 1, why: 'Repeats will happen after crashes and rebalances. An idempotent handler makes them harmless.', hint: 'Remember the second email.' },
  ],
};
