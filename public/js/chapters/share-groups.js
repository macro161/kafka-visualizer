import { btn, card, seg, stats, tape } from '../core.js';

const LIMIT = 5;
const worker = c => ({ c, job: null, down: false });
const available = s => s.jobs.findIndex(j => j.state === 'ready');

export default {
  id: 'share-groups',
  title: 'Share groups: Kafka as a queue',
  blurb: 'Many workers on one partition, with a separate acknowledgement for each record.',
  lead: 'A consumer group gives each partition to one member. A share group lets any number of workers take records from the same partition, one by one, the way a queue does.',
  intro: `<p>In a consumer group, more members than partitions means idle members, and one slow record delays everything behind it. That is the price of order.</p>
    <p>For independent jobs such as resizing images or sending emails you don’t need order. A <b>share group</b> gives it up and gets three things back: more workers than partitions, an answer per record, and a count of how often each record was delivered. Share groups have been ready for production since Kafka 4.2.</p>`,

  lab: {
    title: 'Three workers, one partition',
    hint: 'Choose a worker, let it fetch a job, then answer for that job. The number under each job is how many times it was delivered.',
    start: 'All jobs are available. Worker 1 is selected.',
    tasks: [
      ['three', 'Have all three workers hold a job from the same partition at once.'],
      ['release', 'Release a job and have it delivered a second time.'],
      ['crash', 'Crash a worker that holds a job, then get that job accepted by another worker.'],
      ['limit', 'Release the same job until Kafka gives up on it.'],
    ],
    init: () => ({ w: '0', workers: [worker(0), worker(1), worker(3)],
      jobs: Array.from({ length: 6 }, (_, i) => ({ o: i, state: 'ready', n: 0, crashed: null })) }),
    view(s) {
      const start = s.jobs.findIndex(j => j.state === 'ready' || j.state === 'held');
      return tape('P0', s.jobs.map(j => ({
        o: j.n ? `×${j.n}` : '–', t: j.o, c: j.state === 'held' ? s.workers[j.by].c : 7,
        cls: { ready: '', held: 'wait', done: 'dim', dropped: 'gone' }[j.state],
        ptr: j.state === 'held' ? [{ t: `W${j.by + 1}`, c: s.workers[j.by].c }] : j.o === start ? [{ t: 'start', c: 7 }] : [],
      }))) + `<div class="cards" style="grid-template-columns:repeat(3,minmax(0,1fr))">${s.workers.map((w, i) => card(`W${i + 1}`, w.down ? 'Crashed, lock still on' : w.job === null ? 'No job' : `Holds job ${w.job}`,
        { c: w.c, cls: w.down ? 'alert' : String(i) === s.w ? 'good' : '' })).join('')}</div>`
        + stats([[s.jobs.filter(j => j.state === 'done').length, 'accepted'], [s.jobs.filter(j => j.state === 'dropped').length, 'given up'], [s.jobs.filter(j => j.state === 'held').length, 'locked now']]);
    },
    controls(s) {
      const w = s.workers[s.w], busy = w.job !== null;
      return seg('w', 'Worker', s.workers.map((_, i) => [i, `Worker ${i + 1}`]), s.w)
        + btn('fetch', 'Fetch a job', { off: busy || w.down || available(s) < 0 })
        + btn('answer', 'Accept', { v: 'accept', alt: true, off: !busy || w.down })
        + btn('answer', 'Release', { v: 'release', alt: true, off: !busy || w.down })
        + btn('answer', 'Reject', { v: 'reject', alt: true, off: !busy || w.down })
        + btn('crash', 'Crash worker', { alt: true, off: !busy || w.down })
        + btn('wait', 'Wait 30 seconds', { alt: true, off: !s.workers.some(x => x.job !== null) })
        + btn('reset', 'Start over', { alt: true });
    },
    set(s, name, api) { api.say(`Worker ${+s.w + 1} is selected.`); },
    on: {
      fetch(s, _, api) {
        const i = available(s), j = s.jobs[i], w = s.workers[s.w];
        Object.assign(j, { state: 'held', by: +s.w, n: j.n + 1 });
        w.job = i;
        api.say(`Worker ${+s.w + 1} got job ${i}, delivery ${j.n}. The job is locked for 30 seconds, and other workers skip over it.`);
        if (j.n === 2 && j.released) { api.done('release'); api.say(`Job ${i} is delivered a second time. The worker can see the count with <code>record.deliveryCount()</code>.`, 'good'); }
        if (s.workers.every(x => x.job !== null && !x.down)) {
          api.done('three');
          api.say('Three workers share one partition. In a consumer group two of them would be idle.', 'good');
        }
      },
      answer(s, kind, api) {
        const w = s.workers[s.w], j = s.jobs[w.job], id = w.job;
        w.job = null;
        if (kind === 'accept') {
          j.state = 'done';
          const early = s.jobs.some(x => x.o < id && (x.state === 'ready' || x.state === 'held'));
          api.say(early ? `Job ${id} is done before an earlier one. That’s normal here: a share group doesn’t promise order.` : `Job ${id} is done.`, 'good');
          if (j.crashed !== null && j.crashed !== +s.w) { api.done('crash'); api.say(`Job ${id} survived the crash. Another worker finished it on delivery ${j.n}.`, 'good'); }
        } else if (kind === 'reject') {
          j.state = 'dropped';
          api.say(`Job ${id} was rejected and will never be delivered again. Rejecting doesn’t store it anywhere else, so write it to a topic of your own first if you need it.`, 'bad');
        } else {
          j.released = true;
          free(j);
          if (j.state === 'dropped') {
            api.done('limit');
            api.say(`Delivery ${LIMIT} was the last one. Kafka archives job ${id} so it can’t circle around forever.`, 'bad');
          } else api.say(`Job ${id} is available again after ${j.n} ${j.n === 1 ? 'delivery' : 'deliveries'}. Kafka allows ${LIMIT}.`);
        }
      },
      crash(s, _, api) {
        const w = s.workers[s.w];
        w.down = true;
        s.jobs[w.job].crashed = +s.w;
        api.say(`Worker ${+s.w + 1} died while holding job ${w.job}. Nobody else can take the job until the lock runs out.`, 'bad');
      },
      wait(s, _, api) {
        const freed = [];
        s.workers.forEach(w => {
          if (w.job === null) return;
          freed.push(w.job);
          free(s.jobs[w.job]);
          Object.assign(w, { job: null, down: false });
        });
        api.say(`The locks on ${freed.length > 1 ? 'jobs' : 'job'} ${freed.join(', ')} ran out, and any worker can fetch ${freed.length > 1 ? 'them' : 'it'} now. A healthy but slow worker loses its job the same way, unless it renews the lock.`);
      },
    },
  },

  body: `<h2>What happens in the broker</h2>
    <ul class="points">
      <li><b>The broker tracks each record.</b> Instead of one committed offset, it keeps a state for every record in a moving window: available, acquired, acknowledged or archived.</li>
      <li><b>The start of the window moves only over finished records.</b> A job that stays open holds the start back, but the workers keep going behind it, up to a limit of 2,000 locked records per partition by default.</li>
      <li><b>The state is replicated.</b> It lives in an internal topic called <code>__share_group_state</code>, so a broker failure doesn’t forget who had what.</li>
    </ul>
    <h2 style="margin-top:36px">Four answers a worker can give</h2>
    <ul class="points">
      <li><b>ACCEPT</b>: done.</li>
      <li><b>RELEASE</b>: not now, give it to someone.</li>
      <li><b>REJECT</b>: this one is broken, never deliver it again.</li>
      <li><b>RENEW</b>: still working on it, extend my lock. New in Kafka 4.2.</li>
    </ul>
    <h2 style="margin-top:36px">Consumer group or share group?</h2>
    <p>Use a <b>consumer group</b> when order per key matters, when you keep state per key, or when you need exactly-once pipelines. Use a <b>share group</b> when each record is a separate job, processing times vary a lot, or you want to add workers without adding partitions. Both can read the same topic at the same time.</p>`,

  java: [
    { text: 'The class is <code>KafkaShareConsumer</code>. In explicit mode you must answer for every record before the next <code>poll()</code>:', snippet: 'share-loop' },
  ],

  settings: [
    ['share.acknowledgement.mode', 'client, default implicit', 'With <code>implicit</code>, the next <code>poll()</code> accepts everything from the previous one. Use <code>explicit</code> to release or reject single records.'],
    ['share.acquire.mode', 'client, default batch_optimized', 'By default a poll may return more than <code>max.poll.records</code>, because whole batches are cheaper. Use <code>record_limit</code> when jobs are slow and you don’t want to lock more than you can finish.'],
    ['share.auto.offset.reset', 'group, default latest', 'Where a new share group starts. It’s a setting of the group, not of the client, so you set it with <code>kafka-configs.sh --entity-type groups</code>.'],
    ['share.record.lock.duration.ms', 'group, default 30 seconds', 'How long a worker may hold a record. Set it above your slowest normal job. The broker allows 15 to 60 seconds unless you raise its limit. Use RENEW for longer jobs.'],
    ['share.delivery.count.limit', 'group, default 5', 'How many deliveries before Kafka gives up on a record. New as a group setting in 4.3. Before that it was only a broker setting, <code>group.share.delivery.count.limit</code>.'],
    ['share.isolation.level', 'group, default read_uncommitted', 'Set it to <code>read_committed</code> if a transactional producer writes to the topic.'],
  ],

  edges: [
    ['Do share groups replace consumer groups?', '<p>No. They give up order, and there is no equivalent of committing offsets inside a producer transaction, so delivery is at-least-once. Streams of events about the same thing still belong in consumer groups.</p>'],
    ['Two workers process the same job. How?', '<p>The first one was slower than the lock. The lock ran out, the job was delivered again, and both finished it. Jobs must be safe to run twice, exactly as with at-least-once consumers.</p>'],
    ['Where do records go after the delivery limit?', '<p>They’re archived: still in the log until retention removes them, but this group never gets them again. In 4.3 Kafka doesn’t copy them to a dead letter topic for you. Check <code>deliveryCount()</code> in your code and park the record yourself on the last try.</p>'],
    ['Do I still need many partitions?', '<p>Fewer, because partitions no longer limit the number of workers. You still need enough for the write rate and to spread load over the brokers.</p>'],
    ['How do I see the lag of a share group?', '<p>With <code>kafka-share-groups.sh --describe --group my-group</code>. Remember that several records can be open in the middle of the log, so one offset per partition doesn’t tell the whole story.</p>'],
    ['A job takes two minutes. The lock lasts 30 seconds. What are your options?', '<p>Renew the lock from the worker while it runs (<code>AcknowledgeType.RENEW</code>), or raise <code>share.record.lock.duration.ms</code>, which is capped at 60 seconds until an administrator raises the broker’s limit. A long lock makes recovery slow, because a crashed worker’s jobs wait that long. For work of many minutes, store the job in a database and use Kafka only to announce it.</p>'],
    ['Throughput dropped when you switched to explicit acknowledgement. Why?', '<p>The broker keeps a state per record and stores it in batches of neighbouring offsets with the same state. If every second record has a different answer, the ranges fall apart and there’s more to store. Fetching few records at a time adds round trips. Accept whole batches when you can, and use single answers only for failures.</p>'],
    ['One job never finishes. How far does the damage reach?', '<p>The window can’t move past it, but workers keep taking records behind it. The limit is 2,000 locked records per partition by default. After 5 deliveries the job is archived and the window moves on. In a consumer group the same job would stop its partition until you step in, which is the strongest argument for share groups here.</p>'],
    ['How would you move a RabbitMQ work queue to a share group?', '<p>Check what you use first: priorities, per-message delays and routing rules have no direct equivalent. Jobs must be safe to repeat, as before. Set <code>share.auto.offset.reset=earliest</code> before the first start, or jobs sent before the group exists are skipped. Write to both for a while, let the old queue run empty, and watch <code>deliveryCount()</code> to find jobs that need too many tries.</p>'],
  ],

  quiz: [
    { q: 'A topic has 2 partitions. How many workers of one share group can be busy at once?', options: ['One', 'Two at most', 'More than two'], answer: 2, why: 'Workers share partitions record by record, so partitions don’t cap the number of workers.', hint: 'The simulation had one partition and three busy workers.' },
    { q: 'A worker crashes while it holds a record. What happens to the record?', options: ['It’s lost', 'It becomes available again when the lock runs out', 'The whole partition is replayed'], answer: 1, why: 'The lock lasts 30 seconds by default. After that, any worker can get the record.', hint: 'You tried this with "Wait 30 seconds".' },
    { q: 'You need events of one order handled strictly in sequence. Which group type?', options: ['Consumer group, keyed by order', 'Share group with one worker', 'Either one works'], answer: 0, why: 'A released record comes back after later ones, so even one worker doesn’t give a share group strict order.', hint: 'What did the share group give up?' },
  ],
};

/** Back to the pool, or archived once the deliveries are used up. */
function free(job) {
  job.state = job.n >= LIMIT ? 'dropped' : 'ready';
}
