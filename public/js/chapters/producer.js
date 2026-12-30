import { slider, stats } from '../core.js';
import { batching } from '../kafka.js';

const calc = s => batching({ rate: s.rate, recordKb: 1, lingerMs: s.linger, batchKb: s.batch });
const ms = v => (v < 10 ? Math.round(v * 10) / 10 : Math.round(v));
const nice = v => (v < 10 ? Math.round(v * 10) / 10 : Math.round(v)).toLocaleString('en');

const css = `<style>
.pr-batch{background:var(--tape);color:var(--ink);border-radius:6px;padding:12px}
.pr-batch p{display:flex;flex-wrap:wrap;justify-content:space-between;gap:2px 12px;margin:0 0 8px;font-size:15px;font-weight:700;max-width:none}
.pr-batch p span{font-weight:400;color:var(--soft)}
.pr-grid{display:grid;grid-template-columns:repeat(16,minmax(0,1fr));gap:3px}
.pr-grid i{aspect-ratio:1;border-radius:2px;border:1px dashed var(--slot)}
.pr-grid i.on{background:var(--k0);border:0}
.pr-sent{display:flex;align-items:end;gap:4px;height:68px;margin-top:10px;padding:0 0 2px;border-bottom:2px solid var(--stage-ink);overflow:hidden}
.pr-sent i{flex:1 1 0;max-width:26px;min-height:4px;background:var(--stage-ink);border-radius:3px 3px 0 0}
.pr-note{margin:6px 0 0;font-size:14px;color:var(--stage-soft)}
</style>`;

export default {
  id: 'producer',
  title: 'Sending in batches',
  blurb: 'Wait a few milliseconds, send far fewer requests.',
  lead: 'send() doesn’t send. It puts the record in a batch in memory, and a background thread ships the batch when it is full or has waited long enough.',
  intro: `<p>Every request has a fixed cost: network headers, a system call, a write on the broker. Sending 1,000 records in 10 requests is much cheaper than in 1,000 requests.</p>
    <p>Two settings decide when a batch leaves. <code>batch.size</code> is how much fits in it, and <code>linger.ms</code> is how long it waits for more records. <b>Whichever limit is reached first wins.</b></p>`,

  lab: {
    title: 'Find the balance between waiting and working',
    hint: 'One partition, 1 KB per record, so one batch is one request. The animation is slowed down. The numbers are for real time.',
    start: 'These are the defaults since Kafka 4.0: wait up to 5 ms, or until 16 KB is full.',
    tasks: [
      ['zero', 'At 1,000 records a second, set the wait to 0 ms and look at the requests.'],
      ['few', 'Still at 1,000 a second, get below 100 requests a second.'],
      ['full', 'Make batches fill up before the wait is over.'],
      ['both', 'At 10,000 a second, get below 200 requests with at most 10 ms of waiting.'],
    ],
    init: () => ({ rate: 1000, linger: 5, batch: 16, step: 0, sent: [] }),
    view(s) {
      const b = calc(s), filled = Math.min(b.records, Math.ceil(b.records * s.step / 4));
      return `${css}<div class="pr-batch"><p>Batch being filled <span>${filled} of ${b.maxRecords} fit</span></p>
        <div class="pr-grid">${Array.from({ length: b.maxRecords }, (_, i) => `<i class="${i < filled ? 'on' : ''}"></i>`).join('')}</div></div>
        <div class="pr-sent" aria-hidden="true">${s.sent.map(n => `<i style="height:${Math.max(6, Math.sqrt(n / 64) * 100)}%"></i>`).join('')}</div>
        <p class="pr-note">Requests sent. A taller bar carries more records.</p>`
        + stats([[nice(b.requests), 'requests per second'], [b.records, 'records per request'], [`${ms(b.waitMs)} ms`, 'longest wait in the batch']]);
    },
    controls: s => slider('rate', 'Records per second', [100, 1000, 10000], s.rate, v => v.toLocaleString('en'))
      + slider('linger', 'linger.ms', [0, 5, 10, 20, 50, 100], s.linger, v => `${v} ms`)
      + slider('batch', 'batch.size', [4, 16, 32, 64], s.batch, v => `${v} KB`),
    set(s, name, api) {
      const b = calc(s);
      s.step = 0;
      if (s.rate === 1000 && s.linger === 0) api.done('zero');
      if (s.rate === 1000 && b.requests < 100) api.done('few');
      if (b.full && b.records > 1) api.done('full');
      if (s.rate === 10000 && b.requests < 200 && b.waitMs <= 10) api.done('both');

      if (b.records === 1) {
        api.say(s.linger === 0
          ? `No waiting, so every record travels alone: ${nice(b.requests)} requests a second.`
          : `Only one record arrives within ${s.linger} ms. The wait adds delay here and saves nothing.`, s.linger ? 'bad' : '');
      } else if (b.full) {
        api.say(`The batch is full after ${ms(b.waitMs)} ms, so it leaves before linger.ms ends. <b>batch.size</b> is the limit now. More linger changes nothing, a bigger batch does.`);
      } else {
        api.say(`After ${s.linger} ms the batch holds ${b.records} of ${b.maxRecords} records and leaves. <b>linger.ms</b> is the limit now.`);
      }
    },
    on: {},
    every: [260, s => {
      s.step++;
      if (s.step > 4) {
        s.sent = [...s.sent, calc(s).records].slice(-24);
        s.step = 0;
      }
    }],
  },

  body: `<h2>What happens between send() and the broker</h2>
    <ul class="points">
      <li><b>Serialize.</b> Key and value become bytes.</li>
      <li><b>Pick the partition.</b> From the key, or the partition currently being filled.</li>
      <li><b>Append to a batch.</b> There is one open batch per partition, held in <code>buffer.memory</code>.</li>
      <li><b>Compress and send.</b> The sender thread groups ready batches by broker, so one request can carry batches for several partitions.</li>
      <li><b>Run your callback.</b> It gets the offset or the error.</li>
    </ul>
    <p>Compression works on the whole batch. Similar records packed together shrink well, so bigger batches save bandwidth and disk twice. <code>lz4</code> and <code>zstd</code> are the usual picks: <code>lz4</code> is light on CPU, <code>zstd</code> compresses more.</p>`,

  java: [
    { text: 'A producer set up for throughput. 20 ms is hard to notice in most systems:', snippet: 'batching-config' },
    { text: 'Send without waiting, and handle errors in the callback:', snippet: 'batching-send' },
  ],

  settings: [
    ['linger.ms', 'default 5', 'It was 0 before Kafka 4.0. Raise it to 10 to 100 for clickstreams and logs. Set 0 only if you have measured that those milliseconds matter.'],
    ['batch.size', 'default 16384 bytes', 'An upper limit per partition, not a target to wait for. Raise it to 64 KB or more if batches fill before linger.ms ends.'],
    ['compression.type', 'default none', 'Set <code>lz4</code> or <code>zstd</code>. The broker stores the batch as it arrives and consumers unpack it, as long as the topic keeps its default <code>compression.type=producer</code>.'],
    ['buffer.memory', 'default 32 MB', 'Room for everything not sent yet. When it is full, <code>send()</code> blocks.'],
    ['max.block.ms', 'default 60000', 'How long <code>send()</code> may block for a full buffer or missing metadata before it fails. Lower it if a web request is waiting on you.'],
    ['max.request.size', 'default 1 MB', 'Larger records are refused by the producer. To allow them, raise the topic\'s <code>max.message.bytes</code> as well, or better, store the file elsewhere and send a link.'],
  ],

  edges: [
    ['Why is send().get() in a loop so slow?', '<p>Each <code>get()</code> waits for the broker\'s answer before the next record is even created. Every batch has one record, and it also sits out the full linger time. Use callbacks, or collect the futures and wait once at the end.</p>'],
    ['Does linger.ms = 0 mean there are no batches?', '<p>No. While earlier requests are in flight, new records pile up and leave together. Under heavy load you get batches even with 0. The simulation shows the simple case of a network that is always free.</p>'],
    ['Can send() block, if it is asynchronous?', '<p>Yes, in two cases: the first call for a topic waits for metadata, and any call waits when <code>buffer.memory</code> is full. Both are limited by <code>max.block.ms</code>. A producer that can\'t reach the cluster can hold a request thread for a full minute with the default.</p>'],
    ['The application exits right after send(). What is lost?', '<p>Everything still in the buffer. Call <code>close()</code>, which sends what is waiting, or use try-with-resources as in the example. <code>flush()</code> does the same without closing.</p>'],
    ['Should you create one producer per request or thread?', '<p>No. <code>KafkaProducer</code> is thread-safe, and one shared instance builds better batches. The consumer is the opposite: it is not thread-safe.</p>'],
  ],

  quiz: [
    { q: 'linger.ms is 20 and the batch is full after 3 ms. When does it leave?', options: ['After 20 ms', 'After 3 ms', 'After 23 ms'], answer: 1, why: 'A full batch never waits. linger.ms is only an upper limit for batches that are not full.', hint: 'Whichever limit is reached first wins.' },
    { q: 'You raise linger.ms from 20 to 100 and the request count does not change. Why?', options: ['Batches are already full before 20 ms', 'The broker ignores linger.ms', 'Compression is switched off'], answer: 0, why: 'batch.size is the limit in that case. Raise it instead.', hint: 'Try 10,000 records a second in the simulation and move linger.' },
    { q: 'Where do you find out that an asynchronous send failed?', options: ['send() always throws', 'In the callback or the returned future', 'In the consumer'], answer: 1, why: 'Most failures arrive later. If you ignore both the callback and the future, you lose records without noticing.', hint: 'send() returns before the broker has answered.' },
  ],
};
