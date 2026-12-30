import { codeBlock, seg, slider, stats, stepper, tag } from '../core.js';

const P = 4, SPEED = 100;
const sum = list => list.reduce((a, b) => a + b, 0);
const inflow = s => Array.from({ length: P }, (_, p) => s.rate * (s.hot ? (p ? 0.1 : 0.7) : 1 / P));
const owner = (s, p) => p % s.consumers;
const n = v => Math.round(v).toLocaleString('en');

const css = `<style>
.lg-row{display:grid;grid-template-columns:34px 44px minmax(0,1fr) 62px;gap:8px;align-items:center;margin-bottom:8px;font-weight:700;font-size:15px}
.lg-row>b{text-align:right;font-variant-numeric:tabular-nums}
.lg-row .tag{margin:0;text-align:center;padding:1px 4px}
.lg-row .meter{height:26px;background:var(--tape)}.lg-row .meter i{background:var(--stage-ink);transition:width .4s linear}
.lg-row .meter.hot i{background:var(--k1)}
.lg-chart{display:block;width:100%;height:92px;margin-top:14px;background:var(--tape);border-radius:6px;color:var(--ink)}
.lg-cap{margin:4px 0 0;font-size:14px;color:var(--stage-soft)}
</style>`;

function tick(s, api) {
  const add = inflow(s), before = sum(s.lag);
  s.lag = s.lag.map((v, p) => v + add[p]);
  if (!s.paused) {
    for (let c = 0; c < s.consumers; c++) {
      // Each consumer has a fixed speed and shares it over the partitions that have work.
      let left = SPEED, mine = s.lag.map((_, p) => p).filter(p => owner(s, p) === c);
      while (left > 0.01 && (mine = mine.filter(p => s.lag[p] > 0)).length) {
        const each = left / mine.length;
        for (const p of mine) { const take = Math.min(each, s.lag[p]); s.lag[p] -= take; left -= take; }
      }
    }
  }
  s.lag = s.lag.map(v => (v < 0.01 ? 0 : v));
  const now = sum(s.lag);
  s.net = before - now;
  s.history = [...s.history, now].slice(-60);

  if (now >= 1000 && !s.grew) {
    s.grew = true;
    api.done('grow');
    api.say('1,000 records are waiting. New data now takes a while to reach your users. Get the lag back down.', 'bad');
  }
  if (s.grew && now < 50 && !s.paused) {
    s.grew = false;
    api.done('drain');
    api.say('Caught up. To drain a backlog, the group must be <b>faster</b> than the producer. Being equally fast only keeps the lag where it is.', 'good');
  }
  if (s.hot && !s.paused && s.consumers >= P && s.lag[0] > 400 && sum(s.lag.slice(1)) < 50 && !s.told) {
    s.told = true;
    api.done('hot');
    api.say('Three partitions are empty and P0 keeps growing. One consumer has to do 70% of the work, and <b>no number of extra consumers can help it</b>. The key is the problem.', 'bad');
  }
}

export default {
  id: 'lag',
  title: 'Consumer lag',
  blurb: 'How far behind you are, why, and what actually helps.',
  lead: 'Lag is the number of records written but not yet handled. It is the first thing to look at when someone says "Kafka is slow".',
  intro: `<p>For each partition, <b>lag is the end of the log minus the group's committed offset</b>. A little lag is normal. Lag that keeps growing means the group reads more slowly than the producers write.</p>
    <p>It isn't an error by itself. Kafka stores the backlog and the group can catch up later, unless retention deletes the records first.</p>`,

  lab: {
    title: 'Keep up with the producer',
    hint: 'Four partitions. Each consumer handles 100 records a second. The clock runs at double speed.',
    start: 'Two consumers can handle 200 a second and 160 arrive, so there is no lag.',
    tasks: [
      ['grow', 'Raise the rate until 1,000 records are waiting.'],
      ['drain', 'Get the lag back to almost zero.'],
      ['hot', 'Switch on the hot key and try to solve it with more consumers.'],
    ],
    init: () => ({ rate: 160, consumers: 2, hot: false, paused: false, lag: Array(P).fill(0), history: [0], net: 0, grew: false, told: false }),
    view(s) {
      const total = sum(s.lag), top = Math.max(1000, ...s.lag), high = Math.max(1000, ...s.history);
      const points = s.history.map((v, i) => `${(i + 60 - s.history.length) / 59 * 100},${40 - v / high * 37}`);
      const x0 = (60 - s.history.length) / 59 * 100;
      return css + s.lag.map((v, p) => `<div class="lg-row"><span>P${p}</span>${s.paused ? '<span>off</span>' : tag(`C${owner(s, p) + 1}`, owner(s, p))}
          <div class="meter${s.hot && !p ? ' hot' : ''}"><i style="width:${v / top * 100}%"></i></div><b>${n(v)}</b></div>`).join('')
        + `<svg class="lg-chart" viewBox="0 0 100 40" preserveAspectRatio="none" aria-hidden="true"><polygon points="${x0},40 ${points.join(' ')} 100,40" fill="currentColor" opacity=".16"/><polyline points="${points.join(' ')}" fill="none" stroke="currentColor" stroke-width="2.5" vector-effect="non-scaling-stroke"/></svg>
          <p class="lg-cap">Total lag over the last minute. The top is ${n(high)} records.</p>`
        + stats([[n(total), 'records waiting'], [`${s.paused ? 0 : Math.min(s.consumers, P) * SPEED}`, 'group can do per second'],
          [total < 1 ? 'now' : s.net > 0.5 ? `${n(total / s.net)} s` : 'never', 'until caught up']]);
    },
    controls: s => slider('rate', 'Records arriving per second', [80, 160, 200, 320, 480], s.rate)
      + stepper('consumers', 'Consumers', s.consumers, 1, 6)
      + seg('paused', 'State of the group', [[false, 'Running'], [true, 'Stopped for a deploy']], s.paused)
      + seg('hot', 'Hot key', [[false, 'Even load'], [true, '70% goes to P0']], s.hot),
    on: {
      consumers(s, d, api) {
        s.consumers += +d;
        const can = Math.min(s.consumers, P) * SPEED;
        api.say(s.consumers > P ? `C${s.consumers} has no partition to read. With ${P} partitions, the fifth consumer adds nothing.`
          : s.hot ? `${s.consumers} consumers. Watch P0: it still has only one reader, C1.`
          : `${s.consumers === 1 ? 'One consumer handles' : `${s.consumers} consumers handle`} ${can} a second and ${s.rate} arrive. ${can > s.rate ? 'The group can catch up.' : can === s.rate ? 'The lag will stay as it is.' : 'The lag will grow.'}`, s.consumers > P ? 'bad' : '');
      },
    },
    set(s, name, api) {
      const can = Math.min(s.consumers, P) * SPEED;
      if (name === 'rate') api.say(`${s.rate} arrive per second and the group can handle ${s.paused ? 0 : can}.${s.rate > can ? ' The lag will grow.' : ''}`);
      if (name === 'paused') api.say(s.paused ? 'Nobody is reading. The producer doesn\'t notice and Kafka keeps the records.' : 'The consumers are back and continue where they stopped.');
      if (name === 'hot') { s.told = false; api.say(s.hot ? `One customer now causes 70% of the records, all with the same key. P0 gets ${n(s.rate * 0.7)} a second and its reader can do ${SPEED}.` : 'The load is even again.'); }
    },
    every: [500, tick],
  },

  body: `<h2>Finding the cause</h2>
    <ul class="points">
      <li><b>All partitions grow evenly.</b> The group is too slow overall. Speed up the handler, or add consumers up to the partition count.</li>
      <li><b>One partition grows.</b> Either a hot key, or a consumer that is stuck on one record. If its committed offset doesn't move at all, it's stuck.</li>
      <li><b>Lag goes up in steps and drops again.</b> Often rebalances or deployments: nobody reads for a moment.</li>
      <li><b>Lag rises at the same time every day.</b> A traffic peak. Calculate whether you catch up before the next one.</li>
    </ul>
    <p>On the command line, this shows lag per partition and who owns it:</p>
    ${codeBlock('Terminal', 'kafka-consumer-groups.sh \\\n  --bootstrap-server localhost:9092 \\\n  --describe --group billing')}
    <p>Alert on <b>how long</b> records wait, or on lag that grows for several minutes, not on a fixed number. 10,000 records can be one second of clicks or a full day of invoices.</p>`,

  java: [
    { text: 'The same calculation with the Admin client, for a health check or your own metrics:', snippet: 'lag' },
  ],

  settings: [
    ['max.poll.records', 'default 500', 'More records per loop helps if you write to a database in batches. It doesn\'t make fetching faster, because the client already fetches ahead.'],
    ['fetch.min.bytes', 'default 1', 'The broker waits until this much data is there. Raising it gives fewer, larger fetches for busy topics.'],
    ['fetch.max.wait.ms', 'default 500', 'The longest the broker waits for <code>fetch.min.bytes</code>.'],
    ['max.partition.fetch.bytes', 'default 1 MB', 'The most data per partition in one fetch. Raise it when you catch up on large backlogs and have the memory.'],
    ['records-lag-max', 'consumer metric', 'The largest lag of any partition this consumer reads. It only exists while the consumer runs, so watch the group from outside as well.'],
  ],

  edges: [
    ['500,000 records of lag, 1,000 arrive per second and the group does 1,500. How long to catch up?', '<p>Only the difference counts: 1,500 − 1,000 = 500 per second. 500,000 ÷ 500 = 1,000 seconds, about 17 minutes. Interviewers like this one because many people divide by 1,500.</p>'],
    ['The handler calls a slow API, 100 ms per record. What can you do?', '<p>One thread does 10 records a second at best. Collect records and use a batch endpoint, or call the API in parallel from a thread pool, keeping records with the same key in sequence. Commit only up to the oldest unfinished record. More partitions and consumers also work but cost more.</p>'],
    ['Lag is zero but users say data is late. How?', '<p>The delay is somewhere else: a producer that batches or retries for long, a system after the consumer, or a consumer that commits before it processes. Compare the record\'s timestamp with the time you finish it to measure the full path.</p>'],
    ['Lag shows a few records and never reaches zero on an idle topic. Is something broken?', '<p>Often not. If the producers use transactions, each commit writes a marker with its own offset. Depending on how the lag is measured and committed, a marker can count as one record that is never delivered.</p>'],
    ['How do you skip a huge backlog that nobody needs any more?', '<p>Stop the group, then move its offsets with <code>kafka-consumer-groups.sh --reset-offsets --to-latest</code> (or <code>--to-datetime</code>) and <code>--execute</code>. It only works while the group is stopped. Run it with <code>--dry-run</code> first.</p>'],
  ],

  quiz: [
    { q: 'The log ends at offset 1,200 and the group committed 950. What is the lag?', options: ['250', '950', '1,200'], answer: 0, why: 'End of the log minus committed offset: 1,200 − 950 = 250.', hint: 'Subtract one from the other.' },
    { q: 'Only partition 3 has growing lag. What do you check first?', options: ['Whether the brokers have enough memory', 'Whether one key gets most of the records, or its consumer is stuck', 'Whether there are enough consumer groups'], answer: 1, why: 'A problem in one partition points to its data or its reader. Adding consumers wouldn’t change either.', hint: 'Think of the hot key.' },
    { q: 'The group is exactly as fast as the producer. What happens to 10,000 records of lag?', options: ['They are worked off slowly', 'The lag stays at 10,000', 'The lag grows'], answer: 1, why: 'Every record handled is replaced by a new one. You need spare speed to catch up.', hint: 'Try 200 a second with two consumers in the simulation.' },
    { q: '4 partitions, 4 consumers and lag is growing everywhere. Which step can help right away?', options: ['Start a fifth consumer', 'Lower retention.ms', 'Make each consumer process in batches'], answer: 2, why: 'All partitions already have a reader, so each reader has to become faster. More partitions would also work but move keys.', hint: 'What did consumer 5 do in the simulation?' },
  ],
};
