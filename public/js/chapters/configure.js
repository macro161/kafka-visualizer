import { codeBlock, esc, javaBlock, plural, seg, slider, stats } from '../core.js';
import { size } from '../kafka.js';

// Assumption for one partition's write speed. Measure your own with kafka-producer-perf-test.sh.
const PRODUCER_MBPS = 10;

const SCENARIOS = {
  orders: { name: 'Orders', topic: 'orders', mbps: 5, consumerMbps: 2, peak: 2, brokers: 3, days: 30,
    why: 'Losing or doubling an order costs money, and the steps of one order must stay in sequence. Safety first, speed second.' },
  clicks: { name: 'Clickstream', topic: 'clicks', mbps: 100, consumerMbps: 20, peak: 3, brokers: 3, days: 3,
    why: 'Huge volume, and a few lost clicks don’t change a report. Throughput first.' },
  alerts: { name: 'Low delay', topic: 'alerts', mbps: 2, consumerMbps: 5, peak: 3, brokers: 3, days: 1,
    why: 'Every record must arrive within milliseconds. Volume is small, so small batches are affordable.' },
  jobs: { name: 'Work queue', topic: 'jobs', mbps: 1, consumerMbps: 0.5, peak: 2, brokers: 3, days: 3,
    why: 'Independent jobs of very different length. Order doesn’t matter, but each job needs its own answer, so this uses a share group.' },
};
const pick = id => { const { mbps, consumerMbps, peak, brokers, days } = SCENARIOS[id]; return { scenario: id, mbps, consumerMbps, peak, brokers, days }; };

let state = null;             // kept while you move between chapters
let publish = () => {};       // redraws the generated files below the lab

const num = n => (n >= 100 ? Math.round(n) : Math.round(n * 10) / 10).toLocaleString('en');
const disk = gb => (gb >= 1000 ? `${num(gb / 1000)} TB` : `${num(gb)} GB`);

function plan(s) {
  const queue = s.scenario === 'jobs';
  // Workers of a share group share partitions, so only the write side limits the count.
  const r = size({ ...s, producerMbps: PRODUCER_MBPS, consumerMbps: queue ? Infinity : s.consumerMbps, replicas: 3 });
  return { ...r, queue, consumers: Math.ceil(r.target / s.consumerMbps) };
}

export default {
  id: 'configure',
  title: 'Build your own configuration',
  blurb: 'Five questions, some arithmetic, and a finished set of settings with a reason for each.',
  lead: 'Kafka has hundreds of settings, and you’ll change about fifteen of them. The skill is knowing which ones follow from your requirements.',
  intro: `<p>Don’t start from the settings list. Ask these five questions in this order, because each answer limits the next:</p>
    <ol class="points">
      <li><b>What does a lost or doubled record cost?</b> This decides <code>acks</code>, <code>min.insync.replicas</code>, when you commit offsets, and whether you need transactions.</li>
      <li><b>What must stay in order?</b> This decides the key. If the answer is "nothing", a share group becomes an option.</li>
      <li><b>How much data, at the peak?</b> Together with the speed of one consumer, this decides the number of partitions.</li>
      <li><b>How late may a record be?</b> This decides batching: <code>linger.ms</code>, <code>batch.size</code> and <code>fetch.min.bytes</code>.</li>
      <li><b>How long must you be able to replay?</b> This decides retention, and retention decides disk.</li>
    </ol>
    <p>Leave everything else on its default until a measurement tells you otherwise. In an interview, saying the questions out loud is worth more than reciting values.</p>`,

  lab: {
    title: 'Size it',
    hint: 'Pick a scenario, then change the numbers. The files below follow along.',
    start: SCENARIOS.orders.why,
    tasks: [
      ['compare', 'Look at three different scenarios and compare their producer settings below.'],
      ['slow', 'Pick Orders or Clickstream and make consumers so slow that you need 48 partitions or more.'],
      ['disk', 'Pick Clickstream and get it under 10 TB per broker.'],
    ],
    init: () => state ?? (state = { ...pick('orders'), seen: ['orders'] }),
    view(s) {
      state = s;
      publish(s);
      const p = plan(s);
      const line = (label, sum) => `<div class="cfg-sum"><span>${label}</span><b>${sum}</b></div>`;
      return `<style>.cfg-sum{display:flex;flex-wrap:wrap;justify-content:space-between;gap:2px 14px;padding:9px 0;border-top:1px solid var(--line);font-size:15px;line-height:1.35}.cfg-sum:first-of-type{border-top:0}</style>
        ${stats([[p.partitions, 'partitions'], [p.consumers, p.queue ? 'workers at peak' : 'consumers at peak'], [disk(p.perBrokerGb), 'disk per broker']])}
        <div class="card" style="margin-top:14px;padding:6px 14px">
          ${line('Peak rate', `${num(s.mbps)} × ${s.peak} = ${num(p.target)} MB/s`)}
          ${line(`Partitions for writing, ${PRODUCER_MBPS} MB/s each`, `${num(p.target)} ÷ ${PRODUCER_MBPS} = ${num(p.target / PRODUCER_MBPS)}`)}
          ${p.queue ? line('Partitions for reading', 'no limit in a share group')
            : line(`Partitions for reading, ${num(s.consumerMbps)} MB/s each`, `${num(p.target)} ÷ ${num(s.consumerMbps)} = ${num(p.target / s.consumerMbps)}`)}
          ${line(`Larger one, plus half for growth, rounded up to a multiple of ${s.brokers} brokers`, p.partitions)}
          ${line(`Disk: ${num(s.mbps)} MB/s × ${plural(s.days, 'day')} × 3 copies`, disk(p.diskGb))}
        </div>`;
    },
    controls: s => seg('scenario', 'Scenario', Object.entries(SCENARIOS).map(([id, x]) => [id, x.name]), s.scenario)
      + slider('mbps', 'Average data rate', [0.1, 0.5, 1, 2, 5, 10, 20, 50, 100, 200], s.mbps, v => `${v} MB/s`)
      + slider('peak', 'Peak compared to average', [1, 2, 3, 5, 10], s.peak, v => `${v}×`)
      + slider('consumerMbps', s.scenario === 'jobs' ? 'One worker handles' : 'One consumer handles', [0.1, 0.5, 1, 2, 5, 10, 20, 50], s.consumerMbps, v => `${v} MB/s`)
      + slider('brokers', 'Brokers', [3, 4, 5, 6, 9, 12, 18, 24], s.brokers)
      + slider('days', 'Keep records for', [1, 3, 7, 14, 30, 90], s.days, v => plural(v, 'day')),
    set(s, name, api) {
      if (name === 'scenario') {
        Object.assign(s, pick(s.scenario));
        if (!s.seen.includes(s.scenario)) s.seen.push(s.scenario);
        if (s.seen.length >= 3) api.done('compare');
        return api.say(SCENARIOS[s.scenario].why);
      }
      const p = plan(s);
      if (name === 'consumerMbps' && !p.queue && p.partitions >= 48) {
        api.done('slow');
        return api.say(`Slow consumers cost you ${p.partitions} partitions. Before paying for that, look at what the consumer does per record: one database call each is usually the reason.`, 'bad');
      }
      if (s.scenario === 'clicks' && p.perBrokerGb < 10000) {
        api.done('disk');
        return api.say(`${disk(p.perBrokerGb)} per broker. The levers are retention, brokers and compression. Tiered storage is another one.`, 'good');
      }
      api.say({
        mbps: 'More data raises both the partitions and the disk.',
        peak: 'Size partitions for the peak and disk for the average.',
        consumerMbps: p.queue ? `In a share group this changes the number of workers (${p.consumers}), not the partitions.` : `Each partition is read by one consumer of the group, so its speed sets a minimum of ${num(p.target / s.consumerMbps)} partitions.`,
        brokers: 'More brokers spread the same data over more disks. A multiple of the broker count keeps leaders balanced.',
        days: `Retention only affects disk: ${disk(p.perBrokerGb)} per broker now.`,
      }[name]);
    },
    on: {},
  },

  custom: mountFiles,

  edges: [
    ['How many partitions should a topic have?', '<p>Work it out from the peak rate and the slowest side, which is normally the consumer, then add room to grow. Say your assumptions out loud: "at 10 MB/s peak and 2 MB/s per consumer I need at least five, so I’d create nine on three brokers".</p>'],
    ['Why not add partitions later?', '<p>You can, but with keys the hash then points elsewhere: new records of a key land in a different partition from its old ones, and their order is lost. It’s cheaper to start with some room. You can never reduce the number.</p>'],
    ['Producer says acks=all. Are you safe?', '<p>Not by itself. <code>min.insync.replicas</code> is 1 by default, so <code>acks=all</code> is satisfied by the leader alone when the followers are down. You need all three: three copies, a minimum of two in sync, and <code>acks=all</code>.</p>'],
    ['Why not set min.insync.replicas to 3 with three copies?', '<p>Then one broker restart stops all writes. With 3 copies and a minimum of 2, one broker can be away and you still write to two machines.</p>'],
    ['You set acks=1 and idempotence disappears. Why?', '<p>Idempotence needs <code>acks=all</code>. If you didn’t set <code>enable.idempotence</code> yourself, the client switches it off and only writes a log line. If you set it to true explicitly, the client refuses to start. That’s a good reason to write it down.</p>'],
    ['What do you test before going live?', '<p>Measure one partition with <code>kafka-producer-perf-test.sh</code>, measure your real consumer, then stop a broker during a load test. Check for errors, lag and duplicates.</p>'],
    ['Your answer is "acks=all, 3 copies, 2 in sync". What does it cost?', '<p>Three times the disk, twice the write traffic between brokers, one more round trip per batch, and no writes when two brokers are away. Say who pays and why it’s worth it: for orders, a lost record costs more than a few milliseconds. For clicks, it may not.</p>'],
    ['Somebody changed a producer setting and throughput fell by half. How do you find it?', '<p>Compare the client metrics before and after: <code>batch-size-avg</code>, <code>records-per-request-avg</code>, <code>record-queue-time-avg</code>, <code>request-latency-avg</code>. Small batches point to <code>linger.ms</code>, more partitions, or a <code>get()</code> after every <code>send()</code>. High latency points to the brokers. The client prints its full configuration at start, so the log shows what really applied.</p>'],
    ['Which defaults surprise people in production?', '<ul class="points"><li><code>min.insync.replicas=1</code>: <code>acks=all</code> may mean one machine.</li><li><code>auto.offset.reset=latest</code>: a new group skips existing data, and so does a group whose offsets expired after 7 days without members.</li><li><code>enable.auto.commit=true</code>: unsafe as soon as you use your own threads.</li><li><code>auto.create.topics.enable=true</code>: a typo creates a topic with one partition and one copy.</li><li><code>max.block.ms=60000</code>: <code>send()</code> can block a request thread for a minute.</li></ul>'],
    ['How do you roll out a risky setting such as min.insync.replicas=2?', '<p>Check first that every topic has three healthy copies. On a topic with one copy, <code>acks=all</code> producers fail at once. Change one unimportant topic, watch errors and latency, then the rest in groups, from code. Broker-wide defaults come last. Have the command that undoes it ready before you start.</p>'],
    ['Would you tune the JVM of a broker?', '<p>Rarely. Brokers keep data in the page cache, not on the heap, so 6 GB of heap is a common size, and all other memory should stay free for the operating system. A larger heap takes memory from the cache and makes things slower.</p>'],
  ],

  quiz: [
    { q: 'Peak is 60 MB/s. One consumer handles 5 MB/s, one partition accepts 10 MB/s. What is the minimum number of partitions?', options: ['6', '12', '18'], answer: 1, why: '60 ÷ 5 = 12 for reading beats 60 ÷ 10 = 6 for writing. Then add room to grow.', hint: 'Work out both sides and take the larger one.' },
    { q: 'A topic has its own retention.ms and the broker has a different log.retention.ms. Which one counts for this topic?', options: ['The topic setting', 'The broker setting', 'The shorter one'], answer: 0, why: 'Broker values are only defaults for topics that don’t set their own.', hint: 'The more specific one wins.' },
    { q: 'Which three settings together protect an acknowledged record from one broker failure?', options: ['retries, linger.ms, batch.size', 'Replication factor 3, min.insync.replicas 2, acks=all', 'acks=1, three partitions, retention 30 days'], answer: 1, why: 'The write is confirmed only when at least two machines have it, and the third copy lets you keep writing during a failure.', hint: 'One belongs to the producer, two to the topic.' },
    { q: 'Records may arrive a second late but the brokers are overloaded with requests. What do you change first?', options: ['More partitions', 'Raise linger.ms and batch.size, and compress', 'Set acks=0'], answer: 1, why: 'Bigger batches mean fewer requests for the same data. More partitions would make each batch smaller.', hint: 'You have time to wait. What can you do with it?' },
  ],
};

/* ---- The generated files. Each line is [name, value, reason]. ---- */

const MS_DAY = 86400000;

function topicLines(s) {
  const clicks = s.scenario === 'clicks';
  return [
    ['min.insync.replicas', clicks ? '1' : '2', clicks ? 'Keep accepting clicks even with one copy left.' : 'A confirmed write is on at least two brokers.'],
    ['unclean.leader.election.enable', 'false', 'Never let an out-of-date copy take over. This is the default, written down.'],
    ['retention.ms', String(s.days * MS_DAY), `${plural(s.days, 'day')} of replay.`],
  ];
}

function producerLines(s) {
  const safe = [
    ['acks', 'all', 'Wait for every in-sync copy.'],
    ['enable.idempotence', 'true', 'Retries can’t create duplicates or change the order.'],
  ];
  return {
    orders: [...safe,
      ['delivery.timeout.ms', '120000', 'Keep retrying for 2 minutes, then report the failure.'],
      ['compression.type', 'lz4', 'Cheap on CPU, saves network and disk.']],
    clicks: [
      ['acks', '1', 'Faster answer. A few clicks may be lost when a leader dies.'],
      ['enable.idempotence', 'false', 'Not possible with acks=1, so say it openly.'],
      ['linger.ms', '50', 'Wait up to 50 ms to fill a batch.'],
      ['batch.size', '262144', '256 KB per batch: fewer, larger requests.'],
      ['compression.type', 'zstd', 'Best ratio, and big batches compress well.'],
      ['buffer.memory', '134217728', '128 MB, so short broker pauses don’t block the app.']],
    alerts: [...safe,
      ['linger.ms', '0', 'Send at once. The default waits up to 5 ms.'],
      ['compression.type', 'none', 'Small batches barely shrink.'],
      ['delivery.timeout.ms', '10000', 'An alert that is 10 seconds late should be an error.'],
      ['request.timeout.ms', '5000', 'Must be lower than the delivery timeout.']],
    jobs: [...safe,
      ['linger.ms', '5', 'The default is fine here.']],
  }[s.scenario];
}

function consumerLines(s) {
  return {
    orders: [
      ['group.id', 'order-service', 'One group per application.'],
      ['group.protocol', 'consumer', 'The new rebalance protocol: only moved partitions pause.'],
      ['enable.auto.commit', 'false', 'Commit yourself, after the work is done.'],
      ['auto.offset.reset', 'earliest', 'A new group must not skip existing orders.'],
      ['isolation.level', 'read_committed', 'Ignore records of aborted transactions.'],
      ['max.poll.records', '100', 'Small enough to finish well within 5 minutes.']],
    clicks: [
      ['group.id', 'click-reports', 'One group per application.'],
      ['group.protocol', 'consumer', 'The new rebalance protocol: only moved partitions pause.'],
      ['auto.offset.reset', 'latest', 'A new report starts with today’s clicks.'],
      ['fetch.min.bytes', '1048576', 'Let the broker collect 1 MB before answering…'],
      ['fetch.max.wait.ms', '500', '…but never longer than half a second.'],
      ['max.partition.fetch.bytes', '5242880', 'Up to 5 MB per partition in one go.'],
      ['max.poll.records', '5000', 'Hand over big blocks for bulk writes.']],
    alerts: [
      ['group.id', 'alerting', 'One group per application.'],
      ['group.protocol', 'consumer', 'The new rebalance protocol: only moved partitions pause.'],
      ['fetch.min.bytes', '1', 'Answer as soon as one record is there. The default.'],
      ['enable.auto.commit', 'false', 'Commit after the alert went out.'],
      ['auto.offset.reset', 'latest', 'Nobody wants yesterday’s alerts.'],
      ['max.poll.records', '50', 'Short loops keep the delay even.']],
    jobs: [
      ['group.id', 'job-workers', 'The share group. Start as many workers as you like.'],
      ['share.acknowledgement.mode', 'explicit', 'Accept, release or reject each job.'],
      ['share.acquire.mode', 'record_limit', 'Hold to max.poll.records. By default a poll may return more.'],
      ['max.poll.records', '10', 'Don’t lock more jobs than you can finish in time.']],
  }[s.scenario];
}

const properties = lines => lines.map(([n, v, why]) => `# ${why}\n${n}=${v}`).join('\n\n');
const literal = v => (/^\d+$/.test(v) ? Number(v).toLocaleString('en').replaceAll(',', '_') + (Number(v) > 2147483647 ? 'L' : '') : /^(true|false)$/.test(v) ? v : `"${v}"`);
const javaProps = (lines, kind, cls) => `var props = new Properties();
props.put("bootstrap.servers", "kafka-1:9092,kafka-2:9092");
props.put("key.${kind}", String${cls}.class);
props.put("value.${kind}", String${cls}.class);

${lines.map(([n, v, why]) => `// ${why}\nprops.put("${n}", ${literal(v)});`).join('\n\n')}`;

function render(s, part, format) {
  const { topic } = SCENARIOS[s.scenario], p = plan(s), java = format === 'java';
  if (part === 'topic') {
    const lines = topicLines(s);
    if (java) return ['TopicSetup.java', `// ${p.partitions} partitions, 3 copies
var topic = new NewTopic("${topic}", ${p.partitions}, (short) 3)
    .configs(Map.of(
${lines.map(([n, v, why], i) => `        // ${why}\n        "${n}", "${v}"${i < lines.length - 1 ? ',' : '));'}`).join('\n')}

admin.createTopics(List.of(topic)).all().get();`];
    const command = `# ${p.partitions} partitions, 3 copies
bin/kafka-topics.sh --bootstrap-server localhost:9092 \\
  --create --topic ${topic} \\
  --partitions ${p.partitions} --replication-factor 3 \\
${lines.map(([n, v]) => `  --config ${n}=${v}`).join(' \\\n')}

${lines.map(([n, , why]) => `# ${n}:\n#   ${why}`).join('\n')}`;
    return ['Terminal', s.scenario !== 'jobs' ? command : `${command}

# Settings of the share group itself:
# start with existing jobs, allow 60 seconds per job
bin/kafka-configs.sh --bootstrap-server localhost:9092 \\
  --alter --entity-type groups --entity-name job-workers \\
  --add-config share.auto.offset.reset=earliest,share.record.lock.duration.ms=60000`];
  }
  const producer = part === 'producer', lines = producer ? producerLines(s) : consumerLines(s);
  if (!java) return [`${part}.properties`, `bootstrap.servers=kafka-1:9092,kafka-2:9092\n\n${properties(lines)}`];
  const type = producer ? 'KafkaProducer' : s.scenario === 'jobs' ? 'KafkaShareConsumer' : 'KafkaConsumer';
  return [producer ? 'Producer' : 'Consumer', `${javaProps(lines, producer ? 'serializer' : 'deserializer', producer ? 'Serializer' : 'Deserializer')}

var ${part} = new ${type}<String, String>(props);`];
}

function mountFiles(root) {
  const ui = { part: 'topic', format: 'properties' };
  root.innerHTML = `<style>
      .cfg-out{--tape:var(--panel);--stage-ink:var(--ink);--stage:var(--bg);display:grid;gap:10px;margin-top:18px}
      .cfg-out .seg{background:var(--panel)}
      .cfg-order{list-style:none;padding:0;margin:14px 0 20px;display:grid;gap:4px}
      .cfg-order li{padding:12px 14px;background:var(--panel);border-radius:6px;font-size:16px;line-height:1.4}
      .cfg-order li:first-child{background:var(--stage);color:var(--stage-ink)}
      .cfg-order b{display:block}
    </style>
    <section><h2>The settings that follow from it</h2>
      <p>Every line has its reason above it. If you can’t give a reason for a line, delete it and use the default.</p>
      <div class="cfg-out"><div data-tabs></div><div data-out></div></div></section>
    <section><h2>Where settings live, and which one wins</h2>
      <p>There are three places, and most confusion comes from looking in the wrong one.</p>
      <ul class="points">
        <li><b>Client settings</b> live in your application: everything in the producer and consumer files above. The broker can’t change them for you, and they apply when the client starts.</li>
        <li><b>Topic settings</b> are stored in the cluster, per topic. They beat the broker’s defaults and take effect without a restart.</li>
        <li><b>Broker settings</b> come from <code>server.properties</code>, and many can also be changed while the broker runs.</li>
      </ul>
      <p>For something like retention, Kafka looks in this order and takes the first value it finds:</p>
      <ol class="cfg-order">
        <li><b>The topic’s own setting</b><code>retention.ms</code></li>
        <li><b>Dynamic setting for one broker</b><code>log.retention.ms</code> with <code>--entity-name 1</code></li>
        <li><b>Dynamic default for all brokers</b>with <code>--entity-default</code></li>
        <li><b>The file on the broker</b><code>server.properties</code></li>
        <li><b>Kafka’s built-in default</b>7 days</li>
      </ol>
      <p>Notice the names: the topic setting is <code>retention.ms</code>, and the broker default for it is <code>log.retention.ms</code>.</p>
      ${codeBlock('Terminal', `# Change a topic while it's running
bin/kafka-configs.sh --bootstrap-server localhost:9092 \\
  --alter --entity-type topics --entity-name orders \\
  --add-config retention.ms=604800000

# Which value counts, and where does it come from?
bin/kafka-configs.sh --bootstrap-server localhost:9092 \\
  --describe --all --entity-type topics --entity-name orders

# Go back to the default
bin/kafka-configs.sh --bootstrap-server localhost:9092 \\
  --alter --entity-type topics --entity-name orders \\
  --delete-config retention.ms

# A default for every broker, no restart
bin/kafka-configs.sh --bootstrap-server localhost:9092 \\
  --alter --entity-type brokers --entity-default \\
  --add-config log.cleaner.threads=2`)}
      <p>The number of partitions and copies are not settings in this sense. You raise partitions with <code>kafka-topics.sh --alter</code> and change copies with <code>kafka-reassign-partitions.sh</code>.</p>
      <p>In a real project, don’t type these by hand. Keep topics in code, reviewed like any other change:</p>
      ${javaBlock({ snippet: 'durable-topic' })}</section>`;
  const tabs = root.querySelector('[data-tabs]'), out = root.querySelector('[data-out]');
  let last = '', scenario = state.scenario;
  publish = s => {
    if (s.scenario !== scenario) { scenario = s.scenario; drawTabs(); }
    const [title, code] = render(s, ui.part, ui.format);
    const html = `<p style="margin:4px 0 0"><b>${esc(SCENARIOS[s.scenario].name)}:</b> ${SCENARIOS[s.scenario].why}</p>${codeBlock(title, code)}`;
    if (html !== last) out.innerHTML = last = html;
  };
  const drawTabs = () => {
    tabs.innerHTML = `<div style="display:grid;gap:10px">${seg('part', 'File', [['topic', 'Topic'], ['producer', 'Producer'], ['consumer', state.scenario === 'jobs' ? 'Worker' : 'Consumer']], ui.part)}
      ${seg('format', 'Format', [['properties', 'Files and commands'], ['java', 'Java']], ui.format)}</div>`;
  };
  const onClick = e => {
    const b = e.target.closest('[data-set]');
    if (!b) return;
    ui[b.dataset.set] = b.dataset.v;
    const key = b.dataset.k;
    drawTabs();
    tabs.querySelector(`[data-k="${key}"]`)?.focus({ preventScroll: true });
    publish(state);
  };
  root.addEventListener('click', onClick);
  drawTabs();
  publish(state);
  return () => { publish = () => {}; root.removeEventListener('click', onClick); };
}
