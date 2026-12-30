import { btn, card, seg, stats, stepper, tape, tapes } from '../core.js';

// Each step: who is active, what the three brokers hold, high watermark, text.
// Broker cells: how many records are in the log. The new record is number 4 (offset 3).
const WRITE = [
  { on: 'P', logs: [3, 3, 3], hw: 3, t: '<b>Find the leader.</b> The producer asks any broker for metadata and learns that broker 2 leads this partition. It caches the answer.' },
  { on: 'P', logs: [3, 3, 3], hw: 3, t: '<b>Serialize, pick a partition, batch.</b> The record becomes bytes and waits in a buffer. A background thread sends the batch when it’s full or <code>linger.ms</code> is over.' },
  { on: '2', logs: [3, 4, 3], hw: 3, t: '<b>The leader appends.</b> Broker 2 adds the batch to the end of its file. It lands in the operating system’s page cache, and Kafka doesn’t wait for the disk.' },
  { on: '13', logs: [4, 4, 4], hw: 3, t: '<b>Followers pull.</b> Brokers 1 and 3 fetch from the leader, almost like normal consumers do. The leader doesn’t know yet that they have the record.' },
  { on: '2', logs: [4, 4, 4], hw: 4, t: '<b>The high watermark moves.</b> The followers’ next fetch asks for offset 4, which proves they have offset 3. Every in-sync copy has it, so it’s committed.' },
  { on: 'P', logs: [4, 4, 4], hw: 4, t: '<b>The producer gets its answer.</b> With <code>acks=all</code> the reply comes now. With <code>acks=1</code> it would have come right after the leader’s append, before any copy existed.' },
  { on: 'C', logs: [4, 4, 4], hw: 4, t: '<b>The consumer fetches.</b> It may only read below the high watermark. The bytes go from the page cache straight to the network, without passing through the Java heap.' },
  { on: 'C', logs: [4, 4, 4], hw: 4, t: '<b>The consumer commits.</b> Its position is itself a record, in the compacted topic <code>__consumer_offsets</code>. The leader of the right partition of that topic is the group’s coordinator.' },
];
const FAIL = [
  { on: '2', logs: [4, 4, 4], hw: 4, lead: 2, t: '<b>All is well.</b> Broker 2 leads and sends a heartbeat to the controller every 2 seconds.' },
  { on: '2', logs: [4, 4, 4], hw: 4, lead: 0, down: 2, t: '<b>Broker 2 disappears.</b> Writes and reads of this partition fail for now. Clients refresh their metadata and retry.' },
  { on: 'K', logs: [4, 4, 4], hw: 4, lead: 0, down: 2, t: '<b>The controller notices.</b> After 9 seconds without a heartbeat (<code>broker.session.timeout.ms</code>) it fences broker 2. In a planned shutdown the broker says goodbye first, and this wait is skipped.' },
  { on: 'K', logs: [4, 4, 4], hw: 4, lead: 1, down: 2, t: '<b>The controller elects a leader.</b> It picks broker 1 from the in-sync replicas and writes that decision to the metadata log. A majority of controllers must store it.' },
  { on: 'PC', logs: [5, 4, 5], hw: 5, lead: 1, down: 2, t: '<b>Traffic flows again.</b> Brokers replay the metadata log, clients learn the new leader, and retries succeed. Idempotence keeps those retries from creating duplicates.' },
  { on: '2', logs: [5, 5, 5], hw: 5, lead: 1, t: '<b>Broker 2 returns as a follower.</b> It drops anything the new leader doesn’t have, copies what it missed and rejoins the in-sync set.' },
  { on: '2', logs: [5, 5, 5], hw: 5, lead: 2, t: '<b>Leadership moves home.</b> Every 5 minutes the controller looks for partitions that aren’t led by their preferred broker and moves them back, if that broker is in sync.' },
];
const steps = s => (s.tour === 'write' ? WRITE : FAIL);
const majority = n => Math.floor(n / 2) + 1;

export default {
  id: 'inside-cluster',
  title: 'Inside the cluster',
  blurb: 'Follow one record through the brokers, then take a broker away.',
  lead: 'Now put the pieces together: what happens between send() and poll(), who decides which broker leads, and why it’s fast.',
  intro: `<p>A Kafka server can have two roles. <b>Brokers</b> store partitions and serve clients. <b>Controllers</b> decide who leads what and remember topics, settings and permissions. In production they usually run on separate machines, with three or five controllers.</p>
    <p>Controllers keep their decisions in a replicated log of their own, using a protocol called <b>KRaft</b>. Older versions kept them in ZooKeeper, which was removed in Kafka 4.0.</p>`,

  lab: {
    title: 'Take the tour',
    hint: 'One partition, three copies. Go step by step and watch the logs.',
    start: 'The record isn’t sent yet. Press Next.',
    tasks: [
      ['write', 'Follow a record from the producer to the consumer.'],
      ['failover', 'Follow what happens when the leader disappears.'],
      ['quorum', 'Stop enough controllers to lose the majority.'],
    ],
    init: () => ({ tour: 'write', step: -1, total: 3, up: 3 }),
    view(s) {
      if (s.tour === 'quorum') {
        const ok = s.up >= majority(s.total);
        return `<div class="cards" style="grid-template-columns:repeat(${s.total},minmax(0,1fr))">${Array.from({ length: s.total }, (_, i) =>
          card(`C${i + 1}`, i >= s.up ? 'Off' : ok && i === s.up - 1 ? 'Active' : 'Up', { c: i >= s.up ? undefined : 2, cls: i >= s.up ? 'off' : ok && i === s.up - 1 ? 'good' : '' })).join('')}</div>`
          + stats([[s.up, 'running'], [majority(s.total), 'needed'], [s.total - majority(s.total), 'may fail']]);
      }
      const x = steps(s)[Math.max(0, s.step)], idle = s.step < 0;
      const active = id => !idle && x.on.includes(id);
      const lead = x.lead ?? 2;
      const strip = b => {
        const name = `B${b}${lead === b ? ' leader' : ''}`, n = x.logs[b - 1];
        const cells = Array.from({ length: n }, (_, o) => ({ o, t: 'ABCDE'[o], c: o >= 3 ? 1 : 6,
          cls: x.down === b ? 'dim' : o >= x.hw ? 'wait' : active(String(b)) && o === n - 1 ? 'ok' : '' }));
        return `<div style="border-radius:8px;${active(String(b)) ? 'outline:3px solid var(--stage-ink);outline-offset:2px' : ''}">${tape(name, cells, { end: n < 5, next: n < 5 ? n : '' })}</div>`;
      };
      const people = s.tour === 'write'
        ? [['P', 'Producer', s.step >= 5 ? 'Has its answer' : idle ? 'Has a record to send' : 'Waiting for an answer', 1], ['C', 'Consumer', s.step >= 6 ? 'Has record D' : 'Waiting for offset 3', 0]]
        : [['PC', 'Clients', x.lead === 0 ? 'Retrying' : 'Reading and writing', 0], ['K', 'Controller', s.step >= 3 ? `Leader is broker ${x.lead}` : active('K') ? 'Broker 2 is gone' : 'Watching heartbeats', 2]];
      return tapes([1, 2, 3].map(strip))
        + `<div class="cards">${people.map(([id, n, body, c]) => card(n, body, { c, cls: !idle && x.on.includes(id) ? 'good' : '' })).join('')}</div>`
        + stats([[x.hw, 'high watermark'], [`${s.step + 1}/${steps(s).length}`, 'step']]);
    },
    controls: s => seg('tour', 'Tour', [['write', 'One record’s journey'], ['fail', 'The leader dies'], ['quorum', 'Controllers']], s.tour)
      + (s.tour === 'quorum'
        ? seg('total', 'Controllers in the cluster', [[3, 'Three'], [4, 'Four'], [5, 'Five']], s.total)
          + stepper('power', 'Running', s.up, 0, s.total)
        : btn('next', 'Next', { off: s.step >= steps(s).length - 1 }) + btn('back', 'Back', { alt: true, off: s.step < 0 })),
    set(s, name, api) {
      s.step = -1;
      if (name === 'total' || s.tour === 'quorum') {
        s.up = s.total;
        api.say(s.total === 4
          ? 'Four controllers need three for a majority, so only one may fail. That’s no better than three, which is why you use an odd number.'
          : `${s.total} controllers need ${majority(s.total)} for a majority. Stop them one at a time.`);
      } else api.say(s.tour === 'write' ? 'The record isn’t sent yet. Press Next.' : 'Broker 2 leads the partition. Press Next.');
    },
    on: {
      next(s, _, api) {
        s.step++;
        api.say(steps(s)[s.step].t);
        if (s.step === steps(s).length - 1) api.done(s.tour === 'write' ? 'write' : 'failover');
      },
      back(s, _, api) { s.step--; api.say(s.step < 0 ? 'Back at the start.' : steps(s)[s.step].t); },
      power(s, d, api) {
        s.up += Number(d);
        const need = majority(s.total);
        if (s.up < need) {
          api.done('quorum');
          api.say('No majority, so no decisions: no new leaders, no new topics, no setting changes. Partitions that already have a leader keep serving reads and writes, until a broker fails.', 'bad');
        } else api.say(`${s.up} of ${s.total} running, ${need} needed. ${s.up === need ? 'One more failure and the cluster can’t decide anything.' : 'The cluster can make decisions.'}`);
      },
    },
  },

  body: `<h2>Why it’s fast</h2>
    <ul class="points">
      <li><b>Sequential files.</b> Writing at the end and reading forward suits disks and lets the operating system read ahead.</li>
      <li><b>Page cache instead of its own cache.</b> Consumers that keep up read from memory, and the Java heap stays small.</li>
      <li><b>Zero copy.</b> The broker stores exactly the bytes the producer sent, so it can hand them to the network without touching them. This stops working when TLS is on, because the bytes must be encrypted first.</li>
      <li><b>Batches everywhere.</b> Producer, disk, replication and consumer all handle batches, compressed once by the producer.</li>
    </ul>
    <h2 style="margin-top:36px">But is it safe if nothing is flushed?</h2>
    <p>By default Kafka doesn’t force each write to disk. Its safety comes from copies on several machines, not from one disk. If all copies lose power at the same moment, recent records can be lost. That’s why replicas belong in different racks or availability zones (<code>broker.rack</code>).</p>
    <h2 style="margin-top:36px">What to watch</h2>
    <ul class="points">
      <li><b>OfflinePartitionsCount</b> above 0: a partition has no leader. Wake someone up.</li>
      <li><b>UnderMinIsrPartitionCount</b> above 0: producers with <code>acks=all</code> are getting errors.</li>
      <li><b>UnderReplicatedPartitions</b> above 0 for long: a broker is down or slow.</li>
      <li><b>Consumer lag</b>, per group and partition: the one your users feel.</li>
    </ul>`,

  java: [
    { text: 'Ask the cluster for the same picture: brokers, active controller, and each partition’s leader and in-sync replicas:', snippet: 'inspect' },
  ],

  settings: [
    ['process.roles', 'required in KRaft mode', '<code>broker</code>, <code>controller</code> or both. Both on one server is fine for development. In production, separate them so a busy broker can’t slow the controller down.'],
    ['controller.quorum.bootstrap.servers', 'required', 'Where to find the controllers. Older clusters use <code>controller.quorum.voters</code>, a fixed list that you can’t change without reconfiguring every server.'],
    ['advertised.listeners', 'default: same as listeners', 'The address the broker tells clients to use. If a client connects once and then times out, this is the first thing to check, especially with Docker or Kubernetes.'],
    ['broker.session.timeout.ms', 'default 9 seconds', 'How long the controller waits for a silent broker before it moves leadership away.'],
    ['broker.rack', 'no default', 'The rack or zone of the broker. When it’s set, Kafka spreads the copies of a partition over different racks.'],
    ['num.partitions, default.replication.factor', 'both default 1', 'Used for topics created without explicit values. One copy means one broken broker loses data, so raise the second to 3, or switch <code>auto.create.topics.enable</code> off and create topics on purpose.'],
  ],

  edges: [
    ['The client reaches the broker on the first try, then times out. Why?', '<p>The first connection only fetches metadata. After that the client uses the addresses in the answer, which come from <code>advertised.listeners</code>. If the broker advertises <code>kafka-1:9092</code> and your laptop can’t resolve that name, every real request fails.</p>'],
    ['All controllers are down. Does Kafka stop?', '<p>Not at once. Existing leaders keep serving reads and writes. But nothing can change: if a broker fails now, its partitions stay without a leader until the controllers have a majority again.</p>'],
    ['Do consumers always read from the leader?', '<p>By default, yes. With <code>client.rack</code> on the consumer and a rack-aware replica selector on the brokers, a consumer can read from a follower in its own zone. This saves cross-zone traffic and adds a little delay.</p>'],
    ['Why not simply use thousands of partitions?', '<p>Each one costs open files, memory in clients and brokers, replication requests, and work at failover, because every lost leader needs an election. KRaft made large numbers much cheaper than ZooKeeper did, but they’re not free.</p>'],
    ['What is tiered storage?', '<p>Closed segments move to cheap storage such as S3, and brokers keep only recent data on local disk. You can keep months of history, and a new broker has less to copy. It’s off by default, and you have to supply the plugin that talks to your storage.</p>'],
    ['A leader dies hard. How long is the partition unavailable, and what adds up?', '<p>Up to 9 seconds until the controller gives up on the broker, then a moment for the election and for spreading the metadata, then the clients’ retry pause and metadata refresh. Plan for about 10 seconds. A clean shutdown moves leaders first and takes well under a second per partition.</p><p>You can lower <code>broker.session.timeout.ms</code>, but then long pauses look like crashes. It’s better if your producers can wait: the 2-minute delivery timeout covers this easily.</p>'],
    ['The broker acknowledged my record, then all three machines lost power. Is it safe?', '<p>Not for certain. Acknowledged means it’s in the page cache of the in-sync replicas, not on disk. Different racks and power supplies make this unlikely. Forcing a flush per batch (<code>flush.messages=1</code>) closes the gap but costs a lot of throughput. In an interview, name the risk, and say that separate failure zones are the usual answer.</p>'],
    ['A follower keeps dropping out of the in-sync set and coming back. What do you check?', '<p>A replica leaves after 30 seconds without catching up (<code>replica.lag.time.max.ms</code>). Look for a slow disk, a full network card, long garbage collection, or a partition move without a throttle. If all partitions on one broker flap, it’s that broker. If it’s one partition, its write rate is too high for one replication thread. Each time, <code>acks=all</code> gets slower, because the leader waits for the slow follower until it’s thrown out.</p>'],
    ['A consumer starts reading from the beginning, and everyone’s latency rises. Why?', '<p>Old data isn’t in the page cache, so the broker reads it from disk and pushes fresh data out. Consumers at the end of the log and followers then need the disk too. Limit the replay with a quota, run it at night, or use tiered storage, where old segments come from object storage.</p>'],
    ['Leaders pile up on two of your six brokers. How did that happen, and does it matter?', '<p>After restarts, leadership stays with the brokers that took over. Leaders do most of the work, so those two get hot while the others idle. Every 5 minutes the controller moves leaders back to their preferred replica, if <code>auto.leader.rebalance.enable</code> is on, as it is by default. <code>kafka-leader-election.sh</code> does it at once. If the preferred leaders themselves are uneven, for example after adding brokers, you have to reassign partitions: new brokers get nothing by themselves.</p>'],
  ],

  quiz: [
    { q: 'When may a consumer read a record?', options: ['As soon as the leader has it', 'Once it’s below the high watermark', 'Once it’s flushed to disk'], answer: 1, why: 'Below the high watermark, every in-sync replica has the record, so a new leader will have it too.', hint: 'What had to move before the consumer could fetch?' },
    { q: 'How many controllers do you need to survive two failures?', options: ['Three', 'Four', 'Five'], answer: 2, why: 'With five, the remaining three are still a majority.', hint: 'Try four in the simulation and stop two.' },
    { q: 'Who picks the new leader when a broker dies?', options: ['The active controller', 'The consumers of the partition', 'The followers vote among themselves'], answer: 0, why: 'The controller chooses from the in-sync replicas and records the choice in the metadata log. Followers of a partition don’t vote.', hint: 'Which card lit up after the heartbeats stopped?' },
    { q: 'What makes Kafka’s writes safe by default?', options: ['A forced disk flush per record', 'Copies on several brokers', 'A backup every few seconds'], answer: 1, why: 'Writes go to the page cache and are replicated. The operating system writes them to disk later.', hint: 'The leader didn’t wait for the disk.' },
  ],
};
