import { btn, seg, stats, tape } from '../core.js';

const FOLLOW_MS = 1000;
const letter = id => String.fromCharCode(65 + id % 26);
const at = (s, id) => s.brokers.find(b => b.id === id);
const names = ids => ids.length === 1 ? `broker ${ids[0]}` : `brokers ${ids.slice(0, -1).join(', ')} and ${ids.at(-1)}`;

/** Removes brokers from the in-sync set. Below the minimum, they stay eligible to lead. */
function shrink(s, remove) {
  const before = s.isr;
  s.isr = s.isr.filter(id => !remove.includes(id));
  s.elr = s.isr.length >= s.minIsr ? []
    : [...new Set([...s.elr, ...before])].filter(id => !s.isr.includes(id));
}

/** The high watermark only moves while enough copies are in sync. */
function advance(s) {
  if (!s.leader || s.isr.length < s.minIsr) return [];
  s.hw = Math.max(s.hw, Math.min(...s.isr.map(id => at(s, id).log.length)));
  const log = at(s, s.leader).log, ready = s.waiting.filter(id => log.indexOf(id) >= 0 && log.indexOf(id) < s.hw);
  s.waiting = s.waiting.filter(id => !ready.includes(id));
  s.acked.push(...ready);
  return ready;
}

function follow(s, api) {
  if (!s.leader || s.slow) return;
  const lead = at(s, s.leader);
  for (const b of s.brokers) {
    if (!b.up || b === lead) continue;
    b.log = [...lead.log];
    if (!s.isr.includes(b.id)) s.isr.push(b.id);
  }
  s.isr.sort();
  if (s.isr.length >= s.minIsr) s.elr = [];
  const ready = advance(s);
  if (ready.length) api.say(`Every in-sync broker has ${ready.map(letter).join(', ')}. Now the producer gets its confirmation, and consumers can read it.`, 'good');
}

function lead(s, id) {
  s.leader = id;
  s.elr = s.elr.filter(x => x !== id);
  if (!s.isr.includes(id)) s.isr = [id];
  const log = at(s, id).log;
  const lost = s.acked.filter(x => !log.includes(x));
  s.acked = s.acked.filter(x => log.includes(x));
  s.waiting = s.waiting.filter(x => log.includes(x));
  s.lost.push(...lost);
  s.hw = Math.min(s.hw, log.length);
  // Followers throw away whatever the new leader never had.
  for (const b of s.brokers) if (b.up && b.id !== id) {
    let n = 0;
    while (n < b.log.length && b.log[n] === log[n]) n++;
    b.log = b.log.slice(0, n);
  }
  advance(s);
  return lost;
}

function choose(s, api) {
  const up = id => at(s, id).up;
  const clean = s.isr.find(up) ?? s.elr.find(up);
  const any = clean ?? (s.unclean ? s.brokers.find(b => b.up)?.id : undefined);
  if (any === undefined) { s.leader = 0; return null; }
  const lost = lead(s, any);
  api.later(FOLLOW_MS, follow);
  return { id: any, clean: clean !== undefined, lost };
}

const STYLE = `<style>.rp .tape>span{width:84px;font-size:14px}.rp .tape.x{opacity:.5}
.rp-lost{margin:12px 0 0;padding:9px 14px;border-radius:8px;background:var(--tape);color:var(--ink);box-shadow:inset 0 0 0 2px var(--bad);font-weight:700}</style>`;

export default {
  id: 'replication',
  title: 'Replication and acks',
  blurb: 'Three copies, one leader, and what "saved" means when a broker dies.',
  lead: 'Every partition has copies on several brokers. How safe your data is depends on one question: how many of those copies must exist before the producer hears "saved"?',
  intro: `<p>One copy is the <b>leader</b>. It takes all writes, and by default all reads. The others are <b>followers</b>, which keep fetching from the leader. Followers that keep up form the <b>in-sync replicas</b>, or ISR. If the leader dies, one of them takes over.</p>
    <p>The producer picks its promise with <code>acks</code>. The topic sets the floor with <code>min.insync.replicas</code>. You need both: either one alone still leaves a way to lose records.</p>`,

  lab: {
    title: 'Kill the leader',
    hint: 'One partition with three copies. Faded records are stored but not yet safe to read.',
    start: 'Broker 1 leads. Send a record and watch the followers copy it a second later.',
    tasks: [
      ['survive', 'With acks=all, store a record, stop the leader and lose nothing.'],
      ['reject', 'With acks=all, get a write refused because too few copies are in sync.'],
      ['lose', 'With acks=1, lose a record that the producer was told is saved.'],
    ],
    init: () => ({ acks: 'all', minIsr: 2, slow: false, unclean: false, leader: 1, isr: [1, 2, 3], elr: [], hw: 0, next: 0,
      acked: [], waiting: [], lost: [], brokers: [1, 2, 3].map(id => ({ id, up: true, log: [] })) }),
    view: s => `${STYLE}<div class="tapes rp">${s.brokers.map(b => {
      const role = !b.up ? 'stopped' : b.id === s.leader ? 'leader' : s.isr.includes(b.id) ? 'in sync' : s.elr.includes(b.id) ? 'eligible' : 'behind';
      return tape(`Broker ${b.id} ${role}`, b.log.map((id, o) => ({ o, t: letter(id), c: id % 6, cls: o >= s.hw ? 'wait' : '' })), { end: b.id === s.leader, next: b.log.length })
        .replace('class="tape"', `class="tape${b.up ? '' : ' x'}"`);
    }).join('')}</div>`
      + stats([[s.acked.length, 'confirmed and stored'], [`${s.isr.length} of 3`, 'copies in sync'], [s.lost.length, 'confirmed, then lost']])
      + (s.lost.length ? `<p class="rp-lost">Lost for good: ${s.lost.map(letter).join(', ')}</p>` : ''),
    controls: s => btn('send', 'Send record')
      + s.brokers.map(b => btn('power', `${b.up ? 'Stop' : 'Start'} broker ${b.id}`, { v: b.id, alt: true })).join('')
      + (s.slow && s.leader && s.isr.some(id => id !== s.leader) ? btn('wait', 'Wait 30 seconds', { alt: true }) : '')
      + seg('acks', 'Producer acks', [['1', 'acks=1'], ['all', 'acks=all']], s.acks)
      + seg('minIsr', 'min.insync.replicas', [[1, '1'], [2, '2'], [3, '3']], s.minIsr)
      + seg('slow', 'Followers', [[false, 'Copying'], [true, 'Stuck']], s.slow)
      + seg('unclean', 'Unclean leader election', [[false, 'Off'], [true, 'On']], s.unclean)
      + btn('reset', 'Start over', { alt: true }),
    set(s, name, api) {
      if (name === 'acks') api.say(s.acks === '1' ? 'The leader now confirms as soon as it has the record itself.' : 'The leader now waits for every in-sync copy before it confirms.');
      if (name === 'minIsr') {
        if (s.isr.length >= s.minIsr) s.elr = [];
        advance(s);
        api.say(`With <code>acks=all</code>, a write now needs ${s.minIsr} in-sync ${s.minIsr === 1 ? 'copy' : 'copies'} or it fails.${s.minIsr === 3 ? ' With three replicas, stopping any one broker blocks writes.' : ''}`);
      }
      if (name === 'slow') {
        api.say(s.slow ? 'The followers stopped copying, as in a network problem. They still count as in sync until <code>replica.lag.time.max.ms</code> runs out.' : 'The followers are copying again.');
        if (!s.slow) api.later(FOLLOW_MS, follow);
      }
      if (name === 'unclean') {
        api.say(s.unclean ? 'An out-of-date broker may now become leader. The partition stays available and records can disappear.' : 'Only a broker with every confirmed record may lead. The partition waits if there is none.');
        if (s.unclean && !s.leader) {
          const r = choose(s, api);
          if (r) api.say(`Broker ${r.id} took over although it was out of date. ${r.lost.length ? `Confirmed records lost: ${r.lost.map(letter).join(', ')}.` : 'This time nothing confirmed was missing.'}`, 'bad');
        }
      }
    },
    on: {
      send(s, _, api) {
        if (!s.leader) return api.say('No leader, so there is nobody to write to. The producer keeps retrying until <code>delivery.timeout.ms</code>.', 'bad');
        if (s.acks === 'all' && s.isr.length < s.minIsr) {
          api.done('reject');
          return api.say(`<code>NotEnoughReplicasException</code>. Only ${s.isr.length} in sync, the topic asks for ${s.minIsr}. The write is refused, so nobody is told "saved" when it isn't.`, 'bad');
        }
        const id = s.next++;
        at(s, s.leader).log.push(id);
        if (s.acks === '1') {
          s.acked.push(id);
          api.say(`Leader: "saved ${letter(id)}". The followers don't have it yet. If the leader dies now, it's gone.`);
        } else {
          s.waiting.push(id);
          api.say(`The leader stored ${letter(id)} and waits for the other in-sync copies before it confirms.`);
        }
        const ready = advance(s);
        if (ready.length) api.say(`Confirmed with <b>one</b> copy. <code>acks=all</code> means all copies <em>in sync</em>, and only the leader is left. That is why you set <code>min.insync.replicas</code> to 2.`, 'bad');
        api.later(FOLLOW_MS, follow);
      },
      wait(s, _, api) {
        shrink(s, s.isr.filter(id => id !== s.leader));
        const ready = advance(s);
        const failed = s.isr.length < s.minIsr ? s.waiting.splice(0) : [];
        api.say(`The followers were behind for longer than <code>replica.lag.time.max.ms</code>, so the leader dropped them from the ISR.${failed.length ? ` The producer gets an error for ${failed.map(letter).join(', ')}: written, but not to enough copies.` : ready.length ? ` ${ready.map(letter).join(', ')} counts as confirmed, with one copy.` : ''}`, 'bad');
      },
      power(s, v, api) {
        const b = at(s, +v);
        if (b.up) {
          b.up = false;
          const wasLeader = s.leader === b.id, stored = [...s.acked], safe = s.acks === 'all' && s.minIsr > 1;
          shrink(s, [b.id]);
          if (!wasLeader) {
            const ready = advance(s);
            return api.say(`Broker ${b.id} is down. ${s.leader ? `Broker ${s.leader} still leads` : 'There is still no leader'}, with ${s.isr.length ? names(s.isr) : 'nobody'} in sync.${ready.length ? ' Waiting records are confirmed.' : ''}${s.leader && s.isr.length < s.minIsr ? ' That is below the minimum.' : ''}`);
          }
          const r = choose(s, api);
          if (!r) return api.say('The partition is offline. No broker with all the confirmed records is running, and Kafka would rather wait than lose data. Start the last leader again, or allow an unclean election.', 'bad');
          if (r.lost.length) {
            if (r.clean) api.done('lose');
            return api.say(r.clean
              ? `Broker ${r.id} took over, but it never got ${r.lost.map(letter).join(', ')}. The producer was told "saved", so nobody will send it again.`
              : `Unclean election: broker ${r.id} was out of date. Confirmed records lost: ${r.lost.map(letter).join(', ')}.`, 'bad');
          }
          if (stored.length && safe && !s.lost.length) api.done('survive');
          return api.say(`Broker ${r.id} took over. ${stored.length ? 'It had every confirmed record, so nothing was lost.' : 'There was nothing to lose yet. Send a record first.'}`, 'good');
        }
        b.up = true;
        if (!s.leader) {
          const r = choose(s, api);
          return r ? api.say(`Broker ${r.id} is back and leads again. ${r.lost.length ? `Lost: ${r.lost.map(letter).join(', ')}.` : 'Its confirmed records are all there.'}`, r.lost.length ? 'bad' : 'good')
            : api.say(`Broker ${b.id} is running but may be missing records, so it's not allowed to lead.`, 'bad');
        }
        const log = at(s, s.leader).log;
        const extra = b.log.filter((id, i) => log[i] !== id);
        b.log = b.log.filter((id, i) => log[i] === id);
        api.say(`Broker ${b.id} is back as a follower. ${extra.length ? `It drops ${extra.map(letter).join(', ')}, which the new leader never had. ` : ''}${s.slow ? 'It can\'t catch up while copying is stuck.' : 'It copies what it missed and then counts as in sync again.'}`);
        api.later(FOLLOW_MS, follow);
      },
    },
  },

  body: `<h2>What each promise covers</h2>
    <ul class="points">
      <li><b><code>acks=0</code></b>: the producer doesn't wait at all. It never finds out about a failure. Fine for metrics you can afford to miss.</li>
      <li><b><code>acks=1</code></b>: the leader has it. You lose the record if that broker dies before a follower copies it.</li>
      <li><b><code>acks=all</code></b>: every copy that is currently in sync has it. This is the default. Together with <code>min.insync.replicas=2</code>, at least two copies exist.</li>
    </ul>
    <p>The usual choice for data you care about is <b>three replicas, a minimum of two in sync, acks=all</b>. You can lose one broker and keep writing. If you lose two, writes stop but confirmed records stay.</p>
    <p>Consumers only see records below the <b>high watermark</b>, the point that all in-sync copies have reached. Without that rule, a consumer could act on a record that disappears with the next leader change.</p>`,

  java: [
    { text: 'Set the floor when you create the topic. This takes six partitions with three copies each:', snippet: 'durable-topic' },
    { text: 'And ask for the promise in the producer:', snippet: 'durable-producer' },
    { text: 'The part people forget is what your code does when the send fails in the end:', snippet: 'durable-send' },
  ],

  settings: [
    ['replication.factor', 'broker default 1', 'Number of copies, set per topic. Use 3 in production. More than the number of brokers isn\'t possible.'],
    ['min.insync.replicas', 'default 1', 'The floor for <code>acks=all</code>. Use 2 with three replicas. If you set it equal to the replication factor, one broker restart blocks all writes.'],
    ['acks', 'default all', '<code>all</code>, <code>1</code> or <code>0</code>. Since Kafka 3.0 the default is <code>all</code>.'],
    ['unclean.leader.election.enable', 'default false', 'Whether an out-of-date copy may lead when nothing better is left. Turn it on only where being available matters more than losing records.'],
    ['replica.lag.time.max.ms', 'default 30 seconds', 'How long a follower may stay behind before it leaves the ISR.'],
    ['broker.rack', 'default none', 'Tells Kafka which zone a broker is in, so the copies of a partition go to different zones.'],
  ],

  edges: [
    [`Is acks=all enough on its own?`, `<p>No. It means all replicas <em>in sync right now</em>. If two of three have fallen out, the leader alone counts as "all", and one disk failure loses the record. <code>min.insync.replicas=2</code> closes that gap by refusing the write. You can reproduce it above: set the minimum to 1, make the followers stick and wait 30 seconds.</p>
<p>Then ask what the application does with the refusal. A producer that logs the exception and carries on has lost the record just the same.</p>`],
    [`Why not set min.insync.replicas to 3 with three replicas?`, `<p>It sounds safest, but every restart, patch or crash of a single broker then blocks all writes with <code>acks=all</code>. You gain a third guaranteed copy and give up all tolerance for failures.</p>
<p>The trade-off in general: with N replicas and a minimum of M, writes survive N − M failures, and a confirmed record survives M − 1. Three and two give you one of each. If you need to patch one broker <em>and</em> survive a crash at the same time, go to four or five replicas with a minimum of two or three, and pay for the disk and network.</p>`],
    [`How do you lay out replicas over three availability zones?`, `<p>Set <code>broker.rack</code> to the zone. With replication factor 3, Kafka then puts one copy in each. Losing a zone leaves two copies, writes go on with a minimum of two, and leadership moves to the other zones.</p>
<p>Check three things people forget. First, the remaining brokers must carry the full load, so normal peaks should stay below two thirds of capacity. Second, the KRaft controllers must also sit in three zones, or their majority goes with one. Third, every write crosses zones, which adds a millisecond or so to <code>acks=all</code> and shows up on a cloud bill. With only two zones, no layout keeps both safety and writes through the loss of either one.</p>`],
    [`When would you turn on unclean leader election?`, `<p>It is a choice between availability and consistency for the moment when no good copy is left. Off, the partition is unavailable until one returns. On, it works again at once, and confirmed records may be gone.</p>
<p>The loss isn't tidy. The new leader reuses offsets, so a consumer that had read offset 100 may find a <em>different</em> record there, and downstream systems contain data the log no longer has. Acceptable for metrics or logs, not for orders or balances. Set it per topic, and alert on <code>UncleanLeaderElectionsPerSec</code>.</p>`],
    [`What are leader epochs, and which bug did they fix?`, `<p>Each new leader gets a higher number, its <b>epoch</b>, and every batch in the log carries the epoch it was written in.</p>
<p>Before that, a restarted follower cut its log back to its own high watermark. But a follower learns the high watermark one fetch late, so it could throw away a record that was already confirmed. If the leader died at that moment, the follower became leader and the record was gone for good. In another variant, two replicas ended up with different records at the same offset.</p>
<p>Now a returning follower asks the leader where its last epoch ended and cuts only at the point where the two logs really differ. Epochs also fence old leaders: a request with an outdated epoch is rejected.</p>`],
    [`What are eligible leader replicas?`, `<p>When the ISR falls below the minimum, the high watermark stops moving. A broker that leaves the ISR after that point can't be missing any confirmed record, so it is safe as leader. The controller remembers these brokers as ELR and can elect one when the ISR is empty.</p>
<p>It solves the "last replica standing" problem. Previously only the last member of the ISR could lead, so if that one disk died, you had to choose between staying offline and an unclean election, even with a complete copy next to it. New clusters have it on by default since Kafka 4.1.</p>`],
    [`Can consumers read from followers, and should they?`, `<p>Yes. Set <code>replica.selector.class</code> on the brokers to the <code>RackAwareReplicaSelector</code> and <code>client.rack</code> on the consumer, and it reads from a copy in its own zone. The main reason is cost: with several consumer groups, reads across zones often outweigh the writes.</p>
<p>The trade-off is freshness. A follower learns the high watermark a little later than the leader, so records arrive slightly later. It isn't a fix for a hot partition's writes, which still all go to one leader.</p>`],
    [`Does Kafka write to disk before it confirms? What if the power goes?`, `<p>Not by default. A record goes to the operating system's page cache, and the system writes it to disk later. Kafka relies on several machines not failing in the same instant. That is a sound bet across zones, and a poor one if all three brokers share a rack and a power supply.</p>
<p>You can force it with <code>flush.messages=1</code>, but throughput drops sharply. Spreading the replicas is the better answer.</p>`],
    [`UnderReplicatedPartitions is above zero. What do you check?`, `<p>First, is it one broker or all of them? If every affected partition has a replica on the same broker, that broker is down, slow or out of disk. If it's spread around, suspect the network, an overloaded cluster or a reassignment that is running.</p>
<p>Then judge how urgent it is. <code>UnderMinIsrPartitionCount</code> above zero means producers with <code>acks=all</code> are failing now. <code>AtMinIsrPartitionCount</code> means the next failure will do it. <code>OfflinePartitionsCount</code> means there's no leader at all. During a rolling restart, wait for zero under-replicated partitions before you stop the next broker.</p>`],
  ],

  quiz: [
    { q: 'Three replicas, min.insync.replicas=2, acks=all. How many brokers can fail while writes keep working?', options: ['None', 'One', 'Two'], answer: 1, why: 'With one down, two copies are still in sync and that meets the minimum. With two down, writes are refused.', hint: 'Count how many copies must be left.' },
    { q: 'What does acks=all wait for?', options: ['All replicas of the partition', 'A majority of the replicas', 'All replicas that are in sync at that moment'], answer: 2, why: 'A broker that is down or far behind isn\'t waited for. This is also why you need min.insync.replicas.', hint: 'Try it with one broker stopped.' },
    { q: 'All in-sync replicas are down. One old, out-of-date replica is running. What happens by default?', options: ['The partition is offline until a good replica returns', 'The old replica becomes leader', 'Kafka creates an empty partition'], answer: 0, why: 'Unclean leader election is off by default. Kafka gives up availability to keep the data.', hint: 'Which setting would allow the old one to lead?' },
    { q: 'A record is stored on the leader, but not yet on the followers. Can a consumer read it?', options: ['Yes, consumers read from the leader', 'No, it is above the high watermark', 'Only with isolation.level=read_uncommitted'], answer: 1, why: 'Consumers only get records that all in-sync replicas have, so they never act on one that could still vanish.', hint: 'In the simulation, those records were faded.' },
  ],
};
