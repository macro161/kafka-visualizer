import { btn, seg, stats } from '../core.js';
import { assignSticky } from '../kafka.js';

const PEOPLE = { A: ['Ada', 0], B: ['Ben', 2], C: ['Cleo', 3], D: ['Dan', 4] };
const PARTITIONS = 6, WINDOW = 60, EVENT = 5;
// How long partitions stop while the group agrees. Made up, but in a believable proportion.
const PAUSE = { eager: 4, cooperative: 4, consumer: 1 };
const SESSION = 45, RESTART = 10;
const PROTOCOLS = [['eager', 'Eager'], ['cooperative', 'Cooperative'], ['consumer', 'New protocol']];

const EVENTS = {
  join: 'Dan joins',
  crash: 'Cleo crashes',
  restart: 'Cleo restarts',
  leave: 'Cleo shuts down',
  slow: 'Cleo is too slow',
};

/** Works out who reads each partition, second by second, after one event. */
function simulate(protocol, event, isStatic) {
  let owner = ['A', 'A', 'B', 'B', 'C', 'C'];
  const rows = Array.from({ length: PARTITIONS }, () => Array(WINDOW).fill(null));
  const stoppedUntil = Array(PARTITIONS).fill(0);
  let down = false, rebalances = 0, moved = 0;
  const steps = new Map();
  const at = (t, fn) => steps.set(t, fn);
  const rebalance = (t, members) => {
    const next = assignSticky(owner, PARTITIONS, members);
    next.forEach((o, p) => {
      const changes = o !== owner[p];
      moved += changes;
      if (changes || protocol === 'eager') stoppedUntil[p] = Math.max(stoppedUntil[p], t + PAUSE[protocol]);
    });
    owner = next;
    rebalances++;
  };

  if (event === 'join') at(EVENT, t => rebalance(t, ['A', 'B', 'C', 'D']));
  if (event === 'leave' || event === 'crash') {
    // A static member does not announce that it leaves, so a clean stop looks like a crash.
    const wait = event === 'crash' || isStatic ? SESSION : 0;
    at(EVENT, t => { down = true; if (!wait) rebalance(t, ['A', 'B']); });
    if (wait) at(EVENT + wait, t => rebalance(t, ['A', 'B']));
  }
  if (event === 'restart') {
    at(EVENT, t => { down = true; if (!isStatic) rebalance(t, ['A', 'B']); });
    at(EVENT + RESTART, t => { down = false; if (!isStatic) rebalance(t, ['A', 'B', 'C']); });
  }
  if (event === 'slow') {
    down = true;
    if (!isStatic) at(EVENT, t => rebalance(t, ['A', 'B']));
    at(EVENT + RESTART, t => { down = false; if (!isStatic) rebalance(t, ['A', 'B', 'C']); });
  }

  for (let t = 0; t < WINDOW; t++) {
    steps.get(t)?.(t);
    for (let p = 0; p < PARTITIONS; p++) {
      rows[p][t] = t < stoppedUntil[p] || (down && owner[p] === 'C') ? null : owner[p];
    }
  }
  return { rows, rebalances, moved, stopped: rows.flat().filter(o => o === null).length };
}

const runs = row => row.reduce((out, who, t) => {
  if (out.at(-1)?.who === who) out.at(-1).n++;
  else out.push({ who, n: 1, t });
  return out;
}, []);

function explain(s) {
  const { protocol, event, isStatic, result } = s;
  const name = PROTOCOLS.find(p => p[0] === protocol)[1];
  if (event === 'join') return protocol === 'eager'
    ? ['All six partitions stopped, although only two had to move. That is the "stop the world" rebalance.', 'bad']
    : [`${name}: only the two partitions that moved to Dan stopped. The other four never paused.`, 'good'];
  if (event === 'crash') return [`Nobody knew Cleo was gone until her heartbeats had been missing for ${SESSION} seconds. Her partitions waited all that time, and the protocol made little difference.`, 'bad'];
  if (event === 'restart') return isStatic
    ? [`Cleo came back within the session timeout under the same <code>group.instance.id</code>. Zero rebalances: only her own two partitions waited.`, 'good']
    : [`Two rebalances for one deploy: one when Cleo left, one when she came back. Now picture that for every pod in a rolling restart. Try static membership.`, 'bad'];
  if (event === 'leave') return isStatic
    ? ['A static member doesn\'t say goodbye, so a planned shutdown looks like a crash and the group waits for the session timeout. This is the price of static membership.', 'bad']
    : ['Cleo called <code>close()</code>, which tells the group she is leaving. Her partitions were handed over straight away.', 'good'];
  return isStatic
    ? ['Cleo went over <code>max.poll.interval.ms</code>. As a static member she only stopped sending heartbeats, and she was back before the session timeout. No rebalance.', '']
    : ['Cleo went over <code>max.poll.interval.ms</code> while still working on a batch. Her partitions moved, so those records are processed a second time and her late commit fails.', 'bad'];
}

function run(s, api) {
  if (!s.event) return;
  s.result = simulate(s.protocol, s.event, s.isStatic);
  s.run++;
  s.tried[`${s.event}-${s.protocol}`] = true;
  api.say(...explain(s));
  if (s.tried['join-eager'] && (s.tried['join-cooperative'] || s.tried['join-consumer'])) api.done('compare');
  if (s.event === 'crash') api.done('crash');
  if (s.event === 'restart' && s.isStatic) api.done('static');
}

const STYLE = `<style>
.rb{background:var(--tape);color:var(--ink);border-radius:6px;padding:12px 12px 8px}
.rb-row{display:grid;grid-template-columns:30px minmax(0,1fr);align-items:center;margin-bottom:5px;font-weight:800;font-size:14px}
.rb-track{display:flex;height:28px;border-radius:3px;overflow:hidden}
.rb.play .rb-track{animation:rb-open 1.1s linear}
@keyframes rb-open{from{clip-path:inset(0 100% 0 0)}to{clip-path:inset(0)}}
.rb-track i{display:grid;place-items:center;font-style:normal;color:#fff;font-size:13px;overflow:hidden;white-space:nowrap}
.rb-track .stop{color:var(--ink);background:repeating-linear-gradient(135deg,transparent 0 4px,color-mix(in srgb,var(--bad) 60%,transparent) 4px 7px);box-shadow:inset 0 0 0 2px var(--bad)}
.rb-axis{display:flex;justify-content:space-between;margin-left:30px;font-size:13px;color:var(--soft);font-variant-numeric:tabular-nums}
</style>`;

export default {
  id: 'rebalancing',
  title: 'Rebalancing',
  blurb: 'What happens to everyone else when one consumer joins, stops, stalls or dies.',
  lead: 'A rebalance is the group agreeing again on who reads which partition. It is normal, but every one costs some reading time, and a badly tuned group can spend its day doing nothing else.',
  intro: `<p>A rebalance starts when a consumer joins, leaves, crashes or is thrown out, when partitions are added, or when the subscription changes. One broker acts as the <b>group coordinator</b> and keeps track of the members.</p>
    <p>Kafka has two ways to notice a problem. <b>Heartbeats</b> come from a background thread and prove that the process is alive. <b>Calls to <code>poll()</code></b> prove that your code is still making progress. Missing either one costs a consumer its partitions.</p>`,

  lab: {
    title: 'Disturb a group of three',
    hint: 'Six partitions over one minute. Colour shows who is reading, stripes show nobody is.',
    start: 'Ada, Ben and Cleo read two partitions each. Pick something to happen five seconds in.',
    tasks: [
      ['compare', 'Let Dan join with the eager protocol, then with one of the other two.'],
      ['crash', 'Crash Cleo and see how long her partitions wait.'],
      ['static', 'Restart Cleo without causing a rebalance.'],
    ],
    init: () => ({ protocol: 'eager', isStatic: false, event: '', run: 0, tried: {}, result: null }),
    view: s => {
      const rows = s.result?.rows ?? ['A', 'A', 'B', 'B', 'C', 'C'].map(o => Array(WINDOW).fill(o));
      const fresh = s.result && s.run !== s.drawn;
      s.drawn = s.run;
      return `${STYLE}<div class="rb ${fresh ? 'play' : ''}">${rows.map((row, p) => `<div class="rb-row"><span>P${p}</span><div class="rb-track">${runs(row).map(r =>
        `<i class="${r.who ? `f${PEOPLE[r.who][1]}` : 'stop'}" style="width:${100 * r.n / WINDOW}%">${r.n >= 9 ? (r.who ? PEOPLE[r.who][0] : 'stopped') : ''}</i>`).join('')}</div></div>`).join('')}
        <div class="rb-axis"><span>0 s</span><span>15</span><span>30</span><span>45</span><span>60 s</span></div></div>`
        + stats([[s.result?.stopped ?? 0, 'partition-seconds stopped'], [s.result?.moved ?? 0, 'partition moves'], [s.result?.rebalances ?? 0, 'rebalances']]);
    },
    controls: s => Object.entries(EVENTS).map(([v, label]) => btn('event', label, { v, alt: s.event !== v })).join('')
      + seg('protocol', 'Rebalance protocol', PROTOCOLS, s.protocol)
      + seg('isStatic', 'Static membership', [[false, 'Off'], [true, 'On (group.instance.id)']], s.isStatic),
    set: (s, _, api) => run(s, api),
    on: { event(s, v, api) { s.event = v; run(s, api); } },
  },

  body: `<p>The 45-second session timeout is Kafka's real default. The other times are illustrative: 4 seconds for a classic rebalance, 1 second for the new protocol, 10 seconds for a restart. Real ones depend on your group size and on how long your code takes to let go of its partitions.</p>
    <h2>Three generations of the same idea</h2>
    <ul class="points">
      <li><b>Eager.</b> Everyone gives up everything, joins again and gets a new assignment. Simple, and the whole group stops. <code>RangeAssignor</code> works this way.</li>
      <li><b>Cooperative.</b> Members keep what they have and give up only what has to move. It takes two quick rounds, but unaffected partitions keep flowing. Use <code>CooperativeStickyAssignor</code>.</li>
      <li><b>The new protocol</b> (KIP-848, production-ready since Kafka 4.0). The broker works out the assignment and moves each partition with ordinary heartbeats. There's no moment when the whole group waits. You switch it on with <code>group.protocol=consumer</code>.</li>
    </ul>
    <p>Java clients in 4.x still use the classic protocol unless you opt in. Kafka's published plan is to make the new one the default in 5.0.</p>`,

  java: [
    { text: 'A consumer on the new protocol, with static membership. Give each running instance its own stable ID, such as the pod name of a StatefulSet:', snippet: 'rebalance-config' },
    { text: 'If you commit by hand, commit before a partition leaves you. Note that <em>revoked</em> and <em>lost</em> are different situations:', snippet: 'rebalance-listener' },
  ],

  settings: [
    ['group.protocol', 'default classic', 'Set it to <code>consumer</code> for the new protocol. The settings <code>session.timeout.ms</code>, <code>heartbeat.interval.ms</code> and <code>partition.assignment.strategy</code> can\'t be used with it, because the broker controls them.'],
    ['max.poll.interval.ms', 'default 5 minutes', 'The longest your code may take between two polls. Raise it, or lower <code>max.poll.records</code>, if a batch can take longer.'],
    ['session.timeout.ms', 'default 45 seconds', 'How long the group waits for heartbeats before it calls a consumer dead. Lower finds crashes sooner, but short network trouble then causes rebalances. With the new protocol, the broker setting is <code>group.consumer.session.timeout.ms</code>.'],
    ['heartbeat.interval.ms', 'default 3 seconds', 'Keep it at a third of the session timeout or less, so that one lost heartbeat does no harm.'],
    ['group.instance.id', 'default none', 'Turns on static membership. It must be unique per running instance. Two consumers with the same ID fence each other.'],
    ['partition.assignment.strategy', 'default Range, CooperativeSticky', 'With both listed, the group uses Range, which is eager. To go cooperative, remove <code>RangeAssignor</code> in one rolling restart.'],
  ],

  edges: [
    [`The group rebalances over and over. How do you diagnose a rebalance storm?`, `<p>Start with what changed: a deploy, traffic, or a slow dependency. Then look at three signals.</p>
<ul class="points"><li><b>The reason in the coordinator's log.</b> It says whether members leave, time out or join.</li>
<li><b><code>time-between-poll-max</code></b> compared with <code>max.poll.interval.ms</code>. If it is close to the limit, processing is too slow for the batch size.</li>
<li><b><code>rebalance-rate-per-hour</code> and <code>failed-rebalance-rate-per-hour</code></b> on the consumers.</li></ul>
<p>The classic storm feeds itself. A slow database pushes one member over the poll limit. Its partitions go to the others, who now have more to do and go over the limit too, while the uncommitted batch is processed again and adds more load. Break the loop first: lower <code>max.poll.records</code> or raise the interval. Then fix the slow call.</p>`],
    [`Why does Kafka have two timeouts instead of one?`, `<p>They catch different failures. A <b>crash</b> or network cut stops the heartbeats, and <code>session.timeout.ms</code> (45 seconds) finds it. A <b>hang</b>, such as a deadlock or a call without a timeout, doesn't stop heartbeats, because a background thread sends them. Only <code>max.poll.interval.ms</code> (5 minutes) finds that.</p>
<p>So the worst case differs a lot: a dead process holds its partitions for under a minute, a hung one for up to five. If five minutes of lag is too much, put timeouts on every external call. That beats lowering the interval until normal batches trip it.</p>`],
    [`How would you run consumers on Kubernetes so that a deploy hurts least?`, `<p>With a <b>StatefulSet</b>, each pod keeps its name, so use the pod name as <code>group.instance.id</code>. If a pod is back within the session timeout, there is no rebalance at all. Set the timeout to cover the real restart time, image pull and JVM start included.</p>
<p>The price: a pod that is gone for good blocks its partitions for that whole timeout. Scaling down also takes that long, unless something removes the member with <code>Admin.removeMembersFromConsumerGroup</code>.</p>
<p>With a <b>Deployment</b>, pod names change, so static membership brings nothing. Use the new protocol or the cooperative assignor, handle SIGTERM by calling <code>wakeup()</code> and then <code>close()</code>, and allow enough <code>terminationGracePeriodSeconds</code> to finish the current batch. In both cases, don't let a liveness probe fail only because lag is high. It would restart the pods exactly when you need them.</p>`],
    [`Processing one record can take ten minutes. What are your options?`, `<ul class="points"><li><b>Raise <code>max.poll.interval.ms</code></b> and set <code>max.poll.records=1</code>. Simple, but a hung consumer is noticed later.</li>
<li><b>Pause and keep polling.</b> Give the work to another thread, <code>pause()</code> the partition and continue calling <code>poll()</code>, which returns nothing for it. Commit only what is finished. You take on more code and must handle revocation while work is running.</li>
<li><b>Use Kafka only as the trigger.</b> Store the job in a database or workflow engine, commit, and track progress there. Often the best answer for jobs this long.</li>
<li><b>A share group</b>, if order doesn't matter. Workers can renew their hold on a record while they work.</li></ul>`],
    [`What is the difference between revoked and lost?`, `<p><b>Revoked</b> means you still own the partition for a moment, so commit and close local state. <b>Lost</b> means you were already removed and someone else may be reading it. A commit would fail, and flushing state to a shared store could overwrite the new owner's work. If you only implement <code>onPartitionsRevoked</code>, the default <code>onPartitionsLost</code> calls it, which is a common source of confusing errors.</p>`],
    [`What is a CommitFailedException telling you?`, `<p>That the group moved on without you, usually because a batch took too long. Retrying the commit is pointless. The records you just processed will be delivered to another member, so the side effects happen twice unless processing is idempotent.</p>
<p>There is a harder variant: the old member is <em>still working</em> while the new one starts. Two processes then write for the same key at once. If that can do damage, protect the target system: a version check, a unique event ID, or a fencing token such as the record's offset.</p>`],
    [`How do you move a live group from eager to cooperative, or to the new protocol?`, `<p><b>To cooperative:</b> the default list contains both Range and CooperativeSticky, and the group picks Range because every member lists it first. One rolling restart that leaves only <code>CooperativeStickyAssignor</code> completes the move. If your old configuration names only Range, you need two rounds: first add the new assignor, then remove the old one.</p>
<p><b>To the new protocol:</b> brokers on 4.0 or later convert the group online. Roll out <code>group.protocol=consumer</code> pod by pod, and both kinds of member work together during the change. Remove the three settings it rejects first, and check for custom client-side assignors, which it doesn't support.</p>`],
    [`Do rebalances get worse with group size?`, `<p>With the classic protocol, yes. Every member has to join again before anyone gets an assignment, so the slowest member sets the pace. A group of several hundred can take minutes, and a rolling restart triggers that once or twice per pod. The new protocol has no such barrier: a member that is slow to let go delays only the partitions it holds.</p>
<p>Large local state makes it worse again. Kafka Streams has to rebuild a store before it can process a partition, and that is why it has sticky assignment and standby replicas.</p>`],
  ],

  quiz: [
    { q: 'Processing one batch sometimes takes seven minutes. What happens with default settings?', options: ['Nothing, because heartbeats continue in the background', 'The consumer is removed from the group and the batch is processed again elsewhere', 'Kafka pauses the partition until the consumer is ready'], answer: 1, why: 'The limit between polls is five minutes. After that the partitions move, and uncommitted records are delivered again.', hint: 'There are two timeouts. One watches the process, the other watches poll().' },
    { q: 'What does cooperative rebalancing improve over eager?', options: ['Partitions that stay with their consumer keep being read', 'Crashed consumers are found sooner', 'A group can have more consumers than partitions'], answer: 0, why: 'Only partitions that change owner stop. Finding a crash still depends on the session timeout.', hint: 'Compare the stripes for Dan joining.' },
    { q: 'You want rolling deploys without rebalances. What do you set?', options: ['A very short session.timeout.ms', 'enable.auto.commit=false', 'A stable group.instance.id per instance, with restarts shorter than the session timeout'], answer: 2, why: 'A static member that returns in time gets its old partitions back and the group never has to react.', hint: 'It was the one switch that brought rebalances down to zero.' },
    { q: 'With group.protocol=consumer, who calculates the assignment?', options: ['The first consumer that joined', 'The group coordinator on the broker', 'Each consumer for itself'], answer: 1, why: 'The classic protocol elects a consumer as leader to do it. The new protocol moves that work to the broker.', hint: 'Client-side assignors cannot be used with it.' },
  ],
};
