import { btn, card, plural, seg, tape } from '../core.js';

/* ---- Part 1: two writes ---- */
const world = () => ({ phase: 0, orders: [], outbox: [], topic: [], shipped: {}, ignored: 0, note: '' });
const last = s => s.w.orders.length + s.w.ghosts;
const STEPS = {
  db: ['Save order in database', 'Send event to Kafka'],
  kafka: ['Send event to Kafka', 'Save order in database'],
  outbox: ['Save order and outbox row', 'Relay sends the event', 'Relay deletes the row'],
};
function send(s, n) {
  const w = s.w;
  w.topic.push({ o: w.topic.length, t: `#${n}`, c: n % 6, cls: 'new' });
  if (s.inbox && w.shipped[n]) { w.ignored++; return 'ignored'; }
  w.shipped[n] = (w.shipped[n] ?? 0) + 1;
  return w.shipped[n] > 1 ? 'twice' : 'once';
}

/* ---- Part 2: schema changes, by the rules Avro uses to match a reader and a writer ---- */
const CHANGES = {
  addDefault: { label: 'Add a field with a default', oldV: '{ id, amount }', newV: '{ id, amount, currency = "EUR" }', mode: 'FULL',
    newReadsOld: [true, 'fills in <code>currency = "EUR"</code>'], oldReadsNew: [true, 'ignores <code>currency</code>'] },
  addRequired: { label: 'Add a field, no default', oldV: '{ id, amount }', newV: '{ id, amount, currency }', mode: 'FORWARD',
    newReadsOld: [false, 'needs <code>currency</code>, and the old event has none'], oldReadsNew: [true, 'ignores <code>currency</code>'] },
  remove: { label: 'Remove a field that had no default', oldV: '{ id, amount, email }', newV: '{ id, amount }', mode: 'BACKWARD',
    newReadsOld: [true, 'ignores <code>email</code>'], oldReadsNew: [false, 'needs <code>email</code>, and the new event has none'] },
  rename: { label: 'Rename amount to total', oldV: '{ id, amount }', newV: '{ id, total }', mode: 'none of them',
    newReadsOld: [false, 'looks for <code>total</code> and finds <code>amount</code>'], oldReadsNew: [false, 'looks for <code>amount</code> and finds <code>total</code>'] },
};
const STAGES = ['Deploy the first side', 'Deploy the other side', 'Replay from offset 0'];
const schemaStart = () => ({ stage: 0, events: [1, 1, 1], broken: false });
const versions = s => ({
  producer: s.sc.stage >= (s.first === 'producers' ? 1 : 2) ? 2 : 1,
  consumer: s.sc.stage >= (s.first === 'consumers' ? 1 : 2) ? 2 : 1,
});
function reads(s, reader, writer) {
  const c = CHANGES[s.change];
  if (reader === writer) return [true, 'same version'];
  return reader === 2 ? c.newReadsOld : c.oldReadsNew;
}

export default {
  id: 'event-design',
  title: 'Events, schemas and the outbox',
  blurb: 'Why two writes go wrong, how events change over time and what to put in them.',
  lead: 'Kafka keeps what you give it. Whether the right event gets there, and whether every team can still read it next year, is your design.',
  intro: `<p>A service saves an order and tells the others about it. Those are <b>two writes to two systems</b>, and no transaction covers both. If the process dies in between, the database and Kafka disagree forever. This is the <b>dual-write problem</b>, and it comes up in almost every design interview.</p>
    <p>The second problem is slower. Events stay in the topic, and producers and consumers are deployed on different days. So old code meets new events and new code meets old ones. A schema change has to survive both.</p>`,

  lab: {
    title: 'Break the contract, then repair it',
    hint: 'Switch between the two problems. Each has its own crash.',
    start: 'Save the first order. Then either take the next step or crash.',
    tasks: [
      ['dual', 'Crash between the two writes in both orders. One loses an event, the other invents an order.'],
      ['outbox', 'With the outbox, crash right after saving. Then see the event still get out.'],
      ['inbox', 'Crash the relay after it sent an event, and let the inbox catch the duplicate.'],
      ['break', 'Break a consumer with a schema change.'],
      ['safe', 'Finish a rollout, replay included, in which every read works.'],
    ],
    init: () => ({ part: 'write', way: 'db', inbox: false, w: { ...world(), ghosts: 0 }, seen: {}, pending: null, resent: null,
      change: 'addRequired', first: 'consumers', sc: schemaStart() }),

    view: s => {
      if (s.part === 'schema') {
        const v = versions(s), c = CHANGES[s.change], from = s.sc.stage === 3 || s.sc.stage === 0 ? 0 : s.sc.events.length - 2;
        const cells = s.sc.events.map((e, i) => {
          const [ok] = reads(s, v.consumer, e);
          return { o: i, t: `v${e}`, c: e === 1 ? 6 : 3, cls: i >= from ? (ok ? 'ok' : 'bad') : 'dim' };
        });
        return tape('orders', cells, { next: cells.length, end: true })
          + `<div class="cards">${card(`Producer v${v.producer}`, `writes <code>${v.producer === 1 ? c.oldV : c.newV}</code>`, { c: v.producer === 1 ? 6 : 3 })}
            ${card(`Consumer v${v.consumer}`, `expects <code>${v.consumer === 1 ? c.oldV : c.newV}</code>`, { c: v.consumer === 1 ? 6 : 3 })}</div>`;
      }
      const w = s.w, rows = list => (list.length ? list.map(n => `#${n}`).join(', ') : 'empty');
      const ships = Object.entries(w.shipped).map(([n, times]) =>
        `#${n}${times > 1 ? ` <b>${times} times</b>` : ''}${w.orders.includes(+n) ? '' : ' <b>(no such order)</b>'}`).join(', ');
      const twice = Object.values(w.shipped).some(x => x > 1);
      const missing = w.orders.filter(n => !w.shipped[n] && !w.outbox.includes(n) && !(s.way === 'db' && s.pending === n));
      return `<div class="cards" style="margin:0 0 12px">${card('Order database', `orders: ${rows(w.orders)}${s.way === 'outbox' ? `<br>outbox: ${rows(w.outbox)}` : ''}${missing.length ? `<br><b>${missing.map(n => `#${n}`).join(', ')} never announced</b>` : ''}`, { c: 0, cls: missing.length ? 'alert' : '' })}</div>`
        + tape('orders', w.topic, { next: w.topic.length, end: true })
        + `<div class="cards">${card('Shipping service', `shipped: ${ships || 'nothing yet'}${s.inbox ? `<br>duplicates ignored: ${w.ignored}` : ''}`,
          { c: 2, cls: twice || Object.keys(w.shipped).some(n => !w.orders.includes(+n) && s.pending !== +n) ? 'alert' : '' })}</div>`;
    },

    controls: s => seg('part', 'Problem', [['write', 'Two writes'], ['schema', 'Schema change']], s.part)
      + (s.part === 'write'
        ? btn('step', STEPS[s.way][s.w.phase]) + btn('crash', 'Crash and restart', { alt: true, off: s.w.phase === 0 })
          + seg('way', 'How the service writes', [['db', 'Database first'], ['kafka', 'Kafka first'], ['outbox', 'Outbox']], s.way)
          + seg('inbox', 'Shipping remembers event ids (inbox)', [[false, 'Off'], [true, 'On']], s.inbox)
        : btn('deploy', STAGES[s.sc.stage] ?? 'Rollout finished', { off: s.sc.stage > 2 })
          + btn('again', 'Start the rollout over', { alt: true, off: s.sc.stage === 0 })
          + seg('change', 'The change', Object.entries(CHANGES).map(([k, c]) => [k, c.label]), s.change)
          + seg('first', 'Deploy first', [['consumers', 'Consumers'], ['producers', 'Producers']], s.first)),

    set(s, name, api) {
      if (name === 'part') {
        return api.say(s.part === 'write' ? 'Save an order. Then either take the next step or crash.' : 'Pick a change and who deploys first. Then roll it out step by step.');
      }
      if (name === 'way') {
        s.w = { ...world(), ghosts: 0 };
        s.pending = s.resent = null;
        return api.say({
          db: 'The order is saved first and the event is sent afterwards. Crash in between.',
          kafka: 'The event goes out first and the order is saved afterwards. Crash in between.',
          outbox: 'The order and a row describing the event are saved in <b>one</b> database transaction. A separate relay sends the rows to Kafka.',
        }[s.way]);
      }
      if (name === 'inbox') return api.say(s.inbox ? 'Shipping now saves each event id in the same transaction as the shipment, and skips ids it has seen.' : 'Shipping acts on every event it receives.');
      s.sc = schemaStart();
      api.say(`${CHANGES[s.change].label}, ${s.first} first. Compatibility mode that allows it: <b>${CHANGES[s.change].mode}</b>.`);
    },

    on: {
      step(s, _, api) {
        const w = s.w;
        w.topic.forEach(r => { r.cls = ''; });
        if (w.phase === 0) s.pending = last(s) + 1;
        const n = s.pending, what = STEPS[s.way][w.phase];
        if (what === 'Send event to Kafka') {
          send(s, n);
          if (s.way === 'db') { w.phase = 0; s.pending = null; return api.say(`Order #${n} is saved and announced. It works, until something fails between the two steps.`); }
          w.phase = 1;
          return api.say(`Shipping already acts on order #${n}, which isn't in the database yet. Crash now, or save it.`);
        }
        if (what === 'Save order in database') {
          w.orders.push(n);
          if (s.way === 'kafka') { w.phase = 0; s.pending = null; return api.say(`Order #${n} is saved now. This time it went well.`); }
          w.phase = 1;
          return api.say(`Order #${n} is saved. Nobody else knows yet. Crash now, or send the event.`);
        }
        if (what === 'Save order and outbox row') {
          w.orders.push(n); w.outbox.push(n); w.phase = 1;
          return api.say(`Order #${n} and its outbox row were committed together. Either both exist or neither does.`);
        }
        if (what === 'Relay sends the event') {
          const result = send(s, n);
          w.phase = 2;
          if (s.seen.outboxCrash === n) { api.done('outbox'); s.seen.outboxCrash = null; }
          if (result === 'ignored') {
            if (s.resent === n) api.done('inbox');
            return api.say(`The event for #${n} arrived a second time. Its id is in the inbox, so Shipping skipped it.`, 'good');
          }
          if (result === 'twice') return api.say(`The relay didn't know that it had already sent #${n}, so it sent it again. Shipping sent a second parcel. Switch the inbox on.`, 'bad');
          return api.say(`Kafka has the event for #${n}. The row is still in the outbox until the relay deletes it.`, 'good');
        }
        w.outbox = w.outbox.filter(x => x !== n);
        w.phase = 0; s.pending = s.resent = null;
        api.say(`Row deleted. Order #${n} is finished.`);
      },
      crash(s, _, api) {
        const w = s.w, n = s.pending;
        w.topic.forEach(r => { r.cls = ''; });
        if (s.way === 'outbox') {
          if (w.phase === 1) { if (!s.resent) s.seen.outboxCrash = n; } else s.resent = n;
          const sent = w.phase === 2;
          w.phase = 1;
          return api.say(sent
            ? `The relay crashed before it deleted the row. After the restart it finds #${n} again and can't tell that it was sent.`
            : `The service crashed, but the row for #${n} is safe in the database. After the restart the relay finds it.`);
        }
        w.phase = 0; s.pending = null;
        s.seen[s.way] = true;
        if (s.seen.db && s.seen.kafka) api.done('dual');
        if (s.way === 'db') return api.say(`Order #${n} is saved, but its event was never sent. After the restart nothing remembers that it was missing. The customer paid and Shipping will never know.`, 'bad');
        w.ghosts++;
        api.say(`The event for #${n} is out and Shipping acted on it, but the order was never saved. You can't take an event back.`, 'bad');
      },
      again(s, _, api) { s.sc = schemaStart(); api.say('Everyone is on version 1 again.'); },
      deploy(s, _, api) {
        const sc = s.sc;
        sc.stage++;
        const v = versions(s);
        if (sc.stage < 3) sc.events.push(v.producer, v.producer);
        const mixed = sc.stage === 3 ? sc.events.find(e => e !== v.consumer) ?? v.consumer : v.producer;
        const [ok, why] = reads(s, v.consumer, mixed);
        if (!ok) { sc.broken = true; api.done('break'); }
        const who = `The ${v.consumer === 2 ? 'new' : 'old'} consumer reads ${mixed === 1 ? 'old' : 'new'} events`;
        if (!ok) {
          return api.say(sc.stage === 3
            ? `${who} from before the change and fails: it ${why}. The rollout looked fine. The replay months later did not.`
            : `${who} and fails: it ${why}. The partition is stuck until someone fixes it.`, 'bad');
        }
        if (sc.stage < 3) return api.say(v.consumer === mixed ? `Both sides are on version ${mixed}, so every new event can be read.${sc.broken ? ' The damage was done during the rollout.' : ' Now try a replay of the old events.'}` : `${who}: it ${why}. Nothing breaks.`, sc.broken ? '' : 'good');
        if (sc.broken) return api.say('The replay works, but a consumer broke on the way here. Try the other order, or a different change.');
        api.done('safe');
        api.say(`The rollout and the replay both worked. ${s.change === 'addDefault' ? 'A field with a default works in either order, so make it your habit.' : 'Consumers first is the right order for a removal: by the time the field disappears, nobody needs it.'}`, 'good');
      },
    },
  },

  body: `<h2>The outbox, and what it costs</h2>
    <p>Save the event as a row in the same database transaction as the data. A <b>relay</b> sends the rows to Kafka afterwards. There are two ways to run it:</p>
    <ul class="points">
      <li><b>Polling:</b> a loop selects rows, sends them and deletes them. It's easy to build and to debug. It adds a little delay and some database load.</li>
      <li><b>Change data capture:</b> Debezium reads the database's transaction log and publishes each inserted row. That gives low delay, commit order and no polling, in exchange for a connector to operate.</li>
    </ul>
    <p>Both deliver <b>at least once</b>, so the consumer has to handle duplicates. The <b>inbox</b> does that: a table of processed event ids, written in the same transaction as the consumer's own change. If the operation is naturally idempotent, such as "set status to PAID", you don't need the table.</p>
    <h2>What goes into an event</h2>
    <ul class="points">
      <li><b>Notification:</b> "order 42 changed". Small, but every consumer calls you back for details. You get the load, and they get the state as it is now, not as it was then.</li>
      <li><b>Event-carried state:</b> "order 42 was paid, and here is the order". Consumers keep their own copy and work while you're down. The price is copied data and a schema that others depend on. This is the usual choice between services.</li>
      <li><b>Event sourcing:</b> the events <em>are</em> your database, and the current state is computed from them. You get a full history, and also snapshots, old event versions and hard queries. Use it inside one service that needs the history, not as a way to integrate services.</li>
    </ul>
    <h2>Sagas: a business process without a big transaction</h2>
    <p>Order, payment and stock each live in their own service. A saga runs one local transaction after another. If a later step fails, it runs <b>compensations</b> for the earlier ones: refund the payment, release the stock.</p>
    <ul class="points">
      <li><b>Choreography:</b> each service reacts to the events of the others. It's fine for two or three steps. With more, nobody can say where an order is stuck.</li>
      <li><b>Orchestration:</b> one service holds the state and sends commands. There is one place to look, time out and retry. That service has to be built and owned.</li>
    </ul>
    <p>A compensation isn't a rollback. Others have seen the state in between, and an email can't be unsent. So put the steps you can't undo last, and make every step and every compensation idempotent.</p>
    <h2>Schemas that can change</h2>
    <p>With a <b>schema registry</b>, the producer registers its Avro, Protobuf or JSON schema and puts a small schema id in each record. The registry rejects a version that breaks the rule you chose:</p>
    <ul class="points">
      <li><b>BACKWARD</b> (the default in Confluent's registry): new consumers can read old events. Deploy consumers first.</li>
      <li><b>FORWARD:</b> old consumers can read new events. Deploy producers first.</li>
      <li><b>FULL:</b> both, so the order doesn't matter. In practice you only add and remove fields that have a default.</li>
      <li>The plain modes compare with the latest version only. Add <b>_TRANSITIVE</b> to compare with all of them, which is what you want if consumers replay old data.</li>
    </ul>
    <p>For a change that no mode allows, go in two steps. Add the new field next to the old one, move every consumer, then remove the old field. If the meaning changes, publish to a new topic such as <code>orders.v2</code> and run both until everyone has moved.</p>
    <h2>Topics, keys and headers</h2>
    <ul class="points">
      <li><b>Name the topic after the fact, not the reader:</b> <code>sales.order.events</code>, not <code>send-to-shipping</code>. Agree on one pattern, because topics can't be renamed.</li>
      <li><b>Events that must stay in order belong in one topic</b> with the same key. OrderCreated and OrderCancelled in two topics can arrive in either order.</li>
      <li><b>Use the id of the thing that changes as the key</b>, so the order id for order events. A key with few values, such as the country, gives you hot partitions.</li>
      <li><b>Put metadata in headers:</b> event id, event type, correlation id, trace context. Infrastructure can then route and trace without parsing the payload.</li>
    </ul>`,

  java: [
    { text: 'The order and its event in one database transaction. No Kafka call in sight:', snippet: 'outbox-write' },
    { text: 'The relay sends a batch, waits for Kafka and only then deletes the rows. A crash in between means duplicates, never a gap:', snippet: 'outbox-relay' },
    { text: 'The consumer side. The insert into the inbox decides whether this event is new:', snippet: 'inbox' },
  ],

  settings: [
    ['enable.idempotence', 'default true', 'Removes duplicates caused by the relay producer\'s own retries. It doesn\'t help when the relay restarts and sends a row again. That\'s what the inbox is for.'],
    ['max.request.size', 'default 1 MB', 'The producer\'s limit. The topic has its own, <code>max.message.bytes</code>. If you keep raising both, store the file elsewhere and send a reference.'],
    ['cleanup.policy', 'default delete', 'For event-carried state, a <code>compact</code> topic keeps the latest event per key, so a new consumer can build its copy from the topic alone. Don\'t compact event-sourcing topics: you would delete the history.'],
    ['auto.register.schemas', 'default true (Confluent serializers)', 'Lets any producer register a new schema at runtime. Switch it off in production and register schemas in your build pipeline, so an incompatible change fails there.'],
    ['transactional.id', 'not set by default', 'Kafka transactions cover Kafka topics and offsets only, not your database. They aren\'t an alternative to the outbox.'],
  ],

  edges: [
    ['Can Kafka transactions solve the dual write?', '<p>No. They make several writes <em>to Kafka</em> atomic, offsets included. Your database isn\'t part of that. Spring can start a Kafka and a database transaction together, but it still commits one after the other, and a crash between the two commits leaves you with the same problem.</p>'],
    ['Two relays run with SKIP LOCKED. What can go wrong?', '<p>Order. Relay A locks rows 1 to 100 and is slow. Relay B skips them, takes 101 to 200 and sends first. If row 90 is OrderCreated and row 110 is OrderPaid for the same order, consumers see them reversed.</p><p>Run one active relay, or split the rows by a hash of the key so that one relay handles all rows of an order.</p>'],
    ['Does ordering the outbox by an auto-increment id give the real order?', '<p>Not across transactions. The id is given at insert, but the rows become visible at commit. A transaction with id 5 can commit after the one with id 6.</p><p>A relay that remembers "I have read up to 6" would miss row 5 forever. That\'s why the example deletes rows instead of remembering a position. For one order you\'re usually safe, because its row lock makes the transactions wait for each other.</p>'],
    ['How do you keep the inbox table from growing forever?', '<p>Delete old ids, but keep them for longer than a duplicate can take to arrive. That includes a manual replay, so topic retention is a sensible minimum. Partition the table by day and drop whole partitions. Alternatively, store the last version per order and ignore anything that isn\'t newer.</p>'],
    ['A consumer must react to order events and payment events in the right order. How?', '<p>Kafka doesn\'t order across topics or partitions, so don\'t rely on it. Either put both event types in one topic with the order id as the key, or let the consumer accept any order: save what arrived and act once both are there. The second one is a small state machine and copes with late events as well.</p>'],
    ['Someone wants to send 20 MB PDFs through Kafka.', '<p>Use a <b>claim check</b>: put the file in object storage, and send its address, size and checksum. Upload first, then publish. Large records fill producer buffers, slow down replication and make every consumer pay for bytes that most don\'t need. Keep the file for at least as long as the topic keeps the event.</p>'],
    ['A customer asks you to delete their data. It\'s in a topic.', '<p>You can\'t edit a record. Your options are short retention, a compacted topic keyed by customer with a tombstone, or <b>crypto-shredding</b>: encrypt personal fields with a key per customer and delete the key. Simplest of all, keep personal data out of the event and send the customer id. Remember the copies downstream.</p>'],
    ['Avro or Protobuf?', '<p>Both are compact and have schemas. Avro matches fields by <b>name</b> and needs the writer\'s schema to read, so it fits a registry well. A rename breaks it, unless you add an alias on the reading side. Protobuf matches fields by <b>number</b>, so a rename is harmless in the binary format, but you must never reuse a number. If your services already use gRPC, Protobuf saves you a second format.</p>'],
  ],

  quiz: [
    { q: 'A service commits to its database and then calls <code>send()</code>. What is the worst case?', options: ['A duplicate event', 'The database rolls back', 'The order exists and its event is never sent', 'The event arrives twice in a different order'], answer: 2, why: 'If the process dies between the two, nothing remembers that an event is missing. With the outbox, the database remembers it.', hint: 'Imagine the process dies right after the commit.' },
    { q: 'The outbox relay crashes after sending and before deleting the row. What do consumers see?', options: ['Nothing, idempotence removes it', 'The same event twice', 'A lost event', 'An aborted transaction'], answer: 1, why: 'The restarted relay sends the row again as a new record. Consumers recognise it by its event id.', hint: 'Producer idempotence only covers retries inside one producer session.' },
    { q: 'You remove a required field from an Avro schema. Who deploys first?', options: ['Producers', 'Consumers', 'It doesn\'t matter', 'Both at the same moment'], answer: 1, why: 'Old consumers need the field. Move them to the schema without it first, then producers can stop sending it. This is a BACKWARD compatible change.', hint: 'Who breaks if the field disappears today?' },
    { q: 'Which description of a compensation in a saga is correct?', options: ['The database undoes the earlier commit', 'Kafka deletes the earlier events', 'A new action that reverses the business effect of an earlier step', 'A retry of the failed step'], answer: 2, why: 'The earlier step is committed and visible. A refund is a new payment event, not a deleted one.', hint: 'The earlier steps are already committed in other services.' },
    { q: 'Ten teams read your order events and need the order\'s details even when your service is down. What do you publish?', options: ['A notification with the order id', 'An event that carries the order\'s state', 'A database dump every night', 'Your internal event-sourcing topic'], answer: 1, why: 'With event-carried state, each team keeps the data it needs. A notification would send all ten to your API, and your internal events should be free to change.', hint: 'Which one works without calling you back?' },
  ],
};
