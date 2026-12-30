import { btn, seg, stats, tape } from '../core.js';
import { lastStableOffset, visible } from '../kafka.js';

const RETRY_MS = 1300;
const startRetry = 'Producer retries are automatic. Send a payment and then try one where the confirmation gets lost on the way back.';
const startTx = 'Transfer writes inside a transaction. Audit writes normally. Both share one partition. Below the log are two consumers: one with <code>read_uncommitted</code> and one with <code>read_committed</code>.';

const markers = { commit: '✓', abort: '✕' };
const draw = (label, records, opts) => tape(label, records.map(r => ({
  o: r.offset, t: markers[r.type] ?? r.t, c: r.type === 'data' ? r.c : 7, cls: r.cls ?? '',
})), opts);

const retryView = s => tape('Topic', s.log.map((r, o) => ({ o, t: r.t, c: r.id % 6, cls: r.dup ? 'bad' : '' })), { end: true, next: s.log.length })
  + stats([[s.sent, 'payments sent'], [s.log.length, 'records stored'], [s.log.filter(r => r.dup).length, 'duplicates']])
  + (s.idem ? `<p style="margin:12px 0 0">The broker remembers: producer 7, last sequence number ${s.sent ? s.sent - 1 : 'none'}.</p>` : '');

const txView = s => {
  const lso = lastStableOffset(s.tx);
  const state = r => s.tx.find(m => m.type !== 'data' && m.tx === r.tx)?.type;
  return `<style>.xo .tape>span{width:96px;font-size:14px}</style><div class="tapes xo">${draw('Log', s.tx.map(r => ({ ...r, cls: r.type === 'data' && r.tx !== null && !state(r) ? 'wait' : '' })), { end: true, next: s.tx.length })}
    ${draw('Reads all', visible(s.tx, 'read_uncommitted'))}
    ${draw('Reads committed', visible(s.tx, 'read_committed'))}</div>`
    + stats([[visible(s.tx, 'read_uncommitted').length, 'seen by Reads all'], [visible(s.tx, 'read_committed').length, 'seen by Reads committed'], [lso, 'last stable offset']]);
};

const openTx = s => s.tx.some(r => r.tx === s.txId && r.type === 'data') && !s.tx.some(r => r.tx === s.txId && r.type !== 'data');

function end(s, type) {
  s.tx.push({ offset: s.tx.length, tx: s.txId, type });
  s.txId++;
}

export default {
  id: 'exactly-once',
  title: 'Exactly once',
  blurb: 'Retries without duplicates, and several writes that count as one.',
  lead: 'Networks lose answers. Exactly-once in Kafka is two features that deal with that: the idempotent producer removes duplicate writes, and transactions make a group of writes succeed or fail together.',
  intro: `<p>Suppose a producer sends a record and hears nothing back. Either the record never arrived, or it did and the answer got lost. The producer can't tell, so it has to send again. That is the source of most duplicates.</p>
    <p>An <b>idempotent producer</b> puts its own ID and a <b>sequence number</b> on every batch. The broker sees that it already has that number and doesn't store it a second time.</p>
    <p>A <b>transaction</b> goes further. It covers writes to several partitions plus the consumer's offsets, and readers see all of it or nothing.</p>`,

  lab: {
    title: 'Lose an answer, then abort a transaction',
    start: startRetry,
    tasks: [
      ['dup', 'Turn idempotence off, lose a confirmation and get a duplicate.'],
      ['dedupe', 'Lose a confirmation with idempotence on and see the retry ignored.'],
      ['hold', 'Under Transactions, make a committed record wait behind an open transaction.'],
      ['abort', 'Abort a transaction and compare what the two readers saw.'],
    ],
    init: () => ({ mode: 'retry', idem: true, log: [], sent: 0, busy: false, tx: [], txId: 1, n: 0 }),
    view: s => (s.mode === 'retry' ? retryView(s) : txView(s)),
    controls: s => seg('mode', 'Simulation', [['retry', 'Retries'], ['tx', 'Transactions']], s.mode)
      + (s.mode === 'retry'
        ? btn('send', 'Send payment', { off: s.busy }) + btn('lose', 'Send, lose the answer', { alt: true, off: s.busy })
          + (s.busy ? '' : seg('idem', 'enable.idempotence', [[false, 'Off'], [true, 'On (default)']], s.idem))
        : btn('txWrite', openTx(s) ? 'Transfer writes again' : 'Transfer writes') + btn('plain', 'Audit writes', { alt: true })
          + btn('commit', 'Commit', { alt: true, off: !openTx(s) }) + btn('abort', 'Abort', { alt: true, off: !openTx(s) })),
    set(s, name, api) {
      if (name === 'mode') api.say(s.mode === 'retry' ? startRetry : startTx);
      if (name === 'idem') {
        s.log = []; s.sent = 0;
        api.say(s.idem ? 'On. Every batch now carries a producer ID and a sequence number. The topic starts empty again.' : 'Off. The broker has no way to recognise a repeated batch. The topic starts empty again.');
      }
    },
    on: {
      send(s, _, api) {
        const id = s.sent++;
        s.log.push({ id, t: `€${id + 1}` });
        api.say(`Payment €${id + 1} is stored and confirmed.`);
      },
      lose(s, _, api) {
        const id = s.sent++, idem = s.idem, t = `€${id + 1}`;
        s.log.push({ id, t });
        s.busy = true;
        api.say(`${t} is stored, but the confirmation got lost. The producer waits, then sends the same batch again.`);
        api.later(RETRY_MS, (now, a) => {
          now.busy = false;
          if (idem) {
            a.done('dedupe');
            a.say(`The retry had sequence number ${id}, which the broker already has. It confirmed without storing anything. One payment, one record.`, 'good');
          } else {
            now.log.push({ id, t, dup: true });
            a.done('dup');
            a.say(`The broker stored the retry as a new record. The customer pays ${t} twice.`, 'bad');
          }
        });
      },
      txWrite(s, _, api) {
        const first = !openTx(s);
        s.tx.push({ offset: s.tx.length, tx: s.txId, type: 'data', t: `T${s.txId}`, c: s.txId % 2 ? 3 : 4 });
        api.say(first
          ? `Transaction ${s.txId} is open. Its record is already in the log. The committed reader stops in front of it.`
          : `Another write in transaction ${s.txId}. Still open, still hidden from the committed reader.`);
      },
      plain(s, _, api) {
        const behind = openTx(s);
        s.tx.push({ offset: s.tx.length, tx: null, type: 'data', t: `A${++s.n}`, c: 2 });
        if (behind) {
          api.done('hold');
          api.say(`A${s.n} isn't part of any transaction, yet the committed reader can't see it. Records are delivered in order, and an open transaction is in the way. That reader's lag grows.`, 'bad');
        } else api.say(`A${s.n} has no transaction, so both readers see it straight away.`);
      },
      commit(s, _, api) {
        end(s, 'commit');
        api.say(`Kafka wrote a commit marker (✓), which uses an offset of its own. The committed reader now gets everything up to here.`, 'good');
      },
      abort(s, _, api) {
        end(s, 'abort');
        api.done('abort');
        api.say(`Nothing was deleted. Kafka wrote an abort marker (✕), and the committed reader skips those records. The other reader has already acted on data that never counted.`, 'bad');
      },
    },
  },

  body: `<h2>What transactions are for</h2>
    <p>The typical case is read, process, write: take records from one topic and put results into another. Without a transaction, a crash between writing the result and committing the offset gives you the result twice.</p>
    <p>With a transaction, the offsets are part of it. After a crash you either have the output <em>and</em> the committed offsets, or neither, and the work starts again cleanly. Kafka Streams does all of this for you with <code>processing.guarantee=exactly_once_v2</code>.</p>
    <h2>Where the guarantee ends</h2>
    <p>It covers Kafka to Kafka. If your consumer charges a credit card or writes to another database, Kafka can't undo that. There you need processing that is safe to repeat: store the event ID in the same database transaction as the result, and skip IDs you already have.</p>`,

  java: [
    { text: 'The consumer must ignore aborted records and leave committing to the producer. The producer gets a <code>transactional.id</code>:', snippet: 'tx-config' },
    { text: 'The loop. Offsets go through the producer, inside the same transaction as the output:', snippet: 'tx-loop' },
  ],

  settings: [
    ['enable.idempotence', 'default true', 'On since Kafka 3.0. It needs <code>acks=all</code>, retries, and at most 5 requests in flight. If you only set <code>acks=1</code>, idempotence is silently switched off. Set both explicitly and the producer refuses to start.'],
    ['transactional.id', 'default none', 'Turns transactions on. Keep it the same across restarts of one instance and different between instances that run at the same time.'],
    ['isolation.level', 'default read_uncommitted', 'For consumers. Without <code>read_committed</code> they also read aborted records, and the transaction protects nobody.'],
    ['transaction.timeout.ms', 'default 60 seconds', 'The broker aborts a transaction that is open longer. Keep it short, since an open transaction holds up every committed reader of those partitions.'],
    ['max.in.flight.requests.per.connection', 'default 5', 'Up to 5, idempotence also keeps the order when a batch is retried. Without idempotence, more than 1 can reorder records.'],
  ],

  edges: [
    [`I have idempotence on. Can I still get duplicates?`, `<p>Yes. The producer ID is handed out when the producer starts, so the broker only recognises retries from <em>that session</em>. Three common gaps:</p>
<ul class="points"><li><b>A restart.</b> The application crashes after sending, comes back with a new producer ID and sends the payment again. To Kafka that is a new record.</li>
<li><b>Your own retry.</b> Calling <code>send()</code> again after an error creates a new sequence number. Let the producer retry and tune <code>delivery.timeout.ms</code>.</li>
<li><b>The consumer.</b> A crash before the commit means the records are processed again.</li></ul>
<p>A <code>transactional.id</code> closes the first gap only when the input position is committed in the same transaction. If the input is an HTTP call, you need an ID from the client and a check on your side.</p>`],
    [`Five requests in flight, and one fails. Why does the order survive?`, `<p>The broker stores the last sequence number per producer and partition and accepts only the next one. If batch 2 is lost and batch 3 arrives, batch 3 is refused with an out-of-order error. The producer then sends 2 and 3 again in the right order.</p>
<p>The limit is 5 because the broker keeps the details of only the last five batches per producer to recognise repeats. Without idempotence, batch 3 is simply stored and 2 lands behind it after the retry. The old advice to set <code>max.in.flight.requests.per.connection=1</code> comes from that time and costs throughput for nothing today.</p>`],
    [`What is a zombie, and how is it stopped?`, `<p>An instance that everyone thinks is dead, for example after a long garbage collection pause, and that then wakes up and keeps writing. There are two fences:</p>
<ul class="points"><li><b>Producer epoch.</b> When the replacement calls <code>initTransactions()</code> with the same <code>transactional.id</code>, the coordinator raises the epoch and finishes any open transaction. The old producer gets a <code>ProducerFencedException</code>.</li>
<li><b>Group metadata.</b> If partitions moved to an instance with a <em>different</em> ID, the epoch can't help. Passing <code>consumer.groupMetadata()</code> to <code>sendOffsetsToTransaction</code> lets the coordinator refuse offsets from a member of an older generation.</li></ul>
<p>The second one is why you no longer need one producer per input partition.</p>`],
    [`What does exactly-once not cover?`, `<p>Everything that isn't a Kafka record. If the handler charges a card, sends an email or calls a service, an abort doesn't undo it, and the retry does it again. "Exactly-once processing" really means that the <em>effects inside Kafka</em> appear once. The code itself may run several times.</p>
<p>It also doesn't cross clusters, and it depends on every consumer downstream: one that forgot <code>read_committed</code> sees aborted data. For outside effects, use an idempotency key that the other system checks, or save the result and the offset in one database transaction and start from that offset after a restart.</p>`],
    [`Lag grows on a read_committed consumer, but it is not slow. Why?`, `<p>It probably waits at the <b>last stable offset</b>, in front of a transaction that nobody finished. One forgotten transaction blocks every such reader of that partition, including for records that have nothing to do with it.</p>
<p>Normally the coordinator aborts it after <code>transaction.timeout.ms</code>. If the partition stays stuck longer than that, you have a <b>hanging transaction</b>: the partition thinks one is open and the coordinator doesn't. <code>kafka-transactions.sh find-hanging</code> finds it, and <code>abort</code> clears it. It mostly affected older versions. Since 4.0, brokers verify every transactional write and the epoch goes up with each transaction (KIP-890), which removes the known causes.</p>`],
    [`What do transactions cost, and how do you size them?`, `<p>The cost is per transaction, not per record: calls to the coordinator, writes to its replicated log, and a marker in every partition involved. With a thousand records in each it hardly matters. With one record in each it dominates everything.</p>
<p>The other cost is latency. Committed readers see nothing until the commit, so a 10-second transaction adds up to 10 seconds, and in a chain of services that adds up again. Start around 100 milliseconds to 1 second, and keep <code>transaction.timeout.ms</code> well above your slowest batch, or the broker aborts it while you work.</p>`],
    [`How do you change the database and publish an event without losing either?`, `<p>Writing to both one after the other is the <b>dual write</b> problem: a crash in between leaves them disagreeing, whichever goes first. A Kafka transaction doesn't include your database.</p>
<p>Use the <b>transactional outbox</b>. Insert the event into an outbox table in the same database transaction as the change. A connector such as Debezium reads the database log and publishes it. Delivery is at least once, so consumers drop duplicates by event ID. Use the entity's ID as the record key, and changes to one entity stay in order.</p>`],
    [`Would you use transactions here, or idempotent consumers?`, `<p>A useful rule: Kafka in and Kafka out, especially with counts or sums, is where transactions earn their place, and Kafka Streams gives them to you with one setting. When the result goes to a database, an idempotent write is simpler and enough: an upsert by key, or a table of processed event IDs.</p>
<p>Say the trade-off out loud. At least once plus idempotent processing works with any target, has lower latency and is easier to debug. Transactions free every consumer from handling duplicates, but only inside Kafka.</p>`],
  ],

  quiz: [
    { q: 'What does the broker use to spot a repeated batch?', options: ['A hash of the record value', 'The producer ID and sequence number', 'The record key'], answer: 1, why: 'Two different payments can have the same content, so the content can\'t be used. The sequence number is unique per producer and partition.', hint: 'Look at what the broker remembers in the simulation.' },
    { q: 'A consumer uses the default isolation level. What does it see of an aborted transaction?', options: ['Its records, like any others', 'Nothing', 'Only the abort marker'], answer: 0, why: 'The default is read_uncommitted. Aborted records stay in the log, and only read_committed consumers skip them.', hint: 'Compare the two readers after an abort.' },
    { q: 'Your consumer sends an email for each record. Can Kafka transactions make sure it is sent exactly once?', options: ['Yes, with sendOffsetsToTransaction', 'Yes, with isolation.level=read_committed', 'No, the email is outside Kafka and can’t be rolled back'], answer: 2, why: 'Transactions cover Kafka topics and offsets. For anything else, make the action safe to repeat, for example with a stored event ID.', hint: 'What could Kafka do about an email that was already sent?' },
    { q: 'Why are the consumer’s offsets sent through the producer?', options: ['It is faster', 'So output and progress are committed together or not at all', 'Because consumers cannot commit in read_committed mode'], answer: 1, why: 'Offsets are records in an internal topic. Writing them in the same transaction ties progress to the results.', hint: 'Think of a crash between writing the result and committing.' },
  ],
};
