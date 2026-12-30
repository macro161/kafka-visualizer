import { btn, plural, stats, tape } from '../core.js';

const WHO = [['billing', 'Billing', 0], ['analytics', 'Analytics', 1]];

export default {
  id: 'log',
  title: 'The log',
  blurb: 'Records are appended, numbered and never moved. Readers keep their own place.',
  lead: 'Kafka is a log: a list you can only add to at the end. Everything else in this course builds on that one idea.',
  intro: `<p>A program that writes is a <b>producer</b>. It adds a <b>record</b> to the end of the log and Kafka gives that record a number, its <b>offset</b>. The first is 0, then 1, 2, 3.</p>
    <p>A program that reads is a <b>consumer</b>. It remembers one number: the offset it wants next. Reading doesn't remove anything, so many consumers can read the same records at their own speed.</p>`,

  lab: {
    title: 'Write once, read as often as you like',
    hint: 'Billing and Analytics are two separate programs reading the same log.',
    start: 'The log is empty. Append a record to get offset 0.',
    tasks: [
      ['append', 'Append five records.'],
      ['both', 'Let both readers reach the end of the log.'],
      ['rewind', 'Rewind Analytics to 0 and read a record a second time.'],
    ],
    init: () => ({ log: [], billing: 0, analytics: 0, rewound: false }),
    view: s => tape('Log', s.log.map((r, i) => ({ ...r, cls: i === s.log.length - 1 && s.fresh ? 'new' : '',
        ptr: WHO.filter(w => s[w[0]] === i).map(w => ({ t: w[1], c: w[2] })) })),
      { next: s.log.length, end: WHO.filter(w => s[w[0]] === s.log.length).map(w => ({ t: w[1], c: w[2] })) })
      + stats([[s.log.length, 'records stored'], [s.log.length - s.billing, 'left for Billing'], [s.log.length - s.analytics, 'left for Analytics']]),
    controls: s => btn('append', 'Append record')
      + btn('read', 'Billing reads', { v: 'billing', alt: true, off: s.billing >= s.log.length })
      + btn('read', 'Analytics reads', { v: 'analytics', alt: true, off: s.analytics >= s.log.length })
      + btn('rewind', 'Rewind Analytics to 0', { alt: true, off: !s.analytics }),
    on: {
      append(s, _, api) {
        s.log.push({ o: s.log.length, t: String.fromCharCode(65 + s.log.length % 26), c: 6 });
        s.fresh = true;
        api.say(`Stored at offset ${s.log.length - 1}. Nothing already in the log changed.`);
        if (s.log.length >= 5) api.done('append');
      },
      read(s, who, api) {
        s.fresh = false;
        const name = WHO.find(w => w[0] === who)[1], at = s[who]++;
        if (who === 'analytics' && s.rewound) {
          api.done('rewind');
          api.say(`Analytics read offset ${at} again. The record was still there: Kafka deletes by age or size, not because someone read it.`, 'good');
        } else {
          api.say(`${name} read offset ${at} and will ask for ${s[who]} next. The other reader didn't notice.`);
        }
        if (s.log.length && s.billing === s.log.length && s.analytics === s.log.length) api.done('both');
      },
      rewind(s, _, api) {
        s.fresh = false;
        s.analytics = 0;
        s.rewound = true;
        api.say(`Analytics is back at offset 0 with ${plural(s.log.length, 'record')} to replay. This is how you rebuild a report after fixing a bug.`);
      },
    },
  },

  body: `<h2>How this differs from a queue</h2>
    <ul class="points">
      <li><b>A classic queue hands out and deletes.</b> Once a message is acknowledged, it's gone, and a second system needs its own queue.</li>
      <li><b>Kafka stores and lets you point.</b> Adding a new reader costs the producer nothing. It can start from the oldest record and catch up.</li>
      <li><b>Appending is cheap.</b> Writing at the end of a file is sequential disk work, which is a large part of why Kafka is fast.</li>
    </ul>
    <p>A record holds a <b>key</b> (optional), a <b>value</b>, a <b>timestamp</b> and optional <b>headers</b>. To the broker, key and value are only bytes. Your code turns objects into bytes with a serializer and back with a deserializer.</p>`,

  java: [
    { text: 'Append one record. <code>send()</code> returns straight away, and <code>get()</code> waits for the offset:', snippet: 'hello-append' },
    { text: 'Read one partition from the beginning. Run it twice and you get the same records twice:', snippet: 'hello-read' },
  ],

  settings: [
    ['bootstrap.servers', 'no default, required', 'Two or three brokers to make first contact with. The client learns about the rest of the cluster from them, so you don\'t list every broker.'],
    ['retention.ms', 'default 7 days', 'How long a topic keeps records. It applies whether or not anyone has read them.'],
    ['auto.offset.reset', 'default latest', 'Where a consumer group starts when it has no saved offset. With <code>latest</code>, a new group skips everything already stored. Use <code>earliest</code> to read history.'],
  ],

  edges: [
    ['A consumer is slower than retention. What happens?', '<p>The records it wanted are deleted before it reads them. Its next fetch asks for an offset that no longer exists, and <code>auto.offset.reset</code> decides where it continues. With <code>latest</code> it jumps to the end and silently skips data. With <code>none</code> it throws, so someone notices.</p>'],
    ['Can you update or delete one record?', '<p>Not in place. You append a newer record with the same key, and on a compacted topic Kafka later removes the older one. The chapter on retention shows this.</p>'],
    ['Are offsets always consecutive?', '<p>They always go up, but there can be gaps. Compaction removes records and transactions write marker records that use offsets of their own. Never calculate a record count by subtracting offsets if you need it to be exact.</p>'],
  ],

  quiz: [
    { q: 'Two different applications read the same topic. What does the second one need from the producer?', options: ['The producer has to send every record twice', 'Nothing, it reads the same stored records with its own offset', 'Its own copy of the topic'], answer: 1, why: 'Readers are independent. Each keeps its own position in the shared log.', hint: 'Think about what reading did to the log in the simulation.' },
    { q: 'What decides when a record is deleted from a normal topic?', options: ['All consumers have read it', 'A consumer acknowledged it', 'Its age or the size of the log'], answer: 2, why: 'Retention looks at time and size only. Kafka does not check who has read what.', hint: 'Analytics could read a record twice, so reading is not it.' },
    { q: 'A consumer’s position is 5. Which record does it receive next?', options: ['Offset 4', 'Offset 5', 'Offset 6'], answer: 1, why: 'The position is the next offset to read, not the last one read. The same convention applies to committed offsets.', hint: 'Look at where the marker sits before a read.' },
  ],
};
