import { btn, esc, progress, seg } from '../core.js';

/*
 * One case: { name, brief, numbers, steps, map, answer, follow }
 * steps: [question, [[option, verdict, reaction], ...]]   verdict: good | ok | bad
 * map:   rows of boxes from top to bottom. A string between rows labels the arrow.
 *        box = [name, detail, kind]   kind: app | topic | store | ext
 */
const CASES = {
  orders: {
    name: 'Orders',
    brief: 'An online shop saves orders in PostgreSQL. Payment, warehouse, email and billing react to each order. No order may get lost, and nobody may be charged twice.',
    numbers: 'Peak: 2,000 orders/s, 5 events per order, 1 KB each. That’s 10,000 events/s or 10 MB/s. One consumer thread handles 500 events/s.',
    steps: [
      ['The order row goes into PostgreSQL. How does the event get to Kafka?', [
        ['Save the order, then call producer.send() in the same method', 'bad', 'What if the service dies between the two? The order exists and nobody ever hears about it. That’s the dual-write problem, and <code>@Transactional</code> doesn’t cover Kafka.'],
        ['Write an event row in the same database transaction (outbox) and let Debezium or a poller publish it', 'good', 'Good. One local transaction decides, and publishing can be retried until it works. You accept that an event may be published twice, so consumers must handle duplicates.'],
        ['Write the event to Kafka first and build the database from it', 'ok', 'It works, and Kafka becomes the source of truth. But the customer can’t read their own order straight away, and rejecting an invalid order gets harder. I’d want a reason for it.'],
      ]],
      ['Which topics and which key?', [
        ['One topic for all order events, key = order id', 'good', 'Everything about one order is in one partition, in order. Consumers skip event types they don’t need. That’s a little waste for a lot of safety.'],
        ['One topic per event type: created, paid, shipped', 'bad', 'Then "shipped" can be read before "paid", because there’s no order between topics. Fine for consumers that need one type only, but the warehouse needs the sequence.'],
        ['One topic, key = customer id', 'ok', 'Also keeps each order in sequence, and all orders of a customer too. A large business customer can turn into a hot partition. Say why you need the wider scope.'],
      ]],
      ['How many partitions?', [
        ['6, one MB/s or two each is nothing for Kafka', 'bad', 'Right for the brokers, but look at your consumers: 10,000 ÷ 500 = 20 threads at peak, and only 6 can work. Lag would grow through the whole sale.'],
        ['30: 20 for the consumers, plus half for growth', 'good', 'Good reasoning: the slowest consumer decides. And 30 divides evenly over 3, 5 or 6 brokers.'],
        ['300, so we never have to think about it again', 'ok', 'It runs. You pay with smaller batches, more open files and more leaders to move after a failure. Tell me you know that keyed topics are hard to grow later, and I’ll accept some extra room.'],
      ]],
      ['The payment consumer calls a card provider. How do you avoid charging twice?', [
        ['Turn on Kafka transactions, that’s exactly-once', 'bad', 'The provider isn’t part of the Kafka transaction. Crash after the call and before the commit, and the call is repeated.'],
        ['Commit the offset before calling the provider', 'bad', 'No double charge, but a crash now means no charge at all. The brief said no order may get lost.'],
        ['At-least-once, with the order id as the provider’s idempotency key', 'good', 'That’s the answer I look for. Repeats are allowed to happen and have no effect. Also store the result under that id, so you can reconcile with the provider.'],
      ]],
      ['The card provider is down for ten minutes. What does the consumer do?', [
        ['Pause the partitions, retry with growing waits and raise an alert', 'good', 'Every record would fail, so stopping is right. Pausing keeps <code>poll()</code> going, so you stay in the group. The records wait safely in Kafka.'],
        ['Send failed records through delayed retry topics', 'ok', 'Best when single records fail and the rest work. In a full outage you copy the whole stream around, and later events of an order can overtake earlier ones.'],
        ['Put them in the dead letter topic', 'bad', 'Ten minutes at peak is over a million orders in the dead letter topic, for a problem that fixes itself. Dead letters are for records that will never work.'],
      ]],
      ['What do you watch, and what wakes you up?', [
        ['CPU, memory and whether the pods are running', 'bad', 'All green while a stuck consumer processes nothing. Watch the result, not the machine.'],
        ['Age of the oldest unprocessed order, age of the oldest outbox row, and any dead letter', 'good', 'Good. Time is what the customer feels, and the outbox age catches the case where events never reach Kafka at all.'],
        ['Number of records in lag, with autoscaling on it', 'ok', 'Useful, but 10,000 records is one second or one hour depending on speed. Scaling also stops at the partition count and at what the card provider accepts.'],
      ]],
    ],
    map: [
      [['Order service', 'order + outbox row, one transaction', 'app'], ['PostgreSQL', 'orders, outbox', 'store']],
      'change capture (Debezium)',
      [['orders', '30 partitions, key order id, 3 copies', 'topic']],
      'one consumer group each',
      [['Payment', 'never twice', 'app'], ['Warehouse', '', 'app'], ['Email, billing', '', 'app']],
      'only records that can never work',
      [['orders.payment.dlq', 'alert on the first record', 'topic']],
    ],
    answer: 'Outbox in the order database, published by change capture. One orders topic with 30 partitions, key order id, three copies, <code>min.insync.replicas=2</code>, <code>acks=all</code>. Each team has its own consumer group. Payment is at-least-once and uses the order id as idempotency key. Outages pause the consumer, broken records go to a dead letter topic. Alerts are based on the age of the oldest unprocessed order.',
    follow: [
      ['How do you clean up the outbox table?', 'With change capture, you can delete the row in the same transaction that inserted it, because Debezium reads the write-ahead log and not the table. With a poller, delete published rows in small batches or drop daily partitions.'],
      ['Does the outbox keep the order of events?', 'Change capture follows the commit order of the database. A poller that sorts by a sequence can skip rows, because a transaction with a lower number may commit later. Two pollers in parallel can also swap events of one order.'],
      ['Finance needs a new consumer with all orders since January. What now?', 'If retention is long enough, start a new group from the earliest offset. If not, load a snapshot from the database and continue from the topic, with some overlap and idempotent writes. Decide this before setting retention to seven days.'],
      ['Why not let the services call each other over HTTP?', 'For four consumers, every slow one would slow down checkout, and each new one needs a change in the order service. I’d still use a direct call where the customer waits for the answer, such as validating the address.'],
    ],
  },

  notify: {
    name: 'Notifications',
    brief: 'One service sends email, SMS and push for the whole company. Login codes must arrive within seconds. Marketing sends 20 million SMS in one go.',
    numbers: 'The SMS provider accepts 500 requests/s. 20 million ÷ 500 = 40,000 s, or about 11 hours for one campaign.',
    steps: [
      ['How do login codes avoid waiting behind a campaign?', [
        ['One topic, with a priority field in the record', 'bad', 'Kafka doesn’t sort. The login code sits behind 20 million records, and it’ll be read in 11 hours.'],
        ['Separate topics per priority and channel, such as sms.urgent and sms.bulk', 'good', 'Yes. In Kafka, priority means separate topics with separate consumers. Two or three levels are enough.'],
        ['One topic per channel, and the campaign tool feeds it slowly', 'ok', 'That can work, because the backlog then waits in the campaign database. But all urgent messages now depend on every sender behaving well.'],
      ]],
      ['Which key?', [
        ['User id', 'good', 'Messages to one person stay in order, and duplicates of one message meet at the same consumer. With millions of users the load is even.'],
        ['The channel name', 'bad', 'Three channels, three keys, three busy partitions at most. A key needs many different values.'],
        ['No key, with a share group reading the topic', 'ok', 'Reasonable: order hardly matters here, and slow provider calls with a separate answer for each record suit a share group. You need Kafka 4.2 or later for production use.'],
      ]],
      ['The provider allows 500 requests per second. How do you respect that?', [
        ['Scale consumers up when lag grows', 'bad', 'More consumers means more "429 Too Many Requests". The provider is the bottleneck, so lag is expected here.'],
        ['Five senders with a local limit of 100/s each', 'good', 'Simple and nothing extra to run. Be careful when deploying: during a rollout there may briefly be ten. Keep part of the 500 reserved for urgent messages.'],
        ['A shared limiter in Redis that all senders ask', 'good', 'More flexible: any number of senders, and urgent messages can take what they need first. In return, Redis is now in the path. Decide what happens when it’s down.'],
      ]],
      ['A sender crashes after the SMS went out and before the commit. Then what?', [
        ['The idempotent producer takes care of it', 'bad', 'That only removes duplicates between your producer and the broker. It knows nothing about SMS.'],
        ['Store each notification id with an expiry before sending, skip known ids, and pass the id to the provider', 'good', 'Good. Be honest about the remaining gap: crash between storing and sending, and you don’t know which it was. The provider’s idempotency key closes it if they offer one.'],
        ['Accept rare duplicates for marketing, prevent them for login codes', 'ok', 'A fair business decision, and cheaper. In truth, a second login code hurts nobody. A second "your payment failed" does.'],
      ]],
      ['The SMS provider is down for five minutes.', [
        ['Retry topics with a delay, a second provider, and drop login codes that have expired', 'good', 'Dropping expired messages is the detail most people miss. Nobody wants a five-minute-old login code.'],
        ['Block the partition until the provider answers again', 'bad', 'Fine for payments, wrong here. When it comes back, you first send thousands of useless codes, and one bad phone number would stop everyone.'],
        ['Three quick tries, then the dead letter topic', 'ok', 'Covers short hiccups. For five minutes, everything lands in the dead letter topic, so you need a tool to replay it. Then add the expiry check.'],
      ]],
      ['How do you deploy and scale the consumers?', [
        ['One deployment that reads all topics', 'bad', 'A single <code>poll()</code> can return 500 campaign records, and the login code waits until they’re done. You separated the topics and joined them again.'],
        ['Separate deployments for urgent and bulk, each with its own limits and alerts', 'good', 'Full isolation. The target for urgent is time from request to provider, for example 99% under 5 seconds. For bulk it’s "finished by tomorrow".'],
        ['One deployment that pauses the bulk partitions while urgent ones have records', 'ok', 'Works with <code>pause()</code> and <code>resume()</code>, and saves machines. It’s code you have to get right and test, and a crash in bulk still takes urgent down.'],
      ]],
    ],
    map: [
      [['Any service', 'notification id, expiry', 'app'], ['Campaign tool', '20 million', 'app']],
      'by priority and channel',
      [['sms.urgent', 'key user id', 'topic'], ['sms.bulk', 'key user id', 'topic']],
      'separate deployments',
      [['Urgent senders', 'reserved share', 'app'], ['Bulk senders', 'rest of the 500/s', 'app']],
      'check id, then send',
      [['Sent ids', 'Redis, expires', 'store'], ['SMS provider', 'and a second one', 'ext']],
    ],
    answer: 'Separate topics for each priority and channel, keyed by user id, with separate deployments. A rate limiter reserves capacity for urgent messages. Each notification has an id and an expiry. Senders skip ids they have sent and messages that expired. Failures go through delayed retry topics and a second provider. Lag on bulk is normal, so only the urgent path wakes someone up.',
    follow: [
      ['How do you send something "tomorrow at 9"?', 'Not with Kafka alone, because it has no delayed delivery. Keep scheduled messages in a database table indexed by time, and have a scheduler publish them when they’re due.'],
      ['How do you build a delayed retry topic?', 'One topic per delay, such as retry-1m and retry-10m. All records in it wait equally long, so the consumer looks at the first one, pauses the partition until it’s due, and then forwards it.'],
      ['Marketing starts a wrong campaign. How do you stop it?', 'Put the campaign id in every record and let senders check a small "cancelled" list before sending. Deleting records from the topic by hand is not a plan.'],
      ['How do users opt out?', 'Check at the last moment, in the sender. A preferences table that was checked when the campaign was created can be 11 hours old.'],
    ],
  },

  clicks: {
    name: 'Clickstream',
    brief: 'A media company collects events from web and mobile apps. Dashboards may be ten seconds behind. Raw events are kept for three days. Losing 0.01% is acceptable.',
    numbers: 'Peak: 1,000,000 events/s at 500 bytes. That’s 500 MB/s, and three copies make 1.5 GB/s of writes. One consumer handles 5 MB/s.',
    steps: [
      ['How do events get from phones and browsers into Kafka?', [
        ['The apps use a Kafka client directly', 'bad', 'Kafka would be open to the internet, with a connection from every phone to every broker it needs. You also couldn’t change your topics without an app release.'],
        ['A small stateless collector service takes HTTP batches, checks them and produces', 'good', 'Good. It holds few connections, sends large batches and is the one place for validation and limits.'],
        ['Collectors write to a local file and an agent ships it to Kafka', 'ok', 'It survives a Kafka outage nicely. You pay with some delay, and with disk management on every collector.'],
      ]],
      ['Which key?', [
        ['No key', 'good', 'Best spread and largest batches. If something later needs all events of a session together, it can repartition a filtered stream.'],
        ['Session id', 'ok', 'Handy if most consumers work per session. Watch for bots: one "session" with 50,000 events a second overloads a single partition.'],
        ['Country', 'bad', 'One large country could be 40% of the traffic in one partition. That’s 200 MB/s for one consumer that can handle 5.'],
      ]],
      ['How many partitions?', [
        ['24, two per broker', 'bad', '500 ÷ 24 = 21 MB/s each. Your consumer manages 5, so it would be four times too slow.'],
        ['150: 100 for the consumers, plus half for growth', 'good', '500 ÷ 5 = 100 is the minimum, and the margin helps you catch up after an outage. 3.3 MB/s per partition is easy for the brokers.'],
        ['1,000, to be safe', 'ok', 'With 12 brokers that’s 250 replicas each, which modern Kafka handles. But each collector now spreads its events over 1,000 partitions, and keyed batches get small. Without a key it’s less of a problem.'],
      ]],
      ['Producer settings?', [
        ['acks=0, some loss is allowed', 'bad', 'Then you don’t know whether you lose 0.01% or 10%, because errors never come back. A loss budget only helps if you can measure it.'],
        ['acks=all, linger.ms 50, large batches, zstd or lz4', 'good', 'Batching and compression bring the speed, not weak acks. JSON often shrinks to a quarter, which cuts network and disk at the same time.'],
        ['acks=1 with the same batching', 'ok', 'You may lose the last moments when a leader fails, which fits the budget. You also give up idempotence, and gain only some latency nobody asked for.'],
      ]],
      ['Kafka can’t be reached for two minutes. What do the collectors do?', [
        ['Wait in send() until it’s back', 'bad', 'Every request thread blocks for up to <code>max.block.ms</code>, a minute by default. Then the collectors stop answering and the apps start retrying. A small outage gets big.'],
        ['Use the memory buffer, then drop and count what was dropped', 'good', 'Matches the budget, as long as someone sees the counter. Do the sum: 64 collectors with 1 GB of buffer hold 64 GB, about two minutes at 500 MB/s.'],
        ['Spill to local disk and send it later', 'ok', 'Loses less, costs more code: file limits, replay speed, events arriving late in the dashboards. Good if the budget were stricter.'],
      ]],
      ['How do dashboards get their numbers?', [
        ['Each consumer updates counter rows in PostgreSQL', 'bad', 'A million updates per second on a few hot rows. Row locks will stop you long before that.'],
        ['Count per window in Streams or Flink, and write the results to an analytics store', 'good', 'A million events become a few thousand rows per window. Dashboards stay fast and cheap.'],
        ['Load raw events into ClickHouse, Druid or Pinot and count in the query', 'ok', 'Very flexible, since questions can change later. It’s the more expensive option at this rate, so many teams keep raw data for days and totals for years.'],
      ]],
    ],
    map: [
      [['Web', '', 'ext'], ['iOS, Android', '', 'ext']],
      'HTTPS, batches',
      [['Collectors', 'validate, buffer, count drops', 'app']],
      '500 MB/s, compressed',
      [['events.raw', '150 partitions, no key, 3 days', 'topic']],
      '',
      [['Window counts', 'Streams or Flink', 'app'], ['Archive', 'Connect', 'app']],
      '',
      [['Analytics store', 'dashboards', 'store'], ['Object storage', 'Parquet, years', 'store']],
    ],
    answer: 'Stateless collectors in front, no key, 150 partitions, <code>acks=all</code> with large compressed batches. Disk for three days at the constant peak is 500 MB/s × 86,400 × 3 × 3 copies = 389 TB, or about 97 TB if compression reaches 4:1. Streams or Flink builds window totals for dashboards. A connector archives raw data to object storage. Drops are counted and shown.',
    follow: [
      ['How many brokers is that?', 'With three groups reading everything: in 500 + 1,000 for copies = 1.5 GB/s, out 1,000 for copies + 1,500 for consumers = 2.5 GB/s. On 12 brokers that’s 125 MB/s in and 208 MB/s out each, a safe part of a 10 Gbit card. Compression lowers all of it.'],
      ['Events arrive hours late from phones that were offline. What about the totals?', 'Use event time and accept late data within a grace period. After that, write corrections from a nightly batch job over the raw archive. Agree with the business on when a number is final.'],
      ['How do you remove one person’s data on request?', 'Retention clears Kafka in three days. For the archive, encrypt personal fields with a key per user and delete the key, or keep the mapping from user to pseudonym in one deletable table.'],
      ['Why not write straight to object storage?', 'For daily reports only, that’s cheaper and I’d do it. Kafka earns its cost when several consumers need the data within seconds, or need to be independent of each other.'],
    ],
  },

  drivers: {
    name: 'Live location',
    brief: 'A ride app shows riders the drivers nearby, at most two seconds old. Trips are billed by the driven route.',
    numbers: '300,000 active drivers, one position every 4 s. That’s 75,000 records/s at 200 bytes, or 15 MB/s. One consumer thread handles 5,000/s.',
    steps: [
      ['How do positions get from the phone to Kafka?', [
        ['A gateway with long-lived connections (MQTT, WebSocket or gRPC) that produces to Kafka', 'good', 'Good. One open connection per phone saves battery, and the gateway can also push messages back.'],
        ['One HTTPS request per position', 'ok', '75,000 requests a second is doable. You pay for headers and connections with every 200-byte position. Fine for a first version.'],
        ['The phone connects to Kafka directly', 'bad', '300,000 phones connected to your brokers, with credentials in an app anyone can unpack. No.'],
      ]],
      ['Which key?', [
        ['Driver id', 'good', 'Each driver’s positions stay in order, so an old position never overwrites a newer one. The load is naturally even.'],
        ['Map cell (geohash or H3)', 'ok', 'Nice for counting drivers per area. But when a driver crosses a border, two partitions hold their positions and the order is lost. And the city centre on Friday night is a hot key.'],
        ['No key, latest write wins', 'bad', 'Two consumers now race with positions of the same driver, and the car jumps backwards on the map. A timestamp check on write would fix it, but a key is cheaper.'],
      ]],
      ['How many partitions?', [
        ['300,000, one per driver', 'bad', 'A partition isn’t an entity. Each has files, a leader and copies. Many keys share one partition, and each key still keeps its order.'],
        ['24: 15 for the consumers, plus half for growth', 'good', '75,000 ÷ 5,000 = 15. With the margin that’s 23, and 24 divides well by 3, 4, 6 and 8.'],
        ['96, we want to launch in more countries', 'ok', 'Reasonable when you name the growth: four times today’s drivers. It costs little at 15 MB/s.'],
      ]],
      ['Who answers "which drivers are near me"?', [
        ['The service reads the topic when a rider asks', 'bad', 'Kafka finds records by offset, not by content. There’s no query by location, and no query by key either.'],
        ['A consumer keeps the latest position in Redis with a geo index and an expiry', 'good', 'Good. Kafka moves the data, Redis answers the question. The expiry removes drivers who went offline.'],
        ['A Kafka Streams state store, queried over HTTP', 'ok', 'Possible, and one system less. But you have to partition by area, route requests to the right instance and search neighbouring cells yourself.'],
      ]],
      ['The map consumer was down for ten minutes and has 45 million positions to catch up on.', [
        ['Read them all in order, nothing may be skipped', 'bad', 'With 24 threads at 5,000/s and 75,000 new ones each second, only 45,000/s of progress is left. That’s about 17 minutes of a wrong map, for positions nobody needs.'],
        ['Jump to the end of the log. The billing consumer reads everything on its own', 'good', 'Exactly. Two groups, two attitudes to the same data. After four seconds every driver has a fresh position again.'],
        ['Read on, but skip positions older than ten seconds', 'ok', 'Also good, and no special handling of offsets. Skipping is quick because the slow part, writing to Redis, is left out.'],
      ]],
      ['Losing a position is fine, losing a trip is not. How do you handle that?', [
        ['acks=0 for everything, speed matters most', 'bad', 'You’d lose "trip ended" without noticing, and with it the bill.'],
        ['A separate trips topic with acks=all and long retention, and short retention for positions', 'good', 'Good. Two kinds of data, two topics with different promises. The trip events get the outbox treatment too.'],
        ['One topic with the strictest settings for all', 'ok', 'At 15 MB/s it’s affordable. But then retention for billing applies to every position, and the trip events hide among 75,000 records a second.'],
      ]],
    ],
    map: [
      [['Driver app', 'position every 4 s', 'ext']],
      'MQTT or gRPC',
      [['Gateway', 'authenticates', 'app'], ['Trip service', 'outbox', 'app']],
      '',
      [['positions', '24 partitions, key driver, 1 day', 'topic'], ['trips', 'acks=all, 90 days', 'topic']],
      '',
      [['Map updater', 'skips old data', 'app'], ['Billing', 'reads all', 'app']],
      '',
      [['Redis geo index', 'expires after 30 s', 'store'], ['PostgreSQL', 'routes, invoices', 'store']],
    ],
    answer: 'A gateway holds the phone connections and produces to a positions topic, keyed by driver id, with 24 partitions and one day of retention. A map consumer writes the latest position to a geo index and skips old data after an outage. Billing is a separate group that reads everything. Trip events have their own topic with strict settings.',
    follow: [
      ['How do you get positions to the rider’s phone within two seconds?', 'The rider’s app has a connection to a push gateway. During a trip, that gateway needs one driver only, so publish positions to a pub/sub channel per trip. Don’t give each gateway instance its own scan of the full topic unless 15 MB/s per instance is acceptable.'],
      ['How do you detect that a driver stopped sending?', 'The missing record can’t trigger anything. Use the expiry in Redis, or a timer in a stream processor that fires when a key was quiet for 30 seconds.'],
      ['How do you use 200 bytes better?', 'A binary format such as Protobuf or Avro, and lz4 on batches. Positions of one driver differ little, so they compress well when they’re in the same batch.'],
      ['Is this location data a legal topic?', 'Yes, it’s personal data. Short retention, encryption on the way, access limits per topic, and exact routes only for as long as billing disputes need them.'],
    ],
  },

  stock: {
    name: 'Stock saga',
    brief: 'Orders, payments and inventory are three services with three databases. A checkout needs all of them, and the last item must not be sold twice.',
    numbers: 'Peak: 1,000 checkouts/s. On launch days, nearly all of them are for the same product.',
    steps: [
      ['How do you coordinate the three services?', [
        ['One distributed transaction over the databases and Kafka', 'bad', 'Kafka’s transactions don’t include your databases. And a two-phase commit would hold locks in three systems while a card provider thinks about it.'],
        ['An orchestrator in the order service: it sends commands and stores the state of each checkout', 'good', 'Good. There’s one place that knows where each checkout stands, which helps with timeouts and with support calls.'],
        ['Each service reacts to the events of the others (choreography)', 'ok', 'Fewer moving parts, and good for two or three steps. Beyond that, nobody can say what happens after "payment failed" without reading three code bases.'],
      ]],
      ['Which key for the inventory commands?', [
        ['Product id', 'good', 'All reservations for one product go through one consumer, one after another. That removes races, and it makes a hot product visible.'],
        ['Order id', 'ok', 'Fine if the database is the referee: <code>UPDATE … WHERE free >= 1</code>. Two consumers may then compete for the same row, but can’t oversell.'],
        ['Warehouse id', 'bad', 'Four warehouses, four busy partitions. And you don’t need order across all products of a warehouse.'],
      ]],
      ['How does the inventory service reserve an item?', [
        ['Read the count from a cache, and reserve if it’s above zero', 'bad', 'Check and change are two steps. Between them another consumer, or the same command delivered twice, takes the last item.'],
        ['One conditional UPDATE, plus the command id stored in the same transaction', 'good', 'The database decides in one step, and a repeated command finds its own id and changes nothing. This is the pattern I’d expect.'],
        ['A Kafka Streams store keyed by product, with exactly_once_v2', 'ok', 'Correct, since each product has a single writer, and it’s fast. Now stock lives in a Streams app, so the warehouse team can’t simply query a table.'],
      ]],
      ['The item is reserved, then the payment is declined.', [
        ['Send a ReleaseStock command that can safely be repeated', 'good', 'That’s the compensation. It must be idempotent, and must also cope with arriving when there’s no reservation.'],
        ['Reservations expire after 15 minutes, so do nothing', 'ok', 'You need the expiry anyway as a safety net. Alone, it keeps the last item blocked for 15 minutes on launch day.'],
        ['Delete the reservation event from the topic', 'bad', 'You can’t remove a single record, and consumers have seen it. In an event system you correct with a new event.'],
      ]],
      ['The payment service doesn’t answer.', [
        ['Wait. Kafka keeps the command safely', 'bad', 'The command is safe, the customer is not. Without a time limit, you collect checkouts that never end.'],
        ['The orchestrator stores a deadline, repeats the command with the same id, then compensates', 'good', 'Good. Remember the hard case: a "payment succeeded" that arrives after you gave up. Then you refund.'],
        ['Ask the payment service over HTTP whether it went through', 'ok', 'A good second step for unclear cases. But "I don’t know that payment" may just mean the command is still in the queue.'],
      ]],
      ['Launch day: 1,000 checkouts per second for one product.', [
        ['Add partitions', 'bad', 'One key is in one partition, no matter how many there are. The other partitions would be empty.'],
        ['Take all commands of one poll for that product and do one UPDATE', 'good', 'Up to 500 reservations become one row change. You have to split the result again: with 300 left, the first 300 commands win.'],
        ['Split the stock into ten buckets with their own keys, product#0 to product#9', 'ok', 'Ten times the parallel work. The ugly part is the end: bucket 3 is empty while bucket 7 has two left, so you need a way to look into other buckets.'],
      ]],
    ],
    map: [
      [['Order service', 'orchestrator, deadlines', 'app'], ['Order DB', 'checkout state, outbox', 'store']],
      'commands',
      [['inventory.commands', 'key product id', 'topic'], ['payment.commands', 'key order id', 'topic']],
      '',
      [['Inventory', 'conditional UPDATE', 'app'], ['Payment', 'idempotency key', 'app']],
      'answers, back to the order service',
      [['checkout.replies', 'key order id', 'topic']],
    ],
    answer: 'A saga with an orchestrator in the order service. Commands go to one topic per service, and replies come back on a topic keyed by order id. State and deadlines are in the order database, and all commands leave through an outbox. Inventory reserves with one conditional update and stores the command id with it. Failures trigger idempotent compensation. Reservations also expire. Hot products are batched.',
    follow: [
      ['What does the customer see while this runs?', 'The order page shows "being confirmed" and updates within a second or two by polling or push. The API answers with 202 and an order id. Don’t hold the HTTP request open for the whole saga.'],
      ['A saga isn’t isolated. What can go wrong?', 'Others see half-finished work: stock is reserved for an order that later fails. Make that state explicit, as in "reserved" and not "sold". Then nobody treats it as final.'],
      ['Which step goes last?', 'The one you can’t undo. Reserve first, authorise the card second, capture the money when the parcel ships. A reservation is easy to release, a sent parcel is not.'],
      ['Would you use a workflow engine?', 'With more than one such process, yes. Temporal or Camunda give you timers, retries and a view of each running case. For a single three-step saga, a state table and an outbox are enough.'],
    ],
  },

  fraud: {
    name: 'Fraud',
    brief: 'Score each card payment before it’s approved. One rule: more than five payments with one card within 60 seconds. A model also uses 30 days of history per card.',
    numbers: '5,000 payments/s. The answer must be there within 200 ms.',
    steps: [
      ['The payment service needs an answer within 200 ms. How does it get one?', [
        ['A normal API call to a scoring service that reads prepared features', 'good', 'Right. Someone is waiting, so use a call with a timeout. Kafka and stream processing prepare the numbers in the background.'],
        ['Request and reply over two Kafka topics', 'ok', 'It can meet 200 ms with small batches. But you rebuild timeouts, correlation and routing of replies to the right instance. I’d ask what you gain.'],
        ['Approve at once and check afterwards', 'bad', 'Useful as a second look for slower checks. But the brief says before approval, and the money may be gone by then.'],
      ]],
      ['Which key for the payment stream?', [
        ['Card id', 'good', 'The rule and the history are per card, so everything needed is in one task’s state.'],
        ['Customer id', 'ok', 'Catches someone switching between their cards. You need a second level of state for the rule per card. Good if you say which fraud you’re after.'],
        ['Merchant id', 'bad', 'Payments with one card are now spread over all partitions, so nobody can count them. And one large supermarket chain is a hot key.'],
      ]],
      ['How do you count "more than five within 60 seconds"?', [
        ['Tumbling one-minute windows', 'ok', 'Close. Four payments at 10:00:58 and four at 10:01:02 are eight in four seconds, and no window sees more than four. Mention that gap yourself.'],
        ['Sliding windows on event time', 'good', 'Every 60-second span is checked, so a burst can’t hide on a border. A short grace period handles records that arrive out of order.'],
        ['Count by the time your service sees them', 'bad', 'After ten minutes of downtime you read ten minutes of payments in a few seconds. Suddenly every busy card looks like fraud.'],
      ]],
      ['One instance dies. It held 30 days of history for its cards.', [
        ['The state is restored from the changelog, that’s built in', 'bad', 'It is, but tens of gigabytes take many minutes. During that time those cards have no current features.'],
        ['One standby replica, and persistent volumes for restarts', 'good', 'Good. The standby takes over in seconds. The volume makes a normal deployment quick.'],
        ['Keep features in Redis or another store, not in the app', 'ok', 'The app becomes easy to replace, and the scoring service needs a shared store anyway. In return, each update is a network call, and exactly-once ends at the store.'],
      ]],
      ['The scoring service doesn’t answer in time.', [
        ['Decline the payment', 'bad', 'One slow deployment and the shop sells nothing. That costs more than the fraud.'],
        ['Fall back to a few simple local rules and mark the payment for review', 'good', 'Good. Say who decided the fallback: it’s a business risk, not a technical default.'],
        ['Approve small amounts, decline large ones', 'ok', 'Clear and easy to explain. Fraudsters learn the limit, so keep the time in this mode short and watch it.'],
      ]],
      ['A new model needs different features over 30 days. How do you bring it live?', [
        ['Reset the offsets of the running app and let it recompute', 'bad', 'The live features would be wrong for as long as the replay takes, and results would go out again.'],
        ['Start a second app with its own application.id on the full history, compare, then switch', 'good', 'That’s where a replayable log pays off. Run both on live traffic, compare the scores, and keep the old one for a quick way back.'],
        ['Load 30 days from the data warehouse and continue from Kafka', 'ok', 'Quicker than a long replay, and you don’t need 30 days in Kafka. Be careful at the join between the two: no gap and no double counting.'],
      ]],
    ],
    map: [
      [['Payment service', '200 ms limit, simple fallback', 'app']],
      'direct call, and an event',
      [['Scoring service', 'model', 'app'], ['payments', 'key card id, 30 days', 'topic']],
      '',
      [['Feature app', 'Streams, 1 standby', 'app']],
      '',
      [['Feature store', 'read by scoring', 'store'], ['fraud.alerts', 'for analysts', 'topic']],
    ],
    answer: 'Scoring is a direct call with a time limit and an agreed fallback. Payments also go to a topic keyed by card id. A Streams app keeps sliding counts and 30-day features, with a standby for quick failover, and writes them to a feature store that scoring reads. New models run next to the old one on replayed data before the switch.',
    follow: [
      ['The features are a second behind. Is that a problem?', 'For a fast burst, yes: the sixth payment may be scored with a count of four. The scoring service can add its own short-lived counter per card, for example in Redis, and use the stream for the longer history.'],
      ['How big is the state?', '5,000/s × 86,400 × 30 is about 13 billion payments, far too much raw. Keep totals per card and day instead: 50 million cards × 30 days × 50 bytes is 75 GB. Spread over 48 partitions, that’s about 1.6 GB each.'],
      ['How do you explain a declined payment a year later?', 'Store the score, the model version and the exact features used, as an event in an archive. You can’t recompute it later, because the state has moved on.'],
      ['Would you choose Flink here?', 'With several rules over large state, probably. Its snapshots to object storage make failover and upgrades of large state easier. If the team only runs Java services and the state is 75 GB, Streams is enough.'],
    ],
  },
};
const ORDER = Object.keys(CASES);
const LABEL = { good: 'Strong answer', ok: 'Defensible', bad: 'The interviewer pushes back' };

const doneCases = () => ORDER.filter(id => progress.get('system-design', 'cases')[id]);
const fresh = id => ({ at: 0, picks: [], opened: [], tried: null, id });

const box = ([name, detail, kind]) => `<div class="sd-box sd-${kind}"><b>${esc(name).replaceAll('.', '.<wbr>')}</b>${detail ? `<span>${esc(detail)}</span>` : ''}</div>`;
const drawing = map => `<div class="sd-map" role="img" aria-label="Architecture, from top to bottom">${map.map(row =>
  Array.isArray(row) ? `<div class="sd-row">${row.map(box).join('')}</div>` : `<div class="sd-arrow">${esc(row)}</div>`).join('')}</div>`;
const legend = `<div class="sd-key">${[['Service', '', 'app'], ['Topic', '', 'topic'], ['Store', '', 'store'], ['Outside', '', 'ext']].map(box).join('')}</div>`;

const css = `<style>
.sd-brief{background:var(--tape);color:var(--ink);border-radius:8px;padding:12px 14px;font-size:16px;line-height:1.42}.sd-brief p{margin:0 0 8px}.sd-brief p:last-child{margin:0}
.sd-q{margin:20px 0 4px;font-size:21px;line-height:1.2}.sd-step{font-size:15px;color:var(--stage-soft);margin:18px 0 -14px}
.sd-opts{display:grid;gap:8px;margin-top:12px}
.sd-opts button{display:block;width:100%;min-height:50px;padding:12px 14px;border:0;border-radius:8px;background:var(--tape);color:var(--ink);text-align:left;font-size:16px;line-height:1.35;font-weight:500}
.sd-react{margin:-4px 0 4px;padding:0 14px 2px;font-size:16px;line-height:1.42}.sd-react b{display:block}
.sd-opts .good,.sd-opts .ok{box-shadow:inset 0 0 0 3px var(--good);font-weight:700}.sd-opts .bad{box-shadow:inset 0 0 0 3px var(--bad)}
.sd-map{background:var(--tape);color:var(--ink);border-radius:8px;padding:16px 12px;margin:12px 0 0}
.sd-row{display:flex;gap:8px;justify-content:center}.sd-box{flex:1 1 0;max-width:260px;padding:9px 4px;border-radius:6px;text-align:center;font-size:14px;line-height:1.25;overflow-wrap:anywhere;display:flex;flex-direction:column;justify-content:center}
.sd-box b{font-size:15px}.sd-box span{margin-top:2px}
.sd-app{border:2px solid var(--ink)}.sd-topic{background:#ffd23f;color:#14151a}.sd-store{background:var(--k2);color:#fff;border-radius:16px}.sd-ext{border:2px dashed var(--soft)}
.sd-arrow{display:grid;justify-content:center;font-size:14px;color:var(--soft);min-height:34px;align-items:center;text-align:center}
.sd-arrow::after{content:"";width:0;height:0;margin:3px auto;border:6px solid transparent;border-top:8px solid var(--ink);border-bottom:0}
.sd-key{display:flex;flex-wrap:wrap;justify-content:center;gap:6px;margin:0;padding:4px 12px 16px;background:var(--tape);color:var(--ink);border-radius:0 0 8px 8px}.sd-map{border-radius:8px 8px 0 0!important}.sd-key .sd-box{flex:none;padding:3px 10px;font-size:14px}
.sd-sum{margin-top:12px}.sd-sum ol{margin:8px 0 0;padding-left:1.3em}.sd-sum li{margin-bottom:6px}
.sd-f{margin-top:8px;background:var(--tape);color:var(--ink);border-radius:8px}.sd-f button{width:100%;min-height:50px;padding:12px 14px;border:0;background:none;text-align:left;font-weight:700;font-size:16px;line-height:1.35}.sd-f p{margin:0;padding:0 14px 14px;font-size:16px;line-height:1.45}
</style>`;

const math = rows => `<dl class="settings">${rows.map(([k, sum, note]) => `<div><dt>${k}<span>${sum}</span></dt><dd>${note}</dd></div>`).join('')}</dl>`;
const toTop = () => requestAnimationFrame(() => document.getElementById('lab')?.scrollIntoView({ block: 'start' }));

export default {
  id: 'system-design',
  title: 'Design it on a whiteboard',
  blurb: 'Lead a 45-minute design interview: questions, arithmetic, decisions and follow-ups.',
  lead: 'A design interview doesn’t test whether you know the right answer. It tests whether you ask, calculate, decide and can say what your decision costs.',
  intro: `<h2>A plan for 45 minutes</h2>
    ${math([
      ['Ask', '0 to 7 min', 'Find out what the system must do and how big it is. Repeat it back in two sentences.'],
      ['Calculate', '7 to 12 min', 'Records and MB per second, storage, and what that means for partitions. Round freely.'],
      ['Draw the whole', '12 to 20 min', 'Five to eight boxes, and one record travelling from start to end. Ask whether they want to go deep somewhere.'],
      ['Go deep', '20 to 38 min', 'Key and order, delivery guarantee, failures, scaling. Choose the two riskiest parts yourself.'],
      ['Close', '38 to 45 min', 'Monitoring, weak points, and what you’d change at ten times the load.'],
    ])}
    <h2 style="margin-top:36px">Questions to ask first</h2>
    ${math([
      ['Throughput', 'average and peak', 'Decides partitions, brokers, and whether you need Kafka at all.'],
      ['Record size', '1 KB or 5 MB?', 'Files belong in object storage, with a link to them in the record.'],
      ['Order', 'for which thing?', 'Per order, per customer or not at all. The answer is your key.'],
      ['Loss and duplicates', 'what does each cost?', 'Decides <code>acks</code>, when to commit and where you need idempotency.'],
      ['Delay', 'who is waiting?', 'If a person is waiting for the answer, that part is probably a direct call.'],
      ['Retention and replay', 'how far back?', 'Decides disk, and how a new consumer gets its history.'],
      ['Consumers', 'how many, how fast?', 'The slowest one sets the partitions, and their number sets the network.'],
      ['Regions', 'what if one is gone?', 'How much data may be lost, and how quickly must it work again?'],
    ])}
    <h2 style="margin-top:36px">The arithmetic, worked through</h2>
    <p>Example: 50,000 events per second on average, three times that at peak, 1 KB each, seven days of retention, three consumer groups, three copies. The slowest consumer handles 3 MB/s.</p>
    ${math([
      ['Rate', '50 MB/s, peak 150 MB/s', '50,000 × 1 KB = 50 MB/s, times 3 at peak. Network and partitions follow the peak, disk follows the average.'],
      ['Partitions', '78', 'Writing: 150 ÷ 10 MB/s per partition = 15. Reading: 150 ÷ 3 = 50. The larger one counts. Half again for growth = 75, rounded up to a multiple of six brokers = 78.'],
      ['Disk', '130 TB', '50 MB/s × 86,400 s = 4.3 TB per day. Times 7 days = 30 TB, times 3 copies = 91 TB. Keep 30% free: 91 ÷ 0.7 = 130 TB.'],
      ['Network in', '450 MB/s at peak', '150 from producers, plus 300 for the two follower copies.'],
      ['Network out', '750 MB/s at peak', '300 to the followers, plus 3 groups × 150 = 450. Consumers usually cost more than writing.'],
      ['Brokers', '6', 'Disk: 130 TB ÷ 24 TB each = 5.4, so 6. Network: 750 ÷ 6 = 125 MB/s each, and 150 with one broker down. A 10 Gbit card moves about 1,250. So disk decides here.'],
    ])}
    <p style="margin-top:14px">The 10 MB/s per partition is an assumption. Say so, and add that you’d measure it. Then offer the levers: compression at 3:1 brings disk to about 43 TB, and tiered storage moves older data to cheaper storage.</p>`,

  lab: {
    title: 'Your turn to design',
    hint: 'Pick a case and decide step by step. Say your reason out loud before you tap.',
    start: 'You’re the candidate. Often more than one answer is fine, as long as you can defend it.',
    tasks: [
      ['pushback', 'Take an answer the interviewer rejects, then replace it with one that holds.'],
      ['three', 'Finish three different cases.'],
      ['follow', 'Open every follow-up question of a finished case. Answer each one yourself first.'],
    ],
    init: () => ({ case: 'orders', ...fresh('orders') }),
    view(s) {
      const c = CASES[s.case], total = c.steps.length;
      let out = `${css}<div class="sd-brief"><p>${c.brief}</p><p><b>${c.numbers}</b></p></div>`;
      if (s.at < total) {
        const [question, options] = c.steps[s.at];
        out += `<p class="sd-step">Decision ${s.at + 1} of ${total}</p><h3 class="sd-q" style="margin-top:22px">${question}</h3><div class="sd-opts">${options.map(([text, verdict, reaction], i) => {
          const on = s.picks[s.at] === i;
          return `<button data-a="choose" data-v="${i}" class="${on ? verdict : ''}" aria-pressed="${on}">${esc(text)}</button>${on ? `<p class="sd-react"><b>${LABEL[verdict]}</b>${reaction}</p>` : ''}`;
        }).join('')}</div>`;
        return out;
      }
      out += `<h3 class="sd-q">One way to draw it</h3>${drawing(c.map)}
        ${legend}
        <h3 class="sd-q">What you decided</h3><div class="sd-brief sd-sum"><ol>${c.steps.map(([, options], i) => `<li>${esc(options[s.picks[i]][0])}</li>`).join('')}</ol></div>
        <h3 class="sd-q">The two-minute summary</h3><div class="sd-brief" style="margin-top:12px"><p>${c.answer}</p></div>
        <h3 class="sd-q">Now they push further</h3>${c.follow.map(([q, a], i) =>
          `<div class="sd-f"><button data-a="open" data-v="${i}" aria-expanded="${s.opened.includes(i)}">${esc(q)}</button>${s.opened.includes(i) ? `<p>${a}</p>` : ''}</div>`).join('')}`;
      return out;
    },
    controls(s) {
      const c = CASES[s.case], finished = s.at >= c.steps.length, picked = s.picks[s.at];
      const verdict = picked === undefined ? null : c.steps[s.at]?.[1][picked][1];
      const did = doneCases();
      return (finished ? btn('again', 'Decide again', { alt: true })
        : btn('next', s.at === c.steps.length - 1 ? 'Show the design' : 'Next decision', { off: !verdict || verdict === 'bad' })
          + btn('back', 'Back', { alt: true, off: !s.at }))
        + seg('case', 'Case', ORDER.map(id => [id, `${CASES[id].name}${did.includes(id) ? ' ✓' : ''}`]), s.case);
    },
    set(s, name, api) {
      Object.assign(s, fresh(s.case));
      api.say(`New case: ${CASES[s.case].name}. Read the brief, then decide.`);
      toTop();
    },
    on: {
      choose(s, v, api) {
        const verdict = CASES[s.case].steps[s.at][1][v][1];
        s.picks[s.at] = Number(v);
        if (verdict === 'bad') {
          s.tried = s.at;
          return api.say('That one doesn’t hold up. Read why, then choose again.', 'bad');
        }
        if (s.tried === s.at) api.done('pushback');
        s.tried = null;
        api.say(verdict === 'good' ? 'Accepted. Read the other options too, because "why not X?" is the usual next question.'
          : 'You can go on with this, if you say its price. See whether another option costs less.', 'good');
      },
      next(s, _, api) {
        s.at++;
        s.tried = null;
        const c = CASES[s.case];
        if (s.at < c.steps.length) api.say('Next decision. Say your reason first.');
        else {
          progress.set('system-design', 'cases', s.case, true);
          const n = doneCases().length;
          if (n >= 3) api.done('three');
          api.say(n >= 3 ? `That’s ${n} of ${ORDER.length} cases. Try drawing the next one on paper before you look.` : `${n} of 3 cases done. Compare the drawing with the one in your head.`, 'good');
        }
        toTop();
      },
      back(s, _, api) { s.at--; s.tried = null; api.say('Back to the decision before.'); },
      again(s, _, api) { Object.assign(s, fresh(s.case)); api.say('Same case, from the top. Try the defensible options this time.'); toTop(); },
      open(s, v, api) {
        const i = Number(v), all = CASES[s.case].follow.length;
        s.opened = s.opened.includes(i) ? s.opened.filter(x => x !== i) : [...s.opened, i];
        s.seen = s.seen?.id === s.case ? s.seen : { id: s.case, set: new Set() };
        s.seen.set.add(i);
        if (s.seen.set.size === all) api.done('follow');
      },
    },
  },

  body: `<h2>When not to use Kafka</h2>
    <p>Saying no is a senior answer. Kafka is a cluster someone has to run, and it makes every flow asynchronous. Pick something else when:</p>
    <dl class="settings">
      <div><dt>Someone waits for the answer</dt><dd>Use HTTP or gRPC with a timeout. Publish an event afterwards if others are interested.</dd></div>
      <div><dt>It’s a simple job queue in one service</dt><dd>A table in PostgreSQL with <code>FOR UPDATE SKIP LOCKED</code> handles hundreds of jobs per second or more, inside your own transaction.</dd></div>
      <div><dt>You need priorities, delays or routing rules per message</dt><dd>RabbitMQ or a cloud queue such as SQS has these built in.</dd></div>
      <div><dt>You want to look things up</dt><dd>Kafka reads by offset. Queries by key or field need a database or a search index, which Kafka can feed.</dd></div>
      <div><dt>The payload is large files</dt><dd>Object storage for the file, Kafka for the message that it’s there.</dd></div>
      <div><dt>A few messages per minute between two services</dt><dd>A managed queue, or a direct call with retries, costs far less attention.</dd></div>
    </dl>
    <h2 style="margin-top:36px">How to say it</h2>
    <ul class="points">
      <li><b>Give the price with the choice.</b> "I’d take the outbox. It costs a table and a connector, and in return an event can’t get lost."</li>
      <li><b>Name your assumption.</b> "I assume 10 MB/s per partition. If a test shows less, I need more partitions."</li>
      <li><b>Follow one record through every failure.</b> Stop at each arrow and ask what happens if the process dies here. This finds most weak points before the interviewer does.</li>
      <li><b>Start small, then grow.</b> Offer the simple version first, and say at which number it stops working.</li>
    </ul>`,

  settings: [
    ['client.rack', 'default empty', 'Lets a consumer read from a copy in its own zone. The brokers also need <code>broker.rack</code> and <code>replica.selector.class</code> set to the <code>RackAwareReplicaSelector</code>. It saves traffic costs between zones.'],
    ['sync.group.offsets.enabled', 'MirrorMaker 2, default false', 'Writes translated consumer offsets to the second cluster, so a group can continue there. It only does so while that group has no active members on the second cluster.'],
    ['producer_byte_rate, consumer_byte_rate', 'default unlimited', 'Quotas per user or client id, set with <code>kafka-configs.sh</code>. They apply <b>per broker</b>, not to the cluster as a whole.'],
    ['allow.everyone.if.no.acl.found', 'default false', 'With an authorizer turned on, a resource without rules is closed to everyone but super users. Leave it that way.'],
  ],

  edges: [
    ['One region fails. How do you design for that?', '<p>First ask for two numbers: how much data may be lost (RPO) and how long may it take (RTO).</p><ul class="points"><li><b>One cluster over three zones:</b> protects against losing a zone, with nothing lost. This is the default.</li><li><b>Active-passive over two regions:</b> MirrorMaker 2 copies to a second cluster. It’s asynchronous, so you lose the last seconds, and more if it was behind. Switching takes minutes and has to be practised.</li><li><b>One cluster stretched over regions:</b> no loss, but every write waits for the distant copy. It needs a third location for the controller majority, and only works with short distances.</li></ul>'],
    ['Why can’t consumers use the same offsets in the second cluster?', '<p>The copy has its own offsets. Records that expired before mirroring began, and transaction markers that aren’t copied, move the numbers apart. MirrorMaker 2 therefore writes checkpoints that translate a group’s offset.</p><p>The translation is deliberately careful and points a little too early rather than too late. After switching, some records are read again, so idempotent consumers are part of the disaster plan.</p>'],
    ['And active-active?', '<p>Both regions accept writes and mirror to each other. By default, MirrorMaker 2 adds the source cluster to the name, so region B has its own <code>orders</code> and a copy called <code>A.orders</code>. That prevents endless copying in circles. Consumers that want everything read both.</p><p>The hard part isn’t Kafka. There’s no order between the regions, and two people can change the same thing in both. The usual way out is to give every customer a home region, so that one key is only written in one place.</p>'],
    ['They need order over all records.', '<p>That takes one partition, and with it one active consumer per group and the throughput of one broker. Ask what the order is for. It’s almost always per account or per device. For the rest, one partition may be enough: 10 MB/s of 1 KB records is 10,000 per second.</p>'],
    ['Can you do request and reply over Kafka?', '<p>Yes. Send a correlation id and a reply topic in the headers, and match the answers. Every instance of the caller needs to get its own replies, for example with a dedicated partition. Spring has <code>ReplyingKafkaTemplate</code> for it.</p><p>It suits slow work where the caller can continue later. If a user is waiting, a direct call is simpler to run and to debug.</p>'],
    ['How do you process a year of history again without hurting live traffic?', '<p>Use a separate group or a separate app, with a client quota so it can’t fill the network. Old data isn’t in the page cache, so it reads from disk and can slow down others. Write the results to a new table or topic, compare, then switch readers over.</p><p>Never reset the offsets of the live group before you’ve checked what its outputs do. A replayed "send email" is a bad day.</p>'],
    ['Twenty teams share one cluster. How do they not hurt each other?', '<p>Quotas for bandwidth and request time per user, on every client, from the first day. Topic names with a team prefix, and access rules on that prefix. No automatic topic creation: topics come from reviewed configuration, with an owner. Give very critical flows their own cluster.</p>'],
    ['How do you secure it?', '<p>Three separate things. <b>Encryption:</b> TLS on the listeners. It costs some speed, because brokers can’t use zero-copy with it. <b>Who are you:</b> client certificates (mTLS), or SASL with SCRAM or OAuth. <b>What may you do:</b> ACLs per principal, such as "payment may read orders with group payment". A consumer needs Read on the topic and on the group.</p><p>Kafka doesn’t encrypt data on disk itself. Use disk encryption, and encrypt very sensitive fields in the producer.</p>'],
    ['What changes at ten times the load?', '<p>Say it in the order in which things break. First the slowest consumer, usually its database. Then the partitions, which are hard to change with keys, so plan a new topic. Then disk, helped by compression and tiered storage. Then the network of the brokers. Adding brokers alone does nothing until you move partitions onto them.</p>'],
  ],

  quiz: [
    { q: 'Peak 80 MB/s, replication factor 3, four consumer groups read everything. How much leaves the brokers per second?', options: ['320 MB/s', '480 MB/s', '960 MB/s'], answer: 1, why: 'Two followers fetch 2 × 80 = 160, and four groups fetch 4 × 80 = 320. Together that’s 480 MB/s.', hint: 'Followers fetch from the leader too.' },
    { q: 'The interviewer says: "Users must see their payment result on the page." What do you propose first?', options: ['A reply topic for each user', 'A direct call with a timeout and an idempotency key, plus an event for everyone else', 'A consumer in the browser'], answer: 1, why: 'Someone is waiting, so call directly. The event serves the systems that only need to know about it.', hint: 'Who’s waiting for the answer?' },
    { q: 'You mirror to a second region with MirrorMaker 2 and the first region fails. What do you tell the business?', options: ['Nothing is lost, it’s replicated', 'The last seconds may be missing, and some records will be processed twice', 'Consumers have to start again from the beginning'], answer: 1, why: 'Mirroring is asynchronous, so the end may be missing. Translated offsets point slightly too early, so some records repeat.', hint: 'Is the copy made before or after the producer gets its answer?' },
    { q: 'A quota of 10 MB/s is set for a client, and its topic’s leaders are spread over six brokers. How much can it write?', options: ['10 MB/s', 'Up to 60 MB/s', 'As much as it likes until it’s disconnected'], answer: 1, why: 'Quotas count on each broker separately. A client over its limit is slowed down, not disconnected.', hint: 'Who does the counting?' },
    { q: 'What’s the strongest opening for a design interview?', options: ['Drawing Kafka in the middle of the board', 'Asking about load, order, loss and who is waiting', 'Listing the settings you’d use'], answer: 1, why: 'The answers decide the key, the guarantees and the size, and sometimes that you don’t need Kafka.', hint: 'What do the first seven minutes of the plan say?' },
  ],
};
