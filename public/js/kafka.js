// Kafka's rules as small pure functions. No DOM in here, so tests can run them.

/** The same murmur2 that Kafka's Java client uses. Returns a signed 32-bit int. */
export function murmur2(text) {
  const data = new TextEncoder().encode(text);
  const m = 0x5bd1e995;
  let h = 0x9747b28c ^ data.length;
  const words = data.length >> 2;
  for (let i = 0; i < words; i++) {
    const p = i << 2;
    let k = data[p] | (data[p + 1] << 8) | (data[p + 2] << 16) | (data[p + 3] << 24);
    k = Math.imul(k, m);
    k ^= k >>> 24;
    k = Math.imul(k, m);
    h = Math.imul(h, m) ^ k;
  }
  const rest = words << 2;
  switch (data.length - rest) {
    case 3: h ^= data[rest + 2] << 16; // falls through
    case 2: h ^= data[rest + 1] << 8;  // falls through
    case 1: h ^= data[rest]; h = Math.imul(h, m);
  }
  h ^= h >>> 13;
  h = Math.imul(h, m);
  return h ^ (h >>> 15);
}

export const positiveHash = key => murmur2(key) & 0x7fffffff;
export const partitionFor = (key, partitions) => positiveHash(key) % partitions;

/** RangeAssignor: works per topic, so leftovers always go to the first members. */
export function assignRange(topics, partitions, members) {
  const out = members.map(() => []);
  if (!members.length) return out;
  for (let t = 0; t < topics; t++) {
    const base = Math.floor(partitions / members.length);
    const extra = partitions % members.length;
    let p = 0;
    members.forEach((_, i) => {
      for (let n = 0; n < base + (i < extra ? 1 : 0); n++) out[i].push([t, p++]);
    });
  }
  return out;
}

/** Uniform: deals all partitions of all topics out evenly. */
export function assignUniform(topics, partitions, members) {
  const out = members.map(() => []);
  if (!members.length) return out;
  let i = 0;
  for (let t = 0; t < topics; t++)
    for (let p = 0; p < partitions; p++) out[i++ % members.length].push([t, p]);
  return out;
}

/** Moves as few partitions as possible and still ends up balanced. */
export function assignSticky(previous, partitions, members) {
  const owner = Array.from({ length: partitions }, (_, p) => members.includes(previous[p]) ? previous[p] : null);
  if (!members.length) return owner.map(() => null);
  const count = m => owner.filter(o => o === m).length;
  const least = () => members.reduce((a, b) => (count(b) < count(a) ? b : a));
  owner.forEach((o, p) => { if (o === null) owner[p] = least(); });
  for (;;) {
    const low = least();
    const high = members.reduce((a, b) => (count(b) > count(a) ? b : a));
    if (count(high) - count(low) <= 1) return owner;
    owner[owner.lastIndexOf(high)] = low;
  }
}

/** How a producer batch behaves for one partition. Rates per second, sizes in KB. */
export function batching({ rate, recordKb, lingerMs, batchKb }) {
  const maxRecords = Math.max(1, Math.floor(batchKb / recordKb));
  const gapMs = 1000 / rate;
  const fillMs = (maxRecords - 1) * gapMs;
  const full = fillMs <= lingerMs;
  const records = full ? maxRecords : Math.floor(lingerMs / gapMs) + 1;
  const waitMs = full ? fillMs : lingerMs;
  return { records, requests: rate / records, waitMs, full, maxRecords };
}

/** Log compaction over closed segments. Offsets never change. */
export function compact(segments) {
  const closed = segments.slice(0, -1), active = segments.at(-1);
  const latest = new Map();
  for (const r of closed.flat()) latest.set(r.key, r.offset);
  const cleaned = closed.map(seg => seg
    // A delete marker that survived an earlier cleaning goes away now.
    .filter(r => latest.get(r.key) === r.offset && !(r.value === null && r.seen))
    .map(r => (r.value === null ? { ...r, seen: true } : r)));
  return [...cleaned.filter(s => s.length), active];
}

/** What a consumer sees, and where it has to stop. */
export function visible(log, isolation) {
  if (isolation === 'read_uncommitted') return log.filter(r => r.type === 'data');
  const state = tx => (tx === null ? 'committed'
    : log.find(r => r.type !== 'data' && r.tx === tx)?.type ?? 'open');
  const lso = lastStableOffset(log);
  return log.filter(r => r.type === 'data' && r.offset < lso && state(r.tx) !== 'abort');
}

export function lastStableOffset(log) {
  const open = log.find(r => r.type === 'data' && r.tx !== null
    && !log.some(m => m.type !== 'data' && m.tx === r.tx));
  return open ? open.offset : log.length;
}

/** A first guess at partition count and disk, the way you would do it on a whiteboard. */
export function size({ mbps, producerMbps, consumerMbps, peak, days, replicas, brokers }) {
  const target = mbps * peak;
  const raw = Math.max(target / producerMbps, target / consumerMbps);
  const withRoom = Math.max(raw * 1.5, 1);
  const partitions = Math.max(brokers, Math.ceil(withRoom / brokers) * brokers);
  const diskGb = mbps * 86400 * days * replicas / 1000;
  return { target, raw, partitions, diskGb, perBrokerGb: diskGb / brokers };
}
