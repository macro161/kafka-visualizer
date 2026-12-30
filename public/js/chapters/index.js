import log from './log.js';
import partitions from './partitions.js';
import producer from './producer.js';
import groups from './groups.js';
import offsets from './offsets.js';
import lag from './lag.js';
import rebalancing from './rebalancing.js';
import replication from './replication.js';
import exactlyOnce from './exactly-once.js';
import retention from './retention.js';
import failures from './failures.js';
import shareGroups from './share-groups.js';
import insideCluster from './inside-cluster.js';
import configure from './configure.js';
import javaService from './java-service.js';
import eventDesign from './event-design.js';
import streams from './streams.js';
import systemDesign from './system-design.js';
import interview from './interview.js';

export const levels = [
  { title: 'Start with the log', blurb: 'What a record is, where it goes and how it gets there.', chapters: [log, partitions, producer] },
  { title: 'Read as a team', blurb: 'Consumer groups, commits, lag and rebalances.', chapters: [groups, offsets, lag, rebalancing] },
  { title: 'Keep every record', blurb: 'Copies, retries, transactions and what gets deleted.', chapters: [replication, exactlyOnce, retention] },
  { title: 'Run it for real', blurb: 'Bad records, work queues, the machinery and your own configuration.', chapters: [failures, shareGroups, insideCluster, configure] },
  { title: 'Build services around it', blurb: 'Threads, Spring, outbox, schemas and stateful streams.', chapters: [javaService, eventDesign, streams] },
  { title: 'Get ready for the interview', blurb: 'Design a system on a whiteboard, then answer out loud before you look.', chapters: [systemDesign, interview] },
];
export const chapters = levels.flatMap(l => l.chapters);
