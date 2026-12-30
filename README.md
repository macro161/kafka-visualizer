# Kafka Visualizer

An interactive course on Apache Kafka, from the first record to a senior design interview. Each chapter has a simulation with tasks, Java code, the settings that matter, edge cases and a quiz.

**Live:** https://kafka-visualizer.savickismatas.workers.dev

## What's inside

| Level | Chapters |
| --- | --- |
| Start with the log | The log, partitions, batching |
| Read as a team | Consumer groups, commits, lag, rebalancing |
| Keep every record | Replication, exactly once, retention and compaction |
| Run it for real | Failed records, share groups, inside the cluster, configuration builder |
| Build services around it | Kafka in a Java service, events and the outbox, Kafka Streams |
| Get ready for the interview | System design, interview practice |

Defaults and behaviour follow **Kafka 4.3.1**. The simulations are simplified models that run in your browser. They don't connect to a real cluster. Progress is saved in the browser you use.

## Run it

The app is plain HTML, CSS and JavaScript with no build step.

```bash
npm start        # http://localhost:8080
npm test         # rules of Kafka, checked against Kafka's own hash values
```

## Run the Java examples on a real cluster

You need Java 21, Maven and Docker. This starts three brokers and a database, runs every plain Java example and checks the results.

```bash
docker compose up -d --wait
export JDBC_URL='jdbc:postgresql://localhost:5432/postgres?user=postgres&password=example'
mvn -f examples/java/pom.xml compile exec:java
docker compose down -v
```

Try `docker compose stop kafka-2` while something is running and watch the in-sync replicas shrink.

## Change it

- [How to add a chapter](docs/adding-a-chapter.md)
- Code shown in the app is copied from `examples/`. Edit it there, then run `npm run snippets`.
- A push to `master` is live within about a minute. The Worker in [`cloudflare/follow-repo.js`](cloudflare/follow-repo.js) serves the newest commit.
- If you make the repository private, use `npx wrangler deploy` instead. It uploads `public/` directly.
