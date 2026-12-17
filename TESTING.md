# Testing against a real cluster

The unit tests (`mvn test`) cover the core logic against in-memory stores. Before trusting this
connector in production, run it once against real Kafka + a real object store, using an isolated
test path so it can't collide with anything that matters.

## 1. Don't touch the existing Connect worker

`exactly.once.source.support=enabled` is a **worker-level** setting: it affects every connector
running on that worker and requires a restart. If your Connect cluster already runs other
connectors (e.g. against prod Kafka), don't flip that on the shared worker. Instead, start a
second, throwaway Connect worker process on the same box:

- Same Kafka brokers is fine (it only needs its own internal topics).
- Its own `group.id` and its own `config.storage.topic` / `offset.storage.topic` /
  `status.storage.topic` (e.g. `s3replay-test-connect-*`) so it doesn't share state with the
  real Connect cluster.
- A separate `plugin.path`, a separate REST port.
- Settings from `config/connect-worker-eos.properties` merged in.

```properties
# connect-distributed-s3replay-test.properties
bootstrap.servers=<same brokers as prod, or a test cluster>
group.id=s3replay-test-connect
config.storage.topic=s3replay-test-connect-configs
offset.storage.topic=s3replay-test-connect-offsets
status.storage.topic=s3replay-test-connect-status
config.storage.replication.factor=1
offset.storage.replication.factor=1
status.storage.replication.factor=1
listeners=http://:8084
plugin.path=/opt/s3replay-test-plugins

key.converter=org.apache.kafka.connect.converters.ByteArrayConverter
value.converter=org.apache.kafka.connect.converters.ByteArrayConverter

exactly.once.source.support=enabled
config.providers=env
config.providers.env.class=org.apache.kafka.common.config.provider.EnvVarConfigProvider
```

Build the plugin and drop it (plus the Confluent S3 Sink plugin) into that worker's `plugin.path`:

```bash
mvn -B package
unzip target/kafka-connect-s3-replay-*-plugin.zip -d /opt/s3replay-test-plugins/
```

## 2. Isolate the data path

Use throwaway names:

- Kafka topics: `s3replay_test_orders` (source), `s3replay_test_orders_DC1` (replay target) —
  same partition count on both, e.g. 3.
- Object store bucket/prefix: a fresh prefix under a bucket you already use for testing, e.g.
  `topics.dir=s3replay-test-topics`.

## 3. Deploy the pair

**Sink** (adapt `config/s3-sink-pairing.example.properties`): point `topics` at
`s3replay_test_orders`, the bucket/prefix above, and lower `flush.size` / `rotate.interval.ms`
(e.g. `flush.size=200`, `rotate.interval.ms=5000`) so you get many files quickly instead of
waiting for 10k records.

**Source** (adapt `config/s3-replay-source.example.json`): same bucket/prefix,
`source.topics=s3replay_test_orders`, `target.topic.template={topic}_DC1`.

Apply both with `PUT /connectors/<name>/config` against the test worker's REST port.

## 4. Produce data and verify

Produce a batch of keyed records (vary sizes; include some null values if you want to check
tombstone handling) into `s3replay_test_orders`. Once the sink has flushed and the replay
connector has caught up, run:

```bash
scripts/verify-replay.sh <brokers> s3replay_test_orders s3replay_test_orders_DC1
```

This checks, per partition, that every source offset was replayed **exactly once and in order**
(see the script's header comment for what it does and does not check — it doesn't compare record
bytes, since JsonFormat may re-serialise JSON; do a manual key/value spot check too when using
ByteArrayFormat, where replay is meant to be byte-exact). Also spot-check headers on the target
topic for `x-replay-src-dc`, `x-replay-src-file-offset`, `x-replay-src-index`.

## 5. The tests that actually matter

These exercise what the unit tests can't — real crash/restart and real object-store failures:

1. **Crash/restart exactly-once.** `kill -9` the test Connect worker process mid-replay (while
   actively producing), restart it, and re-run `verify-replay.sh`. No loss, no duplicates. Check
   `GET /connectors/<name>/offsets` before and after.
2. **Gap handling.** Delete or rename one file mid-sequence in the object store. The log should
   show `missing data: expected a file starting at offset ...` and the partition should stall
   (never skip). Restore the file and confirm it catches up.
3. **Object-store transient failure.** Briefly block or stop the object store endpoint while the
   task is polling. It should log a retriable error and resume without loss once it's back.
4. **Pause/resume** via REST mid-stream, then confirm clean resume.
5. **New partition discovery.** Add a partition to the source topic (and reconfigure the sink),
   confirm `discovery.interval.ms` picks up the new folder and reassigns tasks.

## Known gaps (v0.2)

- No Avro/Parquet formats, only `ByteArrayFormat`/`JsonFormat`.
- Files are loaded fully into memory rather than streamed (fine up to tens of MB per file).
- No JMX/Prometheus metrics yet.
