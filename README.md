# kafka-connect-s3-replay

A Kafka Connect **source** connector that replays the files written by the **Confluent S3 Sink**
back into Kafka in another data centre: in order, with no loss and no duplicates. Consumers in the
other DC keep reading Kafka unchanged.

```
DC1 Kafka   topic orders
   │  Confluent S3 Sink (DC1 Connect cluster)
   ▼
DC2 S3      s3://replay-from-dc1/topics/orders/partition=N/orders+N+<startOffset>.bin.gz   (or .json.gz)
   │  S3 Replay Source (this connector, DC2 Connect cluster)
   ▼
DC2 Kafka   topic orders_DC1, partition N  →  consumers
```

Works with any S3-compatible store (MinIO, Ceph RGW, AWS S3).

It replaces the Confluent S3 Source connector, which needs a paid licence after 30 days, is
documented as at-least-once, and does not restore keys or headers.

## How exactly-once works

| Step | Mechanism |
|---|---|
| Position | Every record carries a Connect *source offset*: `{file_key, file_start, index, file_records}` |
| Commit | With `exactly.once.source.support=enabled` on the workers, Connect writes records **and** these offsets in one Kafka transaction |
| Transaction size | `transaction.boundary=connector`: the connector commits **one transaction per S3 file** |
| Restart | The task reads its committed offset and continues at `index + 1` in that file, or after the file if it was finished |
| Zombies | Connect fences older task generations (transactional IDs), so a stuck task cannot write after a rebalance |

## Guarantees and checks

- **Order:** one task owns each source partition folder; files are read in start-offset order
  (zero-padded names sort correctly).
- **Missing file:** the next file must start exactly where the previous one ended. Otherwise the
  partition **waits** (never skips) and logs an ERROR after `gap.alert.ms`.
- **Overlap:** records already replayed are skipped by offset.
- **Object store errors:** the batch is discarded, the partition is rewound to the last record
  handed to Connect, and the poll is retried (`RetriableException`).
- **Missing resume file** (e.g. deleted by a lifecycle rule): the task stops with a clear error
  instead of guessing.
- **Partitions:** target partition = source partition, so per-key ordering holds.
- **Lineage headers** on every record: `x-replay-src-dc`, `x-replay-src-topic`,
  `x-replay-src-file-offset`, `x-replay-src-index`, `x-replay-src-offset`.

## Requirements

- Kafka Connect **3.3+** in distributed mode, with `config/connect-worker-eos.properties` on every worker.
- Target topics created beforehand, with at least as many partitions as the source topics.
- The Confluent S3 Sink configured as in `config/s3-sink-pairing.example.properties`:
  `DefaultPartitioner`, deterministic rotation (`rotate.interval.ms` with `timestamp.extractor=Record`),
  and one of the file formats below.

## File formats

The replay reads both formats the sink writes for line-based data. Set `format` to match the sink's
`format.class`; a file of the other format stops the task with a clear error instead of being misread.
`.gz` files (`s3.compression.type=gzip`) are decompressed automatically.

**ByteArrayFormat** (`format=bytearray`, `.bin`): raw value bytes plus `format.bytearray.separator`.
Byte-for-byte, but a value that contains the separator (e.g. pretty-printed JSON with newlines)
would be split into two records.

**JsonFormat** (`format=json`, `.json`): one JSON document per line. What the line holds depends on
the sink's `value.converter`, so set `format.json.decode` to match:

| Sink `value.converter` | Line in the file | `format.json.decode` | Replayed value |
|---|---|---|---|
| `ByteArrayConverter` | `"eyJpZCI6MX0="` (base64 string) | `base64` | Original bytes, exactly; newlines inside values are safe |
| `StringConverter` | `"{\"id\":1}"` (JSON string) | `string` (or `auto`) | Original text, exactly |
| `JsonConverter`, `schemas.enable=false` | `{"id":1}` | `raw` (or `auto`) | Same JSON, but re-serialised by the sink: whitespace and possibly field order differ |

`auto` (the default) unquotes JSON strings and passes everything else through, so it covers the
last two rows; it cannot tell base64 from text, so `base64` must be set explicitly. A `null` line
becomes a null value (tombstone).

For byte-exact replay that is also safe for values with newlines, use
`JsonFormat` + `ByteArrayConverter` on the sink and `format.json.decode=base64` here. Base64 makes
files about a third larger before gzip.

**Keys** (`keys.enabled=true`, sink `store.kafka.keys=true`): read from the `.keys.bin` /
`.keys.json` sidecar next to each data file. `keys.format` follows the sink's `keys.format.class`
(empty = same as `format`) and `keys.format.json.decode` follows the sink's `key.converter`.

## Build

```bash
mvn -B package
# -> target/kafka-connect-s3-replay-<version>-plugin.zip   (connector jar + AWS SDK; Kafka jars are provided by Connect)
```

Jenkins needs Maven Central (or your Nexus proxy of it). Unzip the plugin into Connect's
`plugin.path` in the Connect Docker image, next to the Confluent S3 Sink:

```dockerfile
COPY target/kafka-connect-s3-replay-*-plugin.zip /tmp/
RUN cd /opt/connect-plugins && unzip -q /tmp/kafka-connect-s3-replay-*-plugin.zip && rm /tmp/*.zip
```

## Configure

Example: `config/s3-replay-source.example.json`. Apply with
`PUT /connectors/<name>/config` on the Connect REST API.

| Setting | Default | Meaning |
|---|---|---|
| `s3.bucket.name` | (required) | Bucket the sink writes into, in this DC's object store |
| `store.url` | empty | S3-compatible endpoint, e.g. `http://s3.dc2.example.com:8080`; empty = AWS |
| `s3.path.style.access.enabled` | `true` | Path-style addressing (MinIO, Ceph) |
| `aws.access.key.id` / `aws.secret.access.key` | empty | Keys; empty = default AWS chain. Use `${env:...}` |
| `topics.dir` | `topics` | Must equal the sink's `topics.dir` |
| `source.topics` | (required) | Source topics to replay |
| `source.dc` | (required) | DC that wrote the files, e.g. `DC1` |
| `target.topic.template` | `{topic}_{source_dc}` | Target topic name |
| `target.partition.preserve` | `true` | Same partition number as the source |
| `format` | `bytearray` | `bytearray` or `json`, as the sink's `format.class`; `.gz` files are decompressed |
| `format.bytearray.separator` | `\n` | Must match the sink |
| `format.bytearray.extension` | `.bin` | Must match the sink |
| `format.json.decode` | `auto` | `auto`, `raw`, `string` or `base64`; see File formats |
| `keys.enabled` | `false` | Read keys from `.keys.<ext>` sidecars |
| `keys.format` | empty | `bytearray` or `json`, as the sink's `keys.format.class`; empty = same as `format` |
| `keys.format.json.decode` | `auto` | Like `format.json.decode`, for keys |
| `strict.contiguity` | `true` | Wait on missing files. `false` only for compacted/transactional sources |
| `gap.alert.ms` | `300000` | ERROR log after waiting this long |
| `start.from` | `earliest` | Without a committed position: `earliest` or `latest` |
| `batch.max.records` | `2000` | Records per `poll()` |
| `poll.interval.ms` | `1000` | Sleep when nothing is available |
| `list.page.size` | `200` | Keys per S3 list call |
| `discovery.interval.ms` | `60000` | New partition folders trigger task reassignment |
| `tasks.max` | | Effective tasks = min(`tasks.max`, partition folders) |

## Operate

- **Status:** `GET /connectors/<name>/status`
- **Pause / resume:** `PUT /connectors/<name>/pause` and `/resume`
- **See or reset positions** (Kafka 3.6+): `GET /connectors/<name>/offsets`; stop the connector,
  then `PATCH /connectors/<name>/offsets` to set a partition's `file_key` / `index`, or `DELETE`
  to start over from `start.from`.
- **Missing data alert:** search the logs for `missing data: expected a file starting at offset`.

## Tests

```bash
mvn test
```

- `CoreTest`: file naming, separators and gzip, ordered reading across list pages, gap waiting
  and late files, overlap trimming, resume inside and after a file, `start.from=latest`, missing
  resume file.
- `RecordFormatTest`: JSON lines from each sink converter (objects, escaped strings and unicode,
  base64 with newlines and binary bytes), `null` lines, CRLF, gzip, JSON and bytearray key
  sidecars, files of the wrong format.
- `S3ReplaySourceTaskTest`: target topic/partition and headers, restart after a partial commit
  (no loss, no duplicates), one transaction per file, rewind after an object-store error,
  connector task assignment, JSON files with keys through the connector config.

## Status and roadmap

**v0.2 (this version):** core replay, exactly-once support, gap and overlap handling,
ByteArrayFormat and JsonFormat files, keys sidecars, partition discovery. All 27 tests pass against in-memory stores, but the code was
compiled against hand-written stand-ins for the Kafka Connect and AWS SDK classes (Maven Central was
not reachable where it was written). The first real `mvn package` may need small fixes, and it has
not yet run against a real Kafka Connect cluster, object store or real sink files: that is the next step.

**Next:**
1. Integration tests with Testcontainers (Kafka + MinIO) and the real Confluent S3 Sink.
2. JMX metrics: files pending, gap seconds, records/s, last file time (Prometheus).
3. Stream large files instead of loading each into memory (fine for files up to tens of MB today).
4. Headers sidecar, Avro and Parquet formats.
5. Check target topic partition counts at start-up.
