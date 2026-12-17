package dcdr.s3replay;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.RetriableException;
import org.apache.kafka.connect.header.ConnectHeaders;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTask;
import org.apache.kafka.connect.source.TransactionContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import dcdr.s3replay.core.ObjectStore;
import dcdr.s3replay.core.PartitionCursor;
import dcdr.s3replay.core.Position;
import dcdr.s3replay.core.ReplayException;
import dcdr.s3replay.core.ReplayRecord;

/**
 * Replays the partitions assigned by the connector. Each record carries its source position
 * (file + index) as the Connect source offset; on restart the task resumes right after the last
 * committed record. With the worker in exactly-once mode, records and positions are committed
 * in one Kafka transaction, so a crash can neither lose nor duplicate data.
 */
public class S3ReplaySourceTask extends SourceTask {

    private static final Logger log = LoggerFactory.getLogger(S3ReplaySourceTask.class);

    public static final String H_DC = "x-replay-src-dc";
    public static final String H_TOPIC = "x-replay-src-topic";
    public static final String H_FILE = "x-replay-src-file-offset";
    public static final String H_INDEX = "x-replay-src-index";
    public static final String H_OFFSET = "x-replay-src-offset";

    private S3ReplaySourceConfig config;
    private ObjectStore store;
    private final List<PartitionCursor> cursors = new ArrayList<>();
    private final Map<PartitionCursor, Map<String, Object>> sourcePartitions = new HashMap<>();
    /** Position of the last record handed to Connect per partition (or the committed one at start). */
    private final List<Position> handedOver = new ArrayList<>();
    private PartitionCursor.Settings settings;
    private boolean rebuild;
    private boolean perFileTransactions;
    private int next;   // round-robin start
    private final CountDownLatch stopping = new CountDownLatch(1);

    @Override
    public String version() {
        return Version.VERSION;
    }

    @Override
    public void start(Map<String, String> props) {
        config = new S3ReplaySourceConfig(props);
        store = StoreFactory.create(config);
        perFileTransactions = "connector".equalsIgnoreCase(props.get(S3ReplaySourceConfig.TRANSACTION_BOUNDARY));

        settings = new PartitionCursor.Settings(
            config.topicsDir(), config.valueFormat(), config.keysFormat(),
            config.strictContiguity(), config.gapAlertMs(),
            config.listPageSize(), config.startFrom());

        String assigned = config.taskAssignments();
        if (assigned == null || assigned.isBlank()) {
            log.info("No partitions assigned to this task");
            return;
        }
        for (String a : assigned.split(",")) {
            int colon = a.lastIndexOf(':');
            String topic = a.substring(0, colon);
            int partition = Integer.parseInt(a.substring(colon + 1));
            PartitionCursor c = new PartitionCursor(store, topic, partition, settings, System::currentTimeMillis);
            cursors.add(c);
            sourcePartitions.put(c, sourcePartition(topic, partition));
        }

        // Resume every partition from Connect's committed source offsets.
        Collection<Map<String, Object>> keys = sourcePartitions.values();
        Map<Map<String, Object>, Map<String, Object>> offsets = context.offsetStorageReader().offsets(keys);
        for (PartitionCursor c : cursors) {
            Map<String, Object> off = offsets == null ? null : offsets.get(sourcePartitions.get(c));
            Position p = Position.fromMap(off);
            handedOver.add(p);
            try {
                c.resume(p);
            } catch (IOException e) {
                throw new ConnectException("Cannot resume " + c.name(), e);
            }
        }
        log.info("Replaying {} partitions to Kafka (values: {}, keys: {}, per-file transactions: {})", cursors.size(),
            config.valueFormat(), config.keysFormat() == null ? "none" : config.keysFormat(), perFileTransactions);
    }

    private Map<String, Object> sourcePartition(String topic, int partition) {
        Map<String, Object> m = new HashMap<>();
        m.put("bucket", config.bucket());
        m.put("dir", config.topicsDir());
        m.put("topic", topic);
        m.put("partition", partition);
        return m;
    }

    @Override
    public List<SourceRecord> poll() throws InterruptedException {
        if (cursors.isEmpty()) {
            sleep();
            return null;
        }
        List<SourceRecord> out = new ArrayList<>();
        List<Position> lastInBatch = new ArrayList<>(handedOver);
        List<ReplayRecord> fileEnds = new ArrayList<>();
        int budget = config.batchMax();
        try {
            if (rebuild) {
                rebuildCursors();
            }
            for (int i = 0; i < cursors.size() && out.size() < budget; i++) {
                int idx = (next + i) % cursors.size();
                PartitionCursor c = cursors.get(idx);
                for (ReplayRecord r : c.poll(budget - out.size())) {
                    out.add(toSourceRecord(c, r));
                    lastInBatch.set(idx, Position.of(r));
                    if (r.lastInFile()) {
                        fileEnds.add(r);
                    }
                }
            }
            next = (next + 1) % cursors.size();
        } catch (ReplayException e) {
            throw new ConnectException(e.getMessage(), e);
        } catch (IOException e) {
            // Transient object-store problem. Nothing from this batch is handed to Connect, so the
            // cursors are rewound to the last record Connect actually received before retrying.
            rebuild = true;
            throw new RetriableException("Object store error, will retry: " + e.getMessage(), e);
        }
        handedOver.clear();
        handedOver.addAll(lastInBatch);
        if (perFileTransactions && !fileEnds.isEmpty()) {
            TransactionContext tx = context.transactionContext();
            if (tx != null) {
                // one S3 file = one Kafka transaction: commit after the file's last record
                for (int i = 0, f = 0; i < out.size() && f < fileEnds.size(); i++) {
                    if (sameRecord(out.get(i), fileEnds.get(f))) {
                        tx.commitTransaction(out.get(i));
                        f++;
                    }
                }
            }
        }
        if (out.isEmpty()) {
            sleep();
            return null;
        }
        return out;
    }

    private static boolean sameRecord(SourceRecord sr, ReplayRecord r) {
        Map<String, ?> off = sr.sourceOffset();
        return r.file().key().equals(off.get(Position.FILE_KEY))
            && ((Number) off.get(Position.INDEX)).intValue() == r.index();
    }

    private void rebuildCursors() throws IOException {
        List<PartitionCursor> fresh = new ArrayList<>();
        for (int i = 0; i < cursors.size(); i++) {
            PartitionCursor old = cursors.get(i);
            PartitionCursor c = new PartitionCursor(store, old.topic(), old.partition(), settings,
                System::currentTimeMillis);
            c.resume(handedOver.get(i));
            fresh.add(c);
        }
        for (int i = 0; i < fresh.size(); i++) {
            sourcePartitions.put(fresh.get(i), sourcePartitions.remove(cursors.get(i)));
        }
        cursors.clear();
        cursors.addAll(fresh);
        rebuild = false;
        log.info("Rewound {} partitions after an object store error", cursors.size());
    }

    private SourceRecord toSourceRecord(PartitionCursor c, ReplayRecord r) {
        ConnectHeaders headers = new ConnectHeaders();
        headers.addString(H_DC, config.sourceDc());
        headers.addString(H_TOPIC, c.topic());
        headers.addString(H_FILE, Long.toString(r.file().startOffset()));
        headers.addString(H_INDEX, Integer.toString(r.index()));
        headers.addString(H_OFFSET, Long.toString(r.sourceOffset()));
        return new SourceRecord(
            sourcePartitions.get(c), Position.of(r).toMap(),
            config.targetTopic(c.topic()), config.preservePartition() ? c.partition() : null,
            Schema.OPTIONAL_BYTES_SCHEMA, r.key(),
            Schema.OPTIONAL_BYTES_SCHEMA, r.value(),
            null, headers);
    }

    private void sleep() throws InterruptedException {
        stopping.await(config.pollIntervalMs(), TimeUnit.MILLISECONDS);
    }

    @Override
    public void stop() {
        stopping.countDown();
        if (store != null) {
            store.close();
        }
    }

    /** For tests and diagnostics. */
    List<PartitionCursor> cursors() {
        return cursors;
    }
}
