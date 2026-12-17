package dcdr.s3replay;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.kafka.connect.errors.RetriableException;
import org.apache.kafka.connect.header.Header;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTaskContext;
import org.apache.kafka.connect.source.TransactionContext;
import org.apache.kafka.connect.storage.OffsetStorageReader;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class S3ReplaySourceTaskTest {

    private static final String T = "payments";

    /** Simulates Connect: keeps the source offsets of records "committed" so far. */
    static final class FakeContext implements SourceTaskContext, OffsetStorageReader, TransactionContext {
        final Map<Map<String, Object>, Map<String, Object>> committed = new HashMap<>();
        final List<SourceRecord> txCommits = new ArrayList<>();
        boolean transactional;

        void commit(List<SourceRecord> records) {
            for (SourceRecord r : records) {
                @SuppressWarnings("unchecked")
                Map<String, Object> p = (Map<String, Object>) r.sourcePartition();
                @SuppressWarnings("unchecked")
                Map<String, Object> o = (Map<String, Object>) r.sourceOffset();
                committed.put(p, o);
            }
        }

        @Override
        public Map<String, String> configs() {
            return Map.of();
        }

        @Override
        public OffsetStorageReader offsetStorageReader() {
            return this;
        }

        @Override
        public TransactionContext transactionContext() {
            return transactional ? this : null;
        }

        @Override
        @SuppressWarnings("unchecked")
        public <T> Map<String, Object> offset(Map<String, T> partition) {
            return committed.get((Map<String, Object>) partition);
        }

        @Override
        @SuppressWarnings("unchecked")
        public <T> Map<Map<String, T>, Map<String, Object>> offsets(Collection<Map<String, T>> partitions) {
            Map<Map<String, T>, Map<String, Object>> out = new HashMap<>();
            for (Map<String, T> p : partitions) {
                out.put(p, committed.get((Map<String, Object>) p));
            }
            return out;
        }

        @Override
        public void commitTransaction() {
        }

        @Override
        public void commitTransaction(SourceRecord record) {
            txCommits.add(record);
        }

        @Override
        public void abortTransaction() {
        }

        @Override
        public void abortTransaction(SourceRecord record) {
        }
    }

    private final InMemoryStore store = new InMemoryStore();

    @AfterEach
    void reset() {
        StoreFactory.set(null);
    }

    private Map<String, String> props(String assignments, String extraKey, String extraValue) {
        Map<String, String> p = new HashMap<>();
        p.put(S3ReplaySourceConfig.BUCKET, "replay-from-dc1");
        p.put(S3ReplaySourceConfig.SOURCE_TOPICS, T);
        p.put(S3ReplaySourceConfig.SOURCE_DC, "DC1");
        p.put(S3ReplaySourceConfig.POLL_INTERVAL_MS, "1");
        p.put(S3ReplaySourceConfig.BATCH_MAX, "7");
        p.put(S3ReplaySourceConfig.TASK_ASSIGNMENTS, assignments);
        if (extraKey != null) {
            p.put(extraKey, extraValue);
        }
        return p;
    }

    private S3ReplaySourceTask task(FakeContext ctx, Map<String, String> props) {
        StoreFactory.set(c -> store);
        S3ReplaySourceTask t = new S3ReplaySourceTask();
        t.initialize(ctx);
        t.start(props);
        return t;
    }

    /** Polls until nothing comes back; commits every batch like the framework does. */
    private static List<SourceRecord> drain(S3ReplaySourceTask t, FakeContext ctx) throws InterruptedException {
        List<SourceRecord> all = new ArrayList<>();
        for (int empty = 0; empty < 2; ) {
            List<SourceRecord> b = t.poll();
            if (b == null) {
                empty++;
                continue;
            }
            ctx.commit(b);
            all.addAll(b);
        }
        return all;
    }

    private static List<String> values(List<SourceRecord> recs, int partition) {
        List<String> out = new ArrayList<>();
        for (SourceRecord r : recs) {
            if (r.kafkaPartition() == partition) {
                out.add(new String((byte[]) r.value(), StandardCharsets.UTF_8));
            }
        }
        return out;
    }

    private static String header(SourceRecord r, String name) {
        String v = null;
        for (Header h : r.headers()) {
            if (h.key().equals(name)) {
                v = String.valueOf(h.value());
            }
        }
        return v;
    }

    @Test
    void replaysToTargetTopicAndPartitionWithHeaders() throws Exception {
        store.putFile("topics", T, 0, 0, InMemoryStore.values("a", 0, 5));
        store.putFile("topics", T, 0, 5, InMemoryStore.values("a", 5, 9));
        store.putFile("topics", T, 1, 0, InMemoryStore.values("b", 0, 3));
        FakeContext ctx = new FakeContext();
        S3ReplaySourceTask t = task(ctx, props(T + ":0," + T + ":1", null, null));
        List<SourceRecord> recs = drain(t, ctx);
        assertEquals(InMemoryStore.values("a", 0, 9), values(recs, 0));
        assertEquals(InMemoryStore.values("b", 0, 3), values(recs, 1));
        SourceRecord last = recs.stream().filter(r -> r.kafkaPartition() == 0).reduce((x, y) -> y).get();
        assertEquals("payments_DC1", last.topic());
        assertEquals("DC1", header(last, S3ReplaySourceTask.H_DC));
        assertEquals("8", header(last, S3ReplaySourceTask.H_OFFSET));
        t.stop();
    }

    @Test
    void replaysJsonFilesWithKeysThroughTheConnectorConfig() throws Exception {
        // sink: format.class=JsonFormat, value.converter=ByteArrayConverter, key.converter=StringConverter,
        //       store.kafka.keys=true, keys.format.class=JsonFormat, s3.compression.type=none
        byte[] v0 = {'{', '\n', '}', (byte) 0x80};
        String stem = "topics/" + T + "/partition=0/" + T + "+0+0000000000";
        store.put(stem + ".json", ("\"" + java.util.Base64.getEncoder().encodeToString(v0) + "\"\nnull\n")
            .getBytes(StandardCharsets.UTF_8));
        store.put(stem + ".keys.json", "\"id-1\"\n\"id-2\"\n".getBytes(StandardCharsets.UTF_8));
        Map<String, String> p = props(T + ":0", S3ReplaySourceConfig.FORMAT, "json");
        p.put(S3ReplaySourceConfig.JSON_DECODE, "base64");
        p.put(S3ReplaySourceConfig.KEYS_ENABLED, "true");
        FakeContext ctx = new FakeContext();
        S3ReplaySourceTask t = task(ctx, p);
        List<SourceRecord> recs = drain(t, ctx);
        assertEquals(2, recs.size());
        org.junit.jupiter.api.Assertions.assertArrayEquals(v0, (byte[]) recs.get(0).value());
        assertEquals("id-1", new String((byte[]) recs.get(0).key(), StandardCharsets.UTF_8));
        org.junit.jupiter.api.Assertions.assertNull(recs.get(1).value());
        assertEquals("id-2", new String((byte[]) recs.get(1).key(), StandardCharsets.UTF_8));
        t.stop();
    }

    @Test
    void restartResumesAfterLastCommittedRecordWithoutDuplicates() throws Exception {
        store.putFile("topics", T, 0, 0, InMemoryStore.values("a", 0, 10));
        FakeContext ctx = new FakeContext();
        S3ReplaySourceTask t1 = task(ctx, props(T + ":0", null, null));
        List<SourceRecord> first = t1.poll();         // 7 records handed over...
        ctx.commit(first.subList(0, 4));               // ...but only 4 committed before a crash
        t1.stop();
        store.putFile("topics", T, 0, 10, InMemoryStore.values("a", 10, 12));
        S3ReplaySourceTask t2 = task(ctx, props(T + ":0", null, null));
        List<SourceRecord> rest = drain(t2, ctx);
        List<String> all = values(first.subList(0, 4), 0);
        all.addAll(values(rest, 0));
        assertEquals(InMemoryStore.values("a", 0, 12), all);
        t2.stop();
    }

    @Test
    void commitsOneTransactionPerFileWhenConnectorDefinesBoundaries() throws Exception {
        store.putFile("topics", T, 0, 0, InMemoryStore.values("a", 0, 3));
        store.putFile("topics", T, 0, 3, InMemoryStore.values("a", 3, 9));
        FakeContext ctx = new FakeContext();
        ctx.transactional = true;
        S3ReplaySourceTask t = task(ctx, props(T + ":0", S3ReplaySourceConfig.TRANSACTION_BOUNDARY, "connector"));
        drain(t, ctx);
        assertEquals(2, ctx.txCommits.size());
        assertEquals(List.of("a2", "a8"), values(ctx.txCommits, 0));
        t.stop();
    }

    @Test
    void objectStoreErrorRewindsWithoutLossOrDuplicates() throws Exception {
        store.putFile("topics", T, 0, 0, InMemoryStore.values("a", 0, 4));
        store.putFile("topics", T, 0, 4, InMemoryStore.values("a", 4, 8));
        // The second object read fails: file 1 was already decoded inside the same poll().
        final int[] reads = {0};
        InMemoryStore flaky = new InMemoryStore() {
            @Override
            public byte[] get(String key) throws java.io.IOException {
                if (++reads[0] == 2) {
                    throw new java.io.IOException("injected");
                }
                return super.get(key);
            }
        };
        flaky.objects.putAll(store.objects);
        StoreFactory.set(c -> flaky);
        FakeContext ctx = new FakeContext();
        S3ReplaySourceTask t = new S3ReplaySourceTask();
        t.initialize(ctx);
        t.start(props(T + ":0", S3ReplaySourceConfig.BATCH_MAX, "100"));
        assertThrows(RetriableException.class, t::poll);   // nothing from the failed batch is handed over
        List<SourceRecord> got = drain(t, ctx);
        assertEquals(InMemoryStore.values("a", 0, 8), values(got, 0));
        t.stop();
    }

    @Test
    void taskWithNoAssignmentsIdles() throws Exception {
        FakeContext ctx = new FakeContext();
        S3ReplaySourceTask t = task(ctx, props("", null, null));
        assertNull(t.poll());
        t.stop();
    }

    @Test
    void connectorSpreadsPartitionFoldersOverTasks() throws Exception {
        for (int p = 0; p < 5; p++) {
            store.putFile("topics", T, p, 0, InMemoryStore.values("x", 0, 1));
        }
        StoreFactory.set(c -> store);
        S3ReplaySourceConnector conn = new S3ReplaySourceConnector();
        Map<String, String> p = props("", null, null);
        p.put(S3ReplaySourceConfig.DISCOVERY_INTERVAL_MS, "3600000");
        conn.start(p);
        List<Map<String, String>> cfgs = conn.taskConfigs(2);
        assertEquals(2, cfgs.size());
        assertEquals(T + ":0," + T + ":2," + T + ":4", cfgs.get(0).get(S3ReplaySourceConfig.TASK_ASSIGNMENTS));
        assertEquals(T + ":1," + T + ":3", cfgs.get(1).get(S3ReplaySourceConfig.TASK_ASSIGNMENTS));
        assertTrue(conn.taskConfigs(10).size() == 5);
        conn.stop();
    }
}
