package dcdr.s3replay.core;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.zip.GZIPOutputStream;

import org.junit.jupiter.api.Test;

class CoreTest {

    private static final String T = "orders";

    // ------------------------------------------------------------------ test store
    static final class Store implements ObjectStore {
        final TreeMap<String, byte[]> objects = new TreeMap<>();

        void file(int p, long start, int from, int to) {
            StringBuilder sb = new StringBuilder();
            for (int i = from; i < to; i++) {
                sb.append("v").append(i).append('\n');
            }
            objects.put(String.format("topics/%s/partition=%d/%s+%d+%010d.bin", T, p, T, p, start),
                sb.toString().getBytes(StandardCharsets.UTF_8));
        }

        @Override
        public List<String> listKeys(String prefix, String startAfter, int max) {
            List<String> out = new ArrayList<>();
            for (String k : objects.keySet()) {
                if (k.startsWith(prefix) && (startAfter == null || k.compareTo(startAfter) > 0) && out.size() < max) {
                    out.add(k);
                }
            }
            return out;
        }

        @Override
        public List<String> listFolders(String prefix) {
            return List.of();
        }

        @Override
        public byte[] get(String key) throws IOException {
            byte[] b = objects.get(key);
            if (b == null) {
                throw new IOException("missing " + key);
            }
            return b;
        }

        @Override
        public boolean exists(String key) {
            return objects.containsKey(key);
        }
    }

    private final AtomicLong now = new AtomicLong(1_000_000);

    private PartitionCursor cursor(Store s, boolean strict, PartitionCursor.StartFrom from) {
        PartitionCursor.Settings set = new PartitionCursor.Settings("topics", RecordFormat.bytearray(".bin", "\n".getBytes()),
            null, strict, 300_000, 3, from);   // page size 3 exercises paging
        return new PartitionCursor(s, T, 0, set, now::get);
    }

    private static List<String> drain(PartitionCursor c) throws IOException {
        List<String> out = new ArrayList<>();
        for (List<ReplayRecord> b = c.poll(4); !b.isEmpty(); b = c.poll(4)) {
            for (ReplayRecord r : b) {
                out.add(new String(r.value(), StandardCharsets.UTF_8));
            }
        }
        return out;
    }

    private static List<String> v(int from, int to) {
        List<String> out = new ArrayList<>();
        for (int i = from; i < to; i++) {
            out.add("v" + i);
        }
        return out;
    }

    // ------------------------------------------------------------------ FileName
    @Test
    void parsesDataFilesAndIgnoresSidecars() {
        FileName f = FileName.parse("topics/orders/partition=3/orders+3+0000000042.bin.gz");
        assertEquals("orders", f.topic());
        assertEquals(3, f.partition());
        assertEquals(42L, f.startOffset());
        assertTrue(f.gzipped());
        assertEquals("topics/orders/partition=3/orders+3+0000000042.keys.bin.gz", f.sidecar("keys", ".bin"));
        assertNull(FileName.parse(f.sidecar("keys", ".bin")));
        assertNull(FileName.parse("topics/x/readme.txt"));
        assertEquals(7, FileName.partitionOfFolder("topics/x/partition=7/"));
    }

    @Test
    void startAfterSortsBetweenNeighbouringFiles() {
        String prefix = "topics/t/partition=0/";
        String after = FileName.startAfterFor(prefix, "t", 0, 100, 10);
        assertTrue((prefix + "t+0+0000000099.bin").compareTo(after) < 0);
        assertTrue((prefix + "t+0+0000000100.bin").compareTo(after) > 0);
    }

    // ------------------------------------------------------------------ LineDecoder
    @Test
    void decodesSeparatorsGzipAndLastLineWithoutSeparator() throws IOException {
        LineDecoder d = new LineDecoder(LineDecoder.parseSeparator("\\n"));
        assertEquals(3, d.decode("a\nb\nc".getBytes(), false).size());
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        try (GZIPOutputStream gz = new GZIPOutputStream(bos)) {
            gz.write("{\"x\":1}\n{\"x\":2}\n".getBytes());
        }
        List<byte[]> recs = d.decode(bos.toByteArray(), true);
        assertEquals(2, recs.size());
        assertArrayEquals("{\"x\":2}".getBytes(), recs.get(1));
        LineDecoder multi = new LineDecoder("||".getBytes());
        assertEquals(List.of("a", "b"), List.of(new String(multi.decode("a||b||".getBytes(), false).get(0)),
            new String(multi.decode("a||b||".getBytes(), false).get(1))));
    }

    // ------------------------------------------------------------------ PartitionCursor
    @Test
    void replaysAllFilesInOrderAcrossListPages() throws IOException {
        Store s = new Store();
        for (int f = 0; f < 7; f++) {
            s.file(0, f * 5L, f * 5, f * 5 + 5);
        }
        assertEquals(v(0, 35), drain(cursor(s, true, PartitionCursor.StartFrom.EARLIEST)));
    }

    @Test
    void waitsOnGapAndNeverSkips() throws IOException {
        Store s = new Store();
        s.file(0, 0, 0, 3);
        s.file(0, 6, 6, 8);            // file at offset 3 missing
        PartitionCursor c = cursor(s, true, PartitionCursor.StartFrom.EARLIEST);
        assertEquals(v(0, 3), drain(c));
        now.addAndGet(400_000);
        assertEquals(List.of(), drain(c));
        assertTrue(c.gapMillis() > 0);
        s.file(0, 3, 3, 6);            // late file arrives
        assertEquals(v(3, 8), drain(c));
        assertEquals(0, c.gapMillis());
    }

    @Test
    void acceptsGapWhenNotStrict() throws IOException {
        Store s = new Store();
        s.file(0, 0, 0, 3);
        s.file(0, 10, 10, 12);
        List<String> expected = new ArrayList<>(v(0, 3));
        expected.addAll(v(10, 12));
        assertEquals(expected, drain(cursor(s, false, PartitionCursor.StartFrom.EARLIEST)));
    }

    @Test
    void trimsOverlappingFile() throws IOException {
        Store s = new Store();
        s.file(0, 0, 0, 5);
        s.file(0, 3, 3, 8);            // sink rewrote offsets 3..4
        assertEquals(v(0, 8), drain(cursor(s, true, PartitionCursor.StartFrom.EARLIEST)));
    }

    @Test
    void resumesInsideAFileAndAfterAFinishedFile() throws IOException {
        Store s = new Store();
        s.file(0, 0, 0, 4);
        s.file(0, 4, 4, 8);
        String f0 = s.objects.firstKey();
        PartitionCursor mid = cursor(s, true, PartitionCursor.StartFrom.EARLIEST);
        mid.resume(new Position(f0, 0, 1, 4));          // v0, v1 were committed
        assertEquals(v(2, 8), drain(mid));
        PartitionCursor after = cursor(s, true, PartitionCursor.StartFrom.EARLIEST);
        after.resume(new Position(f0, 0, 3, 4));        // whole first file committed
        assertEquals(v(4, 8), drain(after));
    }

    @Test
    void latestStartsAfterExistingFiles() throws IOException {
        Store s = new Store();
        s.file(0, 0, 0, 4);
        PartitionCursor c = cursor(s, true, PartitionCursor.StartFrom.LATEST);
        c.resume(null);
        assertEquals(List.of(), drain(c));
        s.file(0, 4, 4, 6);
        assertEquals(v(4, 6), drain(c));
    }

    @Test
    void missingResumeFileStopsTheTask() {
        Store s = new Store();
        PartitionCursor c = cursor(s, true, PartitionCursor.StartFrom.EARLIEST);
        assertThrows(ReplayException.class, () -> c.resume(new Position(
            "topics/orders/partition=0/orders+0+0000000000.bin", 0, 0, 4)));
    }
}
