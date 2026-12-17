package dcdr.s3replay.core;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.function.LongSupplier;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Reads one source partition's files from the object store, strictly in offset order.
 *
 * <ul>
 *   <li><b>Contiguity:</b> each file must start where the previous one ended. A missing file
 *       makes the cursor wait (never skip) and log an error after {@code gapAlertMs}.</li>
 *   <li><b>Overlap:</b> records already replayed are skipped by offset.</li>
 *   <li><b>Resume:</b> {@link #resume(Position)} continues right after the last committed record.</li>
 * </ul>
 * Not thread-safe: one cursor belongs to one task.
 */
public final class PartitionCursor {

    private static final Logger log = LoggerFactory.getLogger(PartitionCursor.class);

    public enum StartFrom { EARLIEST, LATEST }

    /** Settings shared by all cursors of a task. */
    public static final class Settings {
        final String topicsDir;
        final RecordFormat valueFormat;
        final RecordFormat keysFormat;     // null = no keys
        final boolean strictContiguity;
        final long gapAlertMs;
        final int listPageSize;
        final StartFrom startFrom;

        public Settings(String topicsDir, RecordFormat valueFormat, RecordFormat keysFormat, boolean strictContiguity,
                        long gapAlertMs, int listPageSize, StartFrom startFrom) {
            this.topicsDir = topicsDir;
            this.valueFormat = valueFormat;
            this.keysFormat = keysFormat;
            this.strictContiguity = strictContiguity;
            this.gapAlertMs = gapAlertMs;
            this.listPageSize = listPageSize;
            this.startFrom = startFrom;
        }
    }

    private final ObjectStore store;
    private final String topic;
    private final int partition;
    private final String prefix;
    private final Settings s;
    private final LongSupplier clock;
    private final String name;

    private final Deque<FileName> listed = new ArrayDeque<>();
    private String lastKey;          // last fully replayed (or skipped) file
    private Long expectedNext;       // start offset the next file should have; null = unknown
    private FileName current;
    private List<byte[]> values;
    private List<byte[]> keys;
    private int pos;
    private Long gapSince;
    private long lastGapLog;

    public PartitionCursor(ObjectStore store, String topic, int partition, Settings settings, LongSupplier clock) {
        this.store = store;
        this.topic = topic;
        this.partition = partition;
        this.s = settings;
        this.clock = clock;
        this.prefix = FileName.partitionPrefix(settings.topicsDir, topic, partition);
        this.name = topic + "[" + partition + "]";
    }

    // ------------------------------------------------------------------ start / resume
    public void resume(Position p) throws IOException {
        if (p == null) {
            if (s.startFrom == StartFrom.LATEST) {
                String last = null;
                for (List<String> page = store.listKeys(prefix, null, s.listPageSize); !page.isEmpty();
                     page = store.listKeys(prefix, last, s.listPageSize)) {
                    last = page.get(page.size() - 1);
                }
                lastKey = last;
                log.info("{}: no committed position, starting after existing files ({})", name, lastKey);
            } else {
                log.info("{}: no committed position, starting from the earliest file", name);
            }
            return;
        }
        FileName f = FileName.parse(p.fileKey());
        if (f == null || !store.exists(p.fileKey())) {
            throw new ReplayException(name + ": committed position points at " + p.fileKey()
                + ", which is not in the bucket (deleted by a lifecycle rule?). Reset the connector offsets"
                + " to continue from a chosen file.");
        }
        if (p.fileFinished()) {
            lastKey = f.key();
            expectedNext = f.startOffset() + p.fileRecords();
            log.info("{}: resuming after {}", name, p);
            return;
        }
        open(f);
        if (values.size() != p.fileRecords()) {
            log.warn("{}: {} now has {} records, committed position said {}", name, f.key(),
                values.size(), p.fileRecords());
        }
        pos = p.index() + 1;
        log.info("{}: resuming inside {} at index {}", name, f.key(), pos);
    }

    // ------------------------------------------------------------------ reading
    /** Up to {@code max} records in source order. Empty when nothing is available (or waiting on a gap). */
    public List<ReplayRecord> poll(int max) throws IOException {
        List<ReplayRecord> out = new ArrayList<>();
        while (out.size() < max) {
            if (current != null && pos < values.size()) {
                int n = values.size();
                while (pos < n && out.size() < max) {
                    out.add(new ReplayRecord(current, pos, n, keys == null ? null : keys.get(pos), values.get(pos)));
                    pos++;
                }
                continue;
            }
            if (current != null) {                         // file finished
                finish(current, values.size());
            }
            FileName next = peekNext();
            if (next == null) {
                break;
            }
            int skip = 0;
            if (expectedNext != null && next.startOffset() != expectedNext) {
                if (next.startOffset() < expectedNext) {
                    open(next);
                    skip = (int) Math.min(Integer.MAX_VALUE, expectedNext - next.startOffset());
                    listed.poll();
                    if (skip >= values.size()) {
                        log.warn("{}: {} is fully covered by data already replayed; skipping", name, next.key());
                        finish(next, -1);
                        continue;
                    }
                    log.warn("{}: {} overlaps replayed data by {} records; skipping those", name, next.key(), skip);
                    pos = skip;
                    clearGap();
                    continue;
                }
                if (s.strictContiguity) {
                    onGap(next);
                    break;
                }
                log.warn("{}: offset gap {} -> {} accepted (strict contiguity off)", name, expectedNext, next.startOffset());
            }
            clearGap();
            listed.poll();
            open(next);
            pos = 0;
        }
        return out;
    }

    private void finish(FileName f, int records) {
        lastKey = f.key();
        if (records >= 0) {
            expectedNext = f.startOffset() + records;
        }
        current = null;
        values = null;
        keys = null;
        pos = 0;
    }

    private FileName peekNext() throws IOException {
        if (listed.isEmpty()) {
            List<FileName> page = new ArrayList<>();
            for (String k : store.listKeys(prefix, lastKey, s.listPageSize)) {
                FileName f = FileName.parse(k);
                if (f != null && f.topic().equals(topic) && f.partition() == partition) {
                    page.add(f);
                }
            }
            page.sort(null);
            listed.addAll(page);
        }
        return listed.peek();
    }

    private void open(FileName f) throws IOException {
        if (!s.valueFormat.accepts(f.extension())) {
            throw new ReplayException(name + ": " + f.key() + " has extension ." + f.extension()
                + " but the connector is set to " + s.valueFormat + " (" + s.valueFormat.extension()
                + "[.gz]). Set format to match the sink's format.class.");
        }
        current = f;
        values = decode(s.valueFormat, f.key(), f);
        keys = null;
        if (s.keysFormat != null) {
            String keyFile = f.sidecar("keys", s.keysFormat.extension());
            List<byte[]> k = decode(s.keysFormat, keyFile, f);
            if (k.size() != values.size()) {
                throw new ReplayException(name + ": " + keyFile + " has " + k.size()
                    + " records but " + f.key() + " has " + values.size());
            }
            keys = k;
        }
    }

    private List<byte[]> decode(RecordFormat format, String key, FileName f) throws IOException {
        byte[] blob = store.get(key);
        try {
            return format.decode(blob, f.gzipped());
        } catch (ReplayException e) {
            throw new ReplayException(name + ": " + key + ": " + e.getMessage(), e);
        }
    }

    private void onGap(FileName next) {
        long now = clock.getAsLong();
        if (gapSince == null) {
            gapSince = now;
        }
        long waited = now - gapSince;
        if (waited >= s.gapAlertMs && now - lastGapLog >= 60_000) {
            log.error("{}: missing data: expected a file starting at offset {}, next file starts at {} ({}); "
                + "waiting for {} s", name, expectedNext, next.startOffset(), next.key(), waited / 1000);
            lastGapLog = now;
        } else if (waited < s.gapAlertMs && now - lastGapLog >= 60_000) {
            log.info("{}: waiting for offset {} (next file starts at {})", name, expectedNext, next.startOffset());
            lastGapLog = now;
        }
        listed.clear();      // re-list from lastKey next time, so a late file is picked up in order
    }

    private void clearGap() {
        gapSince = null;
    }

    // ------------------------------------------------------------------ status
    public long gapMillis() {
        return gapSince == null ? 0 : clock.getAsLong() - gapSince;
    }

    public Long expectedNext() {
        return expectedNext;
    }

    public String topic() {
        return topic;
    }

    public int partition() {
        return partition;
    }

    public String name() {
        return name;
    }
}
