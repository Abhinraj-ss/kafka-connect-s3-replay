package dcdr.s3replay.core;

import java.util.HashMap;
import java.util.Map;

/**
 * Where a partition stands: the last replayed record's file and index.
 * Stored by Kafka Connect as the source offset of every record; in exactly-once mode it is
 * committed in the same transaction as the records.
 */
public final class Position {

    public static final String FILE_KEY = "file_key";
    public static final String FILE_START = "file_start";
    public static final String INDEX = "index";
    public static final String FILE_RECORDS = "file_records";

    private final String fileKey;
    private final long fileStart;
    private final int index;
    private final int fileRecords;

    public Position(String fileKey, long fileStart, int index, int fileRecords) {
        this.fileKey = fileKey;
        this.fileStart = fileStart;
        this.index = index;
        this.fileRecords = fileRecords;
    }

    public static Position of(ReplayRecord r) {
        return new Position(r.file().key(), r.file().startOffset(), r.index(), r.fileRecords());
    }

    public Map<String, Object> toMap() {
        Map<String, Object> m = new HashMap<>();
        m.put(FILE_KEY, fileKey);
        m.put(FILE_START, fileStart);
        m.put(INDEX, index);
        m.put(FILE_RECORDS, fileRecords);
        return m;
    }

    /** Null-safe; numbers may come back as Integer or Long depending on the offset converter. */
    public static Position fromMap(Map<String, Object> m) {
        if (m == null || m.get(FILE_KEY) == null) {
            return null;
        }
        return new Position((String) m.get(FILE_KEY), ((Number) m.get(FILE_START)).longValue(),
            ((Number) m.get(INDEX)).intValue(), ((Number) m.get(FILE_RECORDS)).intValue());
    }

    public boolean fileFinished() {
        return index >= fileRecords - 1;
    }

    public String fileKey() {
        return fileKey;
    }

    public long fileStart() {
        return fileStart;
    }

    public int index() {
        return index;
    }

    public int fileRecords() {
        return fileRecords;
    }

    @Override
    public String toString() {
        return fileKey + "#" + index + "/" + fileRecords;
    }
}
