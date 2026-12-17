package dcdr.s3replay.core;

/** One record read from an S3 file, with its exact position in the source data. */
public final class ReplayRecord {

    private final FileName file;
    private final int index;          // position inside the file, 0-based
    private final int fileRecords;    // number of records in the file
    private final byte[] key;
    private final byte[] value;

    public ReplayRecord(FileName file, int index, int fileRecords, byte[] key, byte[] value) {
        this.file = file;
        this.index = index;
        this.fileRecords = fileRecords;
        this.key = key;
        this.value = value;
    }

    public FileName file() {
        return file;
    }

    public int index() {
        return index;
    }

    public int fileRecords() {
        return fileRecords;
    }

    /** True for the last record of its file: a natural transaction boundary. */
    public boolean lastInFile() {
        return index == fileRecords - 1;
    }

    /** Source Kafka offset (exact when the source partition has no offset gaps). */
    public long sourceOffset() {
        return file.startOffset() + index;
    }

    public byte[] key() {
        return key;
    }

    public byte[] value() {
        return value;
    }
}
