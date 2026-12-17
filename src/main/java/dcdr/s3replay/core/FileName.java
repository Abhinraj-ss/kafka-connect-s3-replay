package dcdr.s3replay.core;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Object-key convention of the Confluent S3 Sink connector with DefaultPartitioner:
 *
 * <pre>
 *   &lt;topics.dir&gt;/&lt;topic&gt;/partition=&lt;p&gt;/&lt;topic&gt;+&lt;p&gt;+&lt;startOffset&gt;.&lt;ext&gt;
 *   keys sidecar:    same stem + ".keys" + &lt;keys format ext&gt; [+ ".gz"]
 *   headers sidecar: same stem + ".headers" + &lt;headers format ext&gt; [+ ".gz"]
 * </pre>
 *
 * The start offset is zero padded (10 digits by default), so lexical order inside
 * one partition folder equals offset order.
 */
public final class FileName implements Comparable<FileName> {

    private static final Pattern DATA = Pattern.compile(
        "^(?<prefix>.*?)(?<topic>[A-Za-z0-9._-]+)/partition=(?<p>\\d+)/"
            + "\\k<topic>\\+\\k<p>\\+(?<off>\\d+)\\.(?<ext>[A-Za-z0-9.]+)$");

    private final String key;
    private final String topic;
    private final int partition;
    private final long startOffset;
    private final String extension;

    private FileName(String key, String topic, int partition, long startOffset, String extension) {
        this.key = key;
        this.topic = topic;
        this.partition = partition;
        this.startOffset = startOffset;
        this.extension = extension;
    }

    /** Parses a data-file key; returns null for sidecars and unrelated objects. */
    public static FileName parse(String key) {
        String name = key.substring(key.lastIndexOf('/') + 1);
        if (name.contains(".keys.") || name.contains(".headers.")) {
            return null;
        }
        Matcher m = DATA.matcher(key);
        if (!m.matches()) {
            return null;
        }
        return new FileName(key, m.group("topic"), Integer.parseInt(m.group("p")),
            Long.parseLong(m.group("off")), m.group("ext"));
    }

    public static String partitionPrefix(String topicsDir, String topic, int partition) {
        return topicPrefix(topicsDir, topic) + "partition=" + partition + "/";
    }

    public static String topicPrefix(String topicsDir, String topic) {
        String dir = trimSlashes(topicsDir);
        return (dir.isEmpty() ? "" : dir + "/") + topic + "/";
    }

    /** "topics/x/partition=3/" -> 3, or -1. */
    public static int partitionOfFolder(String folderPrefix) {
        Matcher m = Pattern.compile("partition=(\\d+)/?$").matcher(folderPrefix);
        return m.find() ? Integer.parseInt(m.group(1)) : -1;
    }

    /**
     * A key that sorts after every file of {@code offset - 1} and before the file at {@code offset}
     * ('~' sorts after '.'), for use as S3 StartAfter.
     */
    public static String startAfterFor(String partitionPrefix, String topic, int partition, long offset, int padWidth) {
        if (offset <= 0) {
            return null;
        }
        return partitionPrefix + topic + "+" + partition + "+" + String.format("%0" + padWidth + "d", offset - 1) + "~";
    }

    private static String trimSlashes(String s) {
        String out = s == null ? "" : s;
        while (out.startsWith("/")) {
            out = out.substring(1);
        }
        while (out.endsWith("/")) {
            out = out.substring(0, out.length() - 1);
        }
        return out;
    }

    /**
     * Sidecar written next to this file, e.g. kind "keys" with a ".json" keys format:
     * {@code t+0+0000000042.bin.gz -> t+0+0000000042.keys.json.gz}. Compression follows the data file.
     */
    public String sidecar(String kind, String formatExtension) {
        String stem = key.substring(0, key.length() - extension.length() - 1);
        String ext = formatExtension.startsWith(".") ? formatExtension : "." + formatExtension;
        return stem + "." + kind + ext + (gzipped() ? ".gz" : "");
    }

    public boolean gzipped() {
        return extension.endsWith("gz");
    }

    public String key() {
        return key;
    }

    public String topic() {
        return topic;
    }

    public int partition() {
        return partition;
    }

    public long startOffset() {
        return startOffset;
    }

    public String extension() {
        return extension;
    }

    @Override
    public int compareTo(FileName o) {
        return Long.compare(startOffset, o.startOffset);
    }

    @Override
    public String toString() {
        return key;
    }
}
