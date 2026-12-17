package dcdr.s3replay;

import java.util.List;
import java.util.Locale;
import java.util.Map;

import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigDef.Importance;
import org.apache.kafka.common.config.ConfigDef.Type;
import org.apache.kafka.common.config.types.Password;

import dcdr.s3replay.core.LineDecoder;
import dcdr.s3replay.core.PartitionCursor.StartFrom;
import dcdr.s3replay.core.RecordFormat;

public final class S3ReplaySourceConfig extends AbstractConfig {

    // object store
    public static final String BUCKET = "s3.bucket.name";
    public static final String STORE_URL = "store.url";
    public static final String REGION = "s3.region";
    public static final String PATH_STYLE = "s3.path.style.access.enabled";
    public static final String ACCESS_KEY = "aws.access.key.id";
    public static final String SECRET_KEY = "aws.secret.access.key";
    public static final String TOPICS_DIR = "topics.dir";

    // what to replay and where
    public static final String SOURCE_TOPICS = "source.topics";
    public static final String SOURCE_DC = "source.dc";
    public static final String TARGET_TOPIC_TEMPLATE = "target.topic.template";
    public static final String PRESERVE_PARTITION = "target.partition.preserve";

    // file format (must match the sink)
    public static final String FORMAT = "format";
    public static final String SEPARATOR = "format.bytearray.separator";
    public static final String BYTEARRAY_EXTENSION = "format.bytearray.extension";
    public static final String JSON_DECODE = "format.json.decode";
    public static final String KEYS_ENABLED = "keys.enabled";
    public static final String KEYS_FORMAT = "keys.format";
    public static final String KEYS_JSON_DECODE = "keys.format.json.decode";

    // behaviour
    public static final String STRICT_CONTIGUITY = "strict.contiguity";
    public static final String GAP_ALERT_MS = "gap.alert.ms";
    public static final String START_FROM = "start.from";
    public static final String BATCH_MAX = "batch.max.records";
    public static final String POLL_INTERVAL_MS = "poll.interval.ms";
    public static final String LIST_PAGE_SIZE = "list.page.size";
    public static final String DISCOVERY_INTERVAL_MS = "discovery.interval.ms";

    /** Internal: assignments passed from connector to task, "topic:partition,topic:partition". */
    public static final String TASK_ASSIGNMENTS = "s3replay.task.assignments";
    /** Kafka Connect's own connector setting; "connector" lets this plugin commit one transaction per file. */
    public static final String TRANSACTION_BOUNDARY = "transaction.boundary";

    public static final ConfigDef CONFIG_DEF = new ConfigDef()
        .define(BUCKET, Type.STRING, Importance.HIGH, "Bucket the S3 Sink writes into (in this DC's object store).")
        .define(STORE_URL, Type.STRING, "", Importance.HIGH, "S3-compatible endpoint (MinIO, Ceph RGW, ...), e.g. http://s3.dc2.example.com:8080. Empty = AWS.")
        .define(REGION, Type.STRING, "us-east-1", Importance.LOW, "Region name; any value works for MinIO and Ceph.")
        .define(PATH_STYLE, Type.BOOLEAN, true, Importance.MEDIUM, "Path-style addressing (needed for most MinIO and Ceph setups).")
        .define(ACCESS_KEY, Type.STRING, "", Importance.MEDIUM,
            "Access key. Empty = default AWS chain (env AWS_ACCESS_KEY_ID, etc.). Prefer a config provider.")
        .define(SECRET_KEY, Type.PASSWORD, "", Importance.MEDIUM, "Secret key. Prefer a config provider.")
        .define(TOPICS_DIR, Type.STRING, "topics", Importance.HIGH, "Must equal the sink's topics.dir.")
        .define(SOURCE_TOPICS, Type.LIST, Importance.HIGH, "Source topic names whose folders to replay.")
        .define(SOURCE_DC, Type.STRING, Importance.HIGH, "Id of the DC that wrote the files, e.g. DC1.")
        .define(TARGET_TOPIC_TEMPLATE, Type.STRING, "{topic}_{source_dc}", Importance.HIGH,
            "Target topic name. Placeholders: {topic}, {source_dc}.")
        .define(PRESERVE_PARTITION, Type.BOOLEAN, true, Importance.MEDIUM,
            "Write to the same partition number as the source. The target topic needs at least as many partitions.")
        .define(FORMAT, Type.STRING, "bytearray", ConfigDef.ValidString.in("bytearray", "json"), Importance.HIGH,
            "Sink format.class: bytearray (ByteArrayFormat, .bin) or json (JsonFormat, .json). .gz files are decompressed.")
        .define(SEPARATOR, Type.STRING, "\\n", Importance.LOW,
            "Record separator for bytearray files; must match the sink's format.bytearray.separator.")
        .define(BYTEARRAY_EXTENSION, Type.STRING, ".bin", Importance.LOW,
            "Extension of bytearray files; must match the sink's format.bytearray.extension.")
        .define(JSON_DECODE, Type.STRING, "auto", ConfigDef.ValidString.in("auto", "raw", "string", "base64"), Importance.HIGH,
            "How a json line becomes the value. Follows the sink's value.converter: JsonConverter -> raw, "
                + "StringConverter -> string, ByteArrayConverter -> base64. auto = string if the line is a JSON string, else raw.")
        .define(KEYS_ENABLED, Type.BOOLEAN, false, Importance.MEDIUM,
            "Read keys from the sink's .keys.<ext> sidecar files (sink store.kafka.keys=true).")
        .define(KEYS_FORMAT, Type.STRING, "", ConfigDef.ValidString.in("", "bytearray", "json"), Importance.MEDIUM,
            "Sink keys.format.class: bytearray or json. Empty = same as format.")
        .define(KEYS_JSON_DECODE, Type.STRING, "auto", ConfigDef.ValidString.in("auto", "raw", "string", "base64"), Importance.MEDIUM,
            "Like format.json.decode, for json key sidecars. Follows the sink's key.converter.")
        .define(STRICT_CONTIGUITY, Type.BOOLEAN, true, Importance.HIGH,
            "Wait (never skip) when a file is missing. Turn off only for compacted or transactional source topics.")
        .define(GAP_ALERT_MS, Type.LONG, 300_000L, Importance.MEDIUM, "Log an ERROR once a missing file is waited for this long.")
        .define(START_FROM, Type.STRING, "earliest", ConfigDef.ValidString.in("earliest", "latest"), Importance.MEDIUM,
            "Where to start when there is no committed position.")
        .define(BATCH_MAX, Type.INT, 2000, ConfigDef.Range.atLeast(1), Importance.MEDIUM, "Max records returned per poll().")
        .define(POLL_INTERVAL_MS, Type.LONG, 1000L, Importance.LOW, "Sleep when no file is available.")
        .define(LIST_PAGE_SIZE, Type.INT, 200, ConfigDef.Range.between(1, 1000), Importance.LOW, "Keys per S3 list call.")
        .define(DISCOVERY_INTERVAL_MS, Type.LONG, 60_000L, Importance.LOW, "How often to look for new partition folders.")
        .define(TASK_ASSIGNMENTS, Type.STRING, "", Importance.LOW, "Internal, set by the connector.");

    public S3ReplaySourceConfig(Map<?, ?> props) {
        super(CONFIG_DEF, props);
    }

    public String bucket() {
        return getString(BUCKET);
    }

    public String storeUrl() {
        return getString(STORE_URL);
    }

    public String region() {
        return getString(REGION);
    }

    public boolean pathStyle() {
        return getBoolean(PATH_STYLE);
    }

    public String accessKey() {
        return getString(ACCESS_KEY);
    }

    public String secretKey() {
        Password p = getPassword(SECRET_KEY);
        return p == null ? "" : p.value();
    }

    public String topicsDir() {
        return getString(TOPICS_DIR);
    }

    public List<String> sourceTopics() {
        return getList(SOURCE_TOPICS);
    }

    public String sourceDc() {
        return getString(SOURCE_DC);
    }

    public String targetTopic(String sourceTopic) {
        return getString(TARGET_TOPIC_TEMPLATE).replace("{topic}", sourceTopic).replace("{source_dc}", sourceDc());
    }

    public boolean preservePartition() {
        return getBoolean(PRESERVE_PARTITION);
    }

    public String format() {
        return getString(FORMAT);
    }

    public String separator() {
        return getString(SEPARATOR);
    }

    public boolean keysEnabled() {
        return getBoolean(KEYS_ENABLED);
    }

    /** Format of the data files. */
    public RecordFormat valueFormat() {
        return format(format(), getString(JSON_DECODE));
    }

    /** Format of the keys sidecars, or null when keys are not read. */
    public RecordFormat keysFormat() {
        if (!keysEnabled()) {
            return null;
        }
        String kind = getString(KEYS_FORMAT);
        return format(kind.isEmpty() ? format() : kind, getString(KEYS_JSON_DECODE));
    }

    private RecordFormat format(String kind, String jsonDecode) {
        if ("json".equals(kind)) {
            return RecordFormat.json(RecordFormat.JsonDecode.valueOf(jsonDecode.toUpperCase(Locale.ROOT)));
        }
        return RecordFormat.bytearray(getString(BYTEARRAY_EXTENSION), LineDecoder.parseSeparator(separator()));
    }

    public boolean strictContiguity() {
        return getBoolean(STRICT_CONTIGUITY);
    }

    public long gapAlertMs() {
        return getLong(GAP_ALERT_MS);
    }

    public StartFrom startFrom() {
        return StartFrom.valueOf(getString(START_FROM).toUpperCase(Locale.ROOT));
    }

    public int batchMax() {
        return getInt(BATCH_MAX);
    }

    public long pollIntervalMs() {
        return getLong(POLL_INTERVAL_MS);
    }

    public int listPageSize() {
        return getInt(LIST_PAGE_SIZE);
    }

    public long discoveryIntervalMs() {
        return getLong(DISCOVERY_INTERVAL_MS);
    }

    public String taskAssignments() {
        return getString(TASK_ASSIGNMENTS);
    }
}
