package dcdr.s3replay;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.source.ConnectorTransactionBoundaries;
import org.apache.kafka.connect.source.ExactlyOnceSupport;
import org.apache.kafka.connect.source.SourceConnector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import dcdr.s3replay.core.FileName;
import dcdr.s3replay.core.ObjectStore;

/**
 * Finds the partition folders of the configured source topics in the bucket and spreads them
 * over tasks. Re-checks periodically and asks Connect to reassign tasks when new folders appear.
 */
public class S3ReplaySourceConnector extends SourceConnector {

    private static final Logger log = LoggerFactory.getLogger(S3ReplaySourceConnector.class);

    private Map<String, String> props;
    private S3ReplaySourceConfig config;
    private ObjectStore store;
    private volatile List<String> assignments = List.of();
    private ScheduledExecutorService monitor;

    @Override
    public String version() {
        return Version.VERSION;
    }

    @Override
    public void start(Map<String, String> props) {
        this.props = new HashMap<>(props);
        this.config = new S3ReplaySourceConfig(props);
        this.store = StoreFactory.create(config);
        try {
            this.assignments = discover();
        } catch (Exception e) {
            throw new ConnectException("Cannot list s3://" + config.bucket() + "/" + config.topicsDir(), e);
        }
        log.info("Found {} partition folders for {}", assignments.size(), config.sourceTopics());
        monitor = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "s3replay-discovery");
            t.setDaemon(true);
            return t;
        });
        long every = config.discoveryIntervalMs();
        monitor.scheduleWithFixedDelay(this::checkForNewFolders, every, every, TimeUnit.MILLISECONDS);
    }

    /** Sorted "topic:partition" entries. */
    List<String> discover() throws Exception {
        TreeSet<String> out = new TreeSet<>();
        for (String topic : config.sourceTopics()) {
            for (String folder : store.listFolders(FileName.topicPrefix(config.topicsDir(), topic))) {
                int p = FileName.partitionOfFolder(folder);
                if (p >= 0) {
                    out.add(topic + ":" + p);
                }
            }
        }
        return new ArrayList<>(out);
    }

    private void checkForNewFolders() {
        try {
            List<String> now = discover();
            if (!now.equals(assignments)) {
                log.info("Partition folders changed ({} -> {}); requesting task reconfiguration",
                    assignments.size(), now.size());
                assignments = now;
                context.requestTaskReconfiguration();
            }
        } catch (Exception e) {
            log.warn("Partition discovery failed; will retry", e);
        }
    }

    @Override
    public Class<? extends Task> taskClass() {
        return S3ReplaySourceTask.class;
    }

    /** Round-robin of partition folders over tasks; each folder belongs to exactly one task. */
    @Override
    public List<Map<String, String>> taskConfigs(int maxTasks) {
        List<String> all = assignments;
        int tasks = Math.min(maxTasks, all.size());
        List<List<String>> groups = new ArrayList<>();
        for (int i = 0; i < tasks; i++) {
            groups.add(new ArrayList<>());
        }
        for (int i = 0; i < all.size(); i++) {
            groups.get(i % tasks).add(all.get(i));
        }
        List<Map<String, String>> out = new ArrayList<>();
        for (List<String> g : groups) {
            Map<String, String> t = new HashMap<>(props);
            t.put(S3ReplaySourceConfig.TASK_ASSIGNMENTS, String.join(",", g));
            out.add(t);
        }
        return out;
    }

    @Override
    public void stop() {
        if (monitor != null) {
            monitor.shutdownNow();
        }
        if (store != null) {
            store.close();
        }
    }

    @Override
    public ConfigDef config() {
        return S3ReplaySourceConfig.CONFIG_DEF;
    }

    /** Resuming from (file, index) is deterministic, so records and positions can commit atomically. */
    @Override
    public ExactlyOnceSupport exactlyOnceSupport(Map<String, String> connectorConfig) {
        return ExactlyOnceSupport.SUPPORTED;
    }

    /** With transaction.boundary=connector, each S3 file is committed as one transaction. */
    @Override
    public ConnectorTransactionBoundaries canDefineTransactionBoundaries(Map<String, String> connectorConfig) {
        return ConnectorTransactionBoundaries.SUPPORTED;
    }
}
