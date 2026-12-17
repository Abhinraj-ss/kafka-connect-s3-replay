package dcdr.s3replay;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeMap;
import java.util.TreeSet;

import dcdr.s3replay.core.ObjectStore;

/** Sorted in-memory bucket with optional failure injection. */
class InMemoryStore implements ObjectStore {

    final TreeMap<String, byte[]> objects = new TreeMap<>();
    int failNextGets;   // number of upcoming get() calls that throw

    void put(String key, byte[] data) {
        objects.put(key, data);
    }

    /** Writes a Confluent-style ByteArrayFormat file: values joined by '\n'. */
    void putFile(String topicsDir, String topic, int partition, long start, List<String> values) {
        String key = String.format("%s/%s/partition=%d/%s+%d+%010d.bin", topicsDir, topic, partition, topic, partition, start);
        put(key, (String.join("\n", values) + "\n").getBytes(StandardCharsets.UTF_8));
    }

    static List<String> values(String prefix, int from, int to) {
        List<String> v = new ArrayList<>();
        for (int i = from; i < to; i++) {
            v.add(prefix + i);
        }
        return v;
    }

    @Override
    public List<String> listKeys(String prefix, String startAfter, int max) {
        List<String> out = new ArrayList<>();
        for (String k : objects.keySet()) {
            if (k.startsWith(prefix) && (startAfter == null || k.compareTo(startAfter) > 0)) {
                out.add(k);
                if (out.size() >= max) {
                    break;
                }
            }
        }
        return out;
    }

    @Override
    public List<String> listFolders(String prefix) {
        TreeSet<String> out = new TreeSet<>();
        for (String k : objects.keySet()) {
            if (k.startsWith(prefix)) {
                String rest = k.substring(prefix.length());
                int slash = rest.indexOf('/');
                if (slash >= 0) {
                    out.add(prefix + rest.substring(0, slash + 1));
                }
            }
        }
        return new ArrayList<>(out);
    }

    @Override
    public byte[] get(String key) throws IOException {
        if (failNextGets > 0) {
            failNextGets--;
            throw new IOException("injected failure reading " + key);
        }
        byte[] b = objects.get(key);
        if (b == null) {
            throw new IOException("no such key " + key);
        }
        return b;
    }

    @Override
    public boolean exists(String key) {
        return objects.containsKey(key);
    }
}
