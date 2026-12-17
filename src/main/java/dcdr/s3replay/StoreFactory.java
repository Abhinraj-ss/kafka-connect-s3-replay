package dcdr.s3replay;

import java.util.function.Function;

import dcdr.s3replay.core.ObjectStore;
import dcdr.s3replay.core.S3ObjectStore;

/** Creates the object store; tests swap in an in-memory store. */
final class StoreFactory {

    static final Function<S3ReplaySourceConfig, ObjectStore> S3 = c ->
        new S3ObjectStore(c.bucket(), c.storeUrl(), c.region(), c.pathStyle(), c.accessKey(), c.secretKey());

    private static volatile Function<S3ReplaySourceConfig, ObjectStore> current = S3;

    private StoreFactory() {
    }

    static ObjectStore create(S3ReplaySourceConfig config) {
        return current.apply(config);
    }

    /** Test hook. */
    static void set(Function<S3ReplaySourceConfig, ObjectStore> factory) {
        current = factory == null ? S3 : factory;
    }
}
