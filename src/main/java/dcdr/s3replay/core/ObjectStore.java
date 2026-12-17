package dcdr.s3replay.core;

import java.io.IOException;
import java.util.List;

/** Minimal object-store access, so the replay logic can be tested without S3. */
public interface ObjectStore extends AutoCloseable {

    /** Up to {@code max} keys under {@code prefix}, in lexical order, strictly after {@code startAfter} (may be null). */
    List<String> listKeys(String prefix, String startAfter, int max) throws IOException;

    /** Immediate sub-folders of {@code prefix} (keys ending in "/"). */
    List<String> listFolders(String prefix) throws IOException;

    /** Whole object content. */
    byte[] get(String key) throws IOException;

    /** True if the object exists. */
    boolean exists(String key) throws IOException;

    @Override
    default void close() {
    }
}
