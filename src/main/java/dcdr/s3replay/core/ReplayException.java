package dcdr.s3replay.core;

/** A problem the replay must not paper over (missing resume file, inconsistent sidecar). Stops the task. */
public class ReplayException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public ReplayException(String message) {
        super(message);
    }

    public ReplayException(String message, Throwable cause) {
        super(message, cause);
    }
}
