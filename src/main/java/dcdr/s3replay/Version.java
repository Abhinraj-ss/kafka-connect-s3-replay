package dcdr.s3replay;

final class Version {
    static final String VERSION;

    static {
        String v = Version.class.getPackage().getImplementationVersion();
        VERSION = v != null ? v : "0.2.0-SNAPSHOT";
    }

    private Version() {
    }
}
