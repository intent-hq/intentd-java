package dev.intentapp.intentd;

public final class Version {
    /** Daemon build version. */
    public static final String DAEMON = "0.1.0";

    /**
     * The intentd release whose database and transfer formats this build
     * shares (its bundled migrations): written to and required in a workspace
     * transfer's {@code creatingIntentdVersion}, which intentd matches exactly.
     */
    public static final String INTENTD_COMPAT = "0.11.357";

    /** Envelope version this slice follows; see README for the unported surface. */
    public static final String PROTOCOL = "18.1";

    private Version() {}
}
