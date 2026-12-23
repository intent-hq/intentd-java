package dev.intentapp.intentd;

public final class Version {
    /**
     * The intentd release whose protocol, database, and transfer formats this
     * build is compatible with. Reported as {@link #DAEMON} so clients and
     * remote runners recognize compatibility accurately.
     */
    public static final String INTENTD_COMPAT = "0.11.542";

    /** Daemon version reported in hello, system.status, and node-link handshakes. */
    public static final String DAEMON = INTENTD_COMPAT;

    /** Envelope version this slice follows; see README for the unported surface. */
    public static final String PROTOCOL = "18.2";

    private Version() {}
}
