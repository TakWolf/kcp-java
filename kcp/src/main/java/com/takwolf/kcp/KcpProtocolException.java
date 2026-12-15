package com.takwolf.kcp;

/**
 * An invalid input datagram; earlier valid segments may already have been applied.
 */
public final class KcpProtocolException extends IllegalArgumentException {
    private static final long serialVersionUID = 1L;
    /**
     * Upstream input-parser failure carried by this exception.
     *
     * @serial the corresponding ikcp_input error code
     */
    private final int code;

    KcpProtocolException(int code, String message) {
        super(message);
        this.code = code;
    }

    /**
     * Returns the corresponding upstream ikcp_input error code.
     *
     * @return -1 for a short initial header or conversation mismatch; -2 for an invalid
     *         payload length; -3 for an unknown command
     */
    public int getCode() {
        return code;
    }
}
