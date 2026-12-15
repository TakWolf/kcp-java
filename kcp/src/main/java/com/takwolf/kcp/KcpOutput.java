package com.takwolf.kcp;

/**
 * Receives one complete datagram. The buffer is borrowed until this call returns.
 */
@FunctionalInterface
public interface KcpOutput {
    /**
     * Handles one complete output datagram synchronously. Only the indicated byte range
     * belongs to this datagram. Copy it before asynchronous use; do not release or mutate
     * the borrowed storage or retain it after returning. Do not reenter the conversation's
     * protocol operations, configuration, or close from this callback.
     *
     * @param buffer borrowed output storage
     * @param offset first datagram byte index
     * @param length datagram byte count, including all KCP headers
     */
    void write(KcpBuffer buffer, int offset, int length);
}
