package com.takwolf.kcp;

/**
 * Optional congestion-control callbacks corresponding to upstream 2.1.1 IKCPOPS.
 * A controller belongs to one conversation and callbacks execute synchronously on the
 * thread driving it. Window quantities are in segments, payload quantities exclude KCP
 * headers, and unsigned 32-bit quantities use int bit patterns.
 *
 * <p>Callbacks may query state and call {@link Kcp#setCongestionWindow(int)},
 * {@link Kcp#setCongestionIncrement(int)}, and {@link Kcp#setSlowStartThreshold(int)}.
 * They must not reenter protocol operations, other configuration, or close. After a
 * callback throws, the caller must close the conversation once the operation unwinds.</p>
 */
public interface KcpCongestionControl {
    /**
     * Initializes controller state after installation. If this throws, the controller
     * remains installed so closing the conversation can release partial resources.
     *
     * @param kcp conversation that owns this controller
     */
    default void initialize(Kcp kcp) {}

    /**
     * Releases controller-owned resources. Called at most once per installation,
     * including when this callback throws. Clean up all resources before returning
     * or throwing; KCP will not retry a failed release.
     *
     * @param kcp owning conversation, still accessible during this callback
     */
    default void release(Kcp kcp) {}

    /**
     * Called after input advances the oldest unacknowledged sequence number.
     * The default implementation applies built-in congestion-window growth.
     *
     * @param kcp owning conversation
     * @param segments unsigned sequence-number advance, not the number of ACK headers
     *        or necessarily the number of segments newly removed by this input
     * @param bytes payload bytes acknowledged by ACK and UNA processing in this input,
     *        excluding KCP headers; represented as unsigned 32-bit int bits
     * @param priorInFlight send-buffer segment count before this input
     */
    default void onAck(Kcp kcp, int segments, int bytes, int priorInFlight) {
        kcp.growCongestionWindow();
    }

    /**
     * Called after a flush chooses fast retransmissions. The default implementation
     * applies the built-in fast-retransmission window reduction.
     *
     * @param kcp owning conversation
     * @param retransmissions number of fast retransmissions selected in this flush
     * @param inFlight current send-buffer segment count
     * @param priorWindow congestion window in segments before this flush's send processing,
     *        represented as unsigned 32-bit int bits
     */
    default void onFastRetransmit(Kcp kcp, int retransmissions, int inFlight, int priorWindow) {
        kcp.reduceWindowAfterFastRetransmit();
    }

    /**
     * Called once after a flush detects at least one timeout retransmission.
     * The default implementation applies the built-in timeout window reduction.
     *
     * @param kcp owning conversation
     * @param priorWindow congestion window in segments before this flush's send processing,
     *        represented as unsigned 32-bit int bits
     */
    default void onTimeout(Kcp kcp, int priorWindow) {
        kcp.reduceWindowAfterTimeout(priorWindow);
    }

    /**
     * Called at the beginning of each initialized flush, before reading the pacing budget.
     * An explicit flush can invoke this without advancing the clock.
     *
     * @param kcp owning conversation
     */
    default void onTick(Kcp kcp) {}

    /**
     * Called when the send queue is empty and the send buffer is below the effective window.
     * Newly promoted but not yet transmitted segments are included in the send-buffer count.
     *
     * @param kcp owning conversation
     * @param inFlight current send-buffer segment count
     */
    default void onApplicationLimited(Kcp kcp, int inFlight) {}

    /**
     * Called after an ACK timestamp updates the smoothed RTT and RTO estimate.
     *
     * @param kcp owning conversation
     * @param rtt nonnegative measured round-trip time in milliseconds
     */
    default void onRtt(Kcp kcp, int rtt) {}

    /**
     * Called when a segment is selected for emission and passes the pacing-budget check,
     * before its bytes are passed to the output callback. This is not delivery confirmation.
     *
     * @param kcp owning conversation
     * @param sequence segment sequence as unsigned 32-bit int bits
     * @param timestamp current protocol time as low 32-bit millisecond clock bits
     * @param bytes segment payload size in bytes, excluding the header
     * @param inFlight current send-buffer segment count
     * @param transmissions transmission-attempt count including the first send; unsigned int bits
     */
    default void onPacketSent(Kcp kcp, int sequence, int timestamp, int bytes, int inFlight, int transmissions) {}

    /**
     * Called for an acknowledged segment before removing it from the send buffer.
     *
     * @param kcp owning conversation
     * @param sequence acknowledged sequence as unsigned 32-bit int bits
     * @param timestamp segment's latest send timestamp as low 32-bit millisecond clock bits
     * @param bytes acknowledged payload size in bytes, excluding the header
     * @param rtt elapsed milliseconds since that send, or -1 for UNA acknowledgement
     *        or when the elapsed time cannot be used
     * @param transmissions transmission-attempt count including the first send; unsigned int bits
     */
    default void onPacketAcknowledged(Kcp kcp, int sequence, int timestamp, int bytes, int rtt, int transmissions) {}

    /**
     * Returns the payload-byte budget for one flush; KCP headers do not consume it.
     * Upstream 2.1.1 issue #461 is preserved: if the remaining budget is smaller than a
     * selected segment, its transmission state advances without emitting that segment.
     * A consistently insufficient budget can prevent queued data from being transmitted.
     *
     * @param kcp owning conversation
     * @return payload-byte budget, or any negative value to disable pacing
     */
    default int pacingBudget(Kcp kcp) {
        return -1;
    }
}
