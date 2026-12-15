package com.takwolf.kcp;

import org.jspecify.annotations.Nullable;

import java.nio.BufferOverflowException;
import java.util.*;

/**
 * A single KCP conversation using the algorithm and wire format of upstream 2.1.1.
 * This class creates no sockets, threads, or timers. All access to one instance must
 * be serialized, including state queries; different instances may run independently.
 *
 * <p>Drive {@link #update(int)} with the low 32 bits of a monotonic millisecond clock,
 * such as {@code (int) (System.nanoTime() / 1_000_000L)}. Use the same clock for
 * {@link #check(int)}. Time and sequence arithmetic deliberately wraps at 32 bits;
 * compared clock values must be less than 2^31 milliseconds apart.</p>
 *
 * <p>Input and application buffers are borrowed during each call. Queued payloads
 * are copied into allocator-owned storage; output is borrowed only during its callback.
 * Callbacks must not reenter protocol operations, configuration, or {@link #close()}.
 * State queries and the three congestion-state setters are permitted from callbacks.
 * If a callback or allocator throws during an operation, close this instance after
 * the operation unwinds instead of attempting to resume it.</p>
 *
 * <p>No custom congestion controller is installed by default. The optional pacing
 * path retains upstream issue #461: an insufficient budget may advance a segment's
 * transmission state without emitting it. See {@link KcpCongestionControl#pacingBudget(Kcp)}.</p>
 */
public final class Kcp implements AutoCloseable {
    /**
     * KCP segment header size in bytes, excluding the payload.
     */
    public static final int HEADER_SIZE = 24;
    private static final int PUSH = 81;
    private static final int ACK = 82;
    private static final int WASK = 83;
    private static final int WINS = 84;
    private static final int ASK_SEND = 1;
    private static final int ASK_TELL = 2;
    private static final int RECEIVE_WINDOW = 128;
    private static final int PROBE_INITIAL = 5000;
    private static final int PROBE_LIMIT = 120000;

    private final int conversationId;
    private final KcpOutput output;
    private final KcpBufferAllocator allocator;
    private KcpBuffer outputBuffer;
    private final Deque<Segment> sendQueue = new ArrayDeque<>();
    private final Deque<Segment> receiveQueue = new ArrayDeque<>();
    private final LinkedList<Segment> sendBuffer = new LinkedList<>();
    private final LinkedList<Segment> receiveBuffer = new LinkedList<>();
    private final List<Acknowledgement> acknowledgements = new ArrayList<>();

    private int mtu = 1400;
    private int mss = mtu - HEADER_SIZE;
    private int sendUnacknowledged;
    private int sendNext;
    private int receiveNext;
    private int sendWindow = 32;
    private int receiveWindow = RECEIVE_WINDOW;
    private int remoteWindow = RECEIVE_WINDOW;
    private int congestionWindow;
    private int congestionIncrement;
    private int slowStartThreshold = 2;
    private int smoothedRtt;
    private int rttVariance;
    private int retransmissionTimeout = 200;
    private int minimumRto = 100;
    private int current;
    private int interval = 100;
    private int nextFlush = 100;
    private int probe;
    private int probeWait;
    private int nextProbe;
    private KcpNoDelayMode noDelayMode = KcpNoDelayMode.NORMAL;
    private int fastResend;
    private int fastLimit = 5;
    private int deadLink = 20;
    private int timeoutRetransmissions;
    private int acknowledgedBytes;
    private boolean updated;
    private boolean streamMode;
    private boolean congestionControlDisabled;
    private boolean dead;
    private boolean closed;
    private boolean busy;
    private @Nullable KcpCongestionControl congestionControl;

    /**
     * Creates a conversation using {@link KcpBufferAllocator#HEAP}.
     *
     * @param conversationId unsigned 32-bit conversation identifier, represented as int bits;
     *        both peers must use the same identifier
     * @param output synchronous callback for complete output datagrams
     * @throws NullPointerException if output is null
     */
    public Kcp(int conversationId, KcpOutput output) {
        this(conversationId, output, KcpBufferAllocator.HEAP);
    }

    /**
     * Creates a conversation and allocates its output storage immediately.
     * The conversation identifier is for protocol matching, not authentication.
     *
     * @param conversationId unsigned 32-bit conversation identifier, represented as int bits
     * @param output synchronous callback for complete output datagrams
     * @param allocator allocator for exclusively owned output and queued payload storage
     * @throws NullPointerException if output, allocator, or allocated storage is null
     * @throws IllegalArgumentException if the allocator returns undersized storage
     */
    public Kcp(int conversationId, KcpOutput output, KcpBufferAllocator allocator) {
        this.conversationId = conversationId;
        this.output = Objects.requireNonNull(output, "output");
        this.allocator = Objects.requireNonNull(allocator, "allocator");
        outputBuffer = allocate((mtu + HEADER_SIZE) * 3);
    }

    private KcpBuffer allocate(int capacity) {
        KcpBuffer buffer = Objects.requireNonNull(allocator.allocate(capacity), "allocated buffer");
        if (buffer.capacity() < capacity) {
            allocator.release(buffer);
            throw new IllegalArgumentException("Allocator returned undersized storage");
        }
        return buffer;
    }

    private void checkOpen() {
        if (closed) {
            throw new IllegalStateException("KCP is closed");
        }
    }

    private void enter() {
        checkOpen();
        if (busy) {
            throw new IllegalStateException("Reentrant KCP operation");
        }
        busy = true;
    }

    private void checkConfigurable() {
        checkOpen();
        if (busy) {
            throw new IllegalStateException("Cannot configure KCP during a callback");
        }
    }

    private static int minUnsigned(int a, int b) {
        return Integer.compareUnsigned(a, b) <= 0 ? a : b;
    }

    private static int maxUnsigned(int a, int b) {
        return Integer.compareUnsigned(a, b) >= 0 ? a : b;
    }

    /**
     * Identifies the conversation shared with the peer; it is not an authentication credential.
     *
     * @return the conversation identifier as unsigned 32-bit int bits
     */
    public int getConversationId() {
        return conversationId;
    }

    /**
     * Reports the size used to form new output datagrams.
     *
     * @return the configured datagram size in bytes, including KCP headers; initially 1400
     */
    public int getMtu() {
        return mtu;
    }

    /**
     * Reports the local limit on outstanding send segments.
     *
     * @return the configured send window in segments; initially 32
     */
    public int getSendWindow() {
        return sendWindow;
    }

    /**
     * Reports the local receive capacity before its advertisement is encoded.
     *
     * @return the local receive window in segments, before wire-field truncation; initially 128
     */
    public int getReceiveWindow() {
        return receiveWindow;
    }

    /**
     * Reports the peer receive capacity last learned from input.
     *
     * @return the latest peer-advertised receive window in segments; initially 128
     */
    public int getRemoteWindow() {
        return remoteWindow;
    }

    /**
     * Counts both data waiting for a send window and data awaiting acknowledgement.
     *
     * @return the number of segments in the send queue and send buffer, including unsent data
     */
    public int getPendingSendSegments() {
        return sendQueue.size() + sendBuffer.size();
    }

    /**
     * Counts in-order segments available for application message assembly.
     *
     * @return the number of in-order segments in the application receive queue
     */
    public int getQueuedReceiveSegments() {
        return receiveQueue.size();
    }

    /**
     * Counts segments awaiting sequence continuity or space in the receive queue.
     *
     * @return the number of received segments waiting to move into the application queue
     */
    public int getBufferedReceiveSegments() {
        return receiveBuffer.size();
    }

    /**
     * Reports the RTT estimate computed from received acknowledgement timestamps.
     *
     * @return the smoothed RTT in milliseconds, or zero before an RTT sample is recorded
     */
    public int getSmoothedRtt() {
        return smoothedRtt;
    }

    /**
     * Reports the estimated RTO used to initialize segment retransmission timers.
     *
     * @return the current estimated retransmission timeout in milliseconds; initially 200
     */
    public int getRetransmissionTimeout() {
        return retransmissionTimeout;
    }

    /**
     * Reports how many timeout retransmissions have been selected since creation.
     *
     * @return the timeout retransmission count, excluding first sends and fast retransmissions
     */
    public int getTimeoutRetransmissions() {
        return timeoutRetransmissions;
    }

    /**
     * Reports the maximum payload size used to form new segments.
     *
     * @return the payload bytes per new segment: MTU minus {@link #HEADER_SIZE}
     */
    public int getMss() {
        return mss;
    }

    /**
     * Reports the current congestion-control send limit.
     *
     * @return the congestion window in segments, represented as unsigned 32-bit int bits
     */
    public int getCongestionWindow() {
        return congestionWindow;
    }

    /**
     * Reports the byte accumulator used by congestion-window growth.
     *
     * @return the congestion growth accumulator in bytes, represented as unsigned 32-bit int bits
     */
    public int getCongestionIncrement() {
        return congestionIncrement;
    }

    /**
     * Reports the boundary between slow start and congestion avoidance.
     *
     * @return the slow-start threshold in segments, represented as unsigned 32-bit int bits
     */
    public int getSlowStartThreshold() {
        return slowStartThreshold;
    }

    /**
     * Returns whether a segment has reached the configured transmission threshold.
     * This flag does not close the conversation or stop further transmissions.
     *
     * @return whether the dead-link threshold has been reached
     */
    public boolean isDeadLink() {
        return dead;
    }

    /**
     * Reports the selected transfer mode.
     *
     * @return true for stream mode, false for message mode; initially false
     */
    public boolean isStreamMode() {
        return streamMode;
    }

    /**
     * Reports whether this conversation has completed its close cleanup.
     *
     * @return whether allocator-owned resources have been released by close
     */
    public boolean isClosed() {
        return closed;
    }

    /**
     * Sets the congestion window. Congestion callbacks may call this method.
     *
     * @param value window in segments, represented as unsigned 32-bit int bits
     * @throws IllegalStateException if closed
     */
    public void setCongestionWindow(int value) {
        checkOpen();
        congestionWindow = value;
    }

    /**
     * Sets the congestion growth accumulator. Congestion callbacks may call this method.
     *
     * @param value accumulator in bytes, represented as unsigned 32-bit int bits
     * @throws IllegalStateException if closed
     */
    public void setCongestionIncrement(int value) {
        checkOpen();
        congestionIncrement = value;
    }

    /**
     * Sets the slow-start threshold. Congestion callbacks may call this method.
     *
     * @param value threshold in segments, represented as unsigned 32-bit int bits
     * @throws IllegalStateException if closed
     */
    public void setSlowStartThreshold(int value) {
        checkOpen();
        slowStartThreshold = value;
    }

    /**
     * Changes the MTU used to form new segments and reallocates output storage.
     * Already queued segments are not refragmented. After a decrease, datagrams containing
     * old segments can still exceed the newly configured MTU.
     *
     * @param mtu datagram size in bytes including KCP headers, from 50 through
     *        {@code Integer.MAX_VALUE / 3 - HEADER_SIZE}
     * @throws IllegalArgumentException if mtu is outside the supported allocation range
     * @throws IllegalStateException if closed or invoked from a callback
     */
    public void setMtu(int mtu) {
        enter();
        try {
            if (mtu < 50 || mtu > Integer.MAX_VALUE / 3 - HEADER_SIZE) {
                throw new IllegalArgumentException("MTU is outside the supported allocation range");
            }
            KcpBuffer replacement = allocate((mtu + HEADER_SIZE) * 3);
            allocator.release(outputBuffer);
            outputBuffer = replacement;
            this.mtu = mtu;
            mss = mtu - HEADER_SIZE;
        } finally {
            busy = false;
        }
    }

    /**
     * Sets local window sizes in segments. The receive window is raised to at least
     * 128 segments. Like upstream, advertisements encode the unused window's low 16 bits;
     * values above 65535 wrap on the wire and may advertise zero.
     *
     * @param sendWindow positive send-window size in segments
     * @param receiveWindow positive receive-window size in segments
     * @throws IllegalArgumentException if either window is nonpositive
     * @throws IllegalStateException if closed or invoked from a callback
     */
    public void setWindowSize(int sendWindow, int receiveWindow) {
        checkConfigurable();
        if (sendWindow <= 0 || receiveWindow <= 0) {
            throw new IllegalArgumentException("Windows must be positive");
        }
        this.sendWindow = sendWindow;
        this.receiveWindow = Math.max(RECEIVE_WINDOW, receiveWindow);
    }

    /**
     * Configures retransmission behavior, flush scheduling, and built-in congestion control.
     * Resets the minimum RTO to 100 ms in NORMAL mode or 30 ms in either other mode,
     * overwriting any earlier {@link #setMinimumRto(int)} setting.
     *
     * <p>A true disableCongestionControl corresponds to upstream nc=1; false corresponds
     * to nc=0. An installed custom controller still enforces its congestion window.</p>
     *
     * @param noDelayMode timeout-backoff policy
     * @param interval flush interval in milliseconds, clamped to 10-5000
     * @param fastResend fast-ACK threshold; zero disables fast retransmission
     * @param disableCongestionControl whether to bypass the built-in congestion-window limit
     * @throws NullPointerException if noDelayMode is null
     * @throws IllegalArgumentException if fastResend is negative
     * @throws IllegalStateException if closed or invoked from a callback
     */
    public void configure(KcpNoDelayMode noDelayMode, int interval, int fastResend, boolean disableCongestionControl) {
        checkConfigurable();
        Objects.requireNonNull(noDelayMode, "noDelayMode");
        if (fastResend < 0) {
            throw new IllegalArgumentException("Invalid retransmission configuration");
        }
        this.noDelayMode = noDelayMode;
        minimumRto = noDelayMode == KcpNoDelayMode.NORMAL ? 100 : 30;
        this.interval = Math.max(10, Math.min(5000, interval));
        this.fastResend = fastResend;
        congestionControlDisabled = disableCongestionControl;
    }

    /**
     * Overrides the minimum RTO used when updating the RTT estimate.
     * A later {@link #configure(KcpNoDelayMode, int, int, boolean)} call resets this value.
     *
     * @param milliseconds minimum RTO, from 1 through 60000
     * @throws IllegalArgumentException if outside the supported range
     * @throws IllegalStateException if closed or invoked from a callback
     */
    public void setMinimumRto(int milliseconds) {
        checkConfigurable();
        if (milliseconds <= 0 || milliseconds > 60000) {
            throw new IllegalArgumentException("Invalid minimum RTO");
        }
        minimumRto = milliseconds;
    }

    /**
     * Limits fast retransmission according to a segment's transmission count.
     * The count includes its initial transmission; zero removes this limit.
     *
     * @param limit nonnegative transmission-count limit; initially 5
     * @throws IllegalArgumentException if limit is negative
     * @throws IllegalStateException if closed or invoked from a callback
     */
    public void setFastResendLimit(int limit) {
        checkConfigurable();
        if (limit < 0) {
            throw new IllegalArgumentException("Limit must be nonnegative; zero means unlimited");
        }
        fastLimit = limit;
    }

    /**
     * Sets the transmission count at which a segment marks the conversation as dead.
     * The count includes the initial send. Reaching it sets {@link #isDeadLink()} but
     * does not close the conversation.
     *
     * @param transmissions positive transmission-count threshold; initially 20
     * @throws IllegalArgumentException if transmissions is nonpositive
     * @throws IllegalStateException if closed or invoked from a callback
     */
    public void setDeadLinkThreshold(int transmissions) {
        checkConfigurable();
        if (transmissions <= 0) {
            throw new IllegalArgumentException("Threshold must be positive");
        }
        deadLink = transmissions;
    }

    /**
     * Selects message mode or stream mode before the conversation starts.
     * Message mode preserves submission boundaries; stream mode can coalesce submissions
     * and exposes received segments individually, without preserving those boundaries.
     *
     * @param streamMode true for upstream stream=1; false for stream=0, the default
     * @throws IllegalStateException if closed, invoked from a callback, already updated,
     *        or send/receive queues or buffers contain data
     */
    public void setStreamMode(boolean streamMode) {
        checkConfigurable();
        if (updated || getPendingSendSegments() != 0 || !receiveQueue.isEmpty() || !receiveBuffer.isEmpty()) {
            throw new IllegalStateException("Select stream mode before starting the conversation");
        }
        this.streamMode = streamMode;
    }

    /**
     * Replaces the controller, releasing the old one before initializing the new one.
     * If initialization throws, close this instance after the call unwinds; the new
     * controller remains installed so close can release partially initialized resources.
     * If old-controller release throws, the new controller is not installed and the old
     * one is detached, so close will not release it again.
     *
     * @param control controller belonging exclusively to this conversation, or null
     *        to restore built-in congestion control
     * @throws IllegalStateException if closed or invoked from a callback
     */
    public void setCongestionControl(@Nullable KcpCongestionControl control) {
        enter();
        try {
            releaseCongestionControl();
            congestionControl = control;
            if (control != null) {
                control.initialize(this);
            } else {
                if (congestionWindow == 0) {
                    congestionWindow = 1;
                }
                congestionIncrement = maxUnsigned(congestionWindow * mss, mss);
            }
        } finally {
            busy = false;
        }
    }

    private void releaseCongestionControl() {
        KcpCongestionControl control = congestionControl;
        congestionControl = null;
        if (control != null) {
            control.release(this);
        }
    }

    /**
     * Queues a copy of the entire array using {@link #send(KcpBuffer, int, int)}.
     * The caller may reuse or modify the array after this call returns.
     *
     * @param data application data to queue
     * @return accepted bytes, which may be a prefix in stream mode
     * @throws NullPointerException if data is null
     * @throws IllegalArgumentException if the submission exceeds the fragment limit
     *        and no stream prefix can be accepted
     * @throws IllegalStateException if closed or invoked from a callback
     */
    public int send(byte[] data) {
        return send(NioKcpBuffer.wrap(data), 0, data.length);
    }

    /**
     * Queues a copy of application data; success does not mean the peer has received it.
     * Message mode accepts up to 127 fragments at the current MSS and represents an empty
     * submission as one empty message. Stream mode ignores empty submissions. If a stream
     * submission would exceed the fragment limit after appending to a queued tail segment,
     * only that appended prefix is accepted, as upstream does.
     *
     * @param data borrowed source buffer, not modified or released by KCP
     * @param offset first source byte index
     * @param length number of source bytes; must be nonnegative and fit the source view
     * @return number of accepted bytes; zero for an empty submission
     * @throws IndexOutOfBoundsException if the source range is invalid
     * @throws IllegalArgumentException if the submission exceeds the fragment limit
     *        and no stream prefix can be accepted
     * @throws IllegalStateException if closed or invoked from a callback
     */
    public int send(KcpBuffer data, int offset, int length) {
        KcpBuffer.checkRange(offset, length, data.capacity());
        enter();
        try {
            int sent = 0;
            if (streamMode) {
                if (length == 0) {
                    return 0;
                }
                if (!sendQueue.isEmpty()) {
                    Segment old = sendQueue.peekLast();
                    if (old.length < mss) {
                        int extend = Math.min(length, mss - old.length);
                        Segment replacement = new Segment(old.length + extend);
                        try {
                            old.data.copyTo(0, replacement.data, 0, old.length);
                            data.copyTo(offset, replacement.data, old.length, extend);
                        } catch (RuntimeException | Error exception) {
                            replacement.release();
                            throw exception;
                        }
                        sendQueue.removeLast().release();
                        sendQueue.addLast(replacement);
                        offset += extend;
                        length -= extend;
                        sent = extend;
                    }
                }
                if (length <= 0) {
                    return sent;
                }
            }
            int count = length <= mss ? 1 : (int) ((length + (long) mss - 1) / mss);
            if (count >= RECEIVE_WINDOW) {
                if (streamMode && sent > 0) {
                    return sent;
                }
                throw new IllegalArgumentException("Message requires more than 127 KCP fragments");
            }
            for (int i = 0; i < count; i++) {
                int size = Math.min(length, mss);
                Segment segment = new Segment(size);
                segment.fragment = streamMode ? 0 : count - i - 1;
                try {
                    data.copyTo(offset, segment.data, 0, size);
                } catch (RuntimeException | Error exception) {
                    segment.release();
                    throw exception;
                }
                sendQueue.addLast(segment);
                offset += size;
                length -= size;
                sent += size;
            }
            return sent;
        } finally {
            busy = false;
        }
    }

    /**
     * Parses the entire borrowed array using {@link #input(KcpBuffer, int, int)}.
     *
     * @param datagram one complete KCP datagram
     * @throws NullPointerException if datagram is null
     * @throws KcpProtocolException if a segment is malformed or has a different conversation ID
     * @throws IllegalStateException if closed or invoked from a callback
     */
    public void input(byte[] datagram) {
        input(NioKcpBuffer.wrap(datagram), 0, datagram.length);
    }

    /**
     * Parses a borrowed datagram containing one or more KCP segments.
     * Valid earlier segments may already have changed state when a later segment is rejected;
     * input processing is not transactional. Like upstream, trailing bytes shorter than a
     * header are ignored after valid segments; a datagram shorter than one header is rejected.
     * This method does not advance the clock or flush output.
     *
     * @param data borrowed source buffer; retained payloads are copied before returning
     * @param offset first datagram byte index
     * @param length datagram length in bytes, fitting the source view
     * @throws IndexOutOfBoundsException if the source range is invalid
     * @throws KcpProtocolException if a segment is malformed or has a different conversation ID
     * @throws IllegalStateException if closed or invoked from a callback
     */
    public void input(KcpBuffer data, int offset, int length) {
        KcpBuffer.checkRange(offset, length, data.capacity());
        enter();
        try {
            acknowledgedBytes = 0;
            int previousUna = sendUnacknowledged;
            int previousInFlight = sendBuffer.size();
            int maxAck = 0;
            int latestTimestamp = 0;
            boolean hasAck = false;
            if (length < HEADER_SIZE) {
                throw new KcpProtocolException(-1, "Truncated KCP header");
            }
            while (length >= HEADER_SIZE) {
                if (data.getIntLE(offset) != conversationId) {
                    throw new KcpProtocolException(-1, "Conversation mismatch");
                }
                int command = data.getUnsignedByte(offset + 4);
                int fragment = data.getUnsignedByte(offset + 5);
                int window = data.getUnsignedShortLE(offset + 6);
                int timestamp = data.getIntLE(offset + 8);
                int sequence = data.getIntLE(offset + 12);
                int una = data.getIntLE(offset + 16);
                int size = data.getIntLE(offset + 20);
                offset += HEADER_SIZE;
                length -= HEADER_SIZE;
                if (size < 0 || size > length) {
                    throw new KcpProtocolException(-2, "Invalid KCP payload length");
                }
                if (command < PUSH || command > WINS) {
                    throw new KcpProtocolException(-3, "Unknown KCP command");
                }
                remoteWindow = window;
                parseUna(una);
                shrinkSendBuffer();
                if (command == ACK) {
                    if (current - timestamp >= 0) {
                        updateRtt(current - timestamp);
                    }
                    parseAck(sequence);
                    shrinkSendBuffer();
                    if (!hasAck) {
                        hasAck = true;
                        maxAck = sequence;
                        latestTimestamp = timestamp;
                    } else if (sequence - maxAck > 0 && timestamp - latestTimestamp > 0) {
                        // IKCP_FASTACK_CONSERVE is enabled in the reference source.
                        maxAck = sequence;
                        latestTimestamp = timestamp;
                    }
                } else if (command == PUSH) {
                    if (sequence - (receiveNext + receiveWindow) < 0) {
                        acknowledgements.add(new Acknowledgement(sequence, timestamp));
                        if (sequence - receiveNext >= 0) {
                            Segment segment = new Segment(size);
                            segment.sequence = sequence;
                            segment.fragment = fragment;
                            try {
                                data.copyTo(offset, segment.data, 0, size);
                            } catch (RuntimeException | Error exception) {
                                segment.release();
                                throw exception;
                            }
                            parseData(segment);
                        }
                    }
                } else if (command == WASK) {
                    probe |= ASK_TELL;
                }
                offset += size;
                length -= size;
            }
            if (hasAck) {
                parseFastAck(maxAck, latestTimestamp);
            }
            if (sendUnacknowledged - previousUna > 0) {
                if (congestionControl != null) {
                    congestionControl.onAck(this, sendUnacknowledged - previousUna, acknowledgedBytes, previousInFlight);
                } else {
                    growCongestionWindow();
                }
            }
        } finally {
            busy = false;
        }
    }

    private void updateRtt(int rtt) {
        if (smoothedRtt == 0) {
            smoothedRtt = rtt;
            rttVariance = rtt / 2;
        } else {
            long delta = Math.abs((long) rtt - smoothedRtt);
            rttVariance = (int) ((3L * rttVariance + delta) / 4);
            smoothedRtt = (7 * smoothedRtt + rtt) / 8;
            if (smoothedRtt < 1) {
                smoothedRtt = 1;
            }
        }
        int rto = smoothedRtt + maxUnsigned(interval, 4 * rttVariance);
        retransmissionTimeout = minUnsigned(maxUnsigned(minimumRto, rto), 60000);
        if (congestionControl != null) {
            congestionControl.onRtt(this, rtt);
        }
    }

    private void shrinkSendBuffer() {
        sendUnacknowledged = sendBuffer.isEmpty() ? sendNext : sendBuffer.getFirst().sequence;
    }

    private void acknowledged(Segment segment, int rtt) {
        acknowledgedBytes += segment.length;
        if (congestionControl != null) {
            congestionControl.onPacketAcknowledged(this, segment.sequence, segment.timestamp, segment.length, rtt, segment.transmissions);
        }
        segment.release();
    }

    private void parseAck(int sequence) {
        if (sequence - sendUnacknowledged < 0 || sequence - sendNext >= 0) {
            return;
        }
        Iterator<Segment> iterator = sendBuffer.iterator();
        while (iterator.hasNext()) {
            Segment segment = iterator.next();
            if (sequence == segment.sequence) {
                acknowledged(segment, current - segment.timestamp >= 0 ? current - segment.timestamp : -1);
                iterator.remove();
                break;
            }
            if (sequence - segment.sequence < 0) {
                break;
            }
        }
    }

    private void parseUna(int una) {
        while (!sendBuffer.isEmpty() && una - sendBuffer.getFirst().sequence > 0) {
            acknowledged(sendBuffer.getFirst(), -1);
            sendBuffer.removeFirst();
        }
    }

    private void parseFastAck(int sequence, int timestamp) {
        if (sequence - sendUnacknowledged < 0 || sequence - sendNext >= 0) {
            return;
        }
        for (Segment segment : sendBuffer) {
            if (sequence - segment.sequence < 0) {
                break;
            }
            if (sequence != segment.sequence && timestamp - segment.timestamp >= 0) {
                segment.fastAck++;
            }
        }
    }

    private void parseData(Segment newSegment) {
        ListIterator<Segment> iterator = receiveBuffer.listIterator(receiveBuffer.size());
        while (iterator.hasPrevious()) {
            Segment segment = iterator.previous();
            if (segment.sequence == newSegment.sequence) {
                newSegment.release();
                moveReceived();
                return;
            }
            if (newSegment.sequence - segment.sequence > 0) {
                iterator.next();
                break;
            }
        }
        iterator.add(newSegment);
        moveReceived();
    }

    private void moveReceived() {
        while (!receiveBuffer.isEmpty() && receiveBuffer.getFirst().sequence == receiveNext && receiveQueue.size() < receiveWindow) {
            receiveQueue.addLast(receiveBuffer.removeFirst());
            receiveNext++;
        }
    }

    /**
     * Returns the byte count available from the next receive or peek operation.
     * In stream mode this is the next queued segment's payload size.
     *
     * @return nonnegative byte count, including zero for an empty message, or -1 if unavailable
     * @throws ArithmeticException if a reassembled byte count exceeds Integer.MAX_VALUE
     * @throws IllegalStateException if closed
     */
    public int peekSize() {
        checkOpen();
        if (receiveQueue.isEmpty()) {
            return -1;
        }
        Segment first = receiveQueue.getFirst();
        if (first.fragment == 0) {
            return first.length;
        }
        if (receiveQueue.size() < first.fragment + 1) {
            return -1;
        }
        int length = 0;
        for (Segment segment : receiveQueue) {
            length = Math.addExact(length, segment.length);
            if (segment.fragment == 0) {
                break;
            }
        }
        return length;
    }

    /**
     * Copies and consumes the next message using the entire destination array.
     * See {@link #receive(KcpBuffer, int, int)} for stream-mode and empty-message behavior.
     *
     * @param destination borrowed output array
     * @return copied bytes, zero for an empty message, or -1 if unavailable
     * @throws NullPointerException if destination is null
     * @throws BufferOverflowException if a complete message exceeds the array length;
     *        the message is not consumed
     * @throws IllegalStateException if closed or invoked from a callback
     */
    public int receive(byte[] destination) {
        return receive(NioKcpBuffer.wrap(destination), 0, destination.length);
    }

    /**
     * Copies and consumes the next complete message, or the next segment in stream mode.
     * Insufficient capacity or a destination-copy failure leaves the receive queue unconsumed;
     * the destination itself may already contain a copied prefix if a write fails.
     *
     * @param destination borrowed writable buffer, never released by KCP
     * @param offset first destination byte index
     * @param length available destination bytes, fitting the destination view
     * @return copied bytes, zero for an empty message, or -1 if unavailable
     * @throws IndexOutOfBoundsException if the destination range is invalid
     * @throws BufferOverflowException if a complete message exceeds length
     * @throws java.nio.ReadOnlyBufferException if a nonempty copy targets read-only NIO storage
     * @throws ArithmeticException if a reassembled byte count exceeds Integer.MAX_VALUE
     * @throws IllegalStateException if closed or invoked from a callback
     */
    public int receive(KcpBuffer destination, int offset, int length) {
        return readMessage(destination, offset, length, true);
    }

    /**
     * Copies the next message, or next stream segment, without consuming queued data.
     * Uses the same destination and capacity rules as {@link #receive(KcpBuffer, int, int)}.
     *
     * @param destination borrowed writable buffer, never released by KCP
     * @param offset first destination byte index
     * @param length available destination bytes, fitting the destination view
     * @return copied bytes, zero for an empty message, or -1 if unavailable
     * @throws IndexOutOfBoundsException if the destination range is invalid
     * @throws BufferOverflowException if a complete message exceeds length
     * @throws java.nio.ReadOnlyBufferException if a nonempty copy targets read-only NIO storage
     * @throws ArithmeticException if a reassembled byte count exceeds Integer.MAX_VALUE
     * @throws IllegalStateException if closed or invoked from a callback
     */
    public int peek(KcpBuffer destination, int offset, int length) {
        return readMessage(destination, offset, length, false);
    }

    private int readMessage(KcpBuffer destination, int offset, int length, boolean consume) {
        KcpBuffer.checkRange(offset, length, destination.capacity());
        enter();
        try {
            int size = peekSize();
            if (size < 0) {
                return -1;
            }
            if (size > length) {
                throw new BufferOverflowException();
            }
            boolean recover = receiveQueue.size() >= receiveWindow;
            // Copy first, so a read-only/invalid destination cannot consume a prefix.
            int index = offset;
            for (Segment segment : receiveQueue) {
                segment.data.copyTo(0, destination, index, segment.length);
                index += segment.length;
                if (segment.fragment == 0) {
                    break;
                }
            }
            if (consume) {
                Segment segment;
                do {
                    segment = receiveQueue.removeFirst();
                    segment.release();
                } while (segment.fragment != 0 && !receiveQueue.isEmpty());
            }
            moveReceived();
            if (receiveQueue.size() < receiveWindow && recover) {
                probe |= ASK_TELL;
            }
            return size;
        } finally {
            busy = false;
        }
    }

    /**
     * Updates the protocol clock and flushes when the configured interval is due.
     * The first call initializes the flush schedule and performs a flush. Call periodically,
     * or use {@link #check(int)} to determine the next deadline.
     *
     * @param milliseconds low 32 bits of a monotonic millisecond clock, using the same
     *        clock origin as check; compared times must be less than 2^31 ms apart
     * @throws IllegalStateException if closed or invoked from a callback
     */
    public void update(int milliseconds) {
        enter();
        try {
            current = milliseconds;
            if (!updated) {
                updated = true;
                nextFlush = current;
            }
            int difference = current - nextFlush;
            if (difference >= 10000 || difference < -10000) {
                nextFlush = current;
                difference = 0;
            }
            if (difference >= 0) {
                nextFlush += interval;
                if (current - nextFlush >= 0) {
                    nextFlush = current + interval;
                }
                flushInternal();
            }
        } finally {
            busy = false;
        }
    }

    /**
     * Returns the absolute next update time without changing the protocol clock.
     * The result is valid until the next input, send, update, flush, or configuration change.
     * Compute a wait with {@code Math.max(0, check(now) - now)} using int subtraction so
     * 32-bit clock wraparound is preserved; do not compare deadlines as signed absolute times.
     *
     * @param milliseconds current time from the same monotonic millisecond clock as update
     * @return deadline as low 32-bit clock bits; equals milliseconds if an update is due
     *        or update has never been called
     * @throws IllegalStateException if closed
     */
    public int check(int milliseconds) {
        checkOpen();
        if (!updated) {
            return milliseconds;
        }
        int flush = nextFlush;
        int difference = milliseconds - flush;
        if (difference >= 10000 || difference < -10000) {
            flush = milliseconds;
        }
        if (milliseconds - flush >= 0) {
            return milliseconds;
        }
        int wait = flush - milliseconds;
        for (Segment segment : sendBuffer) {
            int remaining = segment.resendAt - milliseconds;
            if (remaining <= 0) {
                return milliseconds;
            }
            wait = Math.min(wait, remaining);
        }
        return milliseconds + Math.min(wait, interval);
    }

    /**
     * Flushes pending acknowledgements, probes, and eligible sends using the last update time.
     * Does nothing before the first {@link #update(int)} call and does not advance the clock.
     * Queued data remains subject to the current windows, timers, and optional pacing budget.
     *
     * @throws IllegalStateException if closed or invoked from a callback
     */
    public void flush() {
        enter();
        try {
            flushInternal();
        } finally {
            busy = false;
        }
    }

    private int unusedReceiveWindow() {
        return Math.max(0, receiveWindow - receiveQueue.size());
    }

    private void emit(int length) {
        if (length > 0) {
            output.write(outputBuffer, 0, length);
        }
    }

    private int encode(int offset, int command, int fragment, int window, int timestamp, int sequence, int una, int length) {
        outputBuffer.setIntLE(offset, conversationId);
        outputBuffer.setByte(offset + 4, (byte) command);
        outputBuffer.setByte(offset + 5, (byte) fragment);
        outputBuffer.setShortLE(offset + 6, window);
        outputBuffer.setIntLE(offset + 8, timestamp);
        outputBuffer.setIntLE(offset + 12, sequence);
        outputBuffer.setIntLE(offset + 16, una);
        outputBuffer.setIntLE(offset + 20, length);
        return offset + HEADER_SIZE;
    }

    private void flushInternal() {
        if (!updated) {
            return;
        }
        KcpCongestionControl control = congestionControl;
        if (control != null) {
            control.onTick(this);
        }
        int budget = control == null ? -1 : control.pacingBudget(this);
        int priorWindow = congestionWindow;
        int window = unusedReceiveWindow();
        int offset = 0;
        // Upstream reuses the last ACK's timestamp and sequence in both probe headers.
        int probeTimestamp = 0;
        int probeSequence = 0;
        for (Acknowledgement acknowledgement : acknowledgements) {
            if (offset + HEADER_SIZE > mtu) {
                emit(offset);
                offset = 0;
            }
            offset = encode(offset, ACK, 0, window, acknowledgement.timestamp, acknowledgement.sequence, receiveNext, 0);
            probeTimestamp = acknowledgement.timestamp;
            probeSequence = acknowledgement.sequence;
        }
        acknowledgements.clear();
        if (remoteWindow == 0) {
            if (probeWait == 0) {
                probeWait = PROBE_INITIAL;
                nextProbe = current + probeWait;
            } else if (current - nextProbe >= 0) {
                probeWait = Math.min(PROBE_LIMIT, Math.max(PROBE_INITIAL, probeWait) * 3 / 2);
                nextProbe = current + probeWait;
                probe |= ASK_SEND;
            }
        } else {
            probeWait = 0;
            nextProbe = 0;
        }
        if ((probe & ASK_SEND) != 0) {
            if (offset + HEADER_SIZE > mtu) {
                emit(offset);
                offset = 0;
            }
            offset = encode(offset, WASK, 0, window, probeTimestamp, probeSequence, receiveNext, 0);
        }
        if ((probe & ASK_TELL) != 0) {
            if (offset + HEADER_SIZE > mtu) {
                emit(offset);
                offset = 0;
            }
            offset = encode(offset, WINS, 0, window, probeTimestamp, probeSequence, receiveNext, 0);
        }
        probe = 0;
        int cwnd = minUnsigned(sendWindow, remoteWindow);
        if (control != null || !congestionControlDisabled) {
            cwnd = minUnsigned(congestionWindow, cwnd);
        }
        while (sendNext - (sendUnacknowledged + cwnd) < 0 && !sendQueue.isEmpty()) {
            Segment segment = sendQueue.removeFirst();
            segment.sequence = sendNext++;
            segment.timestamp = current;
            segment.resendAt = current;
            segment.rto = retransmissionTimeout;
            sendBuffer.addLast(segment);
        }
        if (control != null && sendQueue.isEmpty()) {
            int effectiveWindow = minUnsigned(minUnsigned(sendWindow, remoteWindow), congestionWindow);
            if (Integer.compareUnsigned(sendBuffer.size(), effectiveWindow) < 0) {
                control.onApplicationLimited(this, sendBuffer.size());
            }
        }
        int resent = fastResend > 0 ? fastResend : -1;
        int rtoMinimum = noDelayMode == KcpNoDelayMode.NORMAL ? retransmissionTimeout >>> 3 : 0;
        int change = 0;
        boolean lost = false;
        for (Segment segment : sendBuffer) {
            boolean send = false;
            if (segment.transmissions == 0) {
                send = true;
                segment.transmissions++;
                segment.rto = retransmissionTimeout;
                segment.resendAt = current + segment.rto + rtoMinimum;
            } else if (current - segment.resendAt >= 0) {
                send = true;
                segment.transmissions++;
                timeoutRetransmissions++;
                if (noDelayMode == KcpNoDelayMode.NORMAL) {
                    segment.rto += maxUnsigned(segment.rto, retransmissionTimeout);
                } else {
                    int step = noDelayMode == KcpNoDelayMode.REDUCED_BACKOFF ? segment.rto : retransmissionTimeout;
                    segment.rto += step / 2;
                }
                segment.resendAt = current + segment.rto;
                lost = true;
            } else if (Integer.compareUnsigned(segment.fastAck, resent) >= 0 && (segment.transmissions <= fastLimit || fastLimit <= 0)) {
                send = true;
                segment.transmissions++;
                segment.fastAck = 0;
                segment.resendAt = current + segment.rto;
                change++;
            }
            if (!send) {
                continue;
            }
            segment.timestamp = current;
            // Preserve upstream 2.1.1 ordering, including optional pacing issue #461.
            if (budget >= 0 && budget < segment.length) {
                break;
            }
            if (control != null) {
                control.onPacketSent(this, segment.sequence, current, segment.length, sendBuffer.size(), segment.transmissions);
            }
            int need = HEADER_SIZE + segment.length;
            if ((long) offset + need > mtu) {
                emit(offset);
                offset = 0;
            }
            if (need > outputBuffer.capacity()) {
                // Safe handling of MTU decreases with already queued larger segments.
                KcpBuffer replacement = allocate(need);
                allocator.release(outputBuffer);
                outputBuffer = replacement;
            }
            offset = encode(offset, PUSH, segment.fragment, window, current, segment.sequence, receiveNext, segment.length);
            segment.data.copyTo(0, outputBuffer, offset, segment.length);
            offset += segment.length;
            if (budget >= 0) {
                budget -= segment.length;
            }
            if (Integer.compareUnsigned(segment.transmissions, deadLink) >= 0) {
                dead = true;
            }
        }
        emit(offset);
        if (change != 0) {
            if (control != null) {
                control.onFastRetransmit(this, change, sendBuffer.size(), priorWindow);
            } else {
                reduceWindowAfterFastRetransmit();
            }
        }
        if (lost) {
            if (control != null) {
                control.onTimeout(this, priorWindow);
            } else {
                reduceWindowAfterTimeout(priorWindow);
            }
        }
        if (congestionWindow == 0) {
            congestionWindow = 1;
            congestionIncrement = mss;
        }
    }

    void growCongestionWindow() {
        if (Integer.compareUnsigned(congestionWindow, remoteWindow) < 0) {
            if (Integer.compareUnsigned(congestionWindow, slowStartThreshold) < 0) {
                congestionWindow++;
                congestionIncrement += mss;
            } else {
                congestionIncrement = maxUnsigned(congestionIncrement, mss);
                congestionIncrement += Integer.divideUnsigned(mss * mss, congestionIncrement) + mss / 16;
                if (Integer.compareUnsigned((congestionWindow + 1) * mss, congestionIncrement) <= 0) {
                    congestionWindow = Integer.divideUnsigned(congestionIncrement + mss - 1, mss);
                }
            }
            if (Integer.compareUnsigned(congestionWindow, remoteWindow) > 0) {
                congestionWindow = remoteWindow;
                congestionIncrement = remoteWindow * mss;
            }
        }
    }

    void reduceWindowAfterFastRetransmit() {
        slowStartThreshold = maxUnsigned((sendNext - sendUnacknowledged) >>> 1, 2);
        congestionWindow = slowStartThreshold + (fastResend > 0 ? fastResend : -1);
        congestionIncrement = congestionWindow * mss;
    }

    void reduceWindowAfterTimeout(int priorWindow) {
        slowStartThreshold = maxUnsigned(priorWindow >>> 1, 2);
        congestionWindow = 1;
        congestionIncrement = mss;
    }

    /**
     * Idempotently releases all allocator-owned storage and the congestion controller.
     */
    @Override
    /**
     * Discards queued data and releases all allocator-owned storage and the controller.
     * Does not flush pending output or wait for acknowledgement. Repeated calls have no effect.
     * If controller release throws, storage is still released and the conversation remains
     * closed; that controller's release callback is not retried.
     *
     * @throws IllegalStateException if invoked from a callback while a protocol operation is active
     */
    public void close() {
        if (closed) {
            return;
        }
        if (busy) {
            throw new IllegalStateException("Cannot close KCP during a callback");
        }
        busy = true;
        try {
            releaseCongestionControl();
        } finally {
            closed = true;
            busy = false;
            releaseQueue(sendQueue);
            releaseQueue(receiveQueue);
            releaseQueue(sendBuffer);
            releaseQueue(receiveBuffer);
            acknowledgements.clear();
            allocator.release(outputBuffer);
        }
    }

    private void releaseQueue(Deque<Segment> queue) {
        while (!queue.isEmpty()) {
            queue.removeFirst().release();
        }
    }

    private final class Segment {
        final KcpBuffer data;
        final int length;
        int fragment;
        int sequence;
        int timestamp;
        int resendAt;
        int rto;
        int fastAck;
        int transmissions;

        Segment(int length) {
            this.length = length;
            data = allocate(length);
        }

        void release() {
            allocator.release(data);
        }
    }

    private static final class Acknowledgement {
        final int sequence;
        final int timestamp;

        Acknowledgement(int sequence, int timestamp) {
            this.sequence = sequence;
            this.timestamp = timestamp;
        }
    }
}
