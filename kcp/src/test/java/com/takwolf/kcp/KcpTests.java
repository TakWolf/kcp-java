package com.takwolf.kcp;

import org.jspecify.annotations.NullMarked;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.reflect.Field;
import java.nio.BufferOverflowException;
import java.nio.ByteBuffer;
import java.nio.ReadOnlyBufferException;
import java.util.*;

import static org.junit.jupiter.api.Assertions.*;

@NullMarked
class KcpTests {
    private static byte[] copy(KcpBuffer buffer, int offset, int length) {
        byte[] result = new byte[length];
        buffer.copyTo(offset, NioKcpBuffer.wrap(result), 0, length);
        return result;
    }

    private static byte[] packet(int conv, int command, int fragment, int window, int timestamp, int sequence, int una, byte[] payload) {
        NioKcpBuffer buffer = NioKcpBuffer.allocate(24 + payload.length);
        buffer.setIntLE(0, conv);
        buffer.setByte(4, (byte) command);
        buffer.setByte(5, (byte) fragment);
        buffer.setShortLE(6, window);
        buffer.setIntLE(8, timestamp);
        buffer.setIntLE(12, sequence);
        buffer.setIntLE(16, una);
        buffer.setIntLE(20, payload.length);
        NioKcpBuffer.wrap(payload).copyTo(0, buffer, 24, payload.length);
        return copy(buffer, 0, buffer.capacity());
    }

    @Test
    void emitsStandardWireFormatAndCopiesBorrowedApplicationData() {
        List<byte[]> packets = new ArrayList<>();
        try (Kcp kcp = new Kcp(0x89abcdef, (buffer, offset, length) -> packets.add(copy(buffer, offset, length)))) {
            kcp.configure(KcpNoDelayMode.REDUCED_BACKOFF, 10, 2, true);
            byte[] message = {1, 2, 3};
            kcp.send(message);
            message[0] = 99;
            kcp.flush();
            assertTrue(packets.isEmpty());
            kcp.update(1234);
            assertArrayEquals(packet(0x89abcdef, 81, 0, 128, 1234, 0, 0, new byte[] {1, 2, 3}), packets.getFirst());
            assertEquals(1244, kcp.check(1234));
        }
    }

    @Test
    void reassemblesOutOfOrderAndDuplicateFragmentsWithoutConsumingOnSmallDestination() {
        try (Kcp receiver = new Kcp(7, (_, _, _) -> {})) {
            byte[] second = packet(7, 81, 0, 128, 0, 1, 0, new byte[] {3});
            receiver.input(second);
            receiver.input(second);
            assertEquals(1, receiver.getBufferedReceiveSegments());
            assertEquals(-1, receiver.peekSize());
            receiver.input(packet(7, 81, 1, 128, 0, 0, 0, new byte[] {1, 2}));
            assertEquals(3, receiver.peekSize());
            assertThrows(BufferOverflowException.class, () -> receiver.receive(new byte[2]));
            KcpBuffer readOnly = NioKcpBuffer.wrap(ByteBuffer.allocate(3).asReadOnlyBuffer());
            assertThrows(ReadOnlyBufferException.class, () -> receiver.receive(readOnly, 0, 3));
            byte[] bytes = new byte[3];
            assertEquals(3, receiver.peek(NioKcpBuffer.wrap(bytes), 0, 3));
            assertArrayEquals(new byte[] {1, 2, 3}, bytes);
            assertEquals(3, receiver.peekSize());
            assertEquals(3, receiver.receive(bytes));
            assertEquals(-1, receiver.receive(bytes));
            receiver.input(second);
            assertEquals(-1, receiver.peekSize());
        }
    }

    @Test
    void consumesFragmentsWithoutATerminatorAtTheQueueBoundary() {
        TrackingAllocator allocator = new TrackingAllocator();
        try (Kcp receiver = new Kcp(7, (_, _, _) -> {}, allocator)) {
            receiver.input(packet(7, 81, 1, 128, 0, 0, 0, new byte[] {1}));
            assertEquals(-1, receiver.peekSize());
            receiver.input(packet(7, 81, 1, 128, 0, 1, 0, new byte[] {2}));
            assertEquals(2, receiver.peekSize());
            byte[] bytes = new byte[2];
            assertEquals(2, receiver.peek(NioKcpBuffer.wrap(bytes), 0, bytes.length));
            assertArrayEquals(new byte[] {1, 2}, bytes);
            assertEquals(2, receiver.getQueuedReceiveSegments());
            Arrays.fill(bytes, (byte) 0);
            assertEquals(2, receiver.receive(bytes));
            assertArrayEquals(new byte[] {1, 2}, bytes);
            assertEquals(-1, receiver.peekSize());
            assertEquals(-1, receiver.receive(bytes));
            assertEquals(1, allocator.live.size());
            receiver.input(packet(7, 81, 0, 128, 0, 2, 0, new byte[] {3}));
            assertEquals(1, receiver.receive(bytes));
            assertEquals(3, bytes[0]);
        }
        assertTrue(allocator.live.isEmpty());
    }

    @Test
    void promotesBufferedDataAndAdvertisesWindowAfterConsumingUnterminatedFragments() {
        List<byte[]> packets = new ArrayList<>();
        try (Kcp receiver = new Kcp(7, (buffer, offset, length) -> packets.add(copy(buffer, offset, length)))) {
            for (int sequence = 0; sequence < 128; sequence++) {
                receiver.input(packet(7, 81, 1, 128, 0, sequence, 0, new byte[] {1}));
            }
            receiver.input(packet(7, 81, 0, 128, 0, 128, 0, new byte[] {2}));
            assertEquals(1, receiver.getBufferedReceiveSegments());
            assertEquals(128, receiver.receive(new byte[128]));
            assertEquals(0, receiver.getBufferedReceiveSegments());
            assertEquals(1, receiver.getQueuedReceiveSegments());
            receiver.update(0);
            byte[] lastPacket = packets.getLast();
            assertArrayEquals(packet(7, 84, 0, 127, 0, 128, 129, new byte[0]), Arrays.copyOfRange(lastPacket, lastPacket.length - 24, lastPacket.length));
            byte[] bytes = new byte[1];
            assertEquals(1, receiver.receive(bytes));
            assertArrayEquals(new byte[] {2}, bytes);
        }
    }

    @Test
    void receivesEmptyMessages() {
        try (Kcp kcp = new Kcp(7, (_, _, _) -> {})) {
            kcp.input(packet(7, 81, 0, 128, 0, 0, 0, new byte[0]));
            assertEquals(0, kcp.peekSize());
            assertEquals(0, kcp.receive(new byte[0]));
            assertEquals(-1, kcp.peekSize());
        }
    }

    @Test
    void coalescesStreamSubmissionsAndRejectsModeChangesAfterStart() {
        List<byte[]> packets = new ArrayList<>();
        try (Kcp kcp = new Kcp(7, (buffer, offset, length) -> packets.add(copy(buffer, offset, length)))) {
            kcp.setStreamMode(true);
            kcp.configure(KcpNoDelayMode.REDUCED_BACKOFF, 10, 2, true);
            assertEquals(0, kcp.send(new byte[0]));
            assertEquals(0, kcp.getPendingSendSegments());
            kcp.send(new byte[] {1, 2});
            kcp.send(new byte[] {3});
            kcp.update(0);
            assertArrayEquals(packet(7, 81, 0, 128, 0, 0, 0, new byte[] {1, 2, 3}), packets.getFirst());
            assertThrows(IllegalStateException.class, () -> kcp.setStreamMode(false));
        }
    }

    @ParameterizedTest(name = "receiveWindow={0}")
    @CsvSource({"65535, 65535, 65534", "65536, 0, 65535", "65537, 1, 0"})
    void preservesUpstreamWindowTruncationAfterSubtractingQueuedSegments(int receiveWindow, int emptyWindow, int queuedWindow) {
        List<byte[]> packets = new ArrayList<>();
        try (Kcp kcp = new Kcp(7, (buffer, offset, length) -> packets.add(copy(buffer, offset, length)))) {
            kcp.setWindowSize(32, receiveWindow);
            kcp.input(packet(7, 83, 0, 128, 0, 0, 0, new byte[0]));
            kcp.update(0);
            assertEquals(receiveWindow, kcp.getReceiveWindow());
            assertArrayEquals(packet(7, 84, 0, emptyWindow, 0, 0, 0, new byte[0]), packets.getFirst());
            kcp.input(packet(7, 81, 0, 128, 5, 0, 0, new byte[] {1}));
            kcp.update(100);
            assertArrayEquals(packet(7, 82, 0, queuedWindow, 5, 0, 1, new byte[0]), packets.getLast());
        }
    }

    @Test
    void emptyStreamSubmissionDoesNotReplaceQueuedStorage() {
        TrackingAllocator allocator = new TrackingAllocator();
        List<byte[]> packets = new ArrayList<>();
        try (Kcp kcp = new Kcp(7, (buffer, offset, length) -> packets.add(copy(buffer, offset, length)), allocator)) {
            kcp.setStreamMode(true);
            kcp.configure(KcpNoDelayMode.REDUCED_BACKOFF, 10, 2, true);
            kcp.send(new byte[] {1});
            int allocations = allocator.allocations;
            Set<KcpBuffer> queuedStorage = Set.copyOf(allocator.live);
            assertEquals(0, kcp.send(new byte[0]));
            assertEquals(allocations, allocator.allocations);
            assertEquals(queuedStorage, allocator.live);
            assertEquals(1, kcp.getPendingSendSegments());
            kcp.send(new byte[] {2});
            kcp.update(0);
            assertArrayEquals(packet(7, 81, 0, 128, 0, 0, 0, new byte[] {1, 2}), packets.getFirst());
        }
        assertTrue(allocator.live.isEmpty());
    }

    @Test
    void rejectsMalformedPacketsWithReferenceErrorCodesAndAllowsReferenceTrailingBytes() {
        try (Kcp kcp = new Kcp(7, (_, _, _) -> {})) {
            assertEquals(-1, assertThrows(KcpProtocolException.class, () -> kcp.input(new byte[23])).getCode());
            assertEquals(-1, assertThrows(KcpProtocolException.class, () -> kcp.input(packet(8, 81, 0, 128, 0, 0, 0, new byte[0]))).getCode());
            assertEquals(-3, assertThrows(KcpProtocolException.class, () -> kcp.input(packet(7, 99, 0, 128, 0, 0, 0, new byte[0]))).getCode());
            byte[] truncated = packet(7, 81, 0, 128, 0, 0, 0, new byte[] {1});
            assertEquals(-2, assertThrows(KcpProtocolException.class, () -> kcp.input(Arrays.copyOf(truncated, 24))).getCode());
            kcp.input(Arrays.copyOf(truncated, 30));
            assertEquals(1, kcp.peekSize());
        }
    }

    @Test
    void enforcesMessageFragmentLimit() {
        try (Kcp kcp = new Kcp(7, (_, _, _) -> {})) {
            kcp.setMtu(50);
            assertEquals(127 * 26, kcp.send(new byte[127 * 26]));
            assertThrows(IllegalArgumentException.class, () -> kcp.send(new byte[128 * 26]));
            assertEquals(127, kcp.getPendingSendSegments());
        }
    }

    @Test
    void acceptsOnlyAppendedPrefixOfOversizedStreamSubmissions() {
        try (Kcp kcp = new Kcp(7, (_, _, _) -> {})) {
            kcp.setStreamMode(true);
            kcp.setMtu(50);
            kcp.send(new byte[1]);
            assertEquals(25, kcp.send(new byte[128 * 26]));
            assertEquals(1, kcp.getPendingSendSegments());
        }
    }

    @Test
    void retransmitsAndDeclaresDeadLink() {
        List<byte[]> packets = new ArrayList<>();
        try (Kcp kcp = new Kcp(7, (buffer, offset, length) -> packets.add(copy(buffer, offset, length)))) {
            kcp.configure(KcpNoDelayMode.REDUCED_BACKOFF, 10, 2, true);
            kcp.setDeadLinkThreshold(3);
            kcp.send(new byte[] {1});
            for (int t = 0; t <= 600; t += 10) {
                kcp.update(t);
            }
            assertTrue(kcp.isDeadLink());
            assertEquals(3, packets.size());
            assertEquals(2, kcp.getTimeoutRetransmissions());
        }
    }

    @Test
    void fastRetransmitsBeforeTimeoutAfterTwoSeparateAcknowledgements() {
        List<byte[]> packets = new ArrayList<>();
        try (Kcp kcp = new Kcp(7, (buffer, offset, length) -> packets.add(copy(buffer, offset, length)))) {
            kcp.configure(KcpNoDelayMode.REDUCED_BACKOFF, 10, 2, true);
            for (int i = 0; i < 3; i++) {
                kcp.send(new byte[1376]);
            }
            kcp.update(0);
            assertEquals(3, packets.size());
            kcp.input(packet(7, 82, 0, 128, 0, 1, 0, new byte[0]));
            kcp.input(packet(7, 82, 0, 128, 0, 2, 0, new byte[0]));
            kcp.update(10);
            assertEquals(4, packets.size());
            assertEquals(0, NioKcpBuffer.wrap(packets.get(3)).getIntLE(12));
            assertEquals(0, kcp.getTimeoutRetransmissions());
        }
    }

    @Test
    void probesAZeroWindowAndResumesWhenAnAdvertisementArrives() {
        List<byte[]> packets = new ArrayList<>();
        try (Kcp kcp = new Kcp(7, (buffer, offset, length) -> packets.add(copy(buffer, offset, length)))) {
            kcp.configure(KcpNoDelayMode.REDUCED_BACKOFF, 10, 2, true);
            kcp.input(packet(7, 84, 0, 0, 0, 0, 0, new byte[0]));
            kcp.send(new byte[] {1});
            kcp.update(0);
            assertTrue(packets.isEmpty());
            kcp.update(5000);
            assertEquals(1, packets.size());
            assertEquals(83, packets.getFirst()[4] & 0xff);
            kcp.input(packet(7, 84, 0, 128, 5000, 0, 0, new byte[0]));
            kcp.update(5010);
            assertEquals(2, packets.size());
            assertEquals(81, packets.get(1)[4] & 0xff);
            assertEquals(1, kcp.getPendingSendSegments());
        }
    }

    @Test
    void preservesLastAcknowledgementFieldsInWindowProbes() {
        List<byte[]> packets = new ArrayList<>();
        try (Kcp kcp = new Kcp(7, (buffer, offset, length) -> packets.add(copy(buffer, offset, length)))) {
            kcp.input(packet(7, 84, 0, 0, 0, 0, 0, new byte[0]));
            kcp.update(0);
            kcp.input(packet(7, 81, 0, 0, 123, 3, 0, new byte[] {1}));
            kcp.input(packet(7, 81, 0, 0, 234, 4, 0, new byte[] {2}));
            kcp.input(packet(7, 83, 0, 0, 999, 42, 0, new byte[0]));
            kcp.update(5000);
            byte[] expected = ByteBuffer.allocate(4 * 24)
                    .put(packet(7, 82, 0, 128, 123, 3, 0, new byte[0]))
                    .put(packet(7, 82, 0, 128, 234, 4, 0, new byte[0]))
                    .put(packet(7, 83, 0, 128, 234, 4, 0, new byte[0]))
                    .put(packet(7, 84, 0, 128, 234, 4, 0, new byte[0]))
                    .array();
            assertEquals(1, packets.size());
            assertArrayEquals(expected, packets.getFirst());
            kcp.input(packet(7, 83, 0, 0, 999, 42, 0, new byte[0]));
            kcp.update(5100);
            assertEquals(2, packets.size());
            assertArrayEquals(packet(7, 84, 0, 128, 0, 0, 0, new byte[0]), packets.get(1));
        }
    }

    @Test
    void promotesBufferedDataOnDuplicateAfterReceiveWindowGrows() {
        try (Kcp kcp = new Kcp(7, (_, _, _) -> {})) {
            for (int sequence = 0; sequence < 128; sequence++) {
                kcp.input(packet(7, 81, 0, 128, 0, sequence, 0, new byte[] {1}));
            }
            byte[] next = packet(7, 81, 0, 128, 0, 128, 0, new byte[] {2});
            kcp.input(next);
            assertEquals(128, kcp.getQueuedReceiveSegments());
            assertEquals(1, kcp.getBufferedReceiveSegments());
            kcp.setWindowSize(32, 129);
            kcp.input(next);
            assertEquals(129, kcp.getQueuedReceiveSegments());
            assertEquals(0, kcp.getBufferedReceiveSegments());
        }
    }

    @Test
    void usesBuiltInSlowStartAndCongestionAvoidance() {
        List<byte[]> packets = new ArrayList<>();
        try (Kcp kcp = new Kcp(7, (buffer, offset, length) -> packets.add(copy(buffer, offset, length)))) {
            kcp.configure(KcpNoDelayMode.REDUCED_BACKOFF, 10, 0, false);
            for (int i = 0; i < 5; i++) {
                kcp.send(new byte[] {1});
            }
            kcp.update(0);
            assertTrue(packets.isEmpty());
            assertEquals(1, kcp.getCongestionWindow());
            kcp.update(10);
            assertArrayEquals(packet(7, 81, 0, 128, 10, 0, 0, new byte[] {1}), packets.getFirst());
            kcp.input(packet(7, 82, 0, 128, 10, 0, 1, new byte[0]));
            assertEquals(2, kcp.getCongestionWindow());
            assertEquals(2752, kcp.getCongestionIncrement());
            kcp.update(20);
            assertEquals(2 * 25, packets.get(1).length);
            kcp.input(packet(7, 82, 0, 128, 20, 2, 3, new byte[0]));
            assertEquals(2, kcp.getCongestionWindow());
            assertEquals(3526, kcp.getCongestionIncrement());
            kcp.update(30);
            assertEquals(2 * 25, packets.get(2).length);
            kcp.input(packet(7, 82, 0, 128, 30, 4, 5, new byte[0]));
            assertEquals(4, kcp.getCongestionWindow());
            assertEquals(4148, kcp.getCongestionIncrement());
            assertEquals(0, kcp.getPendingSendSegments());
        }
    }

    @Test
    void matchesMinimumRtoAndTimeoutBackoffForAllNoDelayModes() {
        KcpNoDelayMode[] modes = {
                KcpNoDelayMode.NORMAL,
                KcpNoDelayMode.REDUCED_BACKOFF,
                KcpNoDelayMode.LINEAR_BACKOFF
        };
        int[][] deadlines = {
                {225, 625, 1425},
                {200, 500, 950},
                {200, 500, 900}
        };
        int[] minimumRtos = {100, 30, 30};
        for (int mode = 0; mode < deadlines.length; mode++) {
            List<byte[]> packets = new ArrayList<>();
            try (Kcp kcp = new Kcp(7, (buffer, offset, length) -> packets.add(copy(buffer, offset, length)))) {
                kcp.configure(modes[mode], 10, 0, true);
                kcp.send(new byte[] {1});
                kcp.update(0);
                int count = 1;
                for (int deadline : deadlines[mode]) {
                    kcp.update(deadline - 1);
                    kcp.flush();
                    assertEquals(count, packets.size());
                    kcp.update(deadline);
                    kcp.flush();
                    count++;
                    assertEquals(count, packets.size());
                    assertEquals(deadline, NioKcpBuffer.wrap(packets.getLast()).getIntLE(8));
                }
                assertEquals(3, kcp.getTimeoutRetransmissions());
                int timestamp = deadlines[mode][deadlines[mode].length - 1];
                kcp.input(packet(7, 82, 0, 128, timestamp, 0, 1, new byte[0]));
                assertEquals(minimumRtos[mode], kcp.getRetransmissionTimeout());
            }
        }
    }

    @Test
    void enforcesCustomCongestionWindowWhenBuiltInLimitIsDisabled() {
        List<byte[]> packets = new ArrayList<>();
        try (Kcp kcp = new Kcp(7, (buffer, offset, length) -> packets.add(copy(buffer, offset, length)))) {
            kcp.configure(KcpNoDelayMode.REDUCED_BACKOFF, 10, 2, true);
            kcp.setCongestionControl(new KcpCongestionControl() {
                @Override
                public void initialize(Kcp session) {
                    session.setCongestionWindow(1);
                }
            });
            for (int i = 0; i < 3; i++) {
                kcp.send(new byte[] {(byte) i});
            }
            kcp.update(0);
            kcp.update(10);
            assertEquals(1, packets.size());
            assertArrayEquals(packet(7, 81, 0, 128, 0, 0, 0, new byte[] {0}), packets.getFirst());
        }
    }

    @Test
    void conservesFastAcknowledgementsWhenBatchedTimestampsAreEqual() {
        List<byte[]> packets = new ArrayList<>();
        try (Kcp kcp = new Kcp(7, (buffer, offset, length) -> packets.add(copy(buffer, offset, length)))) {
            kcp.configure(KcpNoDelayMode.REDUCED_BACKOFF, 10, 2, true);
            for (int i = 0; i < 4; i++) {
                kcp.send(new byte[1376]);
            }
            kcp.update(0);
            byte[] acknowledgements = ByteBuffer.allocate(2 * 24)
                    .put(packet(7, 82, 0, 128, 0, 1, 0, new byte[0]))
                    .put(packet(7, 82, 0, 128, 0, 3, 0, new byte[0]))
                    .array();
            kcp.input(acknowledgements);
            kcp.update(10);
            assertEquals(4, packets.size());
            kcp.input(packet(7, 82, 0, 128, 0, 3, 0, new byte[0]));
            kcp.update(20);
            assertEquals(5, packets.size());
            assertEquals(0, NioKcpBuffer.wrap(packets.getLast()).getIntLE(12));
            assertEquals(0, kcp.getTimeoutRetransmissions());
        }
    }

    private static void setField(Kcp kcp, String name, int value) throws Exception {
        Field field = Kcp.class.getDeclaredField(name);
        field.setAccessible(true);
        field.setInt(kcp, value);
    }

    @Test
    void handlesTimestampAndSequenceWraparoundWithExplicitPackets() throws Exception {
        List<byte[]> packets = new ArrayList<>();
        try (Kcp kcp = new Kcp(7, (buffer, offset, length) -> packets.add(copy(buffer, offset, length)))) {
            for (String name : new String[] {"sendNext", "sendUnacknowledged", "receiveNext"}) {
                setField(kcp, name, -2);
            }
            kcp.configure(KcpNoDelayMode.REDUCED_BACKOFF, 10, 2, true);
            for (int i = 0; i < 4; i++) {
                kcp.input(packet(7, 81, 0, 128, -30, -2 + i, -2, new byte[] {(byte) i}));
                kcp.send(new byte[] {(byte) i});
            }
            kcp.update(-30);
            assertEquals(-20, kcp.check(-30));
            byte[] datagram = packets.getFirst();
            // Four ACK headers followed by the four one-byte PUSH segments.
            for (int i = 0; i < 4; i++) {
                assertEquals(-2 + i, NioKcpBuffer.wrap(datagram).getIntLE(4 * 24 + i * 25 + 12));
                byte[] payload = new byte[1];
                assertEquals(1, kcp.receive(payload));
                assertEquals((byte) i, payload[0]);
            }
            kcp.update(10);
            assertEquals(20, kcp.check(10));
            kcp.input(packet(7, 82, 0, 128, -30, 1, 2, new byte[0]));
            assertEquals(0, kcp.getPendingSendSegments());
        }
    }

    @Test
    void usesCustomOwnedBuffersAndReleasesAllQueuesExactlyOnce() {
        TrackingAllocator allocator = new TrackingAllocator();
        Kcp kcp = new Kcp(7, (_, _, _) -> {}, allocator);
        kcp.configure(KcpNoDelayMode.REDUCED_BACKOFF, 10, 2, true);
        kcp.send(new byte[4000]);
        kcp.input(packet(7, 81, 0, 128, 0, 0, 0, new byte[10]));
        kcp.input(packet(7, 81, 0, 128, 0, 2, 0, new byte[10]));
        kcp.update(0);
        kcp.send(new byte[] {1});
        assertTrue(allocator.live.size() > 1);
        kcp.close();
        kcp.close();
        assertTrue(allocator.live.isEmpty());
        assertThrows(IllegalStateException.class, () -> kcp.send(new byte[0]));
    }

    @Test
    void releasesAcknowledgedAndConsumedStorageButNotBorrowedBuffers() {
        TrackingAllocator allocator = new TrackingAllocator();
        TrackingBuffer source = new TrackingBuffer(1);
        TrackingBuffer datagram = new TrackingBuffer(25);
        TrackingBuffer destination = new TrackingBuffer(1);
        source.setByte(0, (byte) 42);
        try (Kcp kcp = new Kcp(7, (_, _, _) -> {}, allocator)) {
            kcp.configure(KcpNoDelayMode.REDUCED_BACKOFF, 10, 2, true);
            kcp.send(source, 0, 1);
            kcp.update(0);
            assertEquals(2, allocator.live.size());
            kcp.input(packet(7, 82, 0, 128, 0, 0, 1, new byte[0]));
            assertEquals(1, allocator.live.size());
            byte[] bytes = packet(7, 81, 0, 128, 0, 0, 1, new byte[] {42});
            NioKcpBuffer.wrap(bytes).copyTo(0, datagram, 0, bytes.length);
            kcp.input(datagram, 0, bytes.length);
            assertEquals(2, allocator.live.size());
            assertEquals(1, kcp.receive(destination, 0, 1));
            assertEquals(42, destination.getUnsignedByte(0));
            assertEquals(1, allocator.live.size());
        }
        assertTrue(allocator.live.isEmpty());
        assertFalse(source.released);
        assertFalse(datagram.released);
        assertFalse(destination.released);
    }

    @Test
    void invokesCumulativeAcknowledgementCallbacksBeforeRemovingSegments() {
        List<Integer> pending = new ArrayList<>();
        List<Integer> summary = new ArrayList<>();
        try (Kcp kcp = new Kcp(7, (_, _, _) -> {})) {
            kcp.setCongestionControl(new KcpCongestionControl() {
                @Override
                public void initialize(Kcp session) {
                    session.setCongestionWindow(3);
                }

                @Override
                public void onPacketAcknowledged(Kcp session, int sequence, int timestamp, int bytes, int rtt, int transmissions) {
                    pending.add(session.getPendingSendSegments());
                    assertEquals(-1, rtt);
                    assertEquals(1, transmissions);
                }

                @Override
                public void onAck(Kcp session, int segments, int bytes, int priorInFlight) {
                    summary.add(segments);
                    summary.add(bytes);
                    summary.add(priorInFlight);
                }
            });
            for (int i = 0; i < 3; i++) {
                kcp.send(new byte[] {1});
            }
            kcp.update(0);
            kcp.input(packet(7, 84, 0, 128, 0, 0, 2, new byte[0]));
            assertEquals(List.of(3, 2), pending);
            assertEquals(List.of(2, 2, 3), summary);
            assertEquals(1, kcp.getPendingSendSegments());
        }
    }

    @ParameterizedTest(name = "cumulative={0}")
    @ValueSource(booleans = {false, true})
    void retainsAcknowledgedStorageForCloseWhenCallbackThrows(boolean cumulative) {
        TrackingAllocator allocator = new TrackingAllocator();
        IllegalStateException failure = new IllegalStateException("ack callback failed");
        try (Kcp kcp = new Kcp(7, (_, _, _) -> {}, allocator)) {
            kcp.setCongestionControl(new KcpCongestionControl() {
                @Override
                public void initialize(Kcp session) {
                    session.setCongestionWindow(1);
                }

                @Override
                public void onPacketAcknowledged(Kcp session, int sequence, int timestamp, int bytes, int rtt, int transmissions) {
                    throw failure;
                }
            });
            kcp.send(new byte[] {1});
            kcp.update(0);
            byte[] acknowledgement = packet(7, 82, 0, 128, 0, 0, cumulative ? 1 : 0, new byte[0]);
            assertSame(failure, assertThrows(IllegalStateException.class, () -> kcp.input(acknowledgement)));
            assertEquals(1, kcp.getPendingSendSegments());
        }
        assertTrue(allocator.live.isEmpty());
    }

    @ParameterizedTest(name = "fatal={0}, replacement={1}")
    @CsvSource({"false, false", "false, true", "true, false", "true, true"})
    void doesNotRetryControllerReleaseAfterReplacementFails(boolean fatal, boolean installReplacement) {
        TrackingAllocator allocator = new TrackingAllocator();
        int[] releases = {0};
        int[] initializations = {0};
        Throwable failure = fatal ? new AssertionError("release failed") : new IllegalStateException("release failed");
        KcpCongestionControl replacement = new KcpCongestionControl() {
            @Override
            public void initialize(Kcp session) {
                initializations[0]++;
            }
        };
        Kcp kcp = new Kcp(7, (_, _, _) -> {}, allocator);
        try (kcp) {
            KcpBuffer resource = allocator.allocate(1);
            kcp.setCongestionControl(new KcpCongestionControl() {
                @Override
                public void release(Kcp session) {
                    releases[0]++;
                    allocator.release(resource);
                    if (failure instanceof RuntimeException exception) {
                        throw exception;
                    }
                    throw (Error) failure;
                }
            });
            kcp.send(new byte[] {1});
            assertSame(failure, assertThrows(Throwable.class, () -> kcp.setCongestionControl(installReplacement ? replacement : null)));
            assertEquals(1, releases[0]);
            assertEquals(0, initializations[0]);
        }
        kcp.close();
        assertEquals(1, releases[0]);
        assertTrue(allocator.live.isEmpty());
    }

    @Test
    void replacesControllersInReleaseThenInitializeOrder() {
        List<String> events = new ArrayList<>();
        try (Kcp kcp = new Kcp(7, (_, _, _) -> {})) {
            kcp.setCongestionControl(new KcpCongestionControl() {
                @Override
                public void initialize(Kcp session) {
                    events.add("first initialize");
                }

                @Override
                public void release(Kcp session) {
                    events.add("first release");
                }
            });
            kcp.setCongestionControl(new KcpCongestionControl() {
                @Override
                public void initialize(Kcp session) {
                    events.add("second initialize");
                }

                @Override
                public void release(Kcp session) {
                    events.add("second release");
                }
            });
            assertEquals(List.of("first initialize", "first release", "second initialize"), events);
        }
        assertEquals(List.of("first initialize", "first release", "second initialize", "second release"), events);
    }

    @Test
    void releasesPartiallyInitializedControllerExactlyOnceOnClose() {
        for (Throwable failure : new Throwable[] {new IllegalStateException("initialize failed"), new AssertionError("initialize failed")}) {
            TrackingAllocator allocator = new TrackingAllocator();
            Deque<KcpBuffer> resources = new ArrayDeque<>();
            int[] releases = {0};
            Kcp kcp = new Kcp(7, (_, _, _) -> {}, allocator);
            try (kcp) {
                KcpCongestionControl control = new KcpCongestionControl() {
                    @Override
                    public void initialize(Kcp session) {
                        resources.addLast(allocator.allocate(1));
                        if (failure instanceof RuntimeException exception) {
                            throw exception;
                        }
                        throw (Error) failure;
                    }

                    @Override
                    public void release(Kcp session) {
                        releases[0]++;
                        allocator.release(resources.removeFirst());
                    }
                };
                assertSame(failure, assertThrows(Throwable.class, () -> kcp.setCongestionControl(control)));
            }
            kcp.close();
            assertEquals(1, releases[0]);
            assertTrue(resources.isEmpty());
            assertTrue(allocator.live.isEmpty());
        }
    }

    @Test
    void rejectsAllocatorReentryDuringMtuReplacement() {
        TrackingAllocator storage = new TrackingAllocator();
        Runnable[] onAllocate = {() -> {}};
        KcpBufferAllocator allocator = new KcpBufferAllocator() {
            @Override
            public KcpBuffer allocate(int capacity) {
                onAllocate[0].run();
                return storage.allocate(capacity);
            }

            @Override
            public void release(KcpBuffer buffer) {
                storage.release(buffer);
            }
        };
        try (Kcp kcp = new Kcp(7, (_, _, _) -> {}, allocator)) {
            onAllocate[0] = () -> {
                assertThrows(IllegalStateException.class, kcp::close);
                assertThrows(IllegalStateException.class, () -> kcp.setMtu(200));
            };
            kcp.setMtu(100);
            assertEquals(100, kcp.getMtu());
            assertEquals(1, storage.live.size());
        }
        assertTrue(storage.live.isEmpty());
    }

    @Test
    void releasesReplacedOutputAndStreamStorage() {
        TrackingAllocator allocator = new TrackingAllocator();
        try (Kcp kcp = new Kcp(7, (_, _, _) -> {}, allocator)) {
            kcp.setMtu(100);
            assertEquals(1, allocator.live.size());
            kcp.setStreamMode(true);
            kcp.send(new byte[] {1, 2, 3});
            kcp.send(new byte[] {4, 5, 6});
            assertEquals(2, allocator.live.size());
        }
        assertTrue(allocator.live.isEmpty());
    }

    @Test
    void releasesAnUndersizedAllocationBeforeRejectingIt() {
        int[] live = {0};
        KcpBufferAllocator allocator = new KcpBufferAllocator() {
            public KcpBuffer allocate(int capacity) {
                live[0]++;
                return NioKcpBuffer.allocate(capacity - 1);
            }

            public void release(KcpBuffer buffer) {
                live[0]--;
            }
        };
        assertThrows(IllegalArgumentException.class, () -> new Kcp(7, (_, _, _) -> {}, allocator));
        assertEquals(0, live[0]);
    }

    @Test
    void rejectsReentrantOutput() {
        Kcp[] holder = new Kcp[1];
        try (Kcp kcp = new Kcp(7, (_, _, _) -> {
            assertThrows(IllegalStateException.class, () -> holder[0].update(0));
            assertThrows(IllegalStateException.class, holder[0]::close);
        })) {
            holder[0] = kcp;
            kcp.configure(KcpNoDelayMode.REDUCED_BACKOFF, 10, 2, true);
            kcp.send(new byte[] {1});
            kcp.update(0);
        }
    }

    @Test
    void preservesUpstreamPacingBehavior() {
        int[] outputs = {0};
        try (Kcp kcp = new Kcp(7, (_, _, _) -> outputs[0]++)) {
            kcp.setCongestionControl(new KcpCongestionControl() {
                public void initialize(Kcp session) {
                    session.setCongestionWindow(32);
                }

                public int pacingBudget(Kcp session) {
                    return 500;
                }
            });
            kcp.send(new byte[1000]);
            for (int t = 0; t <= 10000; t += 10) {
                kcp.update(t);
            }
            assertEquals(0, outputs[0]);
            assertEquals(1, kcp.getPendingSendSegments());
        }
    }

    private static final class TrackingBuffer implements KcpBuffer {
        final ByteBuffer storage;
        boolean released;

        TrackingBuffer(int capacity) {
            storage = ByteBuffer.allocateDirect(capacity);
        }

        public int capacity() {
            assertFalse(released);
            return storage.capacity();
        }

        public byte getByte(int index) {
            assertFalse(released);
            return storage.get(index);
        }

        public void setByte(int index, byte value) {
            assertFalse(released);
            storage.put(index, value);
        }
    }

    private static final class TrackingAllocator implements KcpBufferAllocator {
        final Set<KcpBuffer> live = Collections.newSetFromMap(new IdentityHashMap<>());
        int allocations;

        @Override
        public KcpBuffer allocate(int capacity) {
            TrackingBuffer buffer = new TrackingBuffer(capacity);
            allocations++;
            assertTrue(live.add(buffer));
            return buffer;
        }

        @Override
        public void release(KcpBuffer buffer) {
            assertTrue(live.remove(buffer), "double release or borrowed buffer released");
            ((TrackingBuffer) buffer).released = true;
        }
    }
}
