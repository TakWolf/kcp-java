package com.takwolf.kcp;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.ReadOnlyBufferException;

import static org.junit.jupiter.api.Assertions.*;

class KcpBufferTests {
    @Test
    void nioViewPreservesIndicesAndUsesExplicitLittleEndian() {
        for (ByteBuffer storage : new ByteBuffer[] {ByteBuffer.allocate(12), ByteBuffer.allocateDirect(12)}) {
            storage.order(ByteOrder.BIG_ENDIAN).position(3).limit(9);
            NioKcpBuffer view = NioKcpBuffer.wrap(storage);
            assertEquals(6, view.capacity());
            view.setIntLE(0, 0x89abcdef);
            assertEquals(0xef, storage.get(3) & 0xff);
            assertEquals(0x89abcdef, view.getIntLE(0));
            assertEquals(3, storage.position());
            assertEquals(9, storage.limit());
            assertEquals(ByteOrder.BIG_ENDIAN, storage.order());
            assertThrows(IndexOutOfBoundsException.class, () -> view.getIntLE(3));
        }
    }

    @Test
    void exposesSharedArrayAtTheLogicalOriginOfNestedSlices() {
        byte[] data = new byte[12];
        ByteBuffer storage = ByteBuffer.wrap(data);
        storage.position(2).limit(10);
        ByteBuffer slice = storage.slice();
        slice.position(3).limit(6);
        KcpBuffer view = NioKcpBuffer.wrap(slice);
        assertTrue(view.hasArray());
        assertSame(data, view.array());
        assertEquals(5, view.arrayOffset());
        assertEquals(3, view.capacity());
        view.setByte(1, (byte) 42);
        assertEquals(42, data[6]);
        view.array()[view.arrayOffset() + 2] = 99;
        assertEquals(99, view.getByte(2));
        assertEquals(2, storage.position());
        assertEquals(10, storage.limit());
        assertEquals(3, slice.position());
        assertEquals(6, slice.limit());
    }

    @Test
    void copiesDirectStorageWithoutExposingAnArray() {
        KcpBuffer buffer = NioKcpBuffer.wrap(ByteBuffer.allocateDirect(4));
        assertFalse(buffer.hasArray());
        assertThrows(UnsupportedOperationException.class, buffer::array);
        assertThrows(UnsupportedOperationException.class, buffer::arrayOffset);
        buffer.setIntLE(0, 0x04030201);
        byte[] copy = new byte[4];
        buffer.copyTo(0, NioKcpBuffer.wrap(copy), 0, copy.length);
        assertArrayEquals(new byte[] {1, 2, 3, 4}, copy);
    }

    @Test
    void readOnlyInputCanBeReadButNotWritten() {
        KcpBuffer input = NioKcpBuffer.wrap(ByteBuffer.wrap(new byte[] {1, 2}).asReadOnlyBuffer());
        assertFalse(input.hasArray());
        assertThrows(UnsupportedOperationException.class, input::array);
        assertThrows(UnsupportedOperationException.class, input::arrayOffset);
        assertEquals(0x0201, input.getUnsignedShortLE(0));
        assertThrows(ReadOnlyBufferException.class, () -> input.setByte(0, (byte) 0));
    }

    private static byte[] bytes(KcpBuffer buffer) {
        byte[] bytes = new byte[buffer.capacity()];
        for (int i = 0; i < bytes.length; i++) {
            bytes[i] = buffer.getByte(i);
        }
        return bytes;
    }

    @Test
    void overlappingCopiesPreserveBytesInBothDirections() {
        for (ByteBuffer storage : new ByteBuffer[] {ByteBuffer.allocate(6), ByteBuffer.allocateDirect(6)}) {
            for (boolean separateViews : new boolean[] {false, true}) {
                KcpBuffer source = NioKcpBuffer.wrap(storage);
                KcpBuffer destination = separateViews ? NioKcpBuffer.wrap(storage) : source;
                storage.put(new byte[] {1, 2, 3, 4, 5, 6}).clear();
                source.copyTo(0, destination, 1, 5);
                assertArrayEquals(new byte[] {1, 1, 2, 3, 4, 5}, bytes(source));
                storage.put(new byte[] {1, 2, 3, 4, 5, 6}).clear();
                source.copyTo(1, destination, 0, 5);
                assertArrayEquals(new byte[] {2, 3, 4, 5, 6, 6}, bytes(source));
                source.copyTo(0, destination, 0, 6);
                assertArrayEquals(new byte[] {2, 3, 4, 5, 6, 6}, bytes(source));
            }
        }
    }

    @Test
    void readOnlySelfCopyRejectsWritesButAllowsEmptyRanges() {
        KcpBuffer readOnly = NioKcpBuffer.wrap(ByteBuffer.allocateDirect(6).asReadOnlyBuffer());
        assertThrows(ReadOnlyBufferException.class, () -> readOnly.copyTo(0, readOnly, 0, 6));
        readOnly.copyTo(6, readOnly, 6, 0);
    }

    @Test
    void arrayCopiesHandleAliasedSlicesIncludingHiddenReadOnlyArrays() {
        for (boolean readOnly : new boolean[] {false, true}) {
            byte[] data = {1, 2, 3, 4, 5, 6};
            ByteBuffer storage = ByteBuffer.wrap(data);
            storage.position(1).limit(5);
            KcpBuffer source = NioKcpBuffer.wrap(readOnly ? storage.asReadOnlyBuffer() : storage);
            source.copyTo(0, data, 2, 4);
            assertArrayEquals(new byte[] {1, 2, 2, 3, 4, 5}, data);
            source.copyTo(1, data, 0, 3);
            assertArrayEquals(new byte[] {2, 3, 4, 3, 4, 5}, data);
            assertEquals(1, storage.position());
            assertEquals(5, storage.limit());
        }
    }

    @Test
    void directArrayCopiesRespectOffsetsWithoutChangingIndices() {
        for (boolean readOnly : new boolean[] {false, true}) {
            ByteBuffer storage = ByteBuffer.allocateDirect(8);
            storage.put(new byte[] {1, 2, 3, 4, 5, 6, 7, 8});
            storage.position(2).limit(7);
            ByteBuffer input = readOnly ? storage.asReadOnlyBuffer() : storage;
            NioKcpBuffer source = NioKcpBuffer.wrap(input);
            byte[] destination = new byte[6];
            source.copyTo(1, destination, 2, 3);
            assertArrayEquals(new byte[] {0, 0, 4, 5, 6, 0}, destination);
            assertEquals(2, input.position());
            assertEquals(7, input.limit());
            ByteBuffer sourceView = source.asByteBuffer();
            assertEquals(0, sourceView.position());
            assertEquals(5, sourceView.limit());
        }
    }

    @Test
    void arrayCopyValidatesBothRangesBeforeWriting() {
        for (ByteBuffer storage : new ByteBuffer[] {ByteBuffer.allocate(4), ByteBuffer.allocateDirect(4)}) {
            KcpBuffer source = NioKcpBuffer.wrap(storage);
            byte[] destination = {9, 9, 9};
            assertThrows(IndexOutOfBoundsException.class, () -> source.copyTo(-1, destination, 0, 1));
            assertThrows(IndexOutOfBoundsException.class, () -> source.copyTo(0, destination, -1, 1));
            assertThrows(IndexOutOfBoundsException.class, () -> source.copyTo(3, destination, 0, 2));
            assertThrows(IndexOutOfBoundsException.class, () -> source.copyTo(0, destination, 2, 2));
            assertThrows(IndexOutOfBoundsException.class, () -> source.copyTo(Integer.MAX_VALUE, destination, 0, 1));
            assertThrows(IndexOutOfBoundsException.class, () -> source.copyTo(0, destination, Integer.MAX_VALUE, 1));
            assertThrows(IndexOutOfBoundsException.class, () -> source.copyTo(0, destination, 0, -1));
            source.copyTo(4, destination, 3, 0);
            assertArrayEquals(new byte[] {9, 9, 9}, destination);
        }
    }

    @ParameterizedTest(name = "readOnlySource={0}")
    @ValueSource(booleans = {false, true})
    void heapToDirectCopiesPreserveSlicesAndIndices(boolean readOnlySource) {
        ByteBuffer sourceStorage = ByteBuffer.wrap(new byte[] {0, 1, 2, 3, 4, 5, 6, 7, 8, 9});
        sourceStorage.position(2).limit(8);
        NioKcpBuffer source = NioKcpBuffer.wrap(readOnlySource ? sourceStorage.asReadOnlyBuffer() : sourceStorage);
        ByteBuffer targetStorage = ByteBuffer.allocateDirect(12);
        targetStorage.put(new byte[] {9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9});
        targetStorage.position(3).limit(10);
        NioKcpBuffer target = NioKcpBuffer.wrap(targetStorage);
        source.copyTo(1, target, 2, 3);
        assertArrayEquals(new byte[] {9, 9, 3, 4, 5, 9, 9}, bytes(target));
        assertEquals(2, sourceStorage.position());
        assertEquals(8, sourceStorage.limit());
        assertEquals(3, targetStorage.position());
        assertEquals(10, targetStorage.limit());
        ByteBuffer sourceView = source.asByteBuffer();
        ByteBuffer targetView = target.asByteBuffer();
        assertEquals(0, sourceView.position());
        assertEquals(6, sourceView.limit());
        assertEquals(0, targetView.position());
        assertEquals(7, targetView.limit());
    }

    @ParameterizedTest(name = "readOnlySource={0}")
    @ValueSource(booleans = {false, true})
    void heapToDirectCopiesRejectInvalidRangesWithoutWriting(boolean readOnlySource) {
        ByteBuffer sourceStorage = ByteBuffer.allocate(6);
        KcpBuffer source = NioKcpBuffer.wrap(readOnlySource ? sourceStorage.asReadOnlyBuffer() : sourceStorage);
        ByteBuffer targetStorage = ByteBuffer.allocateDirect(9);
        targetStorage.put(new byte[] {9, 9, 9, 9, 9, 9, 9, 9, 9});
        targetStorage.position(1).limit(8);
        KcpBuffer target = NioKcpBuffer.wrap(targetStorage);
        int[][] invalidRanges = {
                {-1, 0, 1}, {4, 0, 3}, {0, -1, 1}, {0, 5, 3},
                {Integer.MAX_VALUE, 0, 1}, {0, Integer.MAX_VALUE, 1}, {0, 0, -1}
        };
        for (int[] range : invalidRanges) {
            assertThrows(IndexOutOfBoundsException.class, () -> source.copyTo(range[0], target, range[1], range[2]));
            ByteBuffer snapshot = targetStorage.duplicate();
            snapshot.clear();
            byte[] actual = new byte[snapshot.remaining()];
            snapshot.get(actual);
            assertArrayEquals(new byte[] {9, 9, 9, 9, 9, 9, 9, 9, 9}, actual);
        }
        source.copyTo(6, target, 7, 0);
        assertArrayEquals(new byte[] {9, 9, 9, 9, 9, 9, 9}, bytes(target));
    }

    @ParameterizedTest(name = "readOnlySource={0}")
    @ValueSource(booleans = {false, true})
    void heapCopiesRejectReadOnlyDirectTargets(boolean readOnlySource) {
        ByteBuffer sourceStorage = ByteBuffer.wrap(new byte[] {1, 2, 3, 4, 5, 6});
        KcpBuffer source = NioKcpBuffer.wrap(readOnlySource ? sourceStorage.asReadOnlyBuffer() : sourceStorage);
        ByteBuffer targetStorage = ByteBuffer.allocateDirect(7);
        targetStorage.put(new byte[] {9, 9, 9, 9, 9, 9, 9}).clear();
        KcpBuffer target = NioKcpBuffer.wrap(targetStorage.asReadOnlyBuffer());
        assertThrows(ReadOnlyBufferException.class, () -> source.copyTo(1, target, 2, 3));
        source.copyTo(6, target, 7, 0);
        assertArrayEquals(new byte[] {9, 9, 9, 9, 9, 9, 9}, bytes(target));
    }

    @Test
    void arrayBackedBufferCopiesRespectBothLogicalSliceRanges() {
        byte[] data = {1, 2, 3, 4, 5, 6, 7, 8};
        ByteBuffer sourceStorage = ByteBuffer.wrap(data);
        sourceStorage.position(1).limit(5);
        ByteBuffer targetStorage = ByteBuffer.wrap(data);
        targetStorage.position(2).limit(6);
        KcpBuffer source = NioKcpBuffer.wrap(sourceStorage);
        KcpBuffer target = NioKcpBuffer.wrap(targetStorage);
        assertThrows(IndexOutOfBoundsException.class, () -> source.copyTo(3, target, 0, 2));
        assertThrows(IndexOutOfBoundsException.class, () -> source.copyTo(0, target, 3, 2));
        assertThrows(IndexOutOfBoundsException.class, () -> source.copyTo(Integer.MAX_VALUE, target, 0, 2));
        assertThrows(IndexOutOfBoundsException.class, () -> source.copyTo(0, target, Integer.MAX_VALUE, 2));
        assertThrows(IndexOutOfBoundsException.class, () -> source.copyTo(0, target, 0, -1));
        source.copyTo(4, target, 4, 0);
        assertArrayEquals(new byte[] {1, 2, 3, 4, 5, 6, 7, 8}, data);
        source.copyTo(0, target, 1, 3);
        assertArrayEquals(new byte[] {1, 2, 3, 2, 3, 4, 7, 8}, data);
        assertEquals(1, sourceStorage.position());
        assertEquals(5, sourceStorage.limit());
        assertEquals(2, targetStorage.position());
        assertEquals(6, targetStorage.limit());
    }

    @Test
    void byteBufferViewsShareBytesButKeepIndependentIndices() {
        for (ByteBuffer storage : new ByteBuffer[] {ByteBuffer.allocate(8), ByteBuffer.allocateDirect(8)}) {
            storage.position(2).limit(6);
            NioKcpBuffer buffer = NioKcpBuffer.wrap(storage);
            ByteBuffer first = buffer.asByteBuffer();
            first.position(1).limit(3);
            buffer.setIntLE(0, 0x04030201);
            assertEquals(1, first.get(0));
            assertEquals(4, buffer.getUnsignedByte(3));
            ByteBuffer second = buffer.asByteBuffer();
            assertEquals(0, second.position());
            assertEquals(4, second.limit());
            second.put(3, (byte) 9);
            assertEquals(9, buffer.getByte(3));
            assertEquals(1, first.position());
            assertEquals(3, first.limit());
            assertEquals(2, storage.position());
            assertEquals(6, storage.limit());
        }
    }

    @ParameterizedTest(name = "separateViews={0}")
    @ValueSource(booleans = {false, true})
    void opaqueBufferCopiesPreserveOverlapsInBothDirections(boolean separateViews) {
        byte[] original = {1, 2, 3, 4, 5, 6};
        byte[] data = original.clone();
        KcpBuffer source = new OpaqueBuffer(data);
        KcpBuffer target = separateViews ? new OpaqueBuffer(data) : source;
        source.copyTo(0, target, 1, 5);
        assertArrayEquals(new byte[] {1, 1, 2, 3, 4, 5}, data);
        System.arraycopy(original, 0, data, 0, data.length);
        source.copyTo(1, target, 0, 5);
        assertArrayEquals(new byte[] {2, 3, 4, 5, 6, 6}, data);
        source.copyTo(0, target, 0, 6);
        assertArrayEquals(new byte[] {2, 3, 4, 5, 6, 6}, data);
    }

    @Test
    void nioCopiesToOpaqueTargetsPreserveAliasedBytes() {
        byte[] data = {1, 2, 3, 4, 5, 6};
        KcpBuffer source = NioKcpBuffer.wrap(data);
        KcpBuffer target = new OpaqueBuffer(data);
        source.copyTo(0, target, 1, 5);
        assertArrayEquals(new byte[] {1, 1, 2, 3, 4, 5}, data);
        source.copyTo(1, target, 0, 5);
        assertArrayEquals(new byte[] {1, 2, 3, 4, 5, 5}, data);
    }

    @Test
    void invalidMultiByteWritesLeaveStorageUnchanged() {
        byte[] original = {9, 8, 7, 6, 5, 4, 3, 2};
        for (ByteBuffer storage : new ByteBuffer[] {ByteBuffer.allocate(8), ByteBuffer.allocateDirect(8)}) {
            storage.put(original);
            storage.position(2).limit(6);
            KcpBuffer view = NioKcpBuffer.wrap(storage);
            for (int width : new int[] {2, 4}) {
                for (int index : new int[] {-1, 1, 2, 3, 4, Integer.MAX_VALUE - 1, Integer.MAX_VALUE}) {
                    if (index >= 0 && index <= view.capacity() - width) {
                        continue;
                    }
                    assertThrows(IndexOutOfBoundsException.class, () -> {
                        if (width == 2) {
                            view.setShortLE(index, 0x1234);
                        } else {
                            view.setIntLE(index, 0x12345678);
                        }
                    });
                    byte[] actual = new byte[storage.capacity()];
                    ByteBuffer snapshot = storage.duplicate();
                    snapshot.clear();
                    snapshot.get(actual);
                    assertArrayEquals(original, actual);
                    assertEquals(2, storage.position());
                    assertEquals(6, storage.limit());
                }
            }
        }
    }

    @Test
    void multiByteAccessRejectsInvalidReadsAndAcceptsLastValidIndices() {
        for (ByteBuffer storage : new ByteBuffer[] {ByteBuffer.allocate(8), ByteBuffer.allocateDirect(8)}) {
            storage.position(2).limit(6);
            KcpBuffer view = NioKcpBuffer.wrap(storage);
            for (int index : new int[] {-1, 3, 4, Integer.MAX_VALUE - 1, Integer.MAX_VALUE}) {
                assertThrows(IndexOutOfBoundsException.class, () -> view.getUnsignedShortLE(index));
            }
            for (int index : new int[] {-1, 1, 2, 3, 4, Integer.MAX_VALUE - 1, Integer.MAX_VALUE}) {
                assertThrows(IndexOutOfBoundsException.class, () -> view.getIntLE(index));
            }
            view.setShortLE(2, 0xfedc);
            assertEquals(0xfedc, view.getUnsignedShortLE(2));
            view.setIntLE(0, 0x89abcdef);
            assertEquals(0x89abcdef, view.getIntLE(0));
            assertArrayEquals(new byte[] {(byte) 0xef, (byte) 0xcd, (byte) 0xab, (byte) 0x89}, bytes(view));
            assertEquals(2, storage.position());
            assertEquals(6, storage.limit());
        }
    }

    private static final class OpaqueBuffer implements KcpBuffer {
        final byte[] data;

        OpaqueBuffer(byte[] data) {
            this.data = data;
        }

        @Override
        public int capacity() {
            return data.length;
        }

        @Override
        public byte getByte(int index) {
            return data[index];
        }

        @Override
        public void setByte(int index, byte value) {
            data[index] = value;
        }
    }
}
