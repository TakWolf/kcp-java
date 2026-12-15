package com.takwolf.netty.kcp;

import com.takwolf.kcp.KcpBuffer;
import io.netty.buffer.*;
import org.jspecify.annotations.NullMarked;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.ReadOnlyBufferException;

import static org.junit.jupiter.api.Assertions.*;

@NullMarked
class NettyKcpBufferTests {
    private enum StorageKind {
        HEAP,
        DIRECT,
        COMPOSITE;

        ByteBuf allocate(int capacity) {
            return switch (this) {
                case HEAP -> Unpooled.buffer(capacity, capacity).writeZero(capacity);
                case DIRECT -> PooledByteBufAllocator.DEFAULT.directBuffer(capacity, capacity).writeZero(capacity);
                case COMPOSITE -> {
                    CompositeByteBuf storage = Unpooled.compositeBuffer();
                    storage.addComponents(
                            true,
                            Unpooled.buffer(3, 3).writeZero(3),
                            Unpooled.buffer(capacity - 3, capacity - 3).writeZero(capacity - 3)
                    );
                    yield storage;
                }
            };
        }
    }

    private static byte[] bytes(ByteBuf storage) {
        byte[] result = new byte[storage.capacity()];
        storage.getBytes(0, result);
        return result;
    }

    @Test
    void readableAndExplicitSlicesPreserveIndicesAndShareStorage() {
        byte[] data = new byte[12];
        ByteBuf storage = Unpooled.wrappedBuffer(data);
        try {
            storage.setIndex(2, 10);
            ByteBuf slice = storage.slice(2, 8).setIndex(3, 6);
            NettyKcpBuffer view = NettyKcpBuffer.wrap(slice);
            assertEquals(3, view.capacity());
            assertTrue(view.hasArray());
            assertSame(data, view.array());
            assertEquals(5, view.arrayOffset());
            view.setByte(1, (byte) 42);
            assertEquals(42, data[6]);
            data[7] = 99;
            assertEquals(99, view.getByte(2));
            assertEquals(3, slice.readerIndex());
            assertEquals(6, slice.writerIndex());
            slice.setIndex(0, 8);
            assertEquals(3, view.capacity());
            assertEquals(42, view.getByte(1));
            assertThrows(IndexOutOfBoundsException.class, () -> view.getByte(3));
            NettyKcpBuffer writable = NettyKcpBuffer.wrap(storage, 8, 4);
            writable.setIntLE(0, 0x04030201);
            assertEquals(0x04030201, storage.getIntLE(8));
            assertThrows(IndexOutOfBoundsException.class, () -> writable.setByte(4, (byte) 9));
            assertThrows(IndexOutOfBoundsException.class, () -> NettyKcpBuffer.wrap(storage, -1, 1));
            assertThrows(IllegalArgumentException.class, () -> NettyKcpBuffer.wrap(storage, 0, -1));
            assertThrows(IndexOutOfBoundsException.class, () -> NettyKcpBuffer.wrap(storage, 11, 2));
            assertThrows(IndexOutOfBoundsException.class, () -> NettyKcpBuffer.wrap(storage, Integer.MAX_VALUE, 1));
            assertThrows(IndexOutOfBoundsException.class, () -> NettyKcpBuffer.wrap(storage, 1, Integer.MAX_VALUE));
            assertEquals(0, NettyKcpBuffer.wrap(storage, 12, 0).capacity());
            assertEquals(2, storage.readerIndex());
            assertEquals(10, storage.writerIndex());
            assertEquals(1, storage.refCnt());
        } finally {
            storage.release();
        }
    }

    @ParameterizedTest
    @EnumSource(StorageKind.class)
    void littleEndianAccessChecksCompleteRangesBeforeWriting(StorageKind kind) {
        ByteBuf storage = kind.allocate(8);
        try {
            storage.setIndex(1, 7);
            KcpBuffer view = NettyKcpBuffer.wrap(storage);
            view.setIntLE(0, 0x89abcdef);
            view.setShortLE(4, 0x7654);
            assertEquals(0x89abcdef, view.getIntLE(0));
            assertEquals(0x7654, view.getUnsignedShortLE(4));
            assertArrayEquals(new byte[] {0, (byte) 0xef, (byte) 0xcd, (byte) 0xab, (byte) 0x89, 0x54, 0x76, 0}, bytes(storage));
            byte[] expected = bytes(storage);
            for (int index : new int[] {-1, 5, Integer.MAX_VALUE}) {
                assertThrows(IndexOutOfBoundsException.class, () -> view.setShortLE(index, 0x1234));
                assertThrows(IndexOutOfBoundsException.class, () -> view.getUnsignedShortLE(index));
                assertArrayEquals(expected, bytes(storage));
            }
            for (int index : new int[] {-1, 3, Integer.MAX_VALUE}) {
                assertThrows(IndexOutOfBoundsException.class, () -> view.setIntLE(index, 0x12345678));
                assertThrows(IndexOutOfBoundsException.class, () -> view.getIntLE(index));
                assertArrayEquals(expected, bytes(storage));
            }
            assertEquals(1, storage.readerIndex());
            assertEquals(7, storage.writerIndex());
        } finally {
            storage.release();
        }
    }

    @ParameterizedTest
    @CsvSource({
            "HEAP, DIRECT",
            "DIRECT, HEAP",
            "HEAP, COMPOSITE",
            "COMPOSITE, HEAP",
            "DIRECT, COMPOSITE",
            "COMPOSITE, DIRECT",
            "DIRECT, DIRECT",
    })
    void bufferCopiesRespectLogicalRangesAndIndices(StorageKind sourceKind, StorageKind targetKind) {
        ByteBuf sourceStorage = sourceKind.allocate(12);
        ByteBuf targetStorage = targetKind.allocate(12);
        try {
            sourceStorage.setBytes(0, new byte[] {0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11});
            targetStorage.setBytes(0, new byte[] {9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9});
            sourceStorage.setIndex(2, 8);
            targetStorage.setIndex(3, 10);
            KcpBuffer source = NettyKcpBuffer.wrap(sourceStorage);
            KcpBuffer target = NettyKcpBuffer.wrap(targetStorage);
            byte[] expected = bytes(targetStorage);
            int[][] invalidRanges = {
                    {-1, 0, 1},
                    {5, 0, 2},
                    {0, -1, 1},
                    {0, 6, 2},
                    {Integer.MAX_VALUE, 0, 1},
                    {0, Integer.MAX_VALUE, 1},
                    {0, 0, -1},
            };
            for (int[] range : invalidRanges) {
                assertThrows(IndexOutOfBoundsException.class, () -> source.copyTo(range[0], target, range[1], range[2]));
                assertArrayEquals(expected, bytes(targetStorage));
            }
            source.copyTo(6, target, 7, 0);
            source.copyTo(1, target, 2, 3);
            assertArrayEquals(new byte[] {9, 9, 9, 9, 9, 3, 4, 5, 9, 9, 9, 9}, bytes(targetStorage));
            assertEquals(2, sourceStorage.readerIndex());
            assertEquals(8, sourceStorage.writerIndex());
            assertEquals(3, targetStorage.readerIndex());
            assertEquals(10, targetStorage.writerIndex());
        } finally {
            targetStorage.release();
            sourceStorage.release();
        }
    }

    @ParameterizedTest
    @EnumSource(StorageKind.class)
    void arrayCopiesValidateBothRangesWithoutChangingIndices(StorageKind kind) {
        ByteBuf storage = kind.allocate(8);
        try {
            storage.setBytes(0, new byte[] {1, 2, 3, 4, 5, 6, 7, 8});
            storage.setIndex(2, 7);
            KcpBuffer source = NettyKcpBuffer.wrap(storage.asReadOnly());
            byte[] target = {9, 9, 9, 9, 9, 9};
            int[][] invalidRanges = {
                    {-1, 0, 1},
                    {4, 0, 2},
                    {0, -1, 1},
                    {0, 5, 2},
                    {Integer.MAX_VALUE, 0, 1},
                    {0, Integer.MAX_VALUE, 1},
                    {0, 0, -1},
            };
            for (int[] range : invalidRanges) {
                assertThrows(IndexOutOfBoundsException.class, () -> source.copyTo(range[0], target, range[1], range[2]));
                assertArrayEquals(new byte[] {9, 9, 9, 9, 9, 9}, target);
            }
            source.copyTo(5, target, 6, 0);
            source.copyTo(1, target, 2, 3);
            assertArrayEquals(new byte[] {9, 9, 4, 5, 6, 9}, target);
            assertEquals(2, storage.readerIndex());
            assertEquals(7, storage.writerIndex());
        } finally {
            storage.release();
        }
    }

    @ParameterizedTest
    @CsvSource({
            "HEAP, false",
            "HEAP, true",
            "DIRECT, false",
            "DIRECT, true",
            "COMPOSITE, false",
            "COMPOSITE, true",
    })
    void overlappingViewsPreserveBytesInBothDirections(StorageKind kind, boolean readOnly) {
        ByteBuf storage = kind.allocate(6);
        byte[] original = {1, 2, 3, 4, 5, 6};
        try {
            storage.setBytes(0, original);
            KcpBuffer source = NettyKcpBuffer.wrap(readOnly ? storage.asReadOnly() : storage);
            source.copyTo(0, NettyKcpBuffer.wrap(storage, 1, 5), 0, 5);
            assertArrayEquals(new byte[] {1, 1, 2, 3, 4, 5}, bytes(storage));
            storage.setBytes(0, original);
            source.copyTo(1, NettyKcpBuffer.wrap(storage, 0, 5), 0, 5);
            assertArrayEquals(new byte[] {2, 3, 4, 5, 6, 6}, bytes(storage));
        } finally {
            storage.release();
        }
    }

    @ParameterizedTest
    @EnumSource(StorageKind.class)
    void selfCopiesPreserveBytesInBothDirections(StorageKind kind) {
        ByteBuf storage = kind.allocate(6);
        byte[] original = {1, 2, 3, 4, 5, 6};
        try {
            KcpBuffer view = NettyKcpBuffer.wrap(storage);
            storage.setBytes(0, original);
            view.copyTo(0, view, 1, 5);
            assertArrayEquals(new byte[] {1, 1, 2, 3, 4, 5}, bytes(storage));
            storage.setBytes(0, original);
            view.copyTo(1, view, 0, 5);
            assertArrayEquals(new byte[] {2, 3, 4, 5, 6, 6}, bytes(storage));
        } finally {
            storage.release();
        }
    }

    @ParameterizedTest
    @CsvSource({
            "false, false",
            "false, true",
            "true, false",
            "true, true",
    })
    void arrayCopiesPreserveAliasesHiddenByReadOnlyOrCompositeViews(boolean composite, boolean readOnly) {
        byte[] data = {1, 2, 3, 4, 5, 6, 7, 8};
        ByteBuf storage;
        if (composite) {
            storage = Unpooled.compositeBuffer().addComponents(true, Unpooled.wrappedBuffer(data, 0, 3), Unpooled.wrappedBuffer(data, 3, 5));
        } else {
            storage = Unpooled.wrappedBuffer(data);
        }
        try {
            KcpBuffer source = NettyKcpBuffer.wrap(readOnly ? storage.asReadOnly() : storage, 1, 6);
            source.copyTo(0, data, 2, 5);
            assertArrayEquals(new byte[] {1, 2, 2, 3, 4, 5, 6, 8}, data);
            storage.setBytes(0, new byte[] {1, 2, 3, 4, 5, 6, 7, 8});
            source.copyTo(1, data, 0, 5);
            assertArrayEquals(new byte[] {3, 4, 5, 6, 7, 6, 7, 8}, data);
        } finally {
            storage.release();
        }
    }

    @ParameterizedTest
    @EnumSource(StorageKind.class)
    void borrowedDuplicatesPreserveReadOnlyStatusAndIndependentIndices(StorageKind kind) {
        ByteBuf storage = kind.allocate(8);
        try {
            storage.setIndex(2, 6);
            NettyKcpBuffer view = NettyKcpBuffer.wrap(storage);
            ByteBuf first = view.asByteBuf().setIndex(1, 3);
            ByteBuf second = view.asByteBuf();
            assertEquals(0, second.readerIndex());
            assertEquals(4, second.writerIndex());
            second.setIntLE(0, 0x04030201);
            assertEquals(0x04030201, view.getIntLE(0));
            assertEquals(4, first.getUnsignedByte(3));
            assertEquals(1, first.readerIndex());
            assertEquals(3, first.writerIndex());
            NettyKcpBuffer readOnly = NettyKcpBuffer.wrap(storage.asReadOnly());
            assertTrue(readOnly.asByteBuf().isReadOnly());
            assertFalse(readOnly.hasArray());
            assertThrows(UnsupportedOperationException.class, readOnly::array);
            assertThrows(UnsupportedOperationException.class, readOnly::arrayOffset);
            assertThrows(ReadOnlyBufferException.class, () -> readOnly.setByte(0, (byte) 9));
            assertThrows(ReadOnlyBufferException.class, () -> readOnly.setShortLE(0, 0x1234));
            assertThrows(ReadOnlyBufferException.class, () -> readOnly.setIntLE(0, 0x12345678));
            byte[] expected = bytes(storage);
            assertThrows(ReadOnlyBufferException.class, () -> view.copyTo(0, readOnly, 0, 4));
            assertThrows(ReadOnlyBufferException.class, () -> readOnly.copyTo(0, readOnly, 0, 4));
            view.copyTo(4, readOnly, 4, 0);
            readOnly.copyTo(4, readOnly, 4, 0);
            assertArrayEquals(expected, bytes(storage));
            assertEquals(2, storage.readerIndex());
            assertEquals(6, storage.writerIndex());
            assertEquals(1, storage.refCnt());
        } finally {
            storage.release();
        }
    }

    @Test
    void heapCopiesToReadOnlyDirectStorageRejectWritesAndAllowEmptyRanges() {
        ByteBuf sourceStorage = Unpooled.wrappedBuffer(new byte[] {1, 2, 3, 4});
        ByteBuf targetStorage = Unpooled.directBuffer(4, 4).writeZero(4);
        try {
            KcpBuffer source = NettyKcpBuffer.wrap(sourceStorage);
            KcpBuffer target = NettyKcpBuffer.wrap(targetStorage.asReadOnly());
            assertThrows(ReadOnlyBufferException.class, () -> source.copyTo(0, target, 0, 4));
            source.copyTo(4, target, 4, 0);
            assertArrayEquals(new byte[4], bytes(targetStorage));
        } finally {
            targetStorage.release();
            sourceStorage.release();
        }
    }

    @ParameterizedTest(name = "preferDirect={0}")
    @ValueSource(booleans = {false, true})
    void allocatorOwnsOneReferenceAndExposesWritableCapacity(boolean preferDirect) {
        NettyKcpBufferAllocator allocator = new NettyKcpBufferAllocator(preferDirect ? PooledByteBufAllocator.DEFAULT : new UnpooledByteBufAllocator(false));
        NettyKcpBuffer allocation = (NettyKcpBuffer) allocator.allocate(16);
        ByteBuf borrowed = allocation.asByteBuf();
        try {
            assertEquals(1, borrowed.refCnt());
            assertEquals(16, allocation.capacity());
            assertEquals(16, borrowed.readableBytes());
            allocation.setIntLE(12, 0x04030201);
            assertEquals(0x04030201, borrowed.getIntLE(12));
            borrowed.setIndex(12, 12);
            ByteBuf duplicate = allocation.asByteBuf();
            assertEquals(0, duplicate.readerIndex());
            assertEquals(16, duplicate.writerIndex());
        } finally {
            allocator.release(allocation);
        }
        assertEquals(0, borrowed.refCnt());
    }
}
