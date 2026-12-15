package com.takwolf.netty.kcp;

import com.takwolf.kcp.KcpBuffer;
import io.netty.buffer.ByteBuf;

import java.util.Objects;

/**
 * A fixed indexed view of a {@link ByteBuf}, without copying or retaining its storage.
 * Indices are relative to this view, independently of the source's reader/writer indices.
 * Read-only and direct-memory properties are preserved. The owner must keep the source
 * alive and must not resize it while this view is in use.
 */
public final class NettyKcpBuffer implements KcpBuffer {
    private final ByteBuf storage;

    NettyKcpBuffer(ByteBuf storage) {
        this.storage = storage;
    }

    /**
     * Borrows the readable region, with its first readable byte at buffer index zero.
     * The view's capacity is the source's readable byte count at the time of wrapping.
     * Wrapping does not change the source's indices or reference count.
     *
     * @param storage source whose readable region is exposed
     * @return a borrowed view with independent indices
     * @throws NullPointerException if storage is null
     */
    public static NettyKcpBuffer wrap(ByteBuf storage) {
        return new NettyKcpBuffer(Objects.requireNonNull(storage, "storage").slice());
    }

    /**
     * Borrows an explicit region of the capacity, including writable storage.
     * The region is independent of the source's current reader/writer indices.
     * Wrapping does not change the source's indices or reference count.
     *
     * @param storage source whose specified region is exposed
     * @param index first byte within the source's capacity
     * @param length number of bytes in the view
     * @return a borrowed view of exactly length bytes
     * @throws IllegalArgumentException if length is negative
     * @throws NullPointerException if storage is null
     * @throws IndexOutOfBoundsException if the region is outside the source's capacity
     */
    public static NettyKcpBuffer wrap(ByteBuf storage, int index, int length) {
        return new NettyKcpBuffer(Objects.requireNonNull(storage, "storage").slice(index, length));
    }

    @Override
    public int capacity() {
        return storage.capacity();
    }

    @Override
    public boolean hasArray() {
        return storage.hasArray();
    }

    @Override
    public byte[] array() {
        return storage.array();
    }

    @Override
    public int arrayOffset() {
        return storage.arrayOffset();
    }

    @Override
    public byte getByte(int index) {
        return storage.getByte(index);
    }

    @Override
    public void setByte(int index, byte value) {
        storage.setByte(index, value);
    }

    @Override
    public int getUnsignedShortLE(int index) {
        return storage.getUnsignedShortLE(index);
    }

    @Override
    public int getIntLE(int index) {
        return storage.getIntLE(index);
    }

    @Override
    public void setShortLE(int index, int value) {
        storage.setShortLE(index, value);
    }

    @Override
    public void setIntLE(int index, int value) {
        storage.setIntLE(index, value);
    }

    @Override
    public void copyTo(int index, KcpBuffer destination, int destinationIndex, int length) {
        if (destination instanceof NettyKcpBuffer && storage.hasArray()) {
            ByteBuf target = ((NettyKcpBuffer) destination).storage;
            if (target.isDirect() && !target.isReadOnly()) {
                // Heap arrays cannot alias direct memory. Netty validates both view ranges.
                target.setBytes(destinationIndex, storage, index, length);
                return;
            }
        }
        // Other layouts can share storage, including slices and composite components.
        KcpBuffer.super.copyTo(index, destination, destinationIndex, length);
    }

    @Override
    public void copyTo(int index, byte[] destination, int destinationIndex, int length) {
        if (!storage.isDirect()) {
            KcpBuffer.super.copyTo(index, destination, destinationIndex, length);
            return;
        }
        // Direct memory cannot alias the array; getBytes validates both ranges.
        storage.getBytes(index, destination, destinationIndex, length);
    }

    /**
     * Returns a borrowed duplicate exposing this view's entire capacity as readable.
     * Its reader index is zero and its writer index is this view's capacity. Changing
     * the duplicate's indices does not affect this view or other returned duplicates.
     * Bytes and read-only status are shared. No reference is retained; the duplicate
     * must not be released independently or used after the owner releases the storage.
     *
     * @return a full-capacity ByteBuf view with independent indices
     */
    public ByteBuf asByteBuf() {
        return storage.duplicate().setIndex(0, capacity());
    }

    ByteBuf storage() {
        return storage;
    }
}
