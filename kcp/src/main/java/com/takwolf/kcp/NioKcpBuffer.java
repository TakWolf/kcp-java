package com.takwolf.kcp;

import java.nio.ByteBuffer;
import java.util.Objects;

/**
 * Absolute-index {@link KcpBuffer} adapter backed by a {@link ByteBuffer}.
 * Factory methods either allocate heap storage or borrow existing storage without
 * copying. This adapter does not own an external buffer's release lifecycle.
 */
public final class NioKcpBuffer implements KcpBuffer {
    private final ByteBuffer storage;

    private NioKcpBuffer(ByteBuffer storage) {
        this.storage = storage;
    }

    /**
     * Allocates independent writable heap storage. No explicit release is needed.
     *
     * @param capacity number of bytes, including zero
     * @return a new buffer of exactly the requested capacity
     * @throws IllegalArgumentException if capacity is negative
     */
    public static NioKcpBuffer allocate(int capacity) {
        return new NioKcpBuffer(ByteBuffer.allocate(capacity));
    }

    /**
     * Borrows the source's remaining bytes as a shared view. Logical index zero maps
     * to the source's current position; view capacity equals the source's remaining bytes.
     * Wrapping and later buffer operations do not change the source's position, limit,
     * or byte order. Read-only and direct-memory properties are preserved.
     *
     * @param storage source whose remaining region is exposed without copying
     * @return shared view with independent indices
     * @throws NullPointerException if storage is null
     */
    public static NioKcpBuffer wrap(ByteBuffer storage) {
        return new NioKcpBuffer(Objects.requireNonNull(storage, "storage").slice());
    }

    /**
     * Borrows the entire array without copying. Changes through either view are shared.
     *
     * @param storage array whose full length becomes the buffer capacity
     * @return writable shared array view
     * @throws NullPointerException if storage is null
     */
    public static NioKcpBuffer wrap(byte[] storage) {
        return new NioKcpBuffer(ByteBuffer.wrap(storage));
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
        return storage.get(index);
    }

    @Override
    public void setByte(int index, byte value) {
        storage.put(index, value);
    }

    @Override
    public void copyTo(int index, KcpBuffer destination, int destinationIndex, int length) {
        if (!(destination instanceof NioKcpBuffer)) {
            KcpBuffer.super.copyTo(index, destination, destinationIndex, length);
            return;
        }
        NioKcpBuffer target = (NioKcpBuffer) destination;
        if (storage.isDirect() || !target.storage.isDirect()) {
            KcpBuffer.super.copyTo(index, destination, destinationIndex, length);
            return;
        }
        KcpBuffer.checkRange(index, length, capacity());
        KcpBuffer.checkRange(destinationIndex, length, target.capacity());
        if (length == 0) {
            return;
        }
        // Heap and native storage cannot alias. Preserve both views' indices.
        ByteBuffer targetView = target.storage.duplicate();
        targetView.position(destinationIndex);
        if (storage.hasArray()) {
            targetView.put(storage.array(), storage.arrayOffset() + index, length);
        } else {
            // Read-only heap buffers hide their backing array.
            ByteBuffer sourceView = storage.duplicate();
            sourceView.position(index);
            sourceView.limit(index + length);
            targetView.put(sourceView);
        }
    }

    @Override
    public void copyTo(int index, byte[] destination, int destinationIndex, int length) {
        if (!storage.isDirect()) {
            KcpBuffer.super.copyTo(index, destination, destinationIndex, length);
            return;
        }
        KcpBuffer.checkRange(index, length, capacity());
        KcpBuffer.checkRange(destinationIndex, length, destination.length);
        if (length == 0) {
            return;
        }
        // Native storage cannot alias a heap array. Duplicate only to preserve indices.
        ByteBuffer source = storage.duplicate();
        source.position(index);
        source.get(destination, destinationIndex, length);
    }

    /**
     * Returns a shared view positioned at zero with its limit equal to this buffer's capacity.
     * Its position and limit are independent of this buffer and all other returned views.
     * Read-only status is preserved; byte order follows {@link ByteBuffer#duplicate()}.
     * No payload bytes are copied and no storage ownership is transferred. The view does
     * not extend the lifetime of borrowed storage.
     *
     * @return a full-capacity ByteBuffer view sharing the same bytes
     */
    public ByteBuffer asByteBuffer() {
        return storage.duplicate();
    }
}
