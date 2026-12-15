package com.takwolf.kcp;

/**
 * Indexed byte storage, independent of reader/writer indices and byte order.
 * A Netty adapter can implement this interface without exposing Netty to the core.
 * Callers must provide valid ranges; implementations must reject invalid accesses.
 * Multi-byte writes must reject out-of-bounds ranges before modifying storage.
 */
public interface KcpBuffer {
    /**
     * Reports the extent of this logical view, which may be smaller than its backing storage.
     *
     * @return the number of bytes addressable through this view
     */
    int capacity();

    /**
     * Returns whether this buffer exposes an accessible backing array.
     * Read-only implementations must return false to prevent writable array access.
     *
     * @return whether array and arrayOffset are available
     */
    default boolean hasArray() {
        return false;
    }

    /**
     * Returns the shared backing array without copying when {@link #hasArray()} is true.
     * Logical index i corresponds to {@code array()[arrayOffset() + i]}; only capacity()
     * bytes from arrayOffset() belong to this view. Access does not transfer ownership
     * or extend the lifetime of borrowed storage.
     *
     * @return the shared backing array
     * @throws UnsupportedOperationException if the backing array is not accessible
     */
    default byte[] array() {
        throw new UnsupportedOperationException("Buffer has no accessible backing array");
    }

    /**
     * Returns the backing-array offset corresponding to logical index zero.
     *
     * @return this view's origin within its accessible backing array
     * @throws UnsupportedOperationException if the backing array is not accessible
     */
    default int arrayOffset() {
        throw new UnsupportedOperationException("Buffer has no accessible backing array");
    }

    /**
     * Reads one signed byte without changing any buffer indices.
     *
     * @param index byte index within this view
     * @return the signed byte value
     * @throws IndexOutOfBoundsException if index is outside this view
     */
    byte getByte(int index);

    /**
     * Writes one byte without changing any buffer indices.
     *
     * @param index byte index within this view
     * @param value byte value to write
     * @throws IndexOutOfBoundsException if index is outside this view
     * @throws UnsupportedOperationException if this buffer is read-only
     */
    void setByte(int index, byte value);

    /**
     * Reads one unsigned byte without changing any buffer indices.
     *
     * @param index byte index within this view
     * @return value from 0 through 255
     * @throws IndexOutOfBoundsException if index is outside this view
     */
    default int getUnsignedByte(int index) {
        return getByte(index) & 0xff;
    }

    /**
     * Reads an unsigned 16-bit little-endian value, independent of storage byte order.
     *
     * @param index first of two bytes within this view
     * @return value from 0 through 65535
     * @throws IndexOutOfBoundsException if the complete two-byte range is invalid
     */
    default int getUnsignedShortLE(int index) {
        checkRange(index, 2, capacity());
        return getUnsignedByte(index) | getUnsignedByte(index + 1) << 8;
    }

    /**
     * Reads a 32-bit little-endian value, independent of storage byte order.
     *
     * @param index first of four bytes within this view
     * @return the 32-bit value as int bits
     * @throws IndexOutOfBoundsException if the complete four-byte range is invalid
     */
    default int getIntLE(int index) {
        checkRange(index, 4, capacity());
        return getUnsignedByte(index) | getUnsignedByte(index + 1) << 8 | getUnsignedByte(index + 2) << 16 | getUnsignedByte(index + 3) << 24;
    }

    /**
     * Writes the low 16 bits in little-endian order, independent of storage byte order.
     * An invalid complete range is rejected before any byte is changed.
     *
     * @param index first of two bytes within this view
     * @param value value whose low 16 bits are written
     * @throws IndexOutOfBoundsException if the complete two-byte range is invalid
     * @throws UnsupportedOperationException if this buffer is read-only
     */
    default void setShortLE(int index, int value) {
        checkRange(index, 2, capacity());
        setByte(index, (byte) value);
        setByte(index + 1, (byte) (value >>> 8));
    }

    /**
     * Writes 32 bits in little-endian order, independent of storage byte order.
     * An invalid complete range is rejected before any byte is changed.
     *
     * @param index first of four bytes within this view
     * @param value 32-bit value to write
     * @throws IndexOutOfBoundsException if the complete four-byte range is invalid
     * @throws UnsupportedOperationException if this buffer is read-only
     */
    default void setIntLE(int index, int value) {
        checkRange(index, 4, capacity());
        setByte(index, (byte) value);
        setByte(index + 1, (byte) (value >>> 8));
        setByte(index + 2, (byte) (value >>> 16));
        setByte(index + 3, (byte) (value >>> 24));
    }

    /**
     * Copies bytes without changing indices, with memmove semantics for overlapping storage.
     * Both logical ranges are checked before writing. Empty copies perform no writes.
     *
     * @param index first source byte index
     * @param destination borrowed destination buffer
     * @param destinationIndex first destination byte index
     * @param length nonnegative number of bytes to copy
     * @throws IndexOutOfBoundsException if either logical range is invalid
     * @throws UnsupportedOperationException if a nonempty copy targets read-only storage
     */
    default void copyTo(int index, KcpBuffer destination, int destinationIndex, int length) {
        checkRange(index, length, capacity());
        checkRange(destinationIndex, length, destination.capacity());
        if (length == 0) {
            return;
        }
        if (destination.hasArray()) {
            if (hasArray()) {
                System.arraycopy(array(), arrayOffset() + index, destination.array(), destination.arrayOffset() + destinationIndex, length);
            } else {
                copyTo(index, destination.array(), destination.arrayOffset() + destinationIndex, length);
            }
            return;
        }
        if (this == destination) {
            if (destinationIndex > index && destinationIndex - index < length) {
                for (int i = length - 1; i >= 0; i--) {
                    destination.setByte(destinationIndex + i, getByte(index + i));
                }
            } else {
                for (int i = 0; i < length; i++) {
                    destination.setByte(destinationIndex + i, getByte(index + i));
                }
            }
            return;
        }
        // Different opaque views can alias even when their object identities differ.
        byte[] copy = new byte[length];
        for (int i = 0; i < length; i++) {
            copy[i] = getByte(index + i);
        }
        for (int i = 0; i < length; i++) {
            destination.setByte(destinationIndex + i, copy[i]);
        }
    }

    /**
     * Copies bytes into an array, with memmove semantics if it aliases this buffer.
     * Both ranges are checked before writing. Empty copies perform no writes.
     *
     * @param index first source byte index
     * @param destination borrowed destination array
     * @param destinationIndex first destination array index
     * @param length nonnegative number of bytes to copy
     * @throws IndexOutOfBoundsException if either range is invalid
     */
    default void copyTo(int index, byte[] destination, int destinationIndex, int length) {
        checkRange(index, length, capacity());
        checkRange(destinationIndex, length, destination.length);
        if (length == 0) {
            return;
        }
        if (hasArray()) {
            System.arraycopy(array(), arrayOffset() + index, destination, destinationIndex, length);
            return;
        }
        // A hidden backing array may be the destination, including for read-only views.
        byte[] copy = new byte[length];
        for (int i = 0; i < length; i++) {
            copy[i] = getByte(index + i);
        }
        System.arraycopy(copy, 0, destination, destinationIndex, length);
    }

    /**
     * Checks a byte range without overflowing index-plus-length arithmetic.
     * An empty range at capacity is valid.
     *
     * @param index first byte index
     * @param length nonnegative byte count
     * @param capacity capacity against which the range is checked; must be nonnegative
     * @throws IndexOutOfBoundsException if the range does not fit
     */
    static void checkRange(int index, int length, int capacity) {
        if (index < 0 || length < 0 || index > capacity - length) {
            throw new IndexOutOfBoundsException("index=" + index + ", length=" + length + ", capacity=" + capacity);
        }
    }
}
