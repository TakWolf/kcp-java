package com.takwolf.kcp;

/**
 * Allocates and releases writable, exclusively owned storage. The core releases
 * each allocation through the same allocator; borrowed buffers are never released.
 */
public interface KcpBufferAllocator {
    /**
     * Heap storage is reclaimed by the JVM and needs no explicit deallocation.
     */
    KcpBufferAllocator HEAP = new KcpBufferAllocator() {
        @Override
        public KcpBuffer allocate(int capacity) {
            return NioKcpBuffer.allocate(capacity);
        }

        @Override
        public void release(KcpBuffer buffer) {
            // Nothing to deallocate for this allocator's heap storage.
        }
    };

    /**
     * Returns writable storage of at least the requested capacity, without sharing
     * another live allocation's bytes. Contents are unspecified. Ownership transfers to
     * the caller until exactly one release through this allocator.
     *
     * @param capacity minimum number of bytes, including zero
     * @return exclusively owned writable storage
     * @throws IllegalArgumentException if capacity is negative
     */
    KcpBuffer allocate(int capacity);

    /**
     * Releases storage returned by this allocator. Implementations must not throw.
     * A reference-counted adapter should release its owned reference here.
     * Do not pass borrowed buffers or release the same allocation twice.
     *
     * @param buffer an unreleased allocation from this allocator
     */
    void release(KcpBuffer buffer);
}
