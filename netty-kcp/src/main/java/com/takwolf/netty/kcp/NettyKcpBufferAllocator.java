package com.takwolf.netty.kcp;

import com.takwolf.kcp.KcpBuffer;
import com.takwolf.kcp.KcpBufferAllocator;
import io.netty.buffer.ByteBufAllocator;

import java.util.Objects;

/**
 * Allocates one owned ByteBuf reference per allocation and releases it for KCP.
 * Buffer wrappers themselves do not retain or release borrowed references.
 */
public final class NettyKcpBufferAllocator implements KcpBufferAllocator {
    private final ByteBufAllocator allocator;

    /**
     * Uses the supplied allocator for KCP-owned storage.
     *
     * @param allocator allocator used for each independent allocation
     * @throws NullPointerException if allocator is null
     */
    public NettyKcpBufferAllocator(ByteBufAllocator allocator) {
        this.allocator = Objects.requireNonNull(allocator, "allocator");
    }

    /**
     * Allocates storage of exactly the requested capacity, including its writable region.
     * One reference is transferred to KCP and must be returned through {@link #release}.
     *
     * @param capacity nonnegative storage capacity
     * @return writable storage whose logical capacity is fixed
     * @throws IllegalArgumentException if capacity is negative
     */
    @Override
    public KcpBuffer allocate(int capacity) {
        return new NettyKcpBuffer(allocator.buffer(capacity, capacity));
    }

    /**
     * Releases the owned reference of a buffer returned by this allocator.
     * Borrowed wrappers and buffers already released must not be passed here.
     *
     * @param buffer an unreleased allocation from this allocator
     */
    @Override
    public void release(KcpBuffer buffer) {
        ((NettyKcpBuffer) buffer).storage().release();
    }
}
