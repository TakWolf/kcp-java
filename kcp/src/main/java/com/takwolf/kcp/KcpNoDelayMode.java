package com.takwolf.kcp;

/**
 * Timeout behavior corresponding to KCP 2.1.1's three no-delay modes.
 * Minimum RTO values below are selected by configure and can subsequently be
 * overridden with {@link Kcp#setMinimumRto(int)}.
 */
public enum KcpNoDelayMode {
    /**
     * Upstream mode 0: a 100 ms minimum RTO and normal timeout backoff.
     */
    NORMAL,

    /**
     * Upstream mode 1: a 30 ms minimum RTO and half the segment's RTO added on timeout.
     */
    REDUCED_BACKOFF,

    /**
     * Upstream mode 2: a 30 ms minimum RTO and half the current estimated RTO added
     * on timeout. Backoff grows linearly while that estimate stays constant.
     */
    LINEAR_BACKOFF
}
