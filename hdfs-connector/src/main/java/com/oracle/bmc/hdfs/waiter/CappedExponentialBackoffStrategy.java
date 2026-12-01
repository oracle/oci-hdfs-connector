/**
 * Copyright (c) 2026, Oracle and/or its affiliates. All rights reserved.
 * This software is dual-licensed to you under the Universal Permissive License (UPL) 1.0 as shown at https://oss.oracle.com/licenses/upl
 * or Apache License 2.0 as shown at http://www.apache.org/licenses/LICENSE-2.0. You may choose either license.
 */
package com.oracle.bmc.hdfs.waiter;

import com.oracle.bmc.waiter.DelayStrategy;
import com.oracle.bmc.waiter.WaiterConfiguration.WaitContext;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.LongUnaryOperator;

/** Request backoff that grows from one second without resetting during sustained throttling. */
public final class CappedExponentialBackoffStrategy implements DelayStrategy {
    private static final long INITIAL_DELAY_MILLIS = 1000L;
    private final long maximumDelayMillis;
    private final long jitterMillis;
    private final LongUnaryOperator jitterSource;

    public CappedExponentialBackoffStrategy(long maximumDelayMillis, long jitterMillis) {
        this(maximumDelayMillis, jitterMillis,
                bound -> ThreadLocalRandom.current().nextLong(-bound, bound));
    }

    // Deterministic jitter injection for tests.
    CappedExponentialBackoffStrategy(long maximumDelayMillis,
            long jitterMillis, LongUnaryOperator jitterSource) {
        if (maximumDelayMillis <= 0) {
            throw new IllegalArgumentException("Maximum retry delay must be positive");
        }
        this.maximumDelayMillis = maximumDelayMillis;
        this.jitterMillis = Math.max(0, jitterMillis);
        this.jitterSource = jitterSource;
    }

    @Override
    public long nextDelay(WaitContext context) {
        // The SDK increments attempts before sleeping: attempt 1 is the first retry.
        int exponent = context.getAttemptsMade() <= 1 ? 0 : context.getAttemptsMade() - 1;
        long delay = exponent >= 63 || INITIAL_DELAY_MILLIS > (maximumDelayMillis >> exponent)
                ? maximumDelayMillis : INITIAL_DELAY_MILLIS << exponent;
        if (jitterMillis == 0) {
            return delay;
        }
        long jitter = jitterSource.applyAsLong(jitterMillis);
        // Clamp without overflowing for large configured jitter values.
        return jitter >= 0
                ? delay + Math.min(jitter, maximumDelayMillis - delay)
                : Math.max(0, delay + jitter);
    }
}
