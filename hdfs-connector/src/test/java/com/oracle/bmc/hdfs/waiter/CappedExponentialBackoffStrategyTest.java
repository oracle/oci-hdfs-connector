/**
 * Copyright (c) 2026, Oracle and/or its affiliates. All rights reserved.
 * This software is dual-licensed to you under the Universal Permissive License (UPL) 1.0 as shown at https://oss.oracle.com/licenses/upl
 * or Apache License 2.0 as shown at http://www.apache.org/licenses/LICENSE-2.0. You may choose either license.
 */
package com.oracle.bmc.hdfs.waiter;

import com.oracle.bmc.waiter.WaiterConfiguration.WaitContext;
import org.junit.Test;
import static org.junit.Assert.*;

public class CappedExponentialBackoffStrategyTest {
    private WaitContext attempt(int number) {
        WaitContext context = new WaitContext(0);
        for (int i = 0; i < number; i++) {
            context.incrementAttempts();
        }
        return context;
    }

    @Test
    public void firstRetryUsesOneSecondThenGrowsWithoutResetting() {
        CappedExponentialBackoffStrategy strategy = new CappedExponentialBackoffStrategy(60000, 0);
        assertEquals(1000, strategy.nextDelay(attempt(1)));
        assertEquals(2000, strategy.nextDelay(attempt(2)));
        assertEquals(32000, strategy.nextDelay(attempt(6)));
        assertEquals(60000, strategy.nextDelay(attempt(7)));
        assertEquals(60000, strategy.nextDelay(attempt(100)));
    }

    @Test
    public void supportsLargerCapAndClampsBelowOneSecond() {
        CappedExponentialBackoffStrategy strategy = new CappedExponentialBackoffStrategy(300000, 0);
        assertEquals(1000, strategy.nextDelay(attempt(1)));
        assertEquals(256000, strategy.nextDelay(attempt(9)));
        assertEquals(300000, strategy.nextDelay(attempt(10)));
        assertEquals(500, new CappedExponentialBackoffStrategy(500, 0).nextDelay(attempt(1)));
    }

    @Test
    public void honorsJitterAndClampsBothBounds() {
        CappedExponentialBackoffStrategy lower = new CappedExponentialBackoffStrategy(60000, 1000,
                bound -> { assertEquals(1000, bound); return -bound; });
        CappedExponentialBackoffStrategy upper = new CappedExponentialBackoffStrategy(60000, 1000,
                bound -> bound - 1);
        assertEquals(0, lower.nextDelay(attempt(1)));
        assertEquals(1999, upper.nextDelay(attempt(1)));
        assertEquals(59000, lower.nextDelay(attempt(10)));
        assertEquals(60000, upper.nextDelay(attempt(10)));
    }

    @Test
    public void nonPositiveJitterDisablesSampling() {
        for (long jitter : new long[] {0, -1, Long.MIN_VALUE}) {
            assertEquals(1000, new CappedExponentialBackoffStrategy(60000, jitter,
                    bound -> { throw new AssertionError("Unexpected random sampling"); }).nextDelay(attempt(1)));
        }
    }

    @Test
    public void largeDelayAndJitterDoNotOverflow() {
        assertEquals(Long.MAX_VALUE, new CappedExponentialBackoffStrategy(
                Long.MAX_VALUE, 0).nextDelay(attempt(100)));
        assertEquals(60000, new CappedExponentialBackoffStrategy(60000, Long.MAX_VALUE,
                bound -> bound - 1).nextDelay(attempt(10)));
        assertEquals(0, new CappedExponentialBackoffStrategy(60000, Long.MAX_VALUE,
                bound -> -bound).nextDelay(attempt(10)));
    }

    @Test
    public void rejectsNonPositiveCap() {
        assertThrows(IllegalArgumentException.class, () -> new CappedExponentialBackoffStrategy(0, 0));
        assertThrows(IllegalArgumentException.class, () -> new CappedExponentialBackoffStrategy(-1, 0));
    }
}
