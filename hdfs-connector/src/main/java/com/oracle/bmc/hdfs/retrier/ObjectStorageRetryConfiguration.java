/**
 * Copyright (c) 2026, Oracle and/or its affiliates. All rights reserved.
 * This software is dual-licensed to you under the Universal Permissive License (UPL) 1.0 as shown at https://oss.oracle.com/licenses/upl
 * or Apache License 2.0 as shown at http://www.apache.org/licenses/LICENSE-2.0. You may choose either license.
 */
package com.oracle.bmc.hdfs.retrier;

import com.oracle.bmc.hdfs.BmcProperties;
import com.oracle.bmc.hdfs.store.BmcPropertyAccessor;
import com.oracle.bmc.hdfs.waiter.CappedExponentialBackoffStrategy;
import com.oracle.bmc.hdfs.waiter.ResettingExponentialBackoffStrategy;
import com.oracle.bmc.retrier.DefaultRetryCondition;
import com.oracle.bmc.retrier.RetryCondition;
import com.oracle.bmc.retrier.RetryConfiguration;
import com.oracle.bmc.retrier.RetryOnOpenCircuitBreakerDefaultRetryCondition;
import com.oracle.bmc.waiter.DelayStrategy;
import com.oracle.bmc.waiter.ExponentialBackoffDelayStrategy;
import com.oracle.bmc.waiter.MaxTimeTerminationStrategy;
import java.time.Duration;
import java.util.Objects;

/** Keeps client defaults and per-request overrides consistent when recovery is explicitly enabled. */
public final class ObjectStorageRetryConfiguration {
    private ObjectStorageRetryConfiguration() {}

    public static RetryConfiguration forClient(BmcPropertyAccessor properties) {
        return create(properties, true);
    }

    public static RetryConfiguration forRequests(BmcPropertyAccessor properties) {
        return create(properties, false);
    }

    private static RetryConfiguration create(BmcPropertyAccessor properties, boolean clientLevel) {
        Objects.requireNonNull(properties, "properties");
        long timeout = properties.asLong().get(BmcProperties.RETRY_TIMEOUT_IN_SECONDS);
        long threshold = properties.asLong().get(BmcProperties.RETRY_TIMEOUT_RESET_THRESHOLD_IN_SECONDS);
        boolean capped = Boolean.TRUE.equals(properties.asBoolean().get(BmcProperties.RETRY_BACKOFF_CAPPED));
        boolean retryOpenCircuit = Boolean.TRUE.equals(
                properties.asBoolean().get(BmcProperties.RETRY_CIRCUIT_BREAKER_OPEN_ENABLED));
        if ((capped || retryOpenCircuit) && timeout <= 0) {
            throw new IllegalArgumentException("Request retry timeout must be positive when recovery is enabled");
        }

        DelayStrategy delay;
        if (capped) {
            delay = new CappedExponentialBackoffStrategy(
                    Duration.ofSeconds(threshold <= 0 ? timeout : threshold).toMillis(),
                    properties.asLong().get(BmcProperties.RETRY_JITTER_IN_MILLIS));
        } else if (threshold <= 0) {
            delay = new ExponentialBackoffDelayStrategy(Duration.ofSeconds(timeout).toMillis());
        } else {
            // Preserve the legacy client jitter and legacy per-request no-jitter behavior.
            delay = new ResettingExponentialBackoffStrategy(threshold,
                    clientLevel ? properties.asLong().get(BmcProperties.RETRY_JITTER_IN_MILLIS) : 0);
        }

        RetryCondition condition = retryOpenCircuit
                ? new RetryOnOpenCircuitBreakerDefaultRetryCondition()
                : clientLevel ? new DefaultRetryCondition()
                        : RetryConfiguration.SDK_DEFAULT_RETRY_CONFIGURATION.getRetryCondition();
        return RetryConfiguration.builder()
                .terminationStrategy(MaxTimeTerminationStrategy.ofSeconds(timeout))
                .delayStrategy(delay)
                .retryCondition(condition)
                .build();
    }
}
