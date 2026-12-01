/**
 * Copyright (c) 2026, Oracle and/or its affiliates. All rights reserved.
 * This software is dual-licensed to you under the Universal Permissive License (UPL) 1.0 as shown at https://oss.oracle.com/licenses/upl
 * or Apache License 2.0 as shown at http://www.apache.org/licenses/LICENSE-2.0. You may choose either license.
 */
package com.oracle.bmc.hdfs.retrier;

import com.oracle.bmc.circuitbreaker.CallNotAllowedException;
import com.oracle.bmc.hdfs.BmcProperties;
import com.oracle.bmc.hdfs.monitoring.RetryMetricsCollector;
import com.oracle.bmc.hdfs.store.BmcPropertyAccessor;
import com.oracle.bmc.hdfs.waiter.CappedExponentialBackoffStrategy;
import com.oracle.bmc.hdfs.waiter.ResettingExponentialBackoffStrategy;
import com.oracle.bmc.model.BmcException;
import com.oracle.bmc.retrier.BmcGenericRetrier;
import com.oracle.bmc.retrier.RetryConfiguration;
import com.oracle.bmc.waiter.WaiterConfiguration.WaitContext;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hadoop.conf.Configuration;
import org.junit.Test;
import static org.junit.Assert.*;
import static org.mockito.Mockito.*;

public class ObjectStorageRetryConfigurationTest {
    private BmcPropertyAccessor properties(Configuration conf) {
        return new BmcPropertyAccessor(conf, "");
    }

    private Configuration enabled() {
        Configuration conf = new Configuration(false);
        conf.setBoolean("fs.oci.client.retry.backoff.capped", true);
        conf.setBoolean("fs.oci.client.retry.circuitbreaker.open.enabled", true);
        conf.setLong("fs.oci.client.retry.jitter.millis", 0);
        return conf;
    }

    private BmcException openCircuit() {
        return BmcException.createClientSide("Circuit is open",
                CallNotAllowedException.createCallNotAllowedException("open", false), null, null);
    }

    @Test
    public void preservesEarlierDefaults() {
        BmcPropertyAccessor properties = properties(new Configuration(false));
        assertEquals(Long.valueOf(90), properties.asLong().get(BmcProperties.RETRY_TIMEOUT_IN_SECONDS));
        assertEquals(Long.valueOf(16), properties.asLong().get(BmcProperties.RETRY_TIMEOUT_RESET_THRESHOLD_IN_SECONDS));
        assertEquals(Long.valueOf(200), properties.asLong().get(BmcProperties.RETRY_JITTER_IN_MILLIS));
        assertTrue(properties.asBoolean().get(BmcProperties.OBJECT_STORAGE_CLIENT_CIRCUIT_BREAKER_ENABLED));
        assertFalse(properties.asBoolean().get(BmcProperties.RETRY_BACKOFF_CAPPED));
        assertFalse(properties.asBoolean().get(BmcProperties.RETRY_CIRCUIT_BREAKER_OPEN_ENABLED));
        assertTrue(ObjectStorageRetryConfiguration.forClient(properties).getDelayStrategy()
                instanceof ResettingExponentialBackoffStrategy);
        RetryConfiguration requests = ObjectStorageRetryConfiguration.forRequests(properties);
        WaitContext attempt = new WaitContext(0);
        for (int i = 0; i < 5; i++) { attempt.incrementAttempts(); }
        assertEquals(1000, requests.getDelayStrategy().nextDelay(attempt));
        assertEquals(RetryConfiguration.SDK_DEFAULT_RETRY_CONFIGURATION.getRetryCondition()
                .shouldBeRetried(openCircuit()), requests.getRetryCondition().shouldBeRetried(openCircuit()));
    }

    @Test
    public void retries429ByDefaultButDoesNotTreatCircuitBreakerEnabledAsRecovery() {
        RetryConfiguration config = ObjectStorageRetryConfiguration.forClient(properties(new Configuration(false)));
        assertTrue(config.getRetryCondition().shouldBeRetried(new BmcException(429, "TooManyRequests", "", null)));
        assertFalse(config.getRetryCondition().shouldBeRetried(openCircuit()));
    }

    @Test
    public void reusesExistingPropertiesAtBothClientAndRequestLevels() {
        Configuration conf = enabled();
        conf.setLong("fs.oci.client.retry.timeout.seconds", 300);
        conf.setLong("fs.oci.client.retry.reset.threshold.seconds", 60);
        conf.setLong("fs.oci.client.retry.jitter.millis", 1000);
        for (RetryConfiguration config : new RetryConfiguration[] {
                ObjectStorageRetryConfiguration.forClient(properties(conf)),
                new RetryMetricsCollector("LIST", properties(conf)).getRetryConfiguration()}) {
            assertTrue(config.getDelayStrategy() instanceof CappedExponentialBackoffStrategy);
            long delay = config.getDelayStrategy().nextDelay(new WaitContext(0));
            assertTrue(delay >= 0 && delay < 2000);
            WaitContext cappedAttempt = new WaitContext(0);
            for (int i = 0; i < 10; i++) { cappedAttempt.incrementAttempts(); }
            delay = config.getDelayStrategy().nextDelay(cappedAttempt);
            assertTrue(delay >= 59000 && delay <= 60000);
            WaitContext clock = mock(WaitContext.class);
            when(clock.getStartTime()).thenReturn(1000L);
            when(clock.getCurrentTime()).thenReturn(300999L);
            assertFalse(config.getTerminationStrategy().shouldTerminate(clock));
            when(clock.getCurrentTime()).thenReturn(301000L);
            assertTrue(config.getTerminationStrategy().shouldTerminate(clock));
        }
    }

    @Test
    public void supportsIndependentFlagsAndBucketOverrides() {
        Configuration conf = enabled();
        conf.setBoolean("fs.oci.client.retry.backoff.capped", false);
        RetryConfiguration config = ObjectStorageRetryConfiguration.forRequests(properties(conf));
        assertTrue(config.getRetryCondition().shouldBeRetried(openCircuit()));
        assertTrue(config.getDelayStrategy() instanceof ResettingExponentialBackoffStrategy);
        conf.setBoolean("fs.oci.client.retry.backoff.capped", true);
        conf.setBoolean("fs.oci.client.retry.circuitbreaker.open.enabled.bucket.namespace", false);
        config = ObjectStorageRetryConfiguration.forClient(new BmcPropertyAccessor(conf, ".bucket.namespace"));
        assertFalse(config.getRetryCondition().shouldBeRetried(openCircuit()));
        assertTrue(config.getDelayStrategy() instanceof CappedExponentialBackoffStrategy);
    }

    @Test
    public void nonPositiveThresholdUsesTimeoutAsCap() {
        Configuration conf = enabled();
        conf.setLong("fs.oci.client.retry.reset.threshold.seconds", 0);
        conf.setLong("fs.oci.client.retry.timeout.seconds", 300);
        WaitContext cappedAttempt = new WaitContext(0);
        for (int i = 0; i < 10; i++) { cappedAttempt.incrementAttempts(); }
        assertEquals(300000, ObjectStorageRetryConfiguration.forRequests(properties(conf))
                .getDelayStrategy().nextDelay(cappedAttempt));
    }

    @Test
    public void enabledRecoveryDoesNotRetryUnrelatedServiceFailuresOrMessageMatches() {
        RetryConfiguration config = ObjectStorageRetryConfiguration.forRequests(properties(enabled()));
        for (int status : new int[] {400, 401, 403, 404}) {
            assertFalse(config.getRetryCondition().shouldBeRetried(
                    new BmcException(status, "PermanentError", "circuit breaker is open; status code: 429", null)));
        }
    }

    @Test
    public void sdkRetrierRecoversFrom429ThenOpenCircuitAndMetricsStayAccurate() {
        try (RetryMetricsCollector collector = new RetryMetricsCollector("LIST", properties(enabled()))) {
            AtomicInteger calls = new AtomicInteger();
            String result = new BmcGenericRetrier(collector.getRetryConfiguration()).execute("request", request -> {
                int attempt = calls.incrementAndGet();
                if (attempt == 1) { throw new BmcException(429, "TooManyRequests", "", null); }
                if (attempt == 2) { throw openCircuit(); }
                return "success";
            });
            assertEquals("success", result);
            assertEquals(3, calls.get());
            assertEquals(2, collector.getAttemptCount());
            assertEquals(1, collector.getRetry429Count());
        }
    }

    @Test
    public void sdkRetrierRetainsFailFastWhenOpenCircuitRecoveryIsOff() {
        AtomicInteger calls = new AtomicInteger();
        BmcException failure = openCircuit();
        BmcGenericRetrier retrier = new BmcGenericRetrier(
                ObjectStorageRetryConfiguration.forClient(properties(new Configuration(false))));
        assertSame(failure, assertThrows(BmcException.class, () -> retrier.execute("request", request -> {
            calls.incrementAndGet();
            throw failure;
        })));
        assertEquals(1, calls.get());
    }

    @Test
    public void openCircuitRecoveryStopsOnInterruption() {
        AtomicInteger calls = new AtomicInteger();
        BmcGenericRetrier retrier = new BmcGenericRetrier(ObjectStorageRetryConfiguration.forRequests(properties(enabled())));
        try {
            Thread.currentThread().interrupt();
            assertThrows(BmcException.class, () -> retrier.execute("request", request -> {
                calls.incrementAndGet();
                throw openCircuit();
            }));
            assertEquals(1, calls.get());
            assertTrue(Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    public void recoveryRejectsInvalidBudget() {
        Configuration conf = enabled();
        conf.setLong("fs.oci.client.retry.timeout.seconds", 0);
        assertThrows(IllegalArgumentException.class, () -> ObjectStorageRetryConfiguration.forRequests(properties(conf)));
        conf.setLong("fs.oci.client.retry.timeout.seconds", -1);
        assertThrows(IllegalArgumentException.class, () -> ObjectStorageRetryConfiguration.forClient(properties(conf)));
    }

    @Test
    public void contractOverlayIsExplicitAndLoadsExistingAndNewProperties() {
        Configuration conf = new Configuration(false);
        assertFalse(properties(conf).asBoolean().get(BmcProperties.RETRY_CIRCUIT_BREAKER_OPEN_ENABLED));
        conf.addResource("contract/oci-request-recovery.xml");
        assertTrue(properties(conf).asBoolean().get(BmcProperties.RETRY_BACKOFF_CAPPED));
        assertTrue(properties(conf).asBoolean().get(BmcProperties.RETRY_CIRCUIT_BREAKER_OPEN_ENABLED));
        assertEquals(Long.valueOf(300), properties(conf).asLong().get(BmcProperties.RETRY_TIMEOUT_IN_SECONDS));
    }
}
