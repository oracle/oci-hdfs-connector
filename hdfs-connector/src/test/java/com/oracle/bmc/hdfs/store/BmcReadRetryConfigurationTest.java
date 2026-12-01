/**
 * Copyright (c) 2026, Oracle and/or its affiliates. All rights reserved.
 * This software is dual-licensed to you under the Universal Permissive License (UPL) 1.0 as shown at https://oss.oracle.com/licenses/upl
 * or Apache License 2.0 as shown at http://www.apache.org/licenses/LICENSE-2.0. You may choose either license.
 */
package com.oracle.bmc.hdfs.store;

import com.oracle.bmc.hdfs.BmcProperties;
import com.oracle.bmc.hdfs.monitoring.OCIMonitorPluginHandler;
import com.oracle.bmc.hdfs.monitoring.RetryMetricsCollector;
import com.oracle.bmc.model.Range;
import com.oracle.bmc.objectstorage.ObjectStorage;
import com.oracle.bmc.objectstorage.requests.GetObjectRequest;
import com.oracle.bmc.objectstorage.responses.GetObjectResponse;
import net.jodah.failsafe.Failsafe;
import net.jodah.failsafe.RetryPolicy;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSInputStream;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.StreamCapabilities;
import org.junit.Test;
import org.mockito.ArgumentCaptor;

import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Field;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static com.oracle.bmc.hdfs.BmcConstants.*;
import static org.junit.Assert.*;
import static org.mockito.Mockito.*;

public class BmcReadRetryConfigurationTest {
    private final ObjectStorage objectStorage = mock(ObjectStorage.class);
    private final FileSystem.Statistics statistics = new FileSystem.Statistics("oci");
    private final Path path = new Path("oci://bucket@namespace/test");
    private final FileStatus status = new FileStatus(100, false, 1, 8, 0, path);

    private BmcPropertyAccessor properties(Configuration conf) {
        return new BmcPropertyAccessor(conf, ".bucket.namespace");
    }

    private BmcDirectFSInputStream stream(Configuration conf) {
        BmcPropertyAccessor properties = properties(conf);
        return new BmcDirectFSInputStream(objectStorage, status,
                () -> GetObjectRequest.builder().namespaceName("namespace").bucketName("bucket").objectName("test"),
                properties.asInteger().get(BmcProperties.READ_MAX_RETRIES), statistics,
                new RetryMetricsCollector("READ", properties));
    }

    private Configuration enabled(long delay, long maxDelay, long jitter) {
        Configuration conf = new Configuration(false);
        conf.setBoolean(READ_RETRY_BACKOFF_ENABLED_KEY, true);
        conf.setLong(READ_RETRY_DELAY_MILLIS_KEY, delay);
        conf.setLong(READ_RETRY_MAX_DELAY_MILLIS_KEY, maxDelay);
        conf.setLong(READ_RETRY_JITTER_MILLIS_KEY, jitter);
        return conf;
    }

    private RetryPolicy<?> policy(Configuration conf) {
        return stream(conf).configureReadRetries(properties(conf)).retryPolicy();
    }

    @Test
    public void retainsDefaultsForConfiguredAndLegacyConstructors() {
        Configuration conf = new Configuration(false);
        for (RetryPolicy<?> policy : new RetryPolicy<?>[] {policy(conf), stream(conf).retryPolicy()}) {
            assertEquals(10, policy.getMaxRetries());
            assertEquals(11, policy.getMaxAttempts());
            assertEquals(Duration.ofSeconds(3), policy.getDelay());
            assertEquals(Duration.ofMillis(200), policy.getJitter());
            assertNull(policy.getMaxDelay());
        }
        assertFalse(properties(conf).asBoolean().get(BmcProperties.READ_RETRY_BACKOFF_ENABLED));
    }

    @Test
    public void configuresBackoffAndBucketOverridesIndependentlyFromRequestSettings() {
        Configuration conf = enabled(1000, 30000, 1000);
        conf.setLong(READ_RETRY_MAX_DELAY_MILLIS_KEY + ".bucket.namespace", 60000);
        conf.setInt(READ_MAX_RETRIES_KEY + ".bucket.namespace", 3);
        conf.setLong(RETRY_TIMEOUT_IN_SECONDS_KEY, 300);
        conf.setLong(RETRY_TIMEOUT_RESET_THRESHOLD_IN_SECONDS_KEY, 16);
        conf.setLong(RETRY_JITTER_IN_MILLIS_KEY, 42);
        RetryPolicy<?> policy = policy(conf);
        assertEquals(3, policy.getMaxRetries());
        assertEquals(Duration.ofSeconds(1), policy.getDelay());
        assertEquals(Duration.ofSeconds(60), policy.getMaxDelay());
        assertEquals(2.0, policy.getDelayFactor(), 0);
        assertEquals(Duration.ofSeconds(1), policy.getJitter());
    }

    @Test
    public void requestSettingsDoNotEnableOuterBackoff() {
        Configuration conf = new Configuration(false);
        conf.setBoolean(RETRY_BACKOFF_CAPPED_KEY, true);
        conf.setBoolean(RETRY_CIRCUIT_BREAKER_OPEN_ENABLED_KEY, true);
        conf.setLong(RETRY_JITTER_IN_MILLIS_KEY, 1000);
        RetryPolicy<?> policy = policy(conf);
        assertEquals(Duration.ofSeconds(3), policy.getDelay());
        assertEquals(Duration.ofMillis(200), policy.getJitter());
        assertNull(policy.getMaxDelay());
    }

    @Test
    public void fixedDelayIgnoresCapAndCanDisableJitterAndRetries() {
        Configuration conf = enabled(25, -1, 0);
        conf.setBoolean(READ_RETRY_BACKOFF_ENABLED_KEY, false);
        conf.setInt(READ_MAX_RETRIES_KEY, 0);
        RetryPolicy<?> policy = policy(conf);
        assertEquals(Duration.ofMillis(25), policy.getDelay());
        assertNull(policy.getMaxDelay());
        assertNull(policy.getJitter());
        assertEquals(1, policy.getMaxAttempts());
        conf.setInt(READ_MAX_RETRIES_KEY, -1);
        assertEquals(-1, policy(conf).getMaxRetries());
    }

    @Test
    public void validatesDelayCapAndJitter() {
        for (Configuration conf : Arrays.asList(enabled(0, 100, 0), enabled(-1, 100, 0),
                enabled(100, 99, 0), enabled(100, 200, -1), enabled(100, 200, 101),
                enabled(Long.MAX_VALUE, Long.MAX_VALUE, 0), enabled(100, Long.MAX_VALUE, 0))) {
            try {
                policy(conf);
                fail("Expected invalid read retry configuration to be rejected");
            } catch (IllegalArgumentException expected) {
                assertTrue(expected.getMessage().contains("fs.oci.client.read.retry."));
            }
        }
        assertEquals(Duration.ofMillis(100), policy(enabled(100, 100, 0)).getDelay());
    }

    @Test
    public void doublesBaseDelayAndStopsAtCapWithoutWallClockAssertions() {
        Configuration conf = enabled(1, 4, 0);
        BmcFSInputStream stream = stream(conf).configureReadRetries(properties(conf));
        List<Long> delays = new ArrayList<>();
        stream.retryPolicy.onRetryScheduled(event -> delays.add(event.getDelay().toMillis()));
        AtomicInteger attempts = new AtomicInteger();
        Failsafe.with(stream.retryPolicy).run(() -> {
            if (attempts.incrementAndGet() <= 5) {
                throw new IOException("retry");
            }
        });
        assertEquals(Arrays.asList(1L, 2L, 4L, 4L, 4L), delays);
    }

    @Test
    public void closesFailedStreamAndResumesAtCurrentPosition() throws Exception {
        Configuration conf = enabled(1, 4, 0);
        InputStream first = mock(InputStream.class);
        InputStream second = mock(InputStream.class);
        when(first.read()).thenReturn(7).thenThrow(new IOException("broken connection"));
        when(second.read()).thenReturn(8);
        when(objectStorage.getObject(any(GetObjectRequest.class)))
                .thenReturn(GetObjectResponse.builder().inputStream(first).build())
                .thenReturn(GetObjectResponse.builder().inputStream(second).contentRange(new Range(1L, 99L)).build());
        try (BmcFSInputStream stream = stream(conf).configureReadRetries(properties(conf))) {
            assertEquals(7, stream.read());
            assertEquals(8, stream.read());
            assertEquals(2, stream.getPos());
            verify(first).close();
            ArgumentCaptor<GetObjectRequest> requests = ArgumentCaptor.forClass(GetObjectRequest.class);
            verify(objectStorage, times(2)).getObject(requests.capture());
            assertEquals(Long.valueOf(1), requests.getAllValues().get(1).getRange().getStartByte());
        }
    }

    @Test
    public void wiresConfigurationThroughDatastoreForEveryBuiltInReadMode() throws Exception {
        Class<?>[] expected = {BmcVectoredFSInputStream.class, BmcInMemoryFSInputStream.class,
                BmcReadAheadFSInputStream.class, BmcParallelReadAheadFSInputStream.class};
        for (int mode = 0; mode < expected.length; mode++) {
            Configuration conf = enabled(1000, 60000, 1000);
            conf.setInt(READ_MAX_RETRIES_KEY, 3);
            conf.setBoolean(IN_MEMORY_READ_BUFFER_KEY, mode == 1);
            conf.setBoolean(READ_AHEAD_KEY, mode >= 2);
            conf.setInt(READ_AHEAD_BLOCK_COUNT_KEY, mode == 3 ? 2 : 1);
            BmcDataStore store = new BmcDataStore(properties(conf), objectStorage, "namespace", "bucket",
                    statistics, mock(OCIMonitorPluginHandler.class));
            try (FSInputStream wrapped = store.openReadStream(status, path, 8, statistics)) {
                Field field = wrapped.getClass().getDeclaredField("sourceStream");
                field.setAccessible(true);
                FSInputStream source = (FSInputStream) field.get(wrapped);
                assertTrue(((StreamCapabilities) wrapped).hasCapability(StreamCapabilities.VECTOREDIO));
                BmcFSInputStream sequential;
                BmcVectoredFSInputStream vectored;
                if (mode == 0) {
                    vectored = (BmcVectoredFSInputStream) source;
                    sequential = vectored;
                } else {
                    assertEquals(BmcVectoredReadDelegatingFSInputStream.class, source.getClass());
                    Field sequentialField = source.getClass().getDeclaredField("sequentialStream");
                    sequentialField.setAccessible(true);
                    sequential = (BmcFSInputStream) sequentialField.get(source);
                    Field vectoredField = source.getClass().getDeclaredField("vectoredStream");
                    vectoredField.setAccessible(true);
                    vectored = (BmcVectoredFSInputStream) vectoredField.get(source);
                }
                assertEquals(expected[mode], sequential.getClass());
                for (BmcFSInputStream stream : Arrays.asList(sequential, vectored)) {
                    assertEquals(3, stream.retryPolicy().getMaxRetries());
                    assertEquals(Duration.ofSeconds(1), stream.retryPolicy().getDelay());
                    assertEquals(Duration.ofSeconds(60), stream.retryPolicy().getMaxDelay());
                    assertEquals(2.0, stream.retryPolicy().getDelayFactor(), 0);
                    assertEquals(Duration.ofSeconds(1), stream.retryPolicy().getJitter());
                }
            } finally {
                store.close();
            }
        }
    }

    @Test(expected = IllegalStateException.class)
    public void cannotReplaceAnInitializedPolicy() {
        Configuration conf = new Configuration(false);
        BmcFSInputStream stream = stream(conf);
        stream.retryPolicy();
        stream.configureReadRetries(properties(conf));
    }

    @Test
    public void jitterStaysWithinConfiguredAmplitudeAroundCappedBase() {
        Configuration conf = enabled(5, 10, 5);
        BmcFSInputStream stream = stream(conf).configureReadRetries(properties(conf));
        List<Long> delays = new ArrayList<>();
        stream.retryPolicy.onRetryScheduled(event -> delays.add(event.getDelay().toMillis()));
        AtomicInteger attempts = new AtomicInteger();
        Failsafe.with(stream.retryPolicy).run(() -> {
            if (attempts.incrementAndGet() <= 10) {
                throw new IOException("retry");
            }
        });
        assertEquals(10, delays.size());
        for (int i = 0; i < delays.size(); i++) {
            long base = i == 0 ? 5 : 10;
            assertTrue(delays.get(i) >= base - 5 && delays.get(i) <= base + 5);
        }
    }

    @Test
    public void zeroRetriesDoesNotReopenFailedRead() throws Exception {
        Configuration conf = enabled(1, 4, 0);
        conf.setInt(READ_MAX_RETRIES_KEY, 0);
        InputStream input = mock(InputStream.class);
        when(input.read()).thenThrow(new IOException("broken connection"));
        when(objectStorage.getObject(any(GetObjectRequest.class)))
                .thenReturn(GetObjectResponse.builder().inputStream(input).build());
        try (BmcFSInputStream stream = stream(conf).configureReadRetries(properties(conf))) {
            try {
                stream.read();
                fail("Expected exhausted read to fail");
            } catch (IOException expected) {
                verify(objectStorage, times(1)).getObject(any(GetObjectRequest.class));
                verify(input).close();
            }
        }
    }
}
