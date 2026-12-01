/**
 * Copyright (c) 2016, 2026, Oracle and/or its affiliates.  All rights reserved.
 * This software is dual-licensed to you under the Universal Permissive License (UPL) 1.0 as shown at https://oss.oracle.com/licenses/upl
 * or Apache License 2.0 as shown at http://www.apache.org/licenses/LICENSE-2.0. You may choose either license.
 */
package com.oracle.bmc.hdfs.store;

import com.oracle.bmc.hdfs.monitoring.OCIMetricKeys;
import com.oracle.bmc.hdfs.monitoring.OCIMonitorPluginHandler;
import com.oracle.bmc.model.BmcException;
import com.oracle.bmc.model.Range;
import com.oracle.bmc.objectstorage.ObjectStorage;
import com.oracle.bmc.objectstorage.requests.GetObjectRequest;
import com.oracle.bmc.objectstorage.responses.GetObjectResponse;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSInputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.junit.Test;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static com.oracle.bmc.hdfs.BmcConstants.*;
import static org.junit.Assert.*;
import static org.mockito.Mockito.*;

/** Exercises request telemetry through the production stream factory, without manual listener wiring. */
public class BmcDataStoreReadMetricsTest {
    @Test
    public void ordinaryReadsReportRangeGetsAcrossBuiltInModesAndRollback() throws Exception {
        for (boolean vectored : new boolean[] {true, false}) {
            for (Mode mode : Mode.values()) {
                try (Fixture fixture = new Fixture(mode, vectored, (request, number) -> { })) {
                    fixture.stream.seek(4);
                    assertEquals(4, fixture.stream.read());
                    fixture.close();

                    long rangedGets = fixture.requests.stream()
                            .filter(request -> request.getRange() != null).count();
                    String description = mode + ", vectored=" + vectored;
                    assertEquals(description, rangedGets, fixture.rangeMetrics.size());
                    if (mode == Mode.IN_MEMORY) {
                        assertEquals(description, 1, fixture.requests.size());
                        assertEquals("A full-object download is not a ranged GET", 0, rangedGets);
                    } else {
                        assertTrue(description, rangedGets > 0);
                    }
                    for (RetryCounts metric : fixture.rangeMetrics) {
                        assertNull(description, metric.failure);
                        metric.assertCounts(0, 0, 0);
                    }
                    assertEquals(description, 1, fixture.readMetrics.size());
                }
            }
        }
    }

    @Test
    public void consecutiveRangeGetsKeepRetryCountsLocalAndPreserveReadTotals() throws Exception {
        for (boolean vectored : new boolean[] {true, false}) {
            for (Mode mode : new Mode[] {Mode.DIRECT, Mode.READ_AHEAD}) {
                try (Fixture fixture = new Fixture(mode, vectored, (request, number) -> {
                    if (number == 1) {
                        retry(request, 503);
                    } else if (number == 2) {
                        retry(request, 429);
                        retry(request, 429);
                    }
                })) {
                    for (int position : new int[] {4, 20, 36}) {
                        fixture.stream.seek(position);
                        assertEquals(position, fixture.stream.read());
                    }
                    fixture.close();

                    assertEquals(3, fixture.requests.size());
                    assertEquals(3, fixture.rangeMetrics.size());
                    fixture.rangeMetrics.get(0).assertCounts(1, 1, 0);
                    fixture.rangeMetrics.get(1).assertCounts(2, 0, 2);
                    fixture.rangeMetrics.get(2).assertCounts(0, 0, 0);
                    assertEquals(1, fixture.readMetrics.size());
                    fixture.readMetrics.get(0).assertCounts(3, 1, 2);
                }
            }
        }
    }

    @Test
    public void failedRangeGetDoesNotReuseRetriesFromAnEarlierGet() throws Exception {
        for (boolean vectored : new boolean[] {true, false}) {
            try (Fixture fixture = new Fixture(Mode.DIRECT, vectored, (request, number) -> {
                if (number == 1) {
                    retry(request, 503);
                } else {
                    throw new BmcException(404, "NotFound", "object deleted", "test");
                }
            })) {
                fixture.stream.seek(4);
                assertEquals(4, fixture.stream.read());
                assertThrows(IOException.class, () -> fixture.stream.seek(20));
                fixture.close();

                assertEquals(2, fixture.rangeMetrics.size());
                fixture.rangeMetrics.get(0).assertCounts(1, 1, 0);
                assertNull(fixture.rangeMetrics.get(0).failure);
                fixture.rangeMetrics.get(1).assertCounts(0, 0, 0);
                assertNotNull(fixture.rangeMetrics.get(1).failure);
                assertEquals(1, fixture.readMetrics.size());
                fixture.readMetrics.get(0).assertCounts(1, 1, 0);
            }
        }
    }

    @Test
    public void overlappingReadAheadRequestsDoNotCountEachOthersRetries() throws Exception {
        for (boolean vectored : new boolean[] {true, false}) {
            CyclicBarrier bothRequestsRetried = new CyclicBarrier(2);
            try (Fixture fixture = new Fixture(Mode.PARALLEL_READ_AHEAD, vectored,
                    (request, number) -> {
                        if (request.getRange().getStartByte() == 4L) {
                            retry(request, 503);
                        } else {
                            assertEquals(Long.valueOf(12), request.getRange().getStartByte());
                            retry(request, 429);
                            retry(request, 429);
                        }
                        // Both collectors have changed before either request can emit metrics.
                        // A shared counter or a before/after delta cannot isolate these requests.
                        bothRequestsRetried.await(5, TimeUnit.SECONDS);
                    })) {
                fixture.stream.seek(4);
                assertEquals(4, fixture.stream.read());
                fixture.close();

                assertEquals(2, fixture.requests.size());
                assertEquals(2, fixture.rangeMetrics.size());
                RetryCounts first = fixture.rangeMetrics.stream()
                        .filter(metric -> metric.retry503 == 1).findFirst().get();
                RetryCounts second = fixture.rangeMetrics.stream()
                        .filter(metric -> metric.retry429 == 2).findFirst().get();
                assertNotSame(first, second);
                first.assertCounts(1, 1, 0);
                second.assertCounts(2, 0, 2);
                assertEquals(1, fixture.readMetrics.size());
                fixture.readMetrics.get(0).assertCounts(3, 1, 2);
            }
        }
    }

    private static void retry(GetObjectRequest request, int status) {
        assertTrue("Configured SDK policy should retry " + status,
                request.getRetryConfiguration().getRetryCondition().shouldBeRetried(
                        new BmcException(status, "retry", "simulated SDK attempt", "test")));
    }

    private enum Mode { DIRECT, IN_MEMORY, READ_AHEAD, PARALLEL_READ_AHEAD }

    private interface BeforeResponse {
        void accept(GetObjectRequest request, int number) throws Exception;
    }

    private static final class Fixture implements AutoCloseable {
        private final List<GetObjectRequest> requests = new CopyOnWriteArrayList<>();
        private final List<RetryCounts> rangeMetrics = new CopyOnWriteArrayList<>();
        private final List<RetryCounts> readMetrics = new CopyOnWriteArrayList<>();
        private final BmcDataStore store;
        private final FSInputStream stream;
        private boolean closed;

        private Fixture(Mode mode, boolean vectored, BeforeResponse beforeResponse) throws Exception {
            Configuration conf = new Configuration(false);
            conf.setBoolean(VECTORED_READ_ENABLED_KEY, vectored);
            conf.setBoolean(IN_MEMORY_READ_BUFFER_KEY, mode == Mode.IN_MEMORY);
            conf.setBoolean(READ_AHEAD_KEY,
                    mode == Mode.READ_AHEAD || mode == Mode.PARALLEL_READ_AHEAD);
            conf.setInt(READ_AHEAD_BLOCK_SIZE_KEY, 8);
            conf.setInt(READ_AHEAD_BLOCK_COUNT_KEY, mode == Mode.PARALLEL_READ_AHEAD ? 2 : 1);
            conf.setInt(NUM_READ_AHEAD_THREADS_KEY, 2);
            conf.setInt(READ_MAX_RETRIES_KEY, 0);
            byte[] data = new byte[128];
            for (int i = 0; i < data.length; i++) {
                data[i] = (byte) i;
            }
            AtomicInteger requestNumber = new AtomicInteger();
            ObjectStorage client = mock(ObjectStorage.class);
            when(client.getObject(any(GetObjectRequest.class))).thenAnswer(invocation -> {
                GetObjectRequest request = (GetObjectRequest) invocation.getArguments()[0];
                requests.add(request);
                beforeResponse.accept(request, requestNumber.incrementAndGet());
                Range range = request.getRange();
                int start = range == null ? 0 : range.getStartByte().intValue();
                int end = range == null || range.getEndByte() == null ? data.length
                        : Math.min(data.length, range.getEndByte().intValue() + 1);
                return GetObjectResponse.builder().eTag("v1").contentLength((long) end - start)
                        .contentRange(new Range((long) start, (long) end - 1))
                        .inputStream(new ByteArrayInputStream(Arrays.copyOfRange(data, start, end)))
                        .build();
            });
            OCIMonitorPluginHandler handler = mock(OCIMonitorPluginHandler.class);
            when(handler.isEnabled()).thenReturn(true);
            doAnswer(invocation -> {
                Object[] arguments = invocation.getArguments();
                if (OCIMetricKeys.RANGE_GET.equals(arguments[0])) {
                    rangeMetrics.add(new RetryCounts((Integer) arguments[5], (Integer) arguments[6],
                            (Integer) arguments[7], (Exception) arguments[3]));
                }
                return null;
            }).when(handler).recordStats(anyString(), anyDouble(), anyDouble(), any(Exception.class),
                    anyDouble(), anyInt(), anyInt(), anyInt());
            doAnswer(invocation -> {
                Object[] arguments = invocation.getArguments();
                if (OCIMetricKeys.READ.equals(arguments[0])) {
                    readMetrics.add(new RetryCounts((Integer) arguments[6], (Integer) arguments[7],
                            (Integer) arguments[8], (Exception) arguments[4]));
                }
                return null;
            }).when(handler).recordStats(anyString(), anyDouble(), anyDouble(), anyDouble(),
                    any(Exception.class), anyDouble(), anyInt(), anyInt(), anyInt());
            FileSystem.Statistics statistics = new FileSystem.Statistics("oci");
            Path path = new Path("oci://bucket@namespace/file");
            store = new BmcDataStore(new BmcPropertyAccessor(conf, ".bucket.namespace"), client,
                    "namespace", "bucket", statistics, handler);
            stream = store.openReadStream(
                    new BmcFileStatus(data.length, false, 1, 4096, 0, path, "v1"), path, 8, statistics);
        }

        @Override
        public void close() throws IOException {
            if (!closed) {
                closed = true;
                try {
                    stream.close();
                } finally {
                    // Drain read-ahead calls before asserting their asynchronously emitted metrics.
                    store.close();
                }
            }
        }
    }

    private static final class RetryCounts {
        private final int attempts;
        private final int retry503;
        private final int retry429;
        private final Exception failure;

        private RetryCounts(int attempts, int retry503, int retry429, Exception failure) {
            this.attempts = attempts;
            this.retry503 = retry503;
            this.retry429 = retry429;
            this.failure = failure;
        }

        private void assertCounts(int expectedAttempts, int expected503, int expected429) {
            assertEquals("retry attempts", expectedAttempts, attempts);
            assertEquals("503 retries", expected503, retry503);
            assertEquals("429 retries", expected429, retry429);
        }
    }
}
