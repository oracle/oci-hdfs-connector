/**
 * Copyright (c) 2016, 2026, Oracle and/or its affiliates.  All rights reserved.
 * This software is dual-licensed to you under the Universal Permissive License (UPL) 1.0 as shown at https://oss.oracle.com/licenses/upl
 * or Apache License 2.0 as shown at http://www.apache.org/licenses/LICENSE-2.0. You may choose either license.
 */
package com.oracle.bmc.hdfs.store;

import com.oracle.bmc.hdfs.monitoring.RetryMetricsCollector;
import com.oracle.bmc.model.Range;
import com.oracle.bmc.objectstorage.ObjectStorage;
import com.oracle.bmc.objectstorage.requests.GetObjectRequest;
import com.oracle.bmc.objectstorage.responses.GetObjectResponse;
import org.apache.hadoop.fs.FSInputStream;
import org.apache.hadoop.fs.FileRange;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.junit.Test;
import org.mockito.invocation.InvocationOnMock;
import org.mockito.stubbing.Answer;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertTrue;
import static org.mockito.Matchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Repeatable A/B microbenchmark for the Hadoop default implementation used by
 * master versus the connector's parallel vectored implementation. OCI GET
 * latency is simulated; this is not a substitute for the live OCI benchmark.
 */
public class BmcVectoredReadABBenchmark {
    private static final int FILE_LENGTH = 1024 * 1024;
    private static final int RANGE_LENGTH = 16 * 1024;
    private static final long SIMULATED_GET_LATENCY_MILLIS = 75;
    private static final byte[] DATA = createData();

    @Test
    public void compareMasterEquivalentAndVectoredRead() throws Exception {
        List<Long> disjointOffsets = Arrays.asList(0L, 256L * 1024, 512L * 1024, 768L * 1024);
        List<Long> nearbyOffsets = Arrays.asList(0L, 20L * 1024, 40L * 1024, 60L * 1024);

        Comparison disjoint = compare("disjoint", disjointOffsets);
        Comparison nearby = compare("nearby", nearbyOffsets);

        System.out.println(disjoint);
        System.out.println(nearby);

        assertTrue("parallel disjoint read should reduce elapsed time",
                disjoint.vectored.elapsedMillis < disjoint.master.elapsedMillis);
        assertTrue("nearby-range merging should reduce GET count",
                nearby.vectored.getCount < nearby.master.getCount);
    }

    private Comparison compare(String scenario, List<Long> offsets) throws Exception {
        Result master = run(false, offsets);
        Result vectored = run(true, offsets);
        return new Comparison(scenario, master, vectored);
    }

    private Result run(boolean vectored, List<Long> offsets) throws Exception {
        AtomicLong getCount = new AtomicLong();
        AtomicLong downloadedBytes = new AtomicLong();
        ObjectStorage objectStorage = mock(ObjectStorage.class);
        when(objectStorage.getObject(any(GetObjectRequest.class)))
                .thenAnswer(new RangeAnswer(getCount, downloadedBytes));

        RetryMetricsCollector retryMetrics = mock(RetryMetricsCollector.class);
        when(retryMetrics.getRetryConfiguration()).thenReturn(null);
        FileStatus status = new FileStatus(
                FILE_LENGTH, false, 1, 128 * 1024 * 1024,
                System.currentTimeMillis(), new Path("/benchmark/file.parquet"));
        FileSystem.Statistics statistics = new FileSystem.Statistics("oci");
        Supplier<GetObjectRequest.Builder> requestBuilder = () -> GetObjectRequest.builder()
                .namespaceName("namespace")
                .bucketName("bucket")
                .objectName("benchmark/file.parquet");

        ExecutorService executor = vectored ? Executors.newFixedThreadPool(4) : null;
        FSInputStream stream = vectored
                ? new BmcVectoredFSInputStream(
                        objectStorage, status, requestBuilder, 3, statistics, executor,
                        VectoredReadContext.getDefault(), retryMetrics)
                : new BmcDirectFSInputStream(
                        objectStorage, status, requestBuilder, 3, statistics, retryMetrics);

        List<FileRange> ranges = new ArrayList<>();
        for (long offset : offsets) {
            ranges.add(FileRange.createFileRange(offset, RANGE_LENGTH));
        }

        long started = System.nanoTime();
        try {
            stream.readVectored(ranges, ByteBuffer::allocate);
            for (FileRange range : ranges) {
                ByteBuffer buffer = range.getData().get(30, TimeUnit.SECONDS);
                byte[] actual = new byte[buffer.remaining()];
                buffer.get(actual);
                assertArrayEquals(
                        Arrays.copyOfRange(DATA, (int) range.getOffset(),
                                (int) range.getOffset() + range.getLength()),
                        actual);
            }
        } finally {
            stream.close();
            if (executor != null) {
                executor.shutdownNow();
            }
        }
        long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
        return new Result(elapsedMillis, getCount.get(), downloadedBytes.get());
    }

    private static byte[] createData() {
        byte[] data = new byte[FILE_LENGTH];
        for (int i = 0; i < data.length; i++) {
            data[i] = (byte) (i & 0xff);
        }
        return data;
    }

    private static final class RangeAnswer implements Answer<GetObjectResponse> {
        private final AtomicLong getCount;
        private final AtomicLong downloadedBytes;

        private RangeAnswer(AtomicLong getCount, AtomicLong downloadedBytes) {
            this.getCount = getCount;
            this.downloadedBytes = downloadedBytes;
        }

        @Override
        public GetObjectResponse answer(InvocationOnMock invocation) throws InterruptedException {
            GetObjectRequest request = (GetObjectRequest) invocation.getArguments()[0];
            Range range = request.getRange();
            int start = range == null ? 0 : range.getStartByte().intValue();
            int end = range == null || range.getEndByte() == null
                    ? FILE_LENGTH
                    : range.getEndByte().intValue() + 1;
            getCount.incrementAndGet();
            Thread.sleep(SIMULATED_GET_LATENCY_MILLIS);

            return GetObjectResponse.builder()
                    .contentLength((long) (end - start))
                    .contentRange(new Range((long) start, (long) end - 1))
                    .eTag("benchmark-etag")
                    .inputStream(new CountingInputStream(
                            Arrays.copyOfRange(DATA, start, end), downloadedBytes))
                    .build();
        }
    }

    private static final class CountingInputStream extends ByteArrayInputStream {
        private final AtomicLong counter;

        private CountingInputStream(byte[] data, AtomicLong counter) {
            super(data);
            this.counter = counter;
        }

        @Override
        public synchronized int read() {
            int value = super.read();
            if (value >= 0) {
                counter.incrementAndGet();
            }
            return value;
        }

        @Override
        public synchronized int read(byte[] bytes, int offset, int length) {
            int count = super.read(bytes, offset, length);
            if (count > 0) {
                counter.addAndGet(count);
            }
            return count;
        }
    }

    private static final class Result {
        private final long elapsedMillis;
        private final long getCount;
        private final long downloadedBytes;

        private Result(long elapsedMillis, long getCount, long downloadedBytes) {
            this.elapsedMillis = elapsedMillis;
            this.getCount = getCount;
            this.downloadedBytes = downloadedBytes;
        }

        @Override
        public String toString() {
            return "{\"latencyMs\":" + elapsedMillis
                    + ",\"getCount\":" + getCount
                    + ",\"downloadedBytes\":" + downloadedBytes + '}';
        }
    }

    private static final class Comparison {
        private final String scenario;
        private final Result master;
        private final Result vectored;

        private Comparison(String scenario, Result master, Result vectored) {
            this.scenario = scenario;
            this.master = master;
            this.vectored = vectored;
        }

        @Override
        public String toString() {
            return "VECTORED_READ_AB {\"scenario\":\"" + scenario
                    + "\",\"masterEquivalent\":" + master
                    + ",\"vectored\":" + vectored + '}';
        }
    }
}
