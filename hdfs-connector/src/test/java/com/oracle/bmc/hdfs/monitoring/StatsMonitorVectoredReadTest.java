/**
 * Copyright (c) 2016, 2026, Oracle and/or its affiliates.  All rights reserved.
 * This software is dual-licensed to you under the Universal Permissive License (UPL) 1.0 as shown at https://oss.oracle.com/licenses/upl
 * or Apache License 2.0 as shown at http://www.apache.org/licenses/LICENSE-2.0. You may choose either license.
 */
package com.oracle.bmc.hdfs.monitoring;

import org.apache.hadoop.fs.FileRange;
import org.apache.hadoop.fs.StreamCapabilities;
import org.junit.Test;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.IntFunction;
import java.util.function.Supplier;

import static org.junit.Assert.*;

/** Regression coverage for asynchronous result accounting at the monitoring boundary. */
public class StatsMonitorVectoredReadTest {

    private static final class CapturingHandler extends OCIMonitorPluginHandler {
        private OCIMetricWithFBLatency readMetric;
        private int readSamples;

        private CapturingHandler() {
            setEnabled(true);
        }

        @Override
        public void recordStats(String key, double elapsedTime, double ttfb, double throughput,
                Exception failure, double bytes, int retries, int retry503, int retry429) {
            readSamples++;
            readMetric = new OCIMetricWithFBLatency(key, elapsedTime, ttfb, throughput,
                    failure, bytes, "bucket", retries, retry503, retry429);
        }

        @Override
        public void recordVectoredReadStats(double elapsedTime, long operations, long ranges,
                long merged, long discarded, long violations, long exceptions) {
            // This suite verifies normal READ metrics; counter emission has separate coverage.
        }
    }

    private static class ControlledVectoredStream extends StatsMonitorStreamsTest.DummyVectoredFSIS {
        private Supplier<CompletableFuture<ByteBuffer>> futureFactory = CompletableFuture::new;

        private ControlledVectoredStream() {
            super(new byte[] {1, 2});
        }

        @Override
        public void readVectored(List<? extends FileRange> ranges,
                IntFunction<ByteBuffer> allocate) {
            readVectored(ranges, allocate, buffer -> { });
        }

        @Override
        public void readVectored(List<? extends FileRange> ranges,
                IntFunction<ByteBuffer> allocate, Consumer<ByteBuffer> release) {
            for (FileRange range : ranges) {
                range.setData(futureFactory.get());
            }
        }

        @Override
        public long getVectoredBytesRead() {
            // Physical traffic can include merged gaps, retries and unsuccessful results.
            return 9999;
        }

        @Override
        public long getVectoredBytesDiscarded() {
            return 1000;
        }
    }

    private static final class DeferredCallbackFuture extends CompletableFuture<ByteBuffer> {
        private BiConsumer<? super ByteBuffer, ? super Throwable> callback;

        @Override
        public CompletableFuture<ByteBuffer> whenComplete(
                BiConsumer<? super ByteBuffer, ? super Throwable> action) {
            callback = action;
            return this;
        }

        private void runCallback() {
            assertNotNull(callback);
            callback.accept(getNow(null), null);
        }
    }

    @Test
    public void countsLogicalAsyncBytesAndFirstByteLatency() throws Exception {
        CapturingHandler handler = new CapturingHandler();
        StatsMonitorInputStream stream = new StatsMonitorInputStream(
                new ControlledVectoredStream(), handler, null);
        List<FileRange> ranges = Arrays.asList(
                FileRange.createFileRange(0, 3), FileRange.createFileRange(10, 5));

        stream.readVectored(ranges, ByteBuffer::allocate);
        Thread.sleep(10); // Model response latency so millisecond metrics are measurable.
        ranges.get(0).getData().complete(ByteBuffer.allocate(3));
        ranges.get(1).getData().complete(ByteBuffer.allocate(5));
        stream.close();

        assertEquals(8.0, handler.readMetric.getBytesTransferred(), 0.0);
        assertTrue(handler.readMetric.getTtfb() > 0);
        assertTrue(handler.readMetric.getThroughput() > 0);
        assertEquals(1, handler.readSamples);
    }

    @Test
    public void reconcilesCompletedFutureBeforeCallbackAndCountsConsumedBufferOnce() throws Exception {
        CapturingHandler handler = new CapturingHandler();
        ControlledVectoredStream source = new ControlledVectoredStream();
        DeferredCallbackFuture future = new DeferredCallbackFuture();
        source.futureFactory = () -> future;
        StatsMonitorInputStream stream = new StatsMonitorInputStream(source, handler, null);
        FileRange range = FileRange.createFileRange(0, 4);

        stream.readVectored(Collections.singletonList(range), ByteBuffer::allocate);
        assertSame("monitoring must preserve the original public future", future, range.getData());
        future.complete(ByteBuffer.allocate(4));
        ByteBuffer consumed = future.get(5, TimeUnit.SECONDS);
        consumed.position(consumed.limit());
        stream.close();

        assertEquals(4.0, handler.readMetric.getBytesTransferred(), 0.0);
        future.runCallback();
        stream.close();
        assertEquals(1, handler.readSamples);
        assertEquals(4.0, handler.readMetric.getBytesTransferred(), 0.0);
    }

    @Test
    public void mixesSequentialReadsWithSuccessFailureAndCancellationWithoutDoubleCounting()
            throws Exception {
        CapturingHandler handler = new CapturingHandler();
        StatsMonitorInputStream stream = new StatsMonitorInputStream(
                new ControlledVectoredStream(), handler, null);
        List<FileRange> ranges = Arrays.asList(FileRange.createFileRange(0, 4),
                FileRange.createFileRange(10, 3), FileRange.createFileRange(20, 5));

        assertEquals(1, stream.read());
        assertEquals(2, stream.read());
        assertEquals(-1, stream.read());
        stream.readVectored(ranges, ByteBuffer::allocate, buffer -> { });
        ranges.get(0).getData().complete(ByteBuffer.allocate(4));
        ranges.get(1).getData().completeExceptionally(new java.io.IOException("transfer failed"));
        ranges.get(2).getData().cancel(false);
        stream.close();

        assertEquals(6.0, handler.readMetric.getBytesTransferred(), 0.0);
    }

    @Test
    public void reusedCancelledRangeCountsOnlyItsReplacementResult() throws Exception {
        CapturingHandler handler = new CapturingHandler();
        StatsMonitorInputStream stream = new StatsMonitorInputStream(
                new ControlledVectoredStream(), handler, null);
        FileRange range = FileRange.createFileRange(0, 4);
        List<FileRange> ranges = Collections.singletonList(range);

        stream.readVectored(ranges, ByteBuffer::allocate);
        CompletableFuture<ByteBuffer> original = range.getData();
        original.cancel(false);
        stream.readVectored(ranges, ByteBuffer::allocateDirect);
        CompletableFuture<ByteBuffer> replacement = range.getData();
        assertNotSame(original, replacement);
        assertFalse(original.complete(ByteBuffer.allocate(4)));
        replacement.complete(ByteBuffer.allocateDirect(4));
        stream.close();

        assertEquals(4.0, handler.readMetric.getBytesTransferred(), 0.0);
    }

    @Test
    public void disabledMonitoringDoesNotAttachCompletionCallbacks() throws Exception {
        CapturingHandler handler = new CapturingHandler();
        handler.setEnabled(false);
        ControlledVectoredStream source = new ControlledVectoredStream();
        DeferredCallbackFuture future = new DeferredCallbackFuture();
        source.futureFactory = () -> future;
        StatsMonitorInputStream stream = new StatsMonitorInputStream(source, handler, null);

        stream.readVectored(Collections.singletonList(FileRange.createFileRange(0, 4)),
                ByteBuffer::allocate);
        assertNull(future.callback);
        future.complete(ByteBuffer.allocate(4));
        stream.close();
        assertEquals(0, handler.readSamples);
    }

    @Test
    public void fallbackReportsZeroNativeStatisticsAndAccountsForDeliveredBytes() throws Exception {
        CapturingHandler handler = new CapturingHandler();
        StatsMonitorInputStream stream = new StatsMonitorInputStream(
                new StatsMonitorStreamsTest.DummyFSIS(new byte[] {10, 20, 30, 40}), handler, null);
        FileRange range = FileRange.createFileRange(1, 2);

        assertFalse(stream.hasCapability(StreamCapabilities.VECTOREDIO));
        stream.readVectored(Collections.singletonList(range), ByteBuffer::allocate);
        ByteBuffer result = range.getData().get(5, TimeUnit.SECONDS);
        assertEquals(20, result.get());
        assertEquals(30, result.get());
        assertEquals(0, stream.getVectoredReadOperations());
        assertEquals(0, stream.getVectoredRangesRequested());
        assertEquals(0, stream.getVectoredRangesMerged());
        assertEquals(0, stream.getVectoredBytesDiscarded());
        assertEquals(0, stream.getVectoredGetRequests());
        assertEquals(0, stream.getVectoredBytesRead());
        assertEquals(0, stream.getChangeDetectionViolations());
        assertEquals(0, stream.getVectoredReadExceptions());
        stream.close();
        assertEquals(2.0, handler.readMetric.getBytesTransferred(), 0.0);
    }

    @Test(timeout = 30000)
    public void concurrentInitialVectoredCallsDoNotRaceStopwatchStart() throws Exception {
        int callers = 4;
        int rounds = 1000;
        List<StatsMonitorInputStream> streams = new ArrayList<>();
        for (int round = 0; round < rounds; round++) {
            OCIMonitorPluginHandler handler = new OCIMonitorPluginHandler();
            handler.setEnabled(false);
            streams.add(new StatsMonitorInputStream(new ControlledVectoredStream(), handler, null));
        }
        CyclicBarrier barrier = new CyclicBarrier(callers);
        ExecutorService executor = Executors.newFixedThreadPool(callers);
        List<Future<?>> workers = new ArrayList<>();
        try {
            for (int caller = 0; caller < callers; caller++) {
                workers.add(executor.submit(() -> {
                    for (StatsMonitorInputStream stream : streams) {
                        barrier.await(5, TimeUnit.SECONDS);
                        stream.readVectored(Collections.emptyList(), ByteBuffer::allocate);
                        barrier.await(5, TimeUnit.SECONDS);
                    }
                    return null;
                }));
            }
            for (Future<?> worker : workers) {
                worker.get(20, TimeUnit.SECONDS);
            }
        } finally {
            executor.shutdownNow();
        }
    }
}
